package metrics

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterUsesStatusWhenInterceptorOpensStreamDuringSend(t *testing.T) {
	t.Run("deferred open", func(t *testing.T) {
		testTopicWriterUsesStatusWhenInterceptorOpensStreamDuringSend(t, false)
	})
	t.Run("replacement before init", func(t *testing.T) {
		testTopicWriterUsesStatusWhenInterceptorOpensStreamDuringSend(t, true)
	})
}

func TestTopicWriterKeepsInitStatusAfterCancellationOnSecondaryChannel(t *testing.T) {
	for _, initStatus := range []Ydb.StatusIds_StatusCode{Ydb.StatusIds_SUCCESS, Ydb.StatusIds_UNAUTHORIZED} {
		t.Run(initStatus.String(), func(t *testing.T) {
			testTopicWriterInitStatusAfterCancellationOnSecondaryChannel(t, initStatus)
		})
	}
}

func TestTopicWriterReportsFinalResultFromStreamOpenedDuringReceive(t *testing.T) {
	for _, tc := range []struct {
		name             string
		firstStatus      grpcCodes.Code
		serverCancels    bool
		useScratchBuffer bool
	}{
		{name: "local cancellation", firstStatus: grpcCodes.PermissionDenied},
		{name: "local cancellation with scratch buffer", firstStatus: grpcCodes.PermissionDenied, useScratchBuffer: true},
		{name: "server cancellation", firstStatus: grpcCodes.Unavailable, serverCancels: true},
		{
			name: "server cancellation with scratch buffer", firstStatus: grpcCodes.Unavailable,
			serverCancels: true, useScratchBuffer: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var receivedCode atomic.Int32
			server := &writerLateRetryServer{firstStatus: tc.firstStatus}
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, cc, method, opts...)
					if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return stream, err
					}

					return &writerLateRetryStream{
						topicStreamWithContext: topicStreamWithContext{ClientStream: stream, ctx: ctx},
						receivedCode:           &receivedCode,
						retry: func(init, reply any) error {
							if tc.useScratchBuffer {
								reply = &Ydb_Topic.StreamWriteMessage_FromServer{}
							}
							attemptCtx, cancel := context.WithCancel(ctx)
							defer cancel()
							next, openErr := streamer(attemptCtx, desc, cc, method, opts...)
							if openErr != nil {
								return openErr
							}
							if tc.serverCancels {
								if sendErr := next.SendMsg(init); sendErr != nil {
									return sendErr
								}
							} else {
								cancel()
							}

							return next.RecvMsg(reply)
						},
					}, nil
				}))),
			)
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			require.EqualValues(t, tc.firstStatus, receivedCode.Load())
			if tc.serverCancels {
				require.EqualValues(t, 2, server.initRequests.Load())
				requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
			} else {
				require.EqualValues(t, 1, server.initRequests.Load())
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
			}
		})
	}
}

func TestTopicWriterIgnoresCanceledStreamOpenDuringReceive(t *testing.T) {
	ctx := t.Context()
	var gotFirstCode, gotRetryCode atomic.Int32
	server := &writerLateRetryServer{firstStatus: grpcCodes.Unavailable}
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return stream, err
			}

			return &writerLateRetryStream{
				topicStreamWithContext: topicStreamWithContext{ClientStream: stream, ctx: ctx},
				receivedCode:           &gotFirstCode,
				retry: func(_, _ any) error {
					attemptCtx, cancel := context.WithCancel(ctx)
					cancel()
					if _, err := streamer(attemptCtx, desc, cc, method, opts...); grpcStatus.Code(err) != grpcCodes.Canceled {
						return err
					}
					_, openErr := streamer(attemptCtx, desc, cc, method, opts...)
					gotRetryCode.Store(int32(grpcStatus.Code(openErr)))

					return openErr
				},
			}, nil
		}))),
	)
	waitForCanceledWriterInit(t, db)
	require.EqualValues(t, grpcCodes.Unavailable, gotFirstCode.Load())
	require.EqualValues(t, grpcCodes.Canceled, gotRetryCode.Load())
	require.EqualValues(t, 1, server.initRequests.Load())
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterUsesFailedInitSendOnStreamOpenedDuringReceive(t *testing.T) {
	ctx := t.Context()
	var gotFirstCode, gotRetryCode atomic.Int32
	var sendEOF atomic.Bool
	server := &lateInitSendFailureServer{}
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
			gotRetryCode.Store(int32(grpcStatus.Code(info.Error)))
		}}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return stream, err
			}

			return &writerLateRetryStream{
				topicStreamWithContext: topicStreamWithContext{ClientStream: stream, ctx: ctx},
				receivedCode:           &gotFirstCode,
				retry: func(init, reply any) error {
					next, openErr := streamer(ctx, desc, cc, method, opts...)
					if openErr != nil {
						return openErr
					}
					if _, headerErr := next.Header(); headerErr != nil {
						return headerErr
					}
					if sendErr := next.SendMsg(init); sendErr != nil {
						sendEOF.Store(errors.Is(sendErr, io.EOF))

						return sendErr
					}

					return next.RecvMsg(reply)
				},
			}, nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.True(t, sendEOF.Load())
	require.EqualValues(t, grpcCodes.Unavailable, gotFirstCode.Load())
	require.EqualValues(t, grpcCodes.PermissionDenied, gotRetryCode.Load())
	require.EqualValues(t, 2, server.calls.Load())
	requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
}

func TestTopicWriterUsesRetryFailureDuringConcurrentSend(t *testing.T) {
	for _, tc := range []struct {
		name       string
		cancelOpen bool
	}{
		{name: "second stream rejects init"},
		{name: "local cancellation before second stream opens", cancelOpen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTopicWriterUsesRetryFailureDuringConcurrentSend(t, tc.cancelOpen)
		})
	}
}

func testTopicWriterUsesStatusWhenInterceptorOpensStreamDuringSend(t *testing.T, replace bool) {
	t.Helper()
	for _, tc := range []struct {
		name       string
		server     Ydb_Topic_V1.TopicServiceServer
		statusCode string
		errorType  string
		readInSend bool
	}{
		{
			name: "gRPC status", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error", readInSend: true,
		},
		{
			name: "YDB status", server: &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error", readInSend: true,
		},
		{
			name: "gRPC status on receive", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error",
		},
		{
			name: "YDB status on receive", server: &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, registry := openTopicWriterMetrics(ctx, t, tc.server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return streamer(ctx, desc, cc, method, opts...)
					}

					wrapped := &lazyWriterInitStream{
						ctx:        ctx,
						readInSend: tc.readInSend,
						open: func() (grpc.ClientStream, error) {
							return streamer(ctx, desc, cc, method, opts...)
						},
					}
					if replace {
						initialCtx, cancel := context.WithCancel(ctx)
						initial, err := streamer(initialCtx, desc, cc, method, opts...)
						if err != nil {
							cancel()

							return nil, err
						}
						wrapped.ClientStream = initial
						wrapped.open = func() (grpc.ClientStream, error) {
							cancel()

							return streamer(ctx, desc, cc, method, opts...)
						}
					}

					return wrapped, nil
				}))),
			)
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
			requireOnlyWriterSessionError(t, registry, db, tc.statusCode, tc.errorType)
		})
	}
}

func testTopicWriterInitStatusAfterCancellationOnSecondaryChannel(t *testing.T, initStatus Ydb.StatusIds_StatusCode) {
	t.Helper()
	ctx := t.Context()
	var receivedStatus atomic.Int32
	server := &topicWriterTestServer{initFailure: initStatus}
	db, registry := openTopicWriterMetricsOnSecondaryChannel(t, server,
		[]ydb.Option{ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}
			attemptCtx, cancel := context.WithCancel(ctx)
			stream, err := streamer(attemptCtx, desc, cc, method, opts...)
			if err != nil {
				cancel()

				return nil, err
			}

			return cancelAfterWriterInitStream{ClientStream: stream, cancel: cancel, receivedStatus: &receivedStatus}, nil
		})))},
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	err = writer.WaitInit(ctx)
	require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
	require.EqualValues(t, initStatus, receivedStatus.Load())
	if initStatus == Ydb.StatusIds_SUCCESS {
		require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
	} else {
		requireOnlyWriterSessionError(t, registry, db, initStatus.String(), "ydb_error")
	}
}

type lazyWriterInitStream struct {
	grpc.ClientStream

	ctx        context.Context //nolint:containedctx
	open       func() (grpc.ClientStream, error)
	readInSend bool
}

func (s *lazyWriterInitStream) Context() context.Context { return s.ctx }

func (s *lazyWriterInitStream) SendMsg(message any) error {
	stream, err := s.open()
	if err != nil {
		return err
	}
	s.ClientStream = stream
	if err := stream.SendMsg(message); err != nil || !s.readInSend {
		return err
	}

	return s.RecvMsg(nil)
}

func (s *lazyWriterInitStream) RecvMsg(any) error {
	response := &Ydb_Topic.StreamWriteMessage_FromServer{}
	err := s.ClientStream.RecvMsg(response)
	if grpcStatus.Code(err) == grpcCodes.PermissionDenied || response.GetStatus() == Ydb.StatusIds_UNAUTHORIZED {
		return io.EOF
	}

	return err
}

type lateInitSendFailureServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls atomic.Int32
}

func (s *lateInitSendFailureServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if s.calls.Add(1) == 1 {
		if _, err := stream.Recv(); err != nil {
			return err
		}

		return grpcStatus.Error(grpcCodes.Unavailable, "initial transient failure")
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "second rejection")
}

type cancelAfterWriterInitStream struct {
	grpc.ClientStream

	cancel         context.CancelFunc
	receivedStatus *atomic.Int32
}

func (s cancelAfterWriterInitStream) RecvMsg(msg any) error {
	defer s.cancel()
	if err := s.ClientStream.RecvMsg(msg); err != nil {
		return err
	}
	s.receivedStatus.Store(int32(msg.(*Ydb_Topic.StreamWriteMessage_FromServer).GetStatus()))

	return grpcStatus.FromContextError(context.Canceled).Err()
}

type writerLateRetryStream struct {
	topicStreamWithContext

	init                  any
	receivedCode          *atomic.Int32
	retryOnOperationError bool
	retry                 func(init, reply any) error
}

func (s *writerLateRetryStream) SendMsg(msg any) error {
	s.init = msg

	return s.ClientStream.SendMsg(msg)
}

func (s *writerLateRetryStream) RecvMsg(msg any) error {
	err := s.ClientStream.RecvMsg(msg)
	s.receivedCode.Store(int32(grpcStatus.Code(err)))
	if err == nil && (!s.retryOnOperationError ||
		msg.(*Ydb_Topic.StreamWriteMessage_FromServer).GetStatus() == Ydb.StatusIds_SUCCESS) {
		return nil
	}

	return s.retry(s.init, msg)
}

type writerLateRetryServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	firstStatus  grpcCodes.Code
	initRequests atomic.Int32
}

func (s *writerLateRetryServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if s.initRequests.Add(1) == 1 {
		return grpcStatus.Error(s.firstStatus, "first stream rejected the writer init")
	}

	return grpcStatus.FromContextError(context.Canceled).Err()
}

func testTopicWriterUsesRetryFailureDuringConcurrentSend(t *testing.T, cancelOpen bool) {
	t.Helper()
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	server := &concurrentRetryServer{}
	var secondOpenCode atomic.Int32
	var initSendEOF, observedDenial atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
			if grpcStatus.Code(info.Error) == grpcCodes.PermissionDenied {
				observedDenial.Store(true)
			}
		}}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return stream, err
			}

			return &concurrentRetryStream{
				ClientStream: stream, releaseWrite: make(chan struct{}), ctx: ctx, initSendEOF: &initSendEOF,
				open: func() (grpc.ClientStream, error) {
					attemptCtx := ctx
					if cancelOpen {
						var cancel context.CancelFunc
						attemptCtx, cancel = context.WithCancel(ctx)
						cancel()
					}
					next, openErr := streamer(attemptCtx, desc, cc, method, opts...)
					secondOpenCode.Store(int32(grpcStatus.Code(openErr)))

					return next, openErr
				},
			}, nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterWaitServerAck(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	err = writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")})
	if cancelOpen {
		require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "Write returned %v", err)
		require.EqualValues(t, grpcCodes.Canceled, secondOpenCode.Load())
		require.EqualValues(t, 1, server.calls.Load())
		require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
	} else {
		require.ErrorIs(t, err, io.EOF)
		require.True(t, initSendEOF.Load())
		require.True(t, observedDenial.Load())
		require.EqualValues(t, 2, server.calls.Load())
		requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
	}
}

type concurrentRetryServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls atomic.Int32
}

func (s *concurrentRetryServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if s.calls.Add(1) == 1 {
		if _, e := stream.Recv(); e != nil {
			return e
		}
		if e := sendTopicTestWriterInit(stream); e != nil {
			return e
		}
		if _, e := stream.Recv(); e != nil {
			return e
		}

		return grpcStatus.Error(grpcCodes.Unavailable, "first interrupted")
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "second rejection")
}

type concurrentRetryStream struct {
	grpc.ClientStream

	init         *Ydb_Topic.StreamWriteMessage_FromClient
	open         func() (grpc.ClientStream, error)
	releaseWrite chan struct{}
	ctx          context.Context //nolint:containedctx
	initSendEOF  *atomic.Bool
}

func (s *concurrentRetryStream) SendMsg(message any) error {
	request := message.(*Ydb_Topic.StreamWriteMessage_FromClient)
	if request.GetInitRequest() != nil {
		s.init = request

		return s.ClientStream.SendMsg(message)
	}
	err := s.ClientStream.SendMsg(message)
	select {
	case <-s.releaseWrite:
	case <-s.ctx.Done():
	}

	return err
}

func (s *concurrentRetryStream) RecvMsg(reply any) error {
	if err := s.ClientStream.RecvMsg(reply); grpcStatus.Code(err) != grpcCodes.Unavailable {
		return err
	}
	defer close(s.releaseWrite)
	next, err := s.open()
	if err != nil {
		return err
	}
	if _, err = next.Header(); err != nil {
		return err
	}
	err = next.SendMsg(s.init)
	s.initSendEOF.Store(errors.Is(err, io.EOF))
	if err != nil {
		return err
	}

	return next.RecvMsg(reply)
}
