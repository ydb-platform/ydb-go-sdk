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
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterUsesCopiedDescribeErrorWithStaleResponse(t *testing.T) {
	ctx := t.Context()
	server := &writerDescribeCanceledRetryServer{}
	var gotStaleStatus, gotRetryCode atomic.Int32
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}

			firstCtx, cancelFirst := context.WithCancel(ctx)
			defer cancelFirst()
			err := invoke(firstCtx, method, req, reply, cc, opts...)
			if err != nil {
				return err
			}

			err = invoke(ctx, method, req, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
			gotRetryCode.Store(int32(grpcStatus.Code(err)))
			gotStaleStatus.Store(int32(reply.(*Ydb_Topic.DescribeTopicResponse).GetOperation().GetStatus()))

			return grpcStatus.FromProto(grpcStatus.Convert(err).Proto()).Err()
		}))),
	)
	waitForCanceledWriterInit(t, db, topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true))
	require.EqualValues(t, 2, server.calls.Load())
	require.EqualValues(t, Ydb.StatusIds_UNAVAILABLE, gotStaleStatus.Load())
	require.EqualValues(t, grpcCodes.Canceled, gotRetryCode.Load())
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

func TestTopicWriterUsesStreamStatusAfterSuccessfulInitRetry(t *testing.T) {
	for _, tc := range []struct {
		name        string
		addMetadata bool
	}{
		{name: "unchanged write"},
		{name: "write with interceptor metadata", addMetadata: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			denyWrite := make(chan struct{})
			statusObserved := make(chan struct{})
			server := &writerInitRetryServer{
				cancellingTopicWriterTestServer: cancellingTopicWriterTestServer{afterInit: denyWrite},
			}
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.WithTraceDriver(trace.Driver{
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						if info.Context.Err() == nil && grpcStatus.Code(info.Error) == grpcCodes.PermissionDenied {
							// Let SendMsg observe EOF before RecvMsg returns the status.
							close(statusObserved)
							<-info.Context.Done()
						}
					},
				}),
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					open := func() (grpc.ClientStream, error) {
						return streamer(ctx, desc, cc, method, opts...)
					}
					stream, err := open()
					if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return stream, err
					}

					return &writerInitRetryStream{
						ClientStream: stream, open: open, addMetadata: tc.addMetadata,
					}, nil
				}))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterWaitServerAck(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			require.NoError(t, writer.WaitInit(ctx))

			close(denyWrite)
			xtest.WaitChannelClosed(t, statusObserved)
			require.ErrorIs(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")}), io.EOF)
			require.EqualValues(t, 2, server.calls.Load())
			requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
		})
	}
}

func TestTopicWriterDoesNotUseStaleStatusForAmbiguousSend(t *testing.T) {
	ctx := t.Context()
	server := &retryingStreamServer{}
	var firstEOF, sawUnavailable, sawCanceled atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
			switch grpcStatus.Code(info.Error) {
			case grpcCodes.Unavailable:
				sawUnavailable.Store(true)
			case grpcCodes.Canceled:
				sawCanceled.Store(true)
			}
		}}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName || err != nil {
				return stream, err
			}

			return &retryInitSendStream{
				ClientStream: stream, firstEOF: &firstEOF,
				open: func() (grpc.ClientStream, error) { return streamer(ctx, desc, cc, method, opts...) },
			}, nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.True(t, firstEOF.Load())
	require.EqualValues(t, 2, server.calls.Load())
	require.True(t, sawUnavailable.Load())
	require.True(t, sawCanceled.Load())
	requireOnlyWriterSessionError(t, registry, db, "Unknown", "transport_error")
}

func TestTopicWriterDoesNotUseStaleDescribeStatusForReturnedCancellation(t *testing.T) {
	t.Run("copied gRPC status", func(t *testing.T) {
		testTopicWriterIgnoresLaterDescribeCancellation(t, true)
	})
	t.Run("context error", func(t *testing.T) {
		testTopicWriterIgnoresLaterDescribeCancellation(t, false)
	})
}

func TestTopicWriterUsesObservedStatusAfterReplacingStreamDuringSend(t *testing.T) {
	for _, modify := range []bool{false, true} {
		t.Run(map[bool]string{true: "metadata", false: "clone"}[modify], func(t *testing.T) {
			ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
			var wrapper *writerSendReplacementStream
			server := &writerSendReplacementServer{}
			observed := make(chan struct{})
			db, registry := openTopicWriterMetrics(ctx, t, server, ydb.WithTraceDriver(trace.Driver{
				OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
					if grpcStatus.Code(info.Error) == grpcCodes.PermissionDenied {
						close(observed)
						<-info.Context.Done()
					}
				},
			}), ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
				ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
				streamer grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				open := func() (grpc.ClientStream, error) { return streamer(ctx, desc, cc, method, opts...) }
				stream, err := open()
				if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					return stream, err
				}
				wrapper = &writerSendReplacementStream{ClientStream: stream, open: open, modify: modify, observed: observed}

				return wrapper, nil
			}))))
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterWaitServerAck(true),
			)
			require.NoError(t, err)
			defer writer.Close(ctx)
			require.NoError(t, writer.WaitInit(ctx))
			require.ErrorIs(t, writer.Write(ctx, topicwriter.Message{
				Data: strings.NewReader("message"), Metadata: map[string][]byte{"source": []byte("app")},
			}), io.EOF)
			require.True(t, wrapper.sawDeny.Load())
			require.EqualValues(t, 2, server.calls.Load())
			requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
		})
	}
}

func TestTopicWriterIgnoresLocalCancellationOfReceiveInsideSend(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	done := ctx.Done()
	server := &writerReadWhileSendingServer{secondInit: make(chan struct{})}
	var receivedCode atomic.Int32
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return stream, err
			}

			return &writerReadWhileSending{
				ClientStream: stream, receivedCode: &receivedCode, secondInit: server.secondInit, done: done,
				open: func() (grpc.ClientStream, context.CancelFunc, error) {
					child, cancel := context.WithCancel(ctx)
					next, openErr := streamer(child, desc, cc, method, opts...)

					return next, cancel, openErr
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
	require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "Write returned %v", err)
	require.EqualValues(t, grpcCodes.Canceled, receivedCode.Load())
	require.EqualValues(t, 2, server.calls.Load())
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

type writerDescribeCanceledRetryServer struct {
	writerDescribeStaleResponseServer
}

func (s *writerDescribeCanceledRetryServer) DescribeTopic(
	ctx context.Context, request *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	if s.calls.Load() == 0 {
		return s.writerDescribeStaleResponseServer.DescribeTopic(ctx, request)
	}
	s.calls.Add(1)

	return nil, grpcStatus.FromContextError(context.Canceled).Err()
}

type writerInitRetryServer struct {
	cancellingTopicWriterTestServer

	calls atomic.Int32
}

func (s *writerInitRetryServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if s.calls.Add(1) == 1 {
		if _, err := stream.Recv(); err != nil {
			return err
		}

		return grpcStatus.Error(grpcCodes.Unavailable, "first stream rejected the writer init")
	}

	return s.cancellingTopicWriterTestServer.StreamWrite(stream)
}

type writerInitRetryStream struct {
	grpc.ClientStream

	open        func() (grpc.ClientStream, error)
	init        *Ydb_Topic.StreamWriteMessage_FromClient
	addMetadata bool
}

func (s *writerInitRetryStream) SendMsg(msg any) error {
	request := msg.(*Ydb_Topic.StreamWriteMessage_FromClient)
	if request.GetInitRequest() != nil {
		s.init = request
	}
	if s.addMetadata && len(request.GetWriteRequest().GetMessages()) > 0 {
		request = proto.CloneOf(request)
		message := request.GetWriteRequest().GetMessages()[0]
		message.MetadataItems = append(message.MetadataItems, &Ydb_Topic.MetadataItem{
			Key: "instrumentation", Value: []byte("test"),
		})
	}

	return s.ClientStream.SendMsg(request)
}

func (s *writerInitRetryStream) RecvMsg(msg any) error {
	err := s.ClientStream.RecvMsg(msg)
	if grpcStatus.Code(err) != grpcCodes.Unavailable {
		return err
	}

	next, err := s.open()
	if err != nil {
		return err
	}
	if err = next.SendMsg(s.init); err != nil {
		return err
	}
	s.ClientStream = next

	return next.RecvMsg(msg)
}

type retryInitSendStream struct {
	grpc.ClientStream

	open     func() (grpc.ClientStream, error)
	firstEOF *atomic.Bool
}

func (s *retryInitSendStream) SendMsg(msg any) error {
	if _, err := s.ClientStream.Header(); err != nil {
		return err
	}
	err := s.ClientStream.SendMsg(msg)
	if !errors.Is(err, io.EOF) {
		return err
	}
	s.firstEOF.Store(true)
	retry, err := s.open()
	if err != nil {
		return err
	}
	s.ClientStream = retry
	if _, err = retry.Header(); err != nil {
		return err
	}

	return retry.SendMsg(msg)
}

func testTopicWriterIgnoresLaterDescribeCancellation(t *testing.T, copyStatus bool) {
	t.Helper()
	ctx := t.Context()
	server := &writerDescribeStaleResponseServer{}
	var gotReady, gotLocal atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			firstCtx, cancelFirst := context.WithCancel(ctx)
			err := invoke(firstCtx, method, req, reply, cc, opts...)
			cancelFirst()
			if err != nil {
				return err
			}
			gotReady.Store(reply.(*Ydb_Topic.DescribeTopicResponse).GetOperation().GetStatus() == Ydb.StatusIds_UNAVAILABLE)
			attemptCtx, cancel := context.WithCancel(ctx)
			cancel()
			err = invoke(attemptCtx, method, req, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
			gotLocal.Store(grpcStatus.Code(err) == grpcCodes.Canceled)

			if copyStatus {
				return grpcStatus.FromProto(grpcStatus.Convert(err).Proto()).Err()
			}

			return attemptCtx.Err()
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterPartitionID(0),
		topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	err = writer.WaitInit(ctx)
	if copyStatus {
		require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
	} else {
		require.ErrorIs(t, err, context.Canceled)
	}
	require.True(t, gotReady.Load())
	require.True(t, gotLocal.Load())
	require.EqualValues(t, 1, server.calls.Load())
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

type writerSendReplacementServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls atomic.Int32
}

func (s *writerSendReplacementServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if s.calls.Add(1) == 1 {
		if err := sendTopicTestWriterInit(stream); err != nil {
			return err
		}
		<-stream.Context().Done()

		return stream.Context().Err()
	}
	if err := sendTopicTestWriterInit(stream); err != nil {
		return err
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "second rejection")
}

type writerSendReplacementStream struct {
	grpc.ClientStream

	open     func() (grpc.ClientStream, error)
	init     *Ydb_Topic.StreamWriteMessage_FromClient
	modify   bool
	sawDeny  atomic.Bool
	observed <-chan struct{}
}

func (s *writerSendReplacementStream) SendMsg(input any) error {
	msg := input.(*Ydb_Topic.StreamWriteMessage_FromClient)
	if msg.GetInitRequest() != nil {
		s.init = msg

		return s.ClientStream.SendMsg(msg)
	}
	next, err := s.open()
	if err != nil {
		return err
	}
	if err = next.SendMsg(s.init); err != nil {
		return err
	}
	if err = next.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{}); err != nil {
		return err
	}
	go func() { _ = next.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{}) }()
	select {
	case <-s.observed:
	case <-s.ClientStream.Context().Done():
		return context.Canceled
	}
	s.sawDeny.Store(true)
	msg = proto.CloneOf(msg)
	if s.modify {
		data := msg.GetWriteRequest().GetMessages()[0]
		data.MetadataItems = append([]*Ydb_Topic.MetadataItem{{
			Key: "instrumentation", Value: []byte("test"),
		}}, data.GetMetadataItems()...)
	}

	return next.SendMsg(msg)
}

type writerReadWhileSending struct {
	grpc.ClientStream

	init         any
	open         func() (grpc.ClientStream, context.CancelFunc, error)
	receivedCode *atomic.Int32
	secondInit   <-chan struct{}
	done         <-chan struct{}
}

func (s *writerReadWhileSending) SendMsg(msg any) error {
	if msg.(*Ydb_Topic.StreamWriteMessage_FromClient).GetInitRequest() != nil {
		s.init = msg

		return s.ClientStream.SendMsg(msg)
	}
	next, cancel, err := s.open()
	defer cancel()
	if err != nil {
		return err
	}
	if err = next.SendMsg(s.init); err != nil {
		return err
	}
	select {
	case <-s.secondInit:
	case <-s.done:
		return context.DeadlineExceeded
	}
	cancel()
	err = next.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
	s.receivedCode.Store(int32(grpcStatus.Code(err)))

	return err
}

type writerReadWhileSendingServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls      atomic.Int32
	secondInit chan struct{}
}

func (s *writerReadWhileSendingServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if s.calls.Add(1) == 1 {
		if err := sendTopicTestWriterInit(stream); err != nil {
			return err
		}
	} else {
		close(s.secondInit)
	}
	<-stream.Context().Done()

	return stream.Context().Err()
}
