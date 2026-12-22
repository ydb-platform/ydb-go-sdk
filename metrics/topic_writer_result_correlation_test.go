package metrics

import (
	"context"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
)

func TestTopicWriterCountsFinalDescribeStatusAfterRetry(t *testing.T) {
	for _, tc := range []struct {
		name       string
		copyStatus bool
	}{
		{name: "original status"},
		{name: "copied status", copyStatus: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			server := &cancelTopicDescriptionServer{failFirst: true, message: context.Canceled.Error()}
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
					ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
					invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
				) error {
					if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
						return invoke(ctx, method, req, reply, cc, opts...)
					}
					attemptCtx, cancel := context.WithCancel(ctx)
					err := invoke(attemptCtx, method, req, reply, cc, opts...)
					cancel()
					if grpcStatus.Code(err) != grpcCodes.Unavailable {
						return err
					}
					err = invoke(ctx, method, req, reply, cc, opts...)
					if tc.copyStatus {
						return grpcStatus.FromProto(grpcStatus.Convert(err).Proto()).Err()
					}

					return err
				}))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterPartitionID(0),
				topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			require.EqualValues(t, 2, server.calls.Load())
			requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
		})
	}
}

func TestTopicWriterKeepsServerStatusWhenInterceptorCancelsDuringStreamOpen(t *testing.T) {
	for _, tc := range []struct {
		name                string
		returnGRPCCancelErr bool
	}{
		{name: "context error"},
		{name: "gRPC status", returnGRPCCancelErr: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			server := &alternatingWriterServer{}
			server.calls.Store(1) // The stream is rejected before receiving a writer init message.
			var receivedCode atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return streamer(ctx, desc, cc, method, opts...)
					}
					attemptCtx, cancel := context.WithCancel(ctx)
					defer cancel()
					stream, err := streamer(attemptCtx, desc, cc, method, opts...)
					if err != nil {
						return nil, err
					}
					err = stream.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
					receivedCode.Store(int32(grpcStatus.Code(err)))
					cancel()
					if tc.returnGRPCCancelErr {
						return nil, grpcStatus.FromContextError(attemptCtx.Err()).Err()
					}

					return nil, attemptCtx.Err()
				}))),
			)
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			if tc.returnGRPCCancelErr {
				require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			} else {
				require.ErrorIs(t, err, context.Canceled)
			}
			require.EqualValues(t, grpcCodes.PermissionDenied, receivedCode.Load())
			requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
		})
	}
}

func TestTopicWriterKeepsServerStatusWhenInterceptorReturnsEOFOnStreamOpen(t *testing.T) {
	t.Run("one open", func(t *testing.T) {
		testTopicWriterKeepsServerStatusWhenInterceptorReturnsEOFOnStreamOpen(t, false, false)
	})
	t.Run("after a canceled open", func(t *testing.T) {
		testTopicWriterKeepsServerStatusWhenInterceptorReturnsEOFOnStreamOpen(t, true, false)
	})
	t.Run("after the same server failure", func(t *testing.T) {
		testTopicWriterKeepsServerStatusWhenInterceptorReturnsEOFOnStreamOpen(t, false, true)
	})
}

func TestTopicWriterUsesObservedFailureWhenStreamOpeningReturnsEOF(t *testing.T) {
	for _, local := range []bool{false, true} {
		name := "gRPC failure"
		if local {
			name = "local cancellation"
		}
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			var openStatus atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return streamer(ctx, desc, cc, method, opts...)
					}
					if local {
						child, cancel := context.WithCancel(ctx)
						cancel()
						ctx = child
					} else {
						opts = append(opts, grpc.PerRPCCredentials(rejectedWriterCredentials{}))
					}
					stream, err := streamer(ctx, desc, cc, method, opts...)
					openStatus.Store(int32(grpcStatus.Code(err)))
					if err != nil {
						return nil, io.EOF
					}

					return stream, nil
				}))),
			)
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
			if local {
				require.EqualValues(t, grpcCodes.Canceled, openStatus.Load())
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
			} else {
				require.EqualValues(t, grpcCodes.Unauthenticated, openStatus.Load())
				requireOnlyWriterSessionError(t, registry, db, "Unauthenticated", "transport_error")
			}
		})
	}
}

func TestTopicWriterIgnoresLocalCancellationFromFinalReceive(t *testing.T) {
	for _, tc := range []struct {
		name             string
		useScratchBuffer bool
		server           Ydb_Topic_V1.TopicServiceServer
		firstStatus      grpcCodes.Code
		returnEOF        bool
	}{
		{
			name: "different statuses, reused reply buffer", server: &deniedTopicWriterInitServer{},
			firstStatus: grpcCodes.PermissionDenied,
		},
		{
			name: "different statuses, scratch reply buffer", server: &deniedTopicWriterInitServer{},
			firstStatus: grpcCodes.PermissionDenied, useScratchBuffer: true,
		},
		{
			name: "identical statuses, reused reply buffer", server: &canonicalTopicFailureServer{cause: context.Canceled},
			firstStatus: grpcCodes.Canceled,
		},
		{
			name: "identical statuses, scratch reply buffer", server: &canonicalTopicFailureServer{cause: context.Canceled},
			firstStatus: grpcCodes.Canceled, useScratchBuffer: true,
		},
		{
			name: "EOF with context from the first stream", server: &deniedTopicWriterInitServer{},
			firstStatus: grpcCodes.PermissionDenied, returnEOF: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var firstCode atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, tc.server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, cc, method, opts...)
					if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return stream, err
					}
					nextCtx, cancel := context.WithCancel(ctx)
					next, err := streamer(nextCtx, desc, cc, method, opts...)
					if err != nil {
						cancel()

						return nil, err
					}

					return retryingWriterReceiveStream{
						topicStreamWithContext: topicStreamWithContext{ClientStream: stream, ctx: ctx},
						next:                   next,
						cancelNext:             cancel,
						firstCode:              &firstCode,
						useScratchBuffer:       tc.useScratchBuffer,
						returnEOF:              tc.returnEOF,
					}, nil
				}))),
			)
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.EqualValues(t, tc.firstStatus, firstCode.Load())
			if tc.returnEOF {
				require.ErrorIs(t, err, io.EOF)
				requireOnlyWriterSessionError(t, registry, db, "Unknown", "transport_error")
			} else {
				require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
			}
		})
	}
}

func testTopicWriterKeepsServerStatusWhenInterceptorReturnsEOFOnStreamOpen(
	t *testing.T, cancelFirst, repeatFailure bool,
) {
	t.Helper()
	ctx := t.Context()
	server := &alternatingWriterServer{}
	server.calls.Store(1) // The stream is rejected before receiving a writer init message.
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}
			if cancelFirst {
				firstCtx, cancel := context.WithCancel(ctx)
				cancel()
				first, err := streamer(firstCtx, desc, cc, method, opts...)
				if grpcStatus.Code(err) != grpcCodes.Canceled {
					return first, err
				}
			}
			if repeatFailure {
				first, err := streamer(ctx, desc, cc, method, opts...)
				if err != nil {
					return nil, err
				}
				if header, err := first.Header(); err != nil || header != nil {
					return first, err
				}
			}
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil {
				return nil, err
			}
			headers, err := stream.Header()
			if err == nil && headers == nil {
				return nil, io.EOF
			}

			return stream, err
		}))),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
}

type rejectedWriterCredentials struct{}

func (rejectedWriterCredentials) RequireTransportSecurity() bool { return false }

func (rejectedWriterCredentials) GetRequestMetadata(context.Context, ...string) (map[string]string, error) {
	return nil, grpcStatus.Error(grpcCodes.Unauthenticated, "credentials rejected")
}

type retryingWriterReceiveStream struct {
	topicStreamWithContext

	next             grpc.ClientStream
	cancelNext       context.CancelFunc
	firstCode        *atomic.Int32
	useScratchBuffer bool
	returnEOF        bool
}

func (s retryingWriterReceiveStream) Context() context.Context {
	if s.returnEOF {
		return s.ClientStream.Context()
	}

	return s.topicStreamWithContext.Context()
}

func (s retryingWriterReceiveStream) RecvMsg(msg any) error {
	err := s.ClientStream.RecvMsg(msg)
	s.firstCode.Store(int32(grpcStatus.Code(err)))
	if err == nil {
		return nil
	}
	s.cancelNext()
	if s.useScratchBuffer {
		msg = &Ydb_Topic.StreamWriteMessage_FromServer{}
	}

	err = s.next.RecvMsg(msg)
	if s.returnEOF && grpcStatus.Code(err) == grpcCodes.Canceled {
		return io.EOF
	}

	return err
}
