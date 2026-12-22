package metrics

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterUsesExplicitOrObservedStatusUnderEOF(t *testing.T) {
	for _, tc := range []struct {
		name       string
		server     Ydb_Topic_V1.TopicServiceServer
		statusCode string
		errorType  string
		returnFrom string
		eof        error
	}{
		{
			name: "gRPC status", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error",
		},
		{
			name: "gRPC status after wrapped EOF", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error", eof: xerrors.Transport(io.EOF),
		},
		{
			name: "gRPC status after nil status on EOF", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error", eof: eofWithNilStatusError{},
		},
		{
			name: "gRPC status joined with local cancellation", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error",
			eof: errors.Join(context.Canceled, eofWithNilStatusError{}),
		},
		{
			name: "YDB status", server: &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error",
		},
		{
			name: "gRPC status during send", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error", returnFrom: "send",
		},
		{
			name: "YDB status during send", server: &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error", returnFrom: "send",
		},
		{
			name: "YDB status during open", server: &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error", returnFrom: "open",
		},
		{
			name:       "observed YDB response during open",
			server:     &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error", returnFrom: "observed open",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var secondary *grpc.ClientConn
			db, registry := openTopicWriterMetrics(ctx, t, tc.server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return streamer(ctx, desc, cc, method, opts...)
					}
					var stream grpc.ClientStream
					var err error
					if tc.returnFrom == "observed open" {
						stream, err = streamer(ctx, desc, cc, method, opts...)
					} else {
						stream, err = secondary.NewStream(ctx, desc, method, opts...)
					}
					if err != nil {
						return nil, err
					}

					eof := tc.eof
					if eof == nil {
						eof = io.EOF
					}
					wrapped := writerStreamWithJoinedEOF{ClientStream: stream, eof: eof}
					switch tc.returnFrom {
					case "open", "observed open":
						withSend := writerSendWithJoinedEOF{wrapped}
						err := withSend.SendMsg(&Ydb_Topic.StreamWriteMessage_FromClient{
							ClientMessage: &Ydb_Topic.StreamWriteMessage_FromClient_InitRequest{
								InitRequest: &Ydb_Topic.StreamWriteMessage_InitRequest{Path: "orders"},
							},
						})
						if tc.returnFrom == "observed open" && ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED) {
							return nil, io.EOF
						}

						return nil, err
					case "send":
						return writerSendWithJoinedEOF{wrapped}, nil
					default:
						return wrapped, nil
					}
				}))),
			)
			var err error
			secondary, err = grpc.NewClient(db.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()))
			require.NoError(t, err)
			t.Cleanup(func() { _ = secondary.Close() })
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
			requireOnlyWriterSessionError(t, registry, db, tc.statusCode, tc.errorType)
		})
	}
}

func TestTopicWriterKeepsStreamStatusAfterInterceptorCancellation(t *testing.T) {
	for _, tc := range []struct {
		name       string
		server     Ydb_Topic_V1.TopicServiceServer
		statusCode string
		errorType  string
	}{
		{
			name: "YDB status", server: &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED},
			statusCode: "UNAUTHORIZED", errorType: "ydb_error",
		},
		{
			name: "gRPC status", server: &deniedTopicWriterInitServer{},
			statusCode: "PermissionDenied", errorType: "transport_error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var streamCancel atomic.Pointer[context.CancelFunc]
			cancelAfterStatus := func() {
				if cancel := streamCancel.Load(); cancel != nil {
					(*cancel)()
				}
			}
			db, registry := openTopicWriterMetrics(ctx, t, tc.server,
				ydb.With(config.WithGrpcOptions(
					grpc.WithStatsHandler(writerRPCStats{
						onPayload: func(payload any) {
							if response, ok := payload.(*Ydb_Topic.StreamWriteMessage_FromServer); ok &&
								response.GetStatus() == Ydb.StatusIds_UNAUTHORIZED {
								cancelAfterStatus()
							}
						},
						onEnd: func(_ context.Context, err error) {
							if grpcStatus.Code(err) == grpcCodes.PermissionDenied {
								cancelAfterStatus()
							}
						},
					}),
					grpc.WithChainStreamInterceptor(func(
						ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
						streamer grpc.Streamer, opts ...grpc.CallOption,
					) (grpc.ClientStream, error) {
						if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
							return streamer(ctx, desc, cc, method, opts...)
						}
						ctx, cancel := context.WithCancel(ctx)
						streamCancel.Store(&cancel)
						stream, err := streamer(ctx, desc, cc, method, opts...)
						if err != nil {
							cancel()

							return nil, err
						}

						return cancelAfterWriterStatusStream{ClientStream: stream, ctx: ctx}, nil
					}),
				)),
			)
			writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			requireOnlyWriterSessionError(t, registry, db, tc.statusCode, tc.errorType)
		})
	}
}

func TestTopicWriterUsesObservedWriteStatusOnSecondaryChannel(t *testing.T) {
	unavailable := func(err error) bool { return ydb.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE) }
	denied := func(err error) bool { return ydb.IsTransportError(err, grpcCodes.PermissionDenied) }
	for _, tc := range []struct {
		name       string
		server     Ydb_Topic_V1.TopicServiceServer
		receiveErr func(error) bool
		direct     bool
		statusCode string
		errorType  string
	}{
		{
			name: "delegated YDB status", server: &topicWriterTestServer{failFirstWrite: true},
			receiveErr: unavailable, statusCode: "UNAVAILABLE", errorType: "ydb_error",
		},
		{
			name: "direct YDB status", server: &topicWriterTestServer{failFirstWrite: true}, direct: true,
			receiveErr: unavailable, statusCode: "UNAVAILABLE", errorType: "ydb_error",
		},
		{
			name: "direct gRPC status", server: &writerRejectActiveWriteServer{}, direct: true,
			receiveErr: denied, statusCode: "PermissionDenied", errorType: "transport_error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTopicWriterUsesObservedWriteStatusOnSecondaryChannel(t, tc.server, tc.receiveErr,
				tc.direct, tc.statusCode, tc.errorType)
		})
	}
}

func TestTopicWriterIgnoresLocalGRPCTimeoutWhileReadingHeadersOnSecondaryChannel(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	var secondary *grpc.ClientConn
	var headerDeadline atomic.Bool
	release := make(chan struct{})
	defer close(release)
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterWithoutHeadersServer{release: release},
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}
			stream, err := streamer(ctx, desc, secondary, method, opts...)
			if err != nil {
				return nil, err
			}
			headers, err := stream.Header()
			if err != nil {
				return nil, err
			}
			deadline, ok := stream.Context().Deadline()
			headerDeadline.Store(headers == nil && ok && !deadline.After(time.Now()))

			return stream, nil
		}))),
	)
	var err error
	secondary, err = grpc.NewClient(db.Endpoint(),
		grpc.WithTransportCredentials(insecure.NewCredentials()), topicWriterGRPCTimeout("0.3s"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = secondary.Close() })
	_, err = Ydb_Discovery_V1.NewDiscoveryServiceClient(secondary).ListEndpoints(
		ctx, &Ydb_Discovery.ListEndpointsRequest{Database: db.Name()},
	)
	require.NoError(t, err)

	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(-1),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.True(t, headerDeadline.Load(), "StreamWrite did not expire while waiting for headers")
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterUsesObservedStatusAfterHeadersBeforeInit(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	finish, release := make(chan struct{}), make(chan struct{})
	defer close(release)
	var sawRealEOF atomic.Bool
	trailers := make(chan struct{})
	observer := &writerHeaderRejectionStats{
		trailers: trailers,
		writerRPCStats: writerRPCStats{onEnd: func(_ context.Context, err error) {
			if grpcStatus.Code(err) == grpcCodes.PermissionDenied {
				close(finish)
				<-release
			}
		}},
	}
	db, registry := openTopicWriterMetrics(ctx, t, &writerRejectAfterHeadersServer{}, ydb.With(config.WithGrpcOptions(
		grpc.WithStatsHandler(observer),
		grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			s, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return s, err
			}
			md, err := s.Header()
			if err != nil {
				return nil, err
			}
			if len(md.Get("started")) != 1 {
				return nil, io.ErrUnexpectedEOF
			}
			select {
			case <-trailers:
			case <-ctx.Done():
				return nil, ctx.Err()
			}
			// Confirm that the transport processed the trailers, beyond the stats event.
			_, err = Ydb_Discovery_V1.NewDiscoveryServiceClient(cc).ListEndpoints(
				ctx, &Ydb_Discovery.ListEndpointsRequest{Database: "/local"},
			)
			if err != nil {
				return nil, err
			}

			return &writerSendAfterHeaderRejection{ClientStream: s, ctx: ctx, finish: finish, sawRealEOF: &sawRealEOF}, nil
		}),
	)))
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.True(t, sawRealEOF.Load())
	requireChannelClosed(t, finish)
	requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
}

func testTopicWriterUsesObservedWriteStatusOnSecondaryChannel(
	t *testing.T, server Ydb_Topic_V1.TopicServiceServer, receiveErr func(error) bool,
	direct bool, statusCode, errorType string,
) {
	t.Helper()
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	statusObserved, releaseReceive := make(chan struct{}), make(chan struct{})
	trailersReceived := make(chan struct{})
	defer close(releaseReceive)
	var secondary *grpc.ClientConn
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{
			OnConnStreamRecvMsg: func(trace.DriverConnStreamRecvMsgStartInfo) func(trace.DriverConnStreamRecvMsgDoneInfo) {
				return func(info trace.DriverConnStreamRecvMsgDoneInfo) {
					if receiveErr(info.Error) {
						close(statusObserved)
						<-releaseReceive
					}
				}
			},
		}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				if direct {
					return secondary.NewStream(ctx, desc, method, opts...)
				}
				cc = secondary
			}

			return streamer(ctx, desc, cc, method, opts...)
		}))),
	)
	var err error
	secondary, err = grpc.NewClient(db.Endpoint(), grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithStatsHandler(writerRPCStats{onTrailer: sync.OnceFunc(func() { close(trailersReceived) })}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = secondary.Close() })
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("first")}))
	xtest.WaitChannelClosed(t, statusObserved)
	xtest.WaitChannelClosed(t, trailersReceived)
	// The transport handles the trailers before it can read a subsequent RPC response.
	_, err = Ydb_Discovery_V1.NewDiscoveryServiceClient(secondary).ListEndpoints(
		ctx, &Ydb_Discovery.ListEndpointsRequest{Database: db.Name()},
	)
	require.NoError(t, err)
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("second")}))
	require.ErrorIs(t, writer.Flush(ctx), io.EOF)
	requireOnlyWriterSessionError(t, registry, db, statusCode, errorType)
}

type writerStreamWithJoinedEOF struct {
	grpc.ClientStream

	eof error
}

func (s writerStreamWithJoinedEOF) RecvMsg(message any) error {
	if err := s.ClientStream.RecvMsg(message); err != nil {
		return errors.Join(s.eof, err)
	}
	code := message.(*Ydb_Topic.StreamWriteMessage_FromServer).GetStatus()
	if code == Ydb.StatusIds_SUCCESS {
		return nil
	}

	return errors.Join(io.EOF, xerrors.Operation(xerrors.WithStatusCode(code)))
}

type writerSendWithJoinedEOF struct{ writerStreamWithJoinedEOF }

func (s writerSendWithJoinedEOF) SendMsg(message any) error {
	if err := s.ClientStream.SendMsg(message); err != nil {
		return err
	}

	return s.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
}

type eofWithNilStatusError struct{}

func (eofWithNilStatusError) Error() string { return io.EOF.Error() }

func (eofWithNilStatusError) Unwrap() error { return io.EOF }

func (eofWithNilStatusError) GRPCStatus() *grpcStatus.Status { return nil }

type writerRejectActiveWriteServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*writerRejectActiveWriteServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := sendTopicTestWriterInit(stream); err != nil {
		return err
	}
	if _, err := stream.Recv(); err != nil {
		return err
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "server denied the active session")
}

type topicWriterWithoutHeadersServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	release <-chan struct{}
}

func (s *topicWriterWithoutHeadersServer) StreamWrite(Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	<-s.release

	return nil
}

type cancelAfterWriterStatusStream struct {
	grpc.ClientStream

	ctx context.Context //nolint:containedctx
}

func (s cancelAfterWriterStatusStream) RecvMsg(msg any) error {
	err := s.ClientStream.RecvMsg(msg)
	if ctxErr := s.ctx.Err(); ctxErr != nil {
		return grpcStatus.FromContextError(ctxErr).Err()
	}

	return err
}

type deniedTopicWriterInitServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*deniedTopicWriterInitServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "server denied the write session")
}

type writerRejectAfterHeadersServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*writerRejectAfterHeadersServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if err := stream.SendHeader(metadata.Pairs("started", "yes")); err != nil {
		return err
	}
	stream.SetTrailer(metadata.Pairs("rejected", "yes"))

	return grpcStatus.Error(grpcCodes.PermissionDenied, "session not permitted")
}

type writerHeaderRejectionStats struct {
	writerRPCStats

	trailers chan struct{}
}

func (h *writerHeaderRejectionStats) HandleRPC(ctx context.Context, e stats.RPCStats) {
	if t, ok := e.(*stats.InTrailer); ok && len(t.Trailer.Get("rejected")) > 0 {
		close(h.trailers)
	}
	h.writerRPCStats.HandleRPC(ctx, e)
}

type writerSendAfterHeaderRejection struct {
	grpc.ClientStream

	ctx        context.Context //nolint:containedctx
	finish     <-chan struct{}
	sawRealEOF *atomic.Bool
	closed     bool
	closeErr   error
}

func (s *writerSendAfterHeaderRejection) SendMsg(msg any) error {
	err := s.ClientStream.SendMsg(msg)
	if errors.Is(err, io.EOF) {
		s.sawRealEOF.Store(true)
		s.closeErr = s.ClientStream.CloseSend()
		s.closed = true
		go func() { _ = s.ClientStream.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{}) }()
		select {
		case <-s.finish:
		case <-s.ctx.Done():
			return s.ctx.Err()
		}
	}

	return err
}

func (s *writerSendAfterHeaderRejection) CloseSend() error {
	if s.closed {
		return s.closeErr
	}

	return s.ClientStream.CloseSend()
}
