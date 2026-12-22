package metrics

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	grpcStatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
)

func TestTopicWriterDoesNotCountDiagnosticDescribeFailure(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, database string
		request        *Ydb_Topic.DescribeTopicRequest
	}{
		{name: "another topic", request: &Ydb_Topic.DescribeTopicRequest{Path: "other-topic", IncludeLocation: true}},
		{name: "statistics for the same topic", request: &Ydb_Topic.DescribeTopicRequest{Path: "orders", IncludeStats: true}},
		{
			name: "another database", database: "/diagnostics",
			request: &Ydb_Topic.DescribeTopicRequest{Path: "orders", IncludeLocation: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTopicWriterIgnoresDescribeDiagnostic(t, tc.database, tc.request)
		})
	}
}

func TestTopicWriterKeepsDescribeStatusWhenGRPCDeadlineStopsTheCall(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name   string
		server Ydb_Topic_V1.TopicServiceServer
		status Ydb.StatusIds_StatusCode
	}{
		{name: "unauthorized", server: &unauthorizedTopicDescriptionServer{}, status: Ydb.StatusIds_UNAUTHORIZED},
		{name: "success", server: &topicWriterTestServer{}, status: Ydb.StatusIds_SUCCESS},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			releaseTrailers := make(chan struct{})
			defer close(releaseTrailers)
			probe := &describeDeadlineStats{releaseTrailers: releaseTrailers}
			db, registry := openTopicWriterMetrics(ctx, t, tc.server,
				ydb.WithBalancer(balancers.SingleConn()),
				ydb.With(config.WithGrpcOptions(grpc.WithStatsHandler(probe), grpc.WithDefaultServiceConfig(`{
					"methodConfig": [{"name": [{"service": "Ydb.Topic.V1.TopicService", "method": "DescribeTopic"}],
					                  "timeout": "0.4s"}]
				}`))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterPartitionID(0),
				topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.DeadlineExceeded), "WaitInit returned %v", err)
			require.EqualValues(t, tc.status, probe.receivedStatus.Load())
			if tc.status == Ydb.StatusIds_SUCCESS {
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
			} else {
				requireOnlyWriterSessionError(t, registry, db, tc.status.String(), "ydb_error")
			}
		})
	}
}

func TestTopicWriterKeepsDescribeStatusAfterInterceptorCancellation(t *testing.T) {
	for _, tc := range []struct {
		name            string
		server          Ydb_Topic_V1.TopicServiceServer
		cancelOnPayload bool
		wantInitError   error
		statusCode      string
		errorType       string
	}{
		{
			name: "gRPC failure", server: &cancelTopicDescriptionServer{failFirst: true},
			wantInitError: context.Canceled,
			statusCode:    "Canceled", errorType: "transport_error",
		},
		{
			name: "ready YDB operation failure", server: &unauthorizedTopicDescriptionServer{},
			cancelOnPayload: true,
			wantInitError:   grpcStatus.FromContextError(context.Canceled).Err(),
			statusCode:      "UNAUTHORIZED", errorType: "ydb_error",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var cancelDescribe atomic.Pointer[func()]
			var canceledAfterStatus atomic.Bool
			cancelAfterStatus := func() {
				if cancel := cancelDescribe.Load(); cancel != nil {
					(*cancel)()
				}
			}
			db, registry := openTopicWriterMetrics(ctx, t, tc.server,
				ydb.With(config.WithGrpcOptions(
					grpc.WithStatsHandler(writerRPCStats{
						onEnd: func(rpcCtx context.Context, err error) {
							if !tc.cancelOnPayload && rpcCtx.Err() == nil &&
								grpcStatus.Code(err) == grpcCodes.Canceled {
								cancelAfterStatus()
							}
						},
						onPayload: func(payload any) {
							if response, ok := payload.(*Ydb_Topic.DescribeTopicResponse); ok {
								op := response.GetOperation()
								if tc.cancelOnPayload && op.GetReady() &&
									op.GetStatus() == Ydb.StatusIds_UNAUTHORIZED {
									cancelAfterStatus()
								}
							}
						},
					}),
					grpc.WithChainUnaryInterceptor(func(
						ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
						invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
					) error {
						if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
							return invoke(ctx, method, req, reply, cc, opts...)
						}
						ctx, cancel := context.WithCancel(ctx)
						defer cancel()
						if tc.cancelOnPayload {
							canceled, cancel := context.WithCancel(ctx)
							cancel()
							_ = invoke(canceled, method, req, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
						}
						cancelRPC := func() {
							if ctx.Err() == nil {
								canceledAfterStatus.Store(true)
								cancel()
							}
						}
						cancelDescribe.Store(&cancelRPC)
						defer cancelDescribe.Store(nil)
						err := retryDescribeTopic(ctx, method, req, reply, cc, invoke, opts...)
						if ctxErr := ctx.Err(); ctxErr != nil {
							if tc.cancelOnPayload {
								return grpcStatus.FromContextError(ctxErr).Err()
							}

							return ctxErr
						}

						return err
					}),
				)),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			require.ErrorIs(t, writer.WaitInit(ctx), tc.wantInitError)
			require.True(t, canceledAfterStatus.Load())
			requireOnlyWriterSessionError(t, registry, db, tc.statusCode, tc.errorType)
		})
	}
}

func TestTopicWriterKeepsRetriedDescribeStatusAfterInterceptorCancellation(t *testing.T) {
	ctx := t.Context()
	var copiedFailure atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, &unauthorizedTopicDescriptionServer{failFirst: true},
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
			opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			firstCtx, cancelFirst := context.WithCancel(ctx)
			err := invoke(firstCtx, method, req, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
			cancelFirst()
			if grpcStatus.Code(err) != grpcCodes.Unavailable {
				return err
			}

			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			scratch := &Ydb_Topic.DescribeTopicResponse{}
			request := proto.CloneOf(req.(*Ydb_Topic.DescribeTopicRequest))
			request.Path = "/local/" + request.GetPath()
			request.IncludeStats = true
			err = retryDescribeTopic(ctx, method, request, scratch, cc, invoke, opts...)
			response := reply.(*Ydb_Topic.DescribeTopicResponse)
			proto.Merge(response, scratch)
			proto.Reset(scratch)
			if response.GetOperation().GetStatus() != Ydb.StatusIds_UNAUTHORIZED {
				return err
			}
			copiedFailure.Store(true)
			cancel()

			return grpcStatus.FromContextError(ctx.Err()).Err()
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), grpcStatus.FromContextError(context.Canceled).Err())
	require.True(t, copiedFailure.Load())
	requireOnlyWriterSessionError(t, registry, db, "UNAUTHORIZED", "ydb_error")
}

func TestTopicWriterDoesNotCountInterceptorCancellationAfterSuccessfulDescribe(t *testing.T) {
	ctx := t.Context()
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
			opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			err := invoke(ctx, method, req, reply, cc, opts...)
			if err != nil {
				return err
			}
			cancel()

			return grpcStatus.FromContextError(ctx.Err()).Err()
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	err = writer.WaitInit(ctx)
	require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func testTopicWriterIgnoresDescribeDiagnostic(
	t *testing.T, database string, diagnostic *Ydb_Topic.DescribeTopicRequest,
) {
	t.Helper()
	ctx := t.Context()
	server := &deniedDiagnosticDescriptionServer{}
	var diagnosticCode atomic.Int32
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			if database != "" {
				md, _ := metadata.FromOutgoingContext(ctx)
				md.Set(meta.HeaderDatabase, database)
				ctx = metadata.NewOutgoingContext(ctx, md)
			}
			err := invoke(ctx, method, diagnostic, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
			diagnosticCode.Store(int32(grpcStatus.Code(err)))
			<-ctx.Done()

			return ctx.Err()
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(500*time.Millisecond),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
	require.EqualValues(t, grpcCodes.PermissionDenied, diagnosticCode.Load())
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

type deniedDiagnosticDescriptionServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (deniedDiagnosticDescriptionServer) DescribeTopic(
	ctx context.Context, request *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	md, _ := metadata.FromIncomingContext(ctx)
	databases := md.Get(meta.HeaderDatabase)
	if request.GetPath() == "orders" && request.GetIncludeLocation() && len(databases) == 1 && databases[0] == "/local" {
		return nil, grpcStatus.Error(grpcCodes.Internal, "unexpected writer lookup")
	}

	return nil, grpcStatus.Error(grpcCodes.PermissionDenied, "diagnostic describe denied")
}

type describeDeadlineStatsKey struct{}

type describeDeadlineStats struct {
	writerRPCStats

	releaseTrailers <-chan struct{}
	receivedStatus  atomic.Int32
}

func (*describeDeadlineStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if info.FullMethodName == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
		return context.WithValue(ctx, describeDeadlineStatsKey{}, true)
	}

	return ctx
}

func (s *describeDeadlineStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	if ctx.Value(describeDeadlineStatsKey{}) != true {
		return
	}
	switch event := event.(type) {
	case *stats.InPayload:
		s.receivedStatus.Store(int32(event.Payload.(*Ydb_Topic.DescribeTopicResponse).GetOperation().GetStatus()))
	case *stats.InTrailer:
		// Hold the trailers so gRPC can deliver the payload before its method deadline.
		<-s.releaseTrailers
	}
}

type unauthorizedTopicDescriptionServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	failFirst bool
	failed    atomic.Bool
}

func (s *unauthorizedTopicDescriptionServer) DescribeTopic(
	context.Context, *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	if s.failFirst && s.failed.CompareAndSwap(false, true) {
		return nil, grpcStatus.Error(grpcCodes.Unavailable, "temporary unavailable")
	}

	return &Ydb_Topic.DescribeTopicResponse{
		Operation: &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_UNAUTHORIZED},
	}, nil
}
