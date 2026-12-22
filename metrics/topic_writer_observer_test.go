package metrics

import (
	"context"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	healthgrpc "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	grpcStatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterIgnoresUnrelatedRPCErrorInTrace(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{stallFirstInit: true})
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
		registry: registry, details: trace.TopicWriterStreamLifeCycleEvents,
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	health := healthgrpc.NewHealthClient(ydb.GRPCConn(db))
	var healthStatus atomic.Int32
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
				stream, err := health.Watch(*info.Context, &healthgrpc.HealthCheckRequest{})
				if err == nil {
					_, err = stream.Recv()
				}
				healthStatus.Store(int32(grpcStatus.Code(err)))
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
	require.Equal(t, grpcCodes.Unimplemented, grpcCodes.Code(healthStatus.Load()))
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterIgnoresCancellationOfGRPCChildContext(t *testing.T) {
	ctx := t.Context()
	var cancelRPC context.CancelFunc
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{stallFirstInit: true},
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
		}),
	)

	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(20*time.Second),
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterSentGRPCMessage: func(trace.TopicWriterSentGRPCMessageInfo) { cancelRPC() },
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterIgnoresWrappedCancellationAfterRetriedStreamOpen(t *testing.T) {
	for _, tc := range []struct {
		name      string
		firstOpen bool
	}{
		{name: "first stream failed to open"},
		{name: "first stream canceled after opening", firstOpen: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			var cancelRPC context.CancelFunc
			var firstOpened atomic.Bool
			var firstStatus atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{stallFirstInit: true},
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return streamer(ctx, desc, cc, method, opts...)
					}
					firstCtx, cancel := context.WithCancel(ctx)
					if !tc.firstOpen {
						cancel()
					}
					first, firstErr := streamer(firstCtx, desc, cc, method, opts...)
					cancel()
					if firstErr == nil {
						firstOpened.Store(true)
						firstErr = first.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
					}
					firstStatus.Store(int32(grpcStatus.Code(firstErr)))

					ctx, cancelRPC = context.WithCancel(ctx)
					stream, err := streamer(ctx, desc, cc, method, opts...)
					if err != nil {
						return nil, err
					}

					return topicStreamWithContext{ClientStream: wrappedRecvErrorStream{ClientStream: stream}, ctx: ctx}, nil
				}))),
			)

			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterTrace(trace.Topic{
					OnWriterSentGRPCMessage: func(trace.TopicWriterSentGRPCMessageInfo) { cancelRPC() },
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.ErrorContains(t, err, "wrapped receive")
			require.Equal(t, tc.firstOpen, firstOpened.Load())
			require.EqualValues(t, grpcCodes.Canceled, firstStatus.Load())
			require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterKeepsServerCancellationWhenConnectDeadlineEndsTheStream(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, message string
		server        Ydb_Topic_V1.TopicServiceServer
		blockTrailers bool
	}{
		{name: "server message", message: "server cancelled the write session", server: &cancellingTopicWriterTestServer{}},
		{
			name: "canonical message", message: context.Canceled.Error(),
			server: &canonicalTopicFailureServer{cause: context.Canceled},
		},
		{
			name: "canonical message without trailer metadata", message: context.Canceled.Error(),
			server: &canonicalCancellationAfterHeadersServer{},
		},
		{
			name: "local cancellation while trailers are pending", message: context.Canceled.Error(),
			server: &canonicalCancellationAfterHeadersServer{}, blockTrailers: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			testTopicWriterKeepsServerCancellationWhenConnectDeadlineEndsTheStream(t, tc.server, tc.message, tc.blockTrailers)
		})
	}
}

func TestTopicWriterIgnoresLocalGRPCTimeoutWhenStopping(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, timeout     string
		waitForInit       bool
		stripCancellation bool
	}{
		{name: "before first attempt", timeout: "0s"},
		{name: "waiting for init", timeout: "0.5s", waitForInit: true},
		{name: "stats context without cancellation", timeout: "0.5s", waitForInit: true, stripCancellation: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			initReceived := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			server := &blockedTopicInitServer{received: initReceived, release: release}
			options := []grpc.DialOption{topicWriterGRPCTimeout(tc.timeout)}
			if tc.stripCancellation {
				options = append(options, grpc.WithStatsHandler(writerStatsWithoutCancellation{}))
			}
			db, registry := openTopicWriterMetrics(ctx, t, server, ydb.With(config.WithGrpcOptions(options...)))
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(5*time.Second),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.DeadlineExceeded), "WaitInit returned %v", err)
			if tc.waitForInit {
				requireChannelClosed(t, initReceived)
			}
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterIgnoresDescribeCancellationReturnedByInterceptor(t *testing.T) {
	for _, name := range []string{"retried", "copied status", "retried and copied status"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			server := &cancelTopicDescriptionServer{}
			var firstInvokeStatus atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
					ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
					opts ...grpc.CallOption,
				) error {
					if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
						return invoke(ctx, method, req, reply, cc, opts...)
					}
					canceled, cancel := context.WithCancel(ctx)
					cancel()
					firstErr := invoke(canceled, method, req, reply, cc, opts...)
					firstInvokeStatus.Store(int32(grpcStatus.Code(firstErr)))

					result := firstErr
					if name != "copied status" {
						result = invoke(canceled, method, req, reply, cc, opts...)
					}
					if name != "retried" {
						result = grpcStatus.FromProto(grpcStatus.Convert(result).Proto()).Err()
					}

					return result
				}))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true))
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			require.EqualValues(t, grpcCodes.Canceled, firstInvokeStatus.Load())
			require.Zero(t, server.calls.Load())
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterIgnoresDriverShutdown(t *testing.T) {
	for _, name := range []string{"writer", "transactional writer"} {
		t.Run(name, func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
			db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
				registry: registry, details: trace.TopicWriterStreamLifeCycleEvents,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })

			closed := make(chan struct{})
			signalClose := sync.OnceFunc(func() { close(closed) })
			opts := topicoptions.WithWriterTrace(trace.Topic{
				OnWriterClose: func(trace.TopicWriterCloseStartInfo) func(trace.TopicWriterCloseDoneInfo) {
					signalClose()

					return nil
				},
			})
			if name == "transactional writer" {
				transaction := &topicTestTransaction{}
				writer, err := db.Topic().StartTransactionalWriter(transaction, "orders", opts)
				require.NoError(t, err)
				t.Cleanup(func() { _ = transaction.Rollback(context.Background()) })
				require.NoError(t, writer.WaitInit(ctx))
			} else {
				writer, err := db.Topic().StartWriter("orders", opts)
				require.NoError(t, err)
				t.Cleanup(func() { _ = writer.Close(context.Background()) })
				require.NoError(t, writer.WaitInit(ctx))
			}

			require.NoError(t, db.Close(ctx))
			xtest.WaitChannelClosed(t, closed)
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterKeepsServerCanceledStatusWhenContextIsCanceled(t *testing.T) {
	ctx := t.Context()
	var cancelRPC context.CancelFunc
	db, registry := openTopicWriterMetrics(ctx, t, &cancellingTopicWriterTestServer{},
		ydb.With(config.WithGrpcOptions(grpc.WithStatsHandler(writerRPCStats{
			onEnd: func(_ context.Context, err error) {
				if grpcStatus.Code(err) == grpcCodes.Canceled {
					cancelRPC()
				}
			},
		}))),
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
		}),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	err = writer.WaitInit(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorContains(t, err, "server cancelled the write session")
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

func TestTopicWriterIgnoresLocalCancellationDuringGRPCRetryBackoff(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		grpcTimeout string
		writerLimit time.Duration
		retryCode   string
	}{
		{name: "writer connect timeout", grpcTimeout: "10s", writerLimit: 400 * time.Millisecond, retryCode: "CANCELLED"},
		{name: "gRPC method timeout", grpcTimeout: "0.2s", writerLimit: 5 * time.Second, retryCode: "UNAVAILABLE"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			server := &cancelTopicDescriptionServer{message: "context canceled", failFirst: tc.retryCode == "UNAVAILABLE"}
			serviceConfig := fmt.Sprintf(`{
				"methodConfig": [{
					"name": [{"service": "Ydb.Topic.V1.TopicService", "method": "DescribeTopic"}],
					"timeout": %q,
					"retryPolicy": {"maxAttempts": 2, "initialBackoff": "5s", "maxBackoff": "5s",
					                "backoffMultiplier": 1, "retryableStatusCodes": [%q]}
				}]
			}`, tc.grpcTimeout, tc.retryCode)
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithDefaultServiceConfig(serviceConfig))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(tc.writerLimit),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			if tc.retryCode == "CANCELLED" {
				require.ErrorIs(t, err, context.Canceled)
			} else {
				require.True(t, ydb.IsTransportError(err, grpcCodes.DeadlineExceeded), "WaitInit returned %v", err)
			}
			require.EqualValues(t, 1, server.calls.Load())
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterReportsCancellationObservedBeforeConnectTimeout(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		directWrite bool
		retry       bool
	}{
		{name: "DescribeTopic finish callback", directWrite: true},
		{name: "DescribeTopic finish callback after retry", directWrite: true, retry: true},
		{name: "StreamWrite stats end"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			registry := newRecordingRegistry()
			server := &cancelTopicDescriptionServer{failFirst: tc.retry}
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			var observed atomic.Bool
			var health healthgrpc.HealthClient
			var healthStatus atomic.Int32
			waitForTimeout := func(ctx context.Context, err error) {
				if grpcStatus.Code(err) == grpcCodes.Canceled && ctx.Err() == nil {
					observed.Store(true)
					<-ctx.Done()
				}
			}
			checkHealthBeforeTimeout := func(ctx context.Context, err error) {
				if grpcStatus.Code(err) != grpcCodes.Canceled || ctx.Err() != nil {
					return
				}
				stream, healthErr := health.Watch(ctx, &healthgrpc.HealthCheckRequest{})
				if healthErr == nil {
					_, healthErr = stream.Recv()
				}
				healthStatus.Store(int32(grpcStatus.Code(healthErr)))
				waitForTimeout(ctx, err)
			}
			driverOptions := []ydb.Option{
				WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
			}
			writerOptions := []topicoptions.WriterOption{
				topicoptions.WithWriterConnectTimeout(400 * time.Millisecond),
				topicoptions.WithWriterStartTimeout(-1),
			}
			if tc.directWrite {
				writerOptions = append(writerOptions,
					topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
				)
				var request atomic.Pointer[context.Context]
				driverOptions = append(driverOptions,
					ydb.WithTraceDriver(trace.Driver{
						OnConnInvoke: func(info trace.DriverConnInvokeStartInfo) func(trace.DriverConnInvokeDoneInfo) {
							if info.Method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
								rpcCtx := *info.Context
								request.Store(&rpcCtx)
							}

							return nil
						},
					}),
					ydb.With(config.WithGrpcOptions(grpc.WithDefaultCallOptions(grpc.OnFinish(func(err error) {
						if rpcCtx := request.Load(); rpcCtx != nil {
							waitForTimeout(*rpcCtx, err)
						}
					})))),
				)
			} else {
				driverOptions = append(driverOptions, ydb.With(config.WithGrpcOptions(
					grpc.WithStatsHandler(writerRPCStats{onEnd: checkHealthBeforeTimeout}),
				)))
			}
			if tc.retry {
				driverOptions = append(driverOptions, ydb.With(config.WithGrpcOptions(
					grpc.WithChainUnaryInterceptor(retryDescribeTopic),
				)))
			}
			db, err := ydb.Open(ctx, dsn, driverOptions...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			health = healthgrpc.NewHealthClient(ydb.GRPCConn(db))
			writer, err := db.Topic().StartWriter("orders", writerOptions...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
			require.True(t, observed.Load(), "gRPC callback received server cancellation before the connect timeout")
			if tc.retry {
				require.EqualValues(t, 2, server.calls.Load())
			}
			if !tc.directWrite {
				require.Equal(t, grpcCodes.Unimplemented, grpcCodes.Code(healthStatus.Load()))
			}
			requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
		})
	}
}

func TestTopicWriterKeepsDescribeTopicStatusAcrossNestedSameMethodCall(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	server := &cancelTopicDescriptionServer{}
	var nestedStatus atomic.Int32
	intercept := describeTopicOnFinish(grpcCodes.Canceled, func(ctx context.Context, code grpcCodes.Code) {
		nestedStatus.Store(int32(code))
		<-ctx.Done()
	})
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(intercept))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
	require.EqualValues(t, 2, server.calls.Load())
	require.Equal(t, grpcCodes.PermissionDenied, grpcCodes.Code(nestedStatus.Load()))
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

func TestTopicWriterKeepsLocalBackoffDeadlineAcrossNestedSameMethodCall(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	server := &cancelTopicDescriptionServer{failFirst: true}
	var nestedStatus atomic.Int32
	intercept := describeTopicOnFinish(grpcCodes.DeadlineExceeded, func(_ context.Context, code grpcCodes.Code) {
		nestedStatus.Store(int32(code))
	})
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(
			grpc.WithChainUnaryInterceptor(intercept),
			grpc.WithDefaultServiceConfig(`{
				"methodConfig": [{
					"name": [{"service": "Ydb.Topic.V1.TopicService", "method": "DescribeTopic"}],
					"timeout": "0.2s",
					"retryPolicy": {"maxAttempts": 2, "initialBackoff": "5s", "maxBackoff": "5s",
					                "backoffMultiplier": 1, "retryableStatusCodes": ["UNAVAILABLE"]}
				}]
			}`),
		)),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(5*time.Second),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.True(t, ydb.IsTransportError(writer.WaitInit(ctx), grpcCodes.DeadlineExceeded))
	require.EqualValues(t, 2, server.calls.Load())
	require.Equal(t, grpcCodes.PermissionDenied, grpcCodes.Code(nestedStatus.Load()))
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterUsesReturnedDescribeStatus(t *testing.T) {
	for _, tc := range []struct {
		name           string
		diagnosticCode grpcCodes.Code
	}{
		{name: "diagnostic has a different status", diagnosticCode: grpcCodes.PermissionDenied},
		{name: "diagnostic has the same status", diagnosticCode: grpcCodes.Canceled},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			srv := &cancelTopicDescriptionServer{}
			var cancelRPC context.CancelFunc
			var returnedStatus, diagnosticStatus atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, srv,
				ydb.WithTraceDriver(trace.Driver{
					OnConnInvoke: func(info trace.DriverConnInvokeStartInfo) func(trace.DriverConnInvokeDoneInfo) {
						if info.Method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
							*info.Context, cancelRPC = context.WithCancel(*info.Context)
						}

						return nil
					},
				}),
				ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
					ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
					opts ...grpc.CallOption,
				) error {
					err := invoke(ctx, method, req, reply, cc, opts...)
					if method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
						returnedStatus.Store(int32(grpcStatus.Code(err)))
						diag := ctx
						if tc.diagnosticCode != grpcCodes.Canceled {
							diag = metadata.AppendToOutgoingContext(ctx, "nested-diagnostic", "1")
						}
						diagnosticErr := invoke(diag, method, req, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
						diagnosticStatus.Store(int32(grpcStatus.Code(diagnosticErr)))
						cancelRPC()
						err = grpcStatus.FromProto(grpcStatus.Convert(err).Proto()).Err()
					}

					return err
				}))),
			)
			w, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			defer w.Close(context.Background())
			require.ErrorIs(t, w.WaitInit(ctx), context.Canceled)
			require.EqualValues(t, 2, srv.calls.Load())
			require.EqualValues(t, grpcCodes.Canceled, returnedStatus.Load())
			require.EqualValues(t, tc.diagnosticCode, diagnosticStatus.Load())
			requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
		})
	}
}

func TestTopicWriterKeepsDescribeStatusAcrossNestedHealthCheck(t *testing.T) {
	ctx := t.Context()
	server := &cancelTopicDescriptionServer{}
	var cancelRPC context.CancelFunc
	var health healthgrpc.HealthClient
	var returnedStatus, diagnosticStatus atomic.Int32
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{
			OnConnInvoke: func(info trace.DriverConnInvokeStartInfo) func(trace.DriverConnInvokeDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
		}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
			opts ...grpc.CallOption,
		) error {
			if method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				_, hErr := health.Check(ctx, &healthgrpc.HealthCheckRequest{}, opts...)
				diagnosticStatus.Store(int32(grpcStatus.Code(hErr)))
			}
			err := invoke(ctx, method, req, reply, cc, opts...)
			if method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				returnedStatus.Store(int32(grpcStatus.Code(err)))

				cancelRPC()
			}

			return err
		}))),
	)
	health = healthgrpc.NewHealthClient(ydb.GRPCConn(db))
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	defer writer.Close(context.Background())
	require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
	require.EqualValues(t, 1, server.calls.Load())
	require.EqualValues(t, grpcCodes.Canceled, returnedStatus.Load())
	require.EqualValues(t, grpcCodes.Unimplemented, diagnosticStatus.Load())
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

func TestTopicWriterReportsObservedOperationStatusWhenSendReturnsEOF(t *testing.T) {
	ctx := t.Context()
	observed := make(chan struct{})
	release := make(chan struct{})
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{failFirstWrite: true},
		ydb.With(config.WithGrpcOptions(
			grpc.WithStatsHandler(writerRPCStats{onPayload: func(payload any) {
				if response, ok := payload.(*Ydb_Topic.StreamWriteMessage_FromServer); ok &&
					response.GetStatus() == Ydb.StatusIds_UNAVAILABLE {
					close(observed)
					<-release
				}
			}}),
			grpc.WithChainStreamInterceptor(func(
				ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
				streamer grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					return streamer(ctx, desc, cc, method, opts...)
				}
				diagnosticCtx, cancel := context.WithCancel(ctx)
				diagnostic, err := streamer(diagnosticCtx, desc, cc, method, opts...)
				cancel()
				if err != nil {
					return nil, err
				}
				_ = diagnostic.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})

				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err == nil {
					stream = eofAfterResponseStream{ClientStream: stream, observed: observed}
				}

				return stream, err
			}),
		)),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	defer close(release)
	require.NoError(t, writer.WaitInit(ctx))

	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("first")}))
	xtest.WaitChannelClosed(t, observed)
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("second")}))
	require.ErrorIs(t, writer.Flush(ctx), io.EOF)
	requireOnlyWriterSessionError(t, registry, db, "UNAVAILABLE", "ydb_error")
}

func TestTopicWriterReportsObservedStatusBeforeStatsEndReturns(t *testing.T) {
	ctx := t.Context()
	cancelSession := make(chan struct{})
	observed := make(chan struct{})
	release := make(chan struct{})
	db, registry := openTopicWriterMetrics(ctx, t, &cancellingTopicWriterTestServer{afterInit: cancelSession},
		ydb.With(config.WithGrpcOptions(
			grpc.WithStatsHandler(writerRPCStats{onEnd: func(_ context.Context, err error) {
				if grpcStatus.Code(err) == grpcCodes.PermissionDenied {
					close(observed)
					<-release
				}
			}}),
			grpc.WithChainStreamInterceptor(func(
				ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
				streamer grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err == nil && method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					stream = closedAfterResponseStream{eofAfterResponseStream{ClientStream: stream, observed: observed}}
				}

				return stream, err
			}),
		)),
	)
	defer close(release)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	close(cancelSession)
	xtest.WaitChannelClosed(t, observed)
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")}))
	require.ErrorIs(t, writer.Flush(ctx), io.EOF)
	requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
}

func TestTopicWriterIgnoresInitSendAfterRPCContextCancellation(t *testing.T) {
	for _, tc := range []struct {
		name string
		err  error
	}{
		{name: "EOF", err: io.EOF},
		{name: "gRPC status", err: grpcStatus.FromContextError(context.Canceled).Err()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			finished := make(chan struct{})
			signal := sync.OnceFunc(func() { close(finished) })
			db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					child, cancel := context.WithCancel(ctx)
					stream, err := streamer(child, desc, cc, method, opts...)
					if err != nil {
						cancel()

						return nil, err
					}

					return canceledSendStream{ClientStream: stream, cancel: cancel, err: tc.err}, nil
				}))),
				ydb.WithTraceDriver(trace.Driver{
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						if info.Context.Err() == nil && grpcStatus.Code(info.Error) == grpcCodes.Canceled {
							signal()
						}
					},
				}),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterConnectTimeout(5*time.Second), topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterTrace(trace.Topic{
					OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
						select {
						case <-finished:
						case <-(*info.Context).Done():
						}
					},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), tc.err)
			requireChannelClosed(t, finished)
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterKeepsGRPCDeadlineBeforeInitEOF(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	done := make(chan struct{})
	signal := sync.OnceFunc(func() { close(done) })
	var sawDeadline, sawEOFEarly atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{stallFirstInit: true},
		ydb.With(config.WithGrpcOptions(topicWriterGRPCTimeout("0.1s"))),
		ydb.WithTraceDriver(trace.Driver{
			OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
				if grpcStatus.Code(info.Error) == grpcCodes.DeadlineExceeded && info.Context.Err() == nil {
					sawDeadline.Store(true)
					signal()
				}
			},
			OnConnStreamSendMsg: func(info trace.DriverConnStreamSendMsgStartInfo) func(trace.DriverConnStreamSendMsgDoneInfo) {
				select {
				case <-done:
				case <-(*info.Context).Done():
				}

				return nil
			},
		}))
	w, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(650*time.Millisecond),
		topicoptions.WithWriterTrace(trace.Topic{OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
			if (*info.Context).Err() == nil {
				sawEOFEarly.Store(true)
			}
			<-(*info.Context).Done()
		}}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close(context.Background()) })
	err = w.WaitInit(ctx)
	require.True(t, sawDeadline.Load())
	require.True(t, sawEOFEarly.Load())
	require.ErrorIs(t, err, io.EOF)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterKeepsActiveSendEOFBeforeRPCCancellation(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	ready := make(chan struct{})
	finished := make(chan struct{})
	signal := sync.OnceFunc(func() { close(finished) })
	var cancelRPC context.CancelFunc
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(eofAfterSignal(ready)))),
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
			OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
				if grpcStatus.Code(info.Error) == grpcCodes.Canceled {
					signal()
				}
			},
		}),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterTrace(onWriterReconnectFailure(func(err error) {
			if errors.Is(err, io.EOF) {
				cancelRPC()
				select {
				case <-finished:
				case <-ctx.Done():
				}
			}
		})),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	close(ready)
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")}))
	require.ErrorIs(t, writer.Flush(ctx), io.EOF)
	requireChannelClosed(t, finished)
	requireOnlyWriterSessionError(t, registry, db, "Unknown", "transport_error")
}

func TestTopicWriterKeepsInitEOFBeforeDeadline(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, rpcTimeout string
		connectTimeout   time.Duration
		finishCode       grpcCodes.Code
	}{
		{
			name: "gRPC deadline", rpcTimeout: "0.2s",
			connectTimeout: 5 * time.Second, finishCode: grpcCodes.DeadlineExceeded,
		},
		{
			name: "writer deadline", rpcTimeout: "10s",
			connectTimeout: 400 * time.Millisecond, finishCode: grpcCodes.Canceled,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
			finished := make(chan struct{})
			ready := make(chan struct{})
			close(ready)
			db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
				ydb.With(config.WithGrpcOptions(
					topicWriterGRPCTimeout(tc.rpcTimeout),
					grpc.WithChainStreamInterceptor(eofAfterSignal(ready)),
				)),
				ydb.WithTraceDriver(trace.Driver{
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						if grpcStatus.Code(info.Error) == tc.finishCode {
							close(finished)
						}
					},
				}),
			)
			var sentBeforeTimeout atomic.Bool
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterConnectTimeout(tc.connectTimeout),
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterTrace(trace.Topic{
					OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
						select {
						case <-finished:
							return
						default:
							sentBeforeTimeout.Store((*info.Context).Err() == nil)
						}
						select {
						case <-finished:
						case <-ctx.Done():
						}
					},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
			require.True(t, sentBeforeTimeout.Load())
			requireChannelClosed(t, finished)
			requireOnlyWriterSessionError(t, registry, db, "Unknown", "transport_error")
		})
	}
}

func TestTopicWriterKeepsEarlierRPCCancellationWhenConnectTimeoutFollows(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	firstInitReceived := make(chan struct{})
	server := &topicWriterTestServer{stallFirstInit: true, firstInitReceived: firstInitReceived}
	var cancelRPC context.CancelFunc
	var firstRPC, canceledBeforeTimeout atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName && !firstRPC.Swap(true) {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
		}),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterCheckRetryErrorFunction(func(
			topicoptions.CheckErrorRetryArgs,
		) topicoptions.CheckErrorRetryResult {
			return topicoptions.CheckErrorRetryDecisionRetry
		}),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
				if cancelRPC != nil {
					select {
					case <-firstInitReceived:
						cancelRPC()
					case <-(*info.Context).Done():
					}
					cancelRPC = nil
				}
			},
			OnWriterReceiveGRPCMessage: func(info trace.TopicWriterReceiveGRPCMessageInfo) {
				if ydb.IsTransportError(info.Error, grpcCodes.Canceled) && (*info.Context).Err() == nil {
					canceledBeforeTimeout.Store(true)
					<-(*info.Context).Done()
				}
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.NoError(t, writer.WaitInit(ctx))
	requireChannelClosed(t, firstInitReceived)
	require.True(t, canceledBeforeTimeout.Load())
	const metric = "ydb.topic.writer.session.errors"
	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "Canceled", "error_type": "transport_error",
	}
	require.Equal(t, map[string]float64{registry.key(metric, labels): 1}, registry.series(metric))
}

func TestTopicWriterKeepsInitCancellationBeforeConnectDeadline(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	ready := make(chan struct{})
	close(ready)
	var once sync.Once
	var canceledBeforeTimeout atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName && err == nil {
				once.Do(func() { stream = cancelTopicInitStream{ClientStream: stream, done: ready, err: context.Canceled} })
			}

			return stream, err
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(350*time.Millisecond),
		topicoptions.WithWriterCheckRetryErrorFunction(func(
			args topicoptions.CheckErrorRetryArgs,
		) topicoptions.CheckErrorRetryResult {
			if errors.Is(args.Error, context.Canceled) {
				return topicoptions.CheckErrorRetryDecisionRetry
			}

			return topicoptions.CheckErrorRetryDecisionStop
		}),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
				if errors.Is(info.Error, context.Canceled) && (*info.Context).Err() == nil {
					canceledBeforeTimeout.Store(true)
					<-(*info.Context).Done()
				}
			},
		}),
	)
	require.NoError(t, err)
	defer writer.Close(context.Background())
	require.NoError(t, writer.WaitInit(ctx))
	require.True(t, canceledBeforeTimeout.Load())
	const metric = "ydb.topic.writer.session.errors"
	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "Canceled", "error_type": "transport_error",
	}
	require.Equal(t, map[string]float64{registry.key(metric, labels): 1}, registry.series(metric))
}

func TestTopicWriterKeepsInitReceiveCancellationBeforeConnectDeadline(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithTimeout(t.Context(), 8*time.Second)
	defer cancel()
	var once sync.Once
	var canceledBeforeTimeout atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName && err == nil {
				once.Do(func() { stream = cancelTopicRecvStream{ClientStream: stream} })
			}

			return stream, err
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(350*time.Millisecond),
		topicoptions.WithWriterCheckRetryErrorFunction(func(
			args topicoptions.CheckErrorRetryArgs,
		) topicoptions.CheckErrorRetryResult {
			if errors.Is(args.Error, context.Canceled) {
				return topicoptions.CheckErrorRetryDecisionRetry
			}

			return topicoptions.CheckErrorRetryDecisionStop
		}),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterReceiveGRPCMessage: func(info trace.TopicWriterReceiveGRPCMessageInfo) {
				if errors.Is(info.Error, context.Canceled) && (*info.Context).Err() == nil {
					canceledBeforeTimeout.Store(true)
					<-(*info.Context).Done()
				}
			},
		}),
	)
	require.NoError(t, err)
	defer writer.Close(context.Background())
	require.NoError(t, writer.WaitInit(ctx))
	require.True(t, canceledBeforeTimeout.Load())
	const metric = "ydb.topic.writer.session.errors"
	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "Canceled", "error_type": "transport_error",
	}
	require.Equal(t, map[string]float64{registry.key(metric, labels): 1}, registry.series(metric))
}

func TestTopicWriterIgnoresInitReceiveEOFAfterConnectDeadline(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	var seen atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{stallFirstInit: true},
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			s, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return s, err
			}

			return recvEOFAfterWriterTimeout{s, &seen}, nil
		}))))
	w, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(200*time.Millisecond),
	)
	require.NoError(t, err)
	defer w.Close(context.Background())
	require.ErrorIs(t, w.WaitInit(ctx), io.EOF)
	require.True(t, seen.Load())
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterKeepsReceiveEOFBeforeRPCCancellation(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	server := &cancellingTopicWriterTestServer{afterInit: make(chan struct{})}
	ready := make(chan struct{})
	finished := make(chan struct{})
	signal := sync.OnceFunc(func() { close(finished) })
	closed := make(chan struct{})
	signalClose := sync.OnceFunc(func() { close(closed) })
	var cancelRPC context.CancelFunc
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}
			ctx, cancelRPC = context.WithCancel(ctx)
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil {
				return nil, err
			}

			return &receiveEOFAfterInit{ClientStream: stream, ready: ready}, nil
		}))),
		ydb.WithTraceDriver(trace.Driver{OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) { signal() }}),
	)
	tracer := onWriterReconnectFailure(func(err error) {
		if errors.Is(err, io.EOF) {
			cancelRPC()
			select {
			case <-finished:
			case <-ctx.Done():
			}
		}
	})
	tracer.OnWriterClose = func(trace.TopicWriterCloseStartInfo) func(trace.TopicWriterCloseDoneInfo) {
		signalClose()

		return nil
	}
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterTrace(tracer),
	)
	require.NoError(t, err)
	defer writer.Close(context.Background())
	require.NoError(t, writer.WaitInit(ctx))
	close(ready)
	select {
	case <-closed:
	case <-ctx.Done():
		t.Fatal(ctx.Err())
	}
	require.ErrorIs(t, writer.Write(ctx), io.EOF)
	requireChannelClosed(t, finished)
	requireOnlyWriterSessionError(t, registry, db, "Unknown", "transport_error")
}

func TestTopicWriterDoesNotReplaceEncoderFailureWithStreamFailure(t *testing.T) {
	for _, tc := range []struct {
		name      string
		cause     error
		failClose bool
	}{
		{name: "encoder EOF and local cleanup", cause: io.EOF},
		{name: "encoder EOF and server cleanup error", cause: io.EOF, failClose: true},
		{name: "encoder cancellation and server cleanup error", cause: context.Canceled, failClose: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
			finished := make(chan struct{})
			receiveStarted := make(chan struct{})
			var receives atomic.Int32
			signal := sync.OnceFunc(func() { close(finished) })
			var cancelRPC context.CancelFunc
			server := &writerCloseStatusServer{
				topicWriterTestServer: topicWriterTestServer{codecs: []int32{int32(Ydb_Topic.Codec_CODEC_GZIP)}},
				failOnClose:           tc.failClose,
			}
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.WithTraceDriver(trace.Driver{
					OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
						if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
							*info.Context, cancelRPC = context.WithCancel(*info.Context)
						}

						return nil
					},
					OnConnStreamRecvMsg: func(trace.DriverConnStreamRecvMsgStartInfo) func(trace.DriverConnStreamRecvMsgDoneInfo) {
						if receives.Add(1) == 2 {
							close(receiveStarted)
						}

						return nil
					},
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						switch grpcStatus.Code(info.Error) {
						case grpcCodes.Canceled, grpcCodes.PermissionDenied:
							signal()
						}
					},
				}))
			localErr := fmt.Errorf("could not initialize encoder: %w", tc.cause)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterWaitServerAck(true),
				topicoptions.WithWriterAddEncoder(topictypes.CodecGzip, func(io.Writer) (io.WriteCloser, error) {
					return nil, localErr
				}),
				topicoptions.WithWriterTrace(onWriterReconnectFailure(func(err error) {
					if !errors.Is(err, localErr) {
						return
					}
					if !tc.failClose {
						cancelRPC()
					}
					select {
					case <-finished:
					case <-ctx.Done():
					}
				})),
			)
			require.NoError(t, err)
			defer writer.Close(context.Background())
			require.NoError(t, writer.WaitInit(ctx))
			select {
			case <-receiveStarted:
			case <-ctx.Done():
				t.Fatal(ctx.Err())
			}
			require.ErrorIs(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")}), localErr)
			requireChannelClosed(t, finished)
			if errors.Is(tc.cause, context.Canceled) {
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
			} else {
				requireOnlyWriterSessionError(t, registry, db, "unknown", "unknown")
			}
		})
	}
}

func TestTopicWriterUsesStatusOfReturnedStream(t *testing.T) {
	for _, tc := range []struct {
		name, status string
		returnSecond bool
		wrapFirst    bool
		syntheticEOF bool
	}{
		{name: "returns first stream", status: "Canceled"},
		{name: "returns second stream", returnSecond: true, status: "PermissionDenied"},
		{name: "wraps first stream", wrapFirst: true, status: "Canceled"},
		{name: "returns EOF without forwarding the send", syntheticEOF: true, status: "Unknown"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			server := &alternatingWriterServer{}
			var nestedStatus atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, cc, method, opts...)
					if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return stream, err
					}
					_, _ = stream.Header()
					nested, err := streamer(ctx, desc, cc, method, opts...)
					if err == nil {
						err = nested.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
					}
					nestedStatus.Store(int32(grpcStatus.Code(err)))
					if tc.returnSecond {
						return nested, nil
					}
					if tc.syntheticEOF {
						return syntheticTopicSendFailure{ClientStream: stream, diagnostic: nested}, nil
					}
					if tc.wrapFirst {
						return struct{ grpc.ClientStream }{stream}, nil
					}

					return stream, nil
				}))),
			)
			w, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
			require.NoError(t, err)
			defer w.Close(context.Background())
			require.ErrorIs(t, w.WaitInit(ctx), io.EOF)
			require.EqualValues(t, 2, server.calls.Load())
			require.Equal(t, grpcCodes.PermissionDenied, grpcCodes.Code(nestedStatus.Load()))
			requireOnlyWriterSessionError(t, registry, db, tc.status, "transport_error")
		})
	}
}

func TestTopicWriterDoesNotUseStatusFromDiagnosticStream(t *testing.T) {
	changePartition := func(init *Ydb_Topic.StreamWriteMessage_InitRequest) {
		init.Partitioning = &Ydb_Topic.StreamWriteMessage_InitRequest_PartitionId{PartitionId: 1}
	}
	for _, tc := range []struct {
		name, database, status string
		modifyInit             func(*Ydb_Topic.StreamWriteMessage_InitRequest)
		skipWriterSend         bool
	}{
		{name: "another database", database: "/diagnostics", status: "Canceled"},
		{name: "another partition", modifyInit: changePartition, status: "Canceled"},
		{name: "only diagnostic send", modifyInit: changePartition, skipWriterSend: true, status: "Unknown"},
		{
			name: "different session metadata", skipWriterSend: true, status: "Unknown",
			modifyInit: func(init *Ydb_Topic.StreamWriteMessage_InitRequest) {
				init.WriteSessionMeta["source"] = "diagnostic"
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTopicWriterIgnoresDiagnosticStream(t, tc.database, tc.status, tc.modifyInit, tc.skipWriterSend)
		})
	}
}

func TestTopicWriterUsesReturnedStreamOpenError(t *testing.T) {
	ctx := t.Context()
	srv := &retryingStreamServer{}
	var cancelRPC context.CancelFunc
	var observed atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, srv,
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
			OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
				if info.Context.Err() == nil && grpcStatus.Code(info.Error) == grpcCodes.Canceled {
					observed.Store(true)
					cancelRPC()
				}
			},
		}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}
			for {
				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err == nil {
					err = stream.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
				}
				if grpcStatus.Code(err) != grpcCodes.Unavailable {
					return nil, err
				}
			}
		}))),
	)
	w, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	defer w.Close(context.Background())
	require.ErrorIs(t, w.WaitInit(ctx), context.Canceled)
	require.EqualValues(t, 2, srv.calls.Load())
	require.True(t, observed.Load())
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

func TestTopicWriterKeepsOpenCancellationBeforeConnectDeadline(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	var interrupted, callbackBeforeCancel atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					return nil
				}

				return func(result trace.DriverConnNewStreamDoneInfo) {
					if result.Error != nil && (*info.Context).Err() == nil {
						callbackBeforeCancel.Store(true)
						<-(*info.Context).Done()
					}
				}
			},
		}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName && !interrupted.Swap(true) {
				child, cancel := context.WithCancel(ctx)
				cancel()

				return nil, child.Err()
			}

			return streamer(ctx, desc, cc, method, opts...)
		}))),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterConnectTimeout(250*time.Millisecond),
		topicoptions.WithWriterCheckRetryErrorFunction(func(
			topicoptions.CheckErrorRetryArgs,
		) topicoptions.CheckErrorRetryResult {
			return topicoptions.CheckErrorRetryDecisionRetry
		}))
	require.NoError(t, err)
	defer writer.Close(context.Background())
	require.NoError(t, writer.WaitInit(ctx))
	require.True(t, callbackBeforeCancel.Load())
	const metric = "ydb.topic.writer.session.errors"
	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "Canceled", "error_type": "transport_error",
	}
	require.Equal(t, map[string]float64{registry.key(metric, labels): 1}, registry.series(metric))
}

func TestTopicWriterIgnoresWrappedSendCancellationAfterRetriedStreamOpen(t *testing.T) {
	ctx := t.Context()
	db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}

			firstCtx, cancelFirst := context.WithCancel(ctx)
			first, err := streamer(firstCtx, desc, cc, method, opts...)
			cancelFirst()
			if err != nil {
				return nil, err
			}
			_ = first.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})

			secondCtx, cancelSecond := context.WithCancel(ctx)
			second, err := streamer(secondCtx, desc, cc, method, opts...)
			cancelSecond()
			if err != nil {
				return nil, err
			}
			_, _ = second.Header()

			return copyingTopicWriteStream{ClientStream: second}, nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterReportsServerCancellationOnSecondaryChannel(t *testing.T) {
	for _, tc := range []struct {
		name, status string
		cause        error
		direct       bool
	}{
		{name: "StreamWrite canceled", status: "Canceled", cause: context.Canceled},
		{name: "DescribeTopic canceled", status: "Canceled", cause: context.Canceled, direct: true},
		{name: "StreamWrite deadline", status: "DeadlineExceeded", cause: context.DeadlineExceeded},
		{name: "DescribeTopic deadline", status: "DeadlineExceeded", cause: context.DeadlineExceeded, direct: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, registry := openTopicWriterMetricsOnSecondaryChannel(t, &canonicalTopicFailureServer{cause: tc.cause}, nil)

			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterDirectWrite(tc.direct),
				topicoptions.WithWriterPartitionID(0),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcStatus.FromContextError(tc.cause).Code()), "WaitInit=%v", err)
			requireOnlyWriterSessionError(t, registry, db, tc.status, "transport_error")
		})
	}
}

func testTopicWriterKeepsServerCancellationWhenConnectDeadlineEndsTheStream(
	t *testing.T, server Ydb_Topic_V1.TopicServiceServer, message string, blockTrailers bool,
) {
	t.Helper()
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	finished := make(chan struct{})
	var blockWriterTrailers, sawBlockedTrailers atomic.Bool
	var finishedWithLocalCancellation atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
			finishedWithLocalCancellation.Store(errors.Is(info.Error, grpcStatus.FromContextError(context.Canceled).Err()))
			close(finished)
		}}),
		ydb.With(config.WithGrpcOptions(grpc.WithStatsHandler(writerRPCStats{onTrailer: func() {
			if blockWriterTrailers.Load() {
				sawBlockedTrailers.Store(true)
				select {
				case <-finished:
				case <-ctx.Done():
				}
			}
		}}))),
	)
	blockWriterTrailers.Store(blockTrailers)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterTrace(trace.Topic{OnWriterSentGRPCMessage: func(trace.TopicWriterSentGRPCMessageInfo) {
			select {
			case <-finished:
			case <-ctx.Done():
			}
		}}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	err = writer.WaitInit(ctx)
	require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
	require.ErrorContains(t, err, message)
	require.True(t, finishedWithLocalCancellation.Load())
	if blockTrailers {
		require.True(t, sawBlockedTrailers.Load())
		require.Empty(t, registry.series("ydb.topic.writer.session.errors"))

		return
	}
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

type writerStatsWithoutCancellation struct{ writerRPCStats }

func (writerStatsWithoutCancellation) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if info.FullMethodName == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
		return context.WithoutCancel(ctx)
	}

	return ctx
}

func testTopicWriterIgnoresDiagnosticStream(
	t *testing.T, database, status string, modifyInit func(*Ydb_Topic.StreamWriteMessage_InitRequest), skipWriterSend bool,
) {
	t.Helper()
	ctx := t.Context()
	server := &alternatingWriterServer{}
	var mirroredEOF, observedCancellation, observedDenial atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.WithTraceDriver(trace.Driver{OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
			switch grpcStatus.Code(info.Error) {
			case grpcCodes.Canceled:
				observedCancellation.Store(true)
			case grpcCodes.PermissionDenied:
				observedDenial.Store(true)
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
			_, _ = stream.Header()
			diagnosticCtx := ctx
			if database != "" {
				md, _ := metadata.FromOutgoingContext(ctx)
				md.Set(meta.HeaderDatabase, database)
				diagnosticCtx = metadata.NewOutgoingContext(ctx, md)
			}
			diagnostic, err := streamer(diagnosticCtx, desc, cc, method, opts...)
			if err != nil {
				return nil, err
			}
			_, _ = diagnostic.Header()

			return mirroredTopicSend{
				ClientStream: stream, diagnostic: diagnostic, eof: &mirroredEOF,
				modifyInit: modifyInit, skipWriterSend: skipWriterSend,
			}, nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterPartitionID(0),
		topicoptions.WithWriterSessionMeta(map[string]string{"source": "application"}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.True(t, mirroredEOF.Load())
	require.True(t, observedCancellation.Load())
	require.True(t, observedDenial.Load())
	requireOnlyWriterSessionError(t, registry, db, status, "transport_error")
}

type mirroredTopicSend struct {
	grpc.ClientStream

	diagnostic     grpc.ClientStream
	eof            *atomic.Bool
	modifyInit     func(*Ydb_Topic.StreamWriteMessage_InitRequest)
	skipWriterSend bool
}

func (s mirroredTopicSend) SendMsg(message any) error {
	diagnostic := message
	if s.modifyInit != nil {
		request := proto.CloneOf(message.(*Ydb_Topic.StreamWriteMessage_FromClient))
		s.modifyInit(request.GetInitRequest())
		diagnostic = request
	}
	s.eof.Store(errors.Is(s.diagnostic.SendMsg(diagnostic), io.EOF))
	if s.skipWriterSend {
		return io.EOF
	}

	return s.ClientStream.SendMsg(message)
}

type eofAfterResponseStream struct {
	grpc.ClientStream

	observed <-chan struct{}
}

func (s eofAfterResponseStream) SendMsg(msg any) error {
	select {
	case <-s.observed:
		return io.EOF
	default:
		return s.ClientStream.SendMsg(msg)
	}
}

// The interceptor's half-close completes while gRPC is still in the stats handler.
// The active writer test in topic_test.go covers the SDK's regular gRPC half-close.
type closedAfterResponseStream struct{ eofAfterResponseStream }

func (s closedAfterResponseStream) CloseSend() error {
	select {
	case <-s.observed:
		return nil
	default:
		return s.ClientStream.CloseSend()
	}
}

func requireOnlyWriterSessionError(
	t *testing.T, registry *recordingRegistry, db *ydb.Driver, statusCode, errorType string,
) {
	t.Helper()
	const metric = "ydb.topic.writer.session.errors"
	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "stop", "status_code": statusCode, "error_type": errorType,
	}
	require.Equal(t, map[string]float64{registry.key(metric, labels): 1}, registry.series(metric))
}

type cancelTopicDescriptionServer struct {
	cancellingTopicWriterTestServer

	failFirst bool
	calls     atomic.Int32
	message   string
}

func (s *cancelTopicDescriptionServer) DescribeTopic(
	ctx context.Context, _ *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	calls := s.calls.Add(1)
	if len(metadata.ValueFromIncomingContext(ctx, "nested-diagnostic")) != 0 {
		return nil, grpcStatus.Error(grpcCodes.PermissionDenied, "diagnostics denied")
	}
	if calls == 1 && s.failFirst {
		return nil, grpcStatus.Error(grpcCodes.Unavailable, "first DescribeTopic attempt failed")
	}

	message := s.message
	if message == "" {
		message = "server cancelled DescribeTopic"
	}

	return nil, grpcStatus.Error(grpcCodes.Canceled, message)
}

func retryDescribeTopic(
	ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {
	err := invoke(ctx, method, req, reply, cc, opts...)
	if method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName && grpcStatus.Code(err) == grpcCodes.Unavailable {
		return invoke(ctx, method, req, reply, cc, opts...)
	}

	return err
}

func describeTopicOnFinish(
	code grpcCodes.Code, afterNested func(context.Context, grpcCodes.Code),
) grpc.UnaryClientInterceptor {
	return func(
		ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if _, describe := req.(*Ydb_Topic.DescribeTopicRequest); !describe {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		finish := grpc.OnFinish(func(err error) {
			if grpcStatus.Code(err) != code || ctx.Err() != nil {
				return
			}
			diagnosticCtx := metadata.AppendToOutgoingContext(ctx, "nested-diagnostic", "1")
			nestedErr := cc.Invoke(diagnosticCtx, method, req, &Ydb_Topic.DescribeTopicResponse{}, opts...)
			afterNested(ctx, grpcStatus.Code(nestedErr))
		})

		return invoke(ctx, method, req, reply, cc, append([]grpc.CallOption{finish}, opts...)...)
	}
}

type writerRPCStats struct {
	onEnd     func(context.Context, error)
	onPayload func(any)
	onTrailer func()
}

func (writerRPCStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (writerRPCStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }

func (writerRPCStats) HandleConn(context.Context, stats.ConnStats) {}

func (s writerRPCStats) HandleRPC(ctx context.Context, ev stats.RPCStats) {
	switch event := ev.(type) {
	case *stats.End:
		if s.onEnd != nil {
			s.onEnd(ctx, event.Error)
		}
	case *stats.InPayload:
		if s.onPayload != nil {
			s.onPayload(event.Payload)
		}
	case *stats.InTrailer:
		if s.onTrailer != nil {
			s.onTrailer()
		}
	}
}

func topicWriterGRPCTimeout(timeout string) grpc.DialOption {
	return grpc.WithDefaultServiceConfig(fmt.Sprintf(`{
		"methodConfig": [{"name": [{"service": "Ydb.Topic.V1.TopicService", "method": "StreamWrite"}],
		                  "timeout": %q}]
	}`, timeout))
}

type canceledSendStream struct {
	grpc.ClientStream

	cancel context.CancelFunc
	err    error
}

func (s canceledSendStream) SendMsg(any) error {
	s.cancel()

	return s.err
}

func requireChannelClosed(t *testing.T, signal <-chan struct{}) {
	t.Helper()
	select {
	case <-signal:
	default:
		t.Fatal("expected gRPC to finish before the writer reported the error")
	}
}

func eofAfterSignal(done <-chan struct{}) grpc.StreamClientInterceptor {
	return func(
		ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err == nil && method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
			stream = eofAfterResponseStream{ClientStream: stream, observed: done}
		}

		return stream, err
	}
}

type wrappedRecvErrorStream struct {
	grpc.ClientStream
}

func (s wrappedRecvErrorStream) RecvMsg(msg any) error {
	var response Ydb_Topic.StreamWriteMessage_FromServer
	if err := s.ClientStream.RecvMsg(&response); err != nil {
		return fmt.Errorf("wrapped receive: %w", err)
	}
	proto.Merge(msg.(proto.Message), &response)

	return nil
}

type writerCloseStatusServer struct {
	topicWriterTestServer

	failOnClose bool
}

func (s *writerCloseStatusServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	err := s.topicWriterTestServer.StreamWrite(stream)
	if errors.Is(err, io.EOF) {
		if s.failOnClose {
			return grpcStatus.Error(grpcCodes.PermissionDenied, "rejected on cleanup")
		}
		<-stream.Context().Done()
	}

	return err
}

type receiveEOFAfterInit struct {
	grpc.ClientStream

	afterInit bool
	ready     <-chan struct{}
}

func (s *receiveEOFAfterInit) RecvMsg(v any) error {
	if s.afterInit {
		<-s.ready

		return io.EOF
	}
	s.afterInit = true

	return s.ClientStream.RecvMsg(v)
}

func onWriterReconnectFailure(callback func(error)) trace.Topic {
	return trace.Topic{
		OnWriterReconnect: func(
			trace.TopicWriterReconnectStartInfo,
		) func(trace.TopicWriterReconnectConnectedInfo) func(trace.TopicWriterReconnectDoneInfo) {
			return func(trace.TopicWriterReconnectConnectedInfo) func(trace.TopicWriterReconnectDoneInfo) {
				return func(done trace.TopicWriterReconnectDoneInfo) {
					if done.Error != nil {
						callback(done.Error)
					}
				}
			}
		},
	}
}

type cancelTopicRecvStream struct{ grpc.ClientStream }

func (s cancelTopicRecvStream) RecvMsg(any) error {
	return context.Canceled
}

type recvEOFAfterWriterTimeout struct {
	grpc.ClientStream

	seen *atomic.Bool
}

func (s recvEOFAfterWriterTimeout) RecvMsg(v any) error {
	err := s.ClientStream.RecvMsg(v)
	if grpcStatus.Code(err) == grpcCodes.Canceled {
		s.seen.Store(true)

		return io.EOF
	}

	return err
}

type alternatingWriterServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls atomic.Int32
}

func (s *alternatingWriterServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if s.calls.Add(1) == 1 {
		return grpcStatus.Error(grpcCodes.Canceled, "original server failure")
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "another stream")
}

func openTopicWriterMetrics(
	ctx context.Context, t *testing.T, server Ydb_Topic_V1.TopicServiceServer, opts ...ydb.Option,
) (*ydb.Driver, *recordingRegistry) {
	t.Helper()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	db, err := ydb.Open(ctx, dsn, append([]ydb.Option{WithTraces(recordingConfig{
		registry: registry, details: trace.TopicWriterStreamLifeCycleEvents,
	})}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	return db, registry
}

type retryingStreamServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls atomic.Int32
}

func (s *retryingStreamServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if s.calls.Add(1) == 1 {
		return grpcStatus.Error(grpcCodes.Unavailable, "temporary")
	}

	return grpcStatus.Error(grpcCodes.Canceled, "server denied last stream")
}

type copyingTopicWriteStream struct {
	grpc.ClientStream
}

func (s copyingTopicWriteStream) SendMsg(message any) error {
	copied := proto.CloneOf(message.(*Ydb_Topic.StreamWriteMessage_FromClient))
	if request := copied.GetInitRequest(); request != nil {
		request.WriteSessionMeta = map[string]string{"instrumentation": "test"}
		request.Path = "/local/" + request.GetPath()
	}

	return s.ClientStream.SendMsg(copied)
}

type syntheticTopicSendFailure struct {
	grpc.ClientStream

	diagnostic grpc.ClientStream
}

func (s syntheticTopicSendFailure) SendMsg(any) error {
	_ = s.diagnostic.SendMsg(&Ydb_Topic.StreamWriteMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamWriteMessage_FromClient_InitRequest{
			InitRequest: &Ydb_Topic.StreamWriteMessage_InitRequest{Path: "/local/diagnostic"},
		},
	})

	return io.EOF
}

type canonicalCancellationAfterHeadersServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*canonicalCancellationAfterHeadersServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.SendHeader(metadata.Pairs("received", "ok")); err != nil {
		return err
	}

	return grpcStatus.FromContextError(context.Canceled).Err()
}

type canonicalTopicFailureServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	cause error
}

func (s *canonicalTopicFailureServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}

	return grpcStatus.FromContextError(s.cause).Err()
}

func (s *canonicalTopicFailureServer) DescribeTopic(
	context.Context, *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	return nil, grpcStatus.FromContextError(s.cause).Err()
}

type topicStreamWithContext struct {
	grpc.ClientStream

	ctx context.Context //nolint:containedctx
}

func (s topicStreamWithContext) Context() context.Context {
	return s.ctx
}
