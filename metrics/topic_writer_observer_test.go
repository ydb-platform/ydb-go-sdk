package metrics

import (
	"context"
	"fmt"
	"io"
	"strings"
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
	"google.golang.org/grpc/stats"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterIgnoresUnrelatedRPCErrorInTrace(t *testing.T) {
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
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{stallFirstInit: true})
	var cancelRPC context.CancelFunc
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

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

func TestTopicWriterIgnoresWrappedCancellationOfGRPCChildContext(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{stallFirstInit: true})
	var cancelRPC context.CancelFunc
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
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

			return wrappedRecvErrorStream{ClientStream: stream}, nil
		}))),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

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
	require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

type wrappedRecvErrorStream struct {
	grpc.ClientStream
}

func (s wrappedRecvErrorStream) RecvMsg(msg any) error {
	if err := s.ClientStream.RecvMsg(msg); err != nil {
		return fmt.Errorf("wrapped receive: %w", err)
	}

	return nil
}

func TestTopicWriterIgnoresLocalGRPCTimeoutWhenStopping(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	release := make(chan struct{})
	defer close(release)
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &holdingTopicWriterServer{release: release})
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
		ydb.With(config.WithGrpcOptions(grpc.WithDefaultServiceConfig(`{
			"methodConfig": [{"name": [{"service": "Ydb.Topic.V1.TopicService", "method": "StreamWrite"}],
			                  "timeout": "0.2s"}]
		}`))),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(5*time.Second),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	err = writer.WaitInit(ctx)
	require.True(t, ydb.IsTransportError(err, grpcCodes.DeadlineExceeded), "WaitInit returned %v", err)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

type holdingTopicWriterServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	release <-chan struct{}
}

func (s *holdingTopicWriterServer) StreamWrite(Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	<-s.release

	return nil
}

func TestTopicWriterIgnoresLocalCancellationDuringGRPCRetryBackoff(t *testing.T) {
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
			ctx := t.Context()
			registry := newRecordingRegistry()
			server := &cancelTopicDescriptionServer{message: "context canceled", failFirst: tc.retryCode == "UNAVAILABLE"}
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			serviceConfig := fmt.Sprintf(`{
				"methodConfig": [{
					"name": [{"service": "Ydb.Topic.V1.TopicService", "method": "DescribeTopic"}],
					"timeout": %q,
					"retryPolicy": {"maxAttempts": 2, "initialBackoff": "5s", "maxBackoff": "5s",
					                "backoffMultiplier": 1, "retryableStatusCodes": [%q]}
				}]
			}`, tc.grpcTimeout, tc.retryCode)
			db, err := ydb.Open(ctx, dsn,
				WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
				ydb.With(config.WithGrpcOptions(grpc.WithDefaultServiceConfig(serviceConfig))),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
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
	ctx := t.Context()
	registry := newRecordingRegistry()
	server := &cancelTopicDescriptionServer{}
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	var nestedStatus atomic.Int32
	intercept := describeTopicOnFinish(grpcCodes.Canceled, func(ctx context.Context, code grpcCodes.Code) {
		nestedStatus.Store(int32(code))
		<-ctx.Done()
	})
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(intercept))),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), context.Canceled)
	require.EqualValues(t, 2, server.calls.Load())
	require.Equal(t, grpcCodes.Canceled, grpcCodes.Code(nestedStatus.Load()))
	requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
}

func TestTopicWriterKeepsLocalBackoffDeadlineAcrossNestedSameMethodCall(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	server := &cancelTopicDescriptionServer{failFirst: true}
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	var nestedStatus atomic.Int32
	intercept := describeTopicOnFinish(grpcCodes.DeadlineExceeded, func(_ context.Context, code grpcCodes.Code) {
		nestedStatus.Store(int32(code))
	})
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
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
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(5*time.Second),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.True(t, ydb.IsTransportError(writer.WaitInit(ctx), grpcCodes.DeadlineExceeded))
	require.EqualValues(t, 2, server.calls.Load())
	require.Equal(t, grpcCodes.Canceled, grpcCodes.Code(nestedStatus.Load()))
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func TestTopicWriterReportsObservedOperationStatusWhenSendReturnsEOF(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
	observed := make(chan struct{})
	release := make(chan struct{})
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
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
				stream, err := streamer(ctx, desc, cc, method, opts...)
				if err == nil && method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
					stream = eofAfterResponseStream{ClientStream: stream, observed: observed}
				}

				return stream, err
			}),
		)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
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
	registry := newRecordingRegistry()
	cancelSession := make(chan struct{})
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &cancellingTopicWriterTestServer{afterInit: cancelSession})
	observed := make(chan struct{})
	release := make(chan struct{})
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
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
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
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

func TestTopicWriterDoesNotReplaceInitEOFWithLaterTimeout(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
	finished := make(chan struct{})
	ready := make(chan struct{})
	close(ready)
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
		ydb.WithTraceDriver(trace.Driver{
			OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
				if info.Context.Err() != nil && grpcStatus.Code(info.Error) == grpcCodes.Canceled {
					close(finished)
				}
			},
		}),
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err == nil && method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				stream = cancelTopicInitStream{ClientStream: stream, done: ready, err: io.EOF}
			}

			return stream, err
		}))),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	var sentBeforeTimeout atomic.Bool
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterSentGRPCMessage: func(info trace.TopicWriterSentGRPCMessageInfo) {
				sentBeforeTimeout.Store((*info.Context).Err() == nil)
				<-finished
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.True(t, sentBeforeTimeout.Load())
	requireOnlyWriterSessionError(t, registry, db, "Unknown", "transport_error")
}

func TestTopicWriterKeepsEarlierRPCCancellationWhenConnectTimeoutFollows(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	server := &topicWriterTestServer{}
	server.failed.Store(true)
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	var cancelRPC context.CancelFunc
	var firstRPC, canceledBeforeTimeout atomic.Bool
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
		ydb.WithTraceDriver(trace.Driver{
			OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
				if info.Method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName && !firstRPC.Swap(true) {
					*info.Context, cancelRPC = context.WithCancel(*info.Context)
				}

				return nil
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
		topicoptions.WithWriterCheckRetryErrorFunction(func(
			topicoptions.CheckErrorRetryArgs,
		) topicoptions.CheckErrorRetryResult {
			return topicoptions.CheckErrorRetryDecisionRetry
		}),
		topicoptions.WithWriterTrace(trace.Topic{
			OnWriterSentGRPCMessage: func(trace.TopicWriterSentGRPCMessageInfo) {
				if cancelRPC != nil {
					cancelRPC()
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
	require.True(t, canceledBeforeTimeout.Load())
	const metric = "ydb.topic.writer.session.errors"
	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "Canceled", "error_type": "transport_error",
	}
	require.Equal(t, map[string]float64{registry.key(metric, labels): 1}, registry.series(metric))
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
	context.Context, *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	if s.calls.Add(1) == 1 && s.failFirst {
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
		const nestedPath = "diagnostics"
		request, describe := req.(*Ydb_Topic.DescribeTopicRequest)
		if !describe || request.GetPath() == nestedPath {
			return invoke(ctx, method, req, reply, cc, opts...)
		}
		finish := grpc.OnFinish(func(err error) {
			if grpcStatus.Code(err) != code || ctx.Err() != nil {
				return
			}
			nestedErr := cc.Invoke(ctx, method,
				&Ydb_Topic.DescribeTopicRequest{Path: nestedPath}, &Ydb_Topic.DescribeTopicResponse{})
			afterNested(ctx, grpcStatus.Code(nestedErr))
		})

		return invoke(ctx, method, req, reply, cc, append([]grpc.CallOption{finish}, opts...)...)
	}
}

type writerRPCStats struct {
	onEnd     func(context.Context, error)
	onPayload func(any)
}

func (writerRPCStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (writerRPCStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (writerRPCStats) HandleConn(context.Context, stats.ConnStats)                       {}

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
	}
}
