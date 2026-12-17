package metrics

import (
	"context"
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

func TestTopicWriterReportsCancellationObservedBeforeConnectTimeout(t *testing.T) {
	for _, tc := range []struct {
		name        string
		directWrite bool
	}{
		{name: "DescribeTopic finish callback", directWrite: true},
		{name: "StreamWrite stats end"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &cancelTopicDescriptionServer{})
			var observed atomic.Bool
			waitForTimeout := func(ctx context.Context, err error) {
				if grpcStatus.Code(err) == grpcCodes.Canceled && ctx.Err() == nil {
					observed.Store(true)
					<-ctx.Done()
				}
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
					grpc.WithStatsHandler(writerRPCStats{onEnd: waitForTimeout}),
				)))
			}
			db, err := ydb.Open(ctx, dsn, driverOptions...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			writer, err := db.Topic().StartWriter("orders", writerOptions...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.Error(t, writer.WaitInit(ctx))
			require.True(t, observed.Load(), "gRPC callback received server cancellation before the connect timeout")
			requireOnlyWriterSessionError(t, registry, db, "Canceled", "transport_error")
		})
	}
}

func TestTopicWriterReportsObservedOperationStatusWhenSendReturnsEOF(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
	observed := make(chan struct{})
	db, err := ydb.Open(ctx, dsn,
		WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
		ydb.WithTraceDriver(trace.Driver{
			OnConnStreamRecvMsg: func(
				info trace.DriverConnStreamRecvMsgStartInfo,
			) func(trace.DriverConnStreamRecvMsgDoneInfo) {
				return func(result trace.DriverConnStreamRecvMsgDoneInfo) {
					if ydb.IsOperationError(result.Error, Ydb.StatusIds_UNAVAILABLE) {
						close(observed)
						<-(*info.Context).Done()
					}
				}
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("first")}))
	xtest.WaitChannelClosed(t, observed)
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("second")}))
	require.ErrorIs(t, writer.Flush(ctx), io.EOF)
	requireOnlyWriterSessionError(t, registry, db, "UNAVAILABLE", "ydb_error")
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
}

func (*cancelTopicDescriptionServer) DescribeTopic(
	context.Context, *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	return nil, grpcStatus.Error(grpcCodes.Canceled, "server cancelled DescribeTopic")
}

type writerRPCStats struct {
	onEnd func(context.Context, error)
}

func (writerRPCStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context { return ctx }

func (writerRPCStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context { return ctx }
func (writerRPCStats) HandleConn(context.Context, stats.ConnStats)                       {}

func (s writerRPCStats) HandleRPC(ctx context.Context, ev stats.RPCStats) {
	if end, ok := ev.(*stats.End); ok {
		s.onEnd(ctx, end.Error)
	}
}
