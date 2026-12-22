package metrics

import (
	"context"
	"errors"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritetest"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topiclistener"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicSessionErrorsUseDriverLabels(t *testing.T) {
	const listenerName = "orders-listener"
	ctx := t.Context()
	registries := []*recordingRegistry{newRecordingRegistry(), newRecordingRegistry()}
	var opts []ydb.Option
	for _, registry := range registries {
		opts = append(opts, WithTraces(recordingConfig{registry: registry, details: trace.TopicListenerStreamEvents}))
	}
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicDeniedServer{})
	parent, err := ydb.Open(ctx, dsn, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = parent.Close(context.Background()) })
	child, err := parent.With(ctx, ydb.With(config.WithDatabase("/child")))
	require.NoError(t, err)
	other, err := ydb.Open(ctx, strings.TrimSuffix(dsn, "/local")+"/other", opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = other.Close(context.Background()) })

	for _, db := range []*ydb.Driver{parent, child, other} {
		listener, err := db.Topic().StartListener("workers", topiclistener.BaseHandler{}, topicoptions.ReadTopic("orders"),
			topicoptions.WithListenerReaderName(listenerName),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = listener.Close(context.Background()) })
		require.Error(t, listener.WaitStop(ctx))

		for i, registry := range registries {
			got := topicSessionErrorValue(registry, db, listenerName, "stop", grpcCodes.PermissionDenied)
			require.Equalf(t, float64(1), got, "registry %d, database %s", i+1, db.Name())
		}
	}
}

func TestListenerSessionErrorsFollowDetailChanges(t *testing.T) {
	ctx := t.Context()
	var details atomicDetails
	registry := newRecordingRegistry()
	server := &topicDeniedServer{denyAfterInit: make(chan struct{})}
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{registry: registry, details: &details}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	listener, err := db.Topic().StartListener("workers", topiclistener.BaseHandler{}, topicoptions.ReadTopic("orders"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = listener.Close(context.Background()) })
	require.NoError(t, listener.WaitInit(ctx))

	details.Store(uint64(trace.TopicListenerStreamEvents))
	close(server.denyAfterInit)
	require.Equal(t, grpcCodes.PermissionDenied, grpcStatus.Code(listener.WaitStop(ctx)))
	require.Equal(t, float64(1), topicSessionErrorValue(registry, db, "default", "stop", grpcCodes.PermissionDenied))
}

func TestTopicPullReaderReturnsTerminalErrorWithoutCountingIt(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	server := &topicDeniedServer{denyAfterInit: make(chan struct{})}
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{registry: registry, details: trace.DetailsAll}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })
	require.NoError(t, reader.WaitInit(ctx))
	close(server.denyAfterInit)

	_, err = reader.ReadMessage(ctx)
	require.Equal(t, grpcCodes.PermissionDenied, grpcStatus.Code(err))
	require.NoError(t, reader.Close(ctx))
	require.Empty(t, registry.series("ydb.topic.reader.session.errors"))
}

func TestTopicWriterCountersUseDriverLabels(t *testing.T) {
	for _, tc := range []struct {
		name        string
		writerMode  []topicoptions.WriterOption
		wantMetrics bool
	}{
		{name: "single writer", wantMetrics: true},
		{
			name: "direct writer", wantMetrics: true,
			writerMode: []topicoptions.WriterOption{topicoptions.WithWriterDirectWrite(true)},
		},
		{name: "multiwriter", writerMode: []topicoptions.WriterOption{topicoptions.WithWriteToManyPartitions()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			const payload = "payload"
			ctx := t.Context()
			registry := newRecordingRegistry()
			// The server already stored the first message before the session failed.
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{failFirstWrite: true, skipSeqNo: 1})
			db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
				registry: registry, details: trace.TopicWriterStreamEvents | trace.TopicWriterStreamLifeCycleEvents,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })

			opts := append(tc.writerMode, topicoptions.WithWriterName("billing"), topicoptions.WithWriterWaitServerAck(true))
			const messages = 3
			counted := make(chan struct{})
			if tc.wantMetrics {
				var matched atomic.Int64
				opts = append(opts, topicoptions.WithWriterTrace(trace.Topic{
					OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) {
						if matched.Add(int64(info.MessagesCount)) == messages {
							close(counted)
						}
					},
				}))
			}
			writer, err := db.Topic().StartWriter("orders", opts...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			for range messages {
				require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader(payload)}))
			}
			require.NoError(t, writer.Close(ctx))

			if !tc.wantMetrics {
				requireNoTopicWriterCounters(t, registry)

				return
			}
			xtest.WaitChannelClosed(t, counted)
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "billing",
			}
			require.Equal(t, float64(3), registry.value("ydb.topic.writer.sending.messages", labels))
			require.Equal(t, float64(3*len(payload)), registry.value("ydb.topic.writer.sending.bytes", labels))
			require.Equal(t, float64(3), registry.value("ydb.topic.writer.written.messages", labels))
			require.Len(t, registry.series("ydb.topic.writer.session.errors"), 1)
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", topicLabels(labels,
				"retry_decision", "retry", "status_code", "UNAVAILABLE", "error_type", "ydb_error")))
		})
	}
}

func TestTransactionalTopicWriterCountsAcknowledgementBeforeRollback(t *testing.T) {
	for _, tc := range []struct {
		name        string
		options     []topicoptions.WriterOption
		wantMetrics bool
	}{
		{name: "single writer", wantMetrics: true},
		{name: "multiwriter", options: []topicoptions.WriterOption{topicoptions.WithWriteToManyPartitions()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			transaction := &topicTestTransaction{Identifier: tx.ID("test-transaction")}
			server := &topicWriterTestServer{transaction: transaction}
			registry := newRecordingRegistry()
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
				registry: registry, details: trace.TopicWriterStreamEvents | trace.TopicWriterStreamLifeCycleEvents,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })

			counted := make(chan struct{})
			publishMetric := sync.OnceFunc(func() { close(counted) })
			opts := append(tc.options, topicoptions.WithWriterWaitServerAck(true))
			if tc.wantMetrics {
				opts = append(opts,
					topicoptions.WithWriterName("billing"),
					topicoptions.WithWriterTrace(trace.Topic{
						OnWriterWrittenMessages: func(trace.TopicWriterWrittenMessagesInfo) { publishMetric() },
					}),
				)
			}
			writer, err := db.Topic().StartTransactionalWriter(transaction, "orders", opts...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = transaction.Rollback(context.Background()) })
			const payload = "payload"
			require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader(payload)}))
			if !tc.wantMetrics {
				require.NoError(t, transaction.Rollback(ctx))
				requireNoTopicWriterCounters(t, registry)

				return
			}
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "billing",
			}
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.sending.messages", labels))
			require.Equal(t, float64(len(payload)), registry.value("ydb.topic.writer.sending.bytes", labels))
			xtest.WaitChannelClosed(t, counted)
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.written.messages", labels))
			require.NoError(t, transaction.Rollback(ctx))
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.written.messages", labels))
		})
	}
}

func TestTransactionalTopicWriterSessionErrorScope(t *testing.T) {
	for _, tc := range []struct {
		name        string
		options     []topicoptions.WriterOption
		wantMetrics bool
	}{
		{name: "single writer", wantMetrics: true},
		{name: "multiwriter", options: []topicoptions.WriterOption{topicoptions.WithWriteToManyPartitions()}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			transaction := &topicTestTransaction{Identifier: tx.ID("test-transaction")}
			registry := newRecordingRegistry()
			server := &topicWriterTestServer{initFailure: Ydb.StatusIds_UNAUTHORIZED}
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
				registry: registry, details: trace.TopicWriterStreamEvents | trace.TopicWriterStreamLifeCycleEvents,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			writer, err := db.Topic().StartTransactionalWriter(transaction, "orders", tc.options...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = transaction.Rollback(context.Background()) })

			err = writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("payload")})
			require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "write returned %v", err)
			if !tc.wantMetrics {
				requireNoTopicWriterCounters(t, registry)

				return
			}
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
				"retry_decision": "stop", "status_code": "UNAUTHORIZED", "error_type": "ydb_error",
			}
			require.Len(t, registry.series("ydb.topic.writer.session.errors"), 1)
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
		})
	}
}

func TestTopicWriterSessionErrorWhenInitTimesOut(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{stallFirstInit: true})
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
		registry: registry, details: trace.TopicWriterStreamLifeCycleEvents,
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterConnectTimeout(time.Second))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "DeadlineExceeded", "error_type": "transport_error",
	}
	require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
}

func TestTopicWriterSessionErrorWhenInitSendTimesOut(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name         string
		stop         bool
		grpcCanceled bool
		direct       bool
	}{
		{name: "EOF triggers a retry after the deadline"},
		{name: "gRPC cancellation during local stop", grpcCanceled: true, stop: true},
		{name: "direct probe stops after EOF", direct: true, stop: true},
		{name: "direct probe retries after gRPC cancellation", direct: true, grpcCanceled: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			registry := newRecordingRegistry()
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
			var blockFirstSend atomic.Bool
			sendErr := io.EOF
			if tc.grpcCanceled {
				sendErr = grpcStatus.Error(grpcCodes.Canceled, "initialization cancelled")
			}
			db, err := ydb.Open(ctx, dsn,
				WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
				ydb.With(config.WithGrpcOptions(
					grpc.WithChainStreamInterceptor(cancelFirstTopicInitSend(&blockFirstSend, sendErr)),
				)),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			opts := []topicoptions.WriterOption{topicoptions.WithWriterConnectTimeout(200 * time.Millisecond)}
			if tc.stop {
				opts = append(opts, topicoptions.WithWriterStartTimeout(-1))
			}
			if tc.direct {
				opts = append(opts, topicoptions.WithWriterDirectWrite(true))
			}
			blockFirstSend.Store(true)
			writer, err := db.Topic().StartWriter("orders", opts...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			if tc.stop {
				if tc.grpcCanceled {
					require.True(t, xerrors.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
				} else {
					require.ErrorIs(t, err, io.EOF)
				}
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))

				return
			}
			require.NoError(t, err)
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
				"retry_decision": "retry", "status_code": "DeadlineExceeded", "error_type": "transport_error",
			}
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
		})
	}
}

func TestTopicWriterReportsGRPCCancellationBeforeLocalTimeout(t *testing.T) {
	t.Parallel()

	const (
		closeSend = iota
		writerSendTrace
		driverSendTrace
		driverFinishTrace
		defaultFinishCallback
	)
	for _, tc := range []struct {
		name   string
		delay  int
		direct bool
	}{
		{name: "timer expires during cleanup", delay: closeSend},
		{name: "interceptor error followed by deadline in writer send trace", delay: writerSendTrace},
		{name: "interceptor error followed by deadline in driver send trace", delay: driverSendTrace},
		{name: "timer expires in the stream finish trace", delay: driverFinishTrace},
		{name: "timer expires in the direct probe finish trace", delay: driverFinishTrace, direct: true},
		{name: "timer expires in the default gRPC finish callback", delay: defaultFinishCallback},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			var server Ydb_Topic_V1.TopicServiceServer = &cancellingTopicWriterTestServer{}
			if tc.delay == writerSendTrace || tc.delay == driverSendTrace {
				server = &topicWriterTestServer{}
			}
			registry := newRecordingRegistry()
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			var canceledBeforeTimeout atomic.Bool
			observeCancellation := func(ctx context.Context, err error) bool {
				cancelled := xerrors.IsTransportError(err, grpcCodes.Canceled) && ctx.Err() == nil
				if cancelled {
					canceledBeforeTimeout.Store(true)
				}

				return cancelled
			}
			driverOptions := []ydb.Option{
				WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
			}
			var writerTrace trace.Topic
			if tc.delay == writerSendTrace || tc.delay == driverSendTrace {
				driverOptions = append(driverOptions, ydb.With(config.WithGrpcOptions(
					grpc.WithChainStreamInterceptor(cancelTopicInitDuringSend),
				)))
			}
			switch tc.delay {
			case driverSendTrace:
				driverOptions = append(driverOptions, ydb.WithTraceDriver(trace.Driver{
					OnConnStreamSendMsg: func(
						info trace.DriverConnStreamSendMsgStartInfo,
					) func(trace.DriverConnStreamSendMsgDoneInfo) {
						return func(result trace.DriverConnStreamSendMsgDoneInfo) {
							if observeCancellation(*info.Context, result.Error) {
								<-(*info.Context).Done()
							}
						}
					},
				}))
			case writerSendTrace:
				writerTrace.OnWriterSentGRPCMessage = func(info trace.TopicWriterSentGRPCMessageInfo) {
					if observeCancellation(*info.Context, info.Error) {
						<-(*info.Context).Done()
					}
				}
			case driverFinishTrace:
				driverOptions = append(driverOptions, ydb.WithTraceDriver(trace.Driver{
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						if observeCancellation(info.Context, info.Error) {
							<-info.Context.Done()
						}
					},
				}))
			case defaultFinishCallback:
				var request atomic.Pointer[context.Context]
				driverOptions = append(driverOptions,
					ydb.WithTraceDriver(trace.Driver{
						OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
							streamCtx := *info.Context
							request.Store(&streamCtx)

							return nil
						},
					}),
					ydb.With(config.WithGrpcOptions(grpc.WithDefaultCallOptions(grpc.OnFinish(func(err error) {
						if streamCtx := request.Load(); streamCtx != nil && observeCancellation(*streamCtx, err) {
							<-(*streamCtx).Done()
						}
					})))),
				)
			case closeSend:
				driverOptions = append(driverOptions, ydb.WithTraceDriver(trace.Driver{
					OnConnStreamCloseSend: func(
						info trace.DriverConnStreamCloseSendStartInfo,
					) func(trace.DriverConnStreamCloseSendDoneInfo) {
						<-(*info.Context).Done()

						return nil
					},
				}))
				writerTrace.OnWriterReceiveGRPCMessage = func(info trace.TopicWriterReceiveGRPCMessageInfo) {
					observeCancellation(*info.Context, info.Error)
				}
			}
			db, err := ydb.Open(ctx, dsn, driverOptions...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterConnectTimeout(400*time.Millisecond),
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterTrace(writerTrace),
				topicoptions.WithWriterDirectWrite(tc.direct),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, xerrors.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
			require.True(t, canceledBeforeTimeout.Load())
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
				"retry_decision": "stop", "status_code": "Canceled", "error_type": "transport_error",
			}
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
		})
	}
}

func TestTopicWriterReportsObservedCancellationWhenStreamOpenFails(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name        string
		direct      bool
		returnError bool
		timeOutSend bool
	}{
		{name: "first send sees EOF"},
		{name: "direct probe first send sees EOF", direct: true},
		{name: "direct probe opener returns an error after the deadline", direct: true, returnError: true},
		{name: "first send sees local cancellation", timeOutSend: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			registry := newRecordingRegistry()
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &cancellingTopicWriterTestServer{beforeInit: true})
			sendErr := grpcStatus.Error(grpcCodes.Canceled, "local init send cancellation")
			var observed atomic.Bool
			db, err := ydb.Open(ctx, dsn,
				WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
				ydb.WithTraceDriver(trace.Driver{
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						if info.Context.Err() == nil && grpcStatus.Code(info.Error) == grpcCodes.Canceled {
							observed.Store(true)
							if tc.returnError {
								<-info.Context.Done()
							}
						}
					},
				}),
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					stream, err := streamer(ctx, desc, cc, method, opts...)
					if err != nil || !strings.HasSuffix(method, "/StreamWrite") {
						return stream, err
					}
					if tc.returnError {
						return nil, stream.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
					}
					_, _ = stream.Header()
					if tc.timeOutSend {
						stream = cancelTopicInitStream{ClientStream: stream, done: ctx.Done(), err: sendErr}
					}

					return stream, nil
				}))),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterConnectTimeout(600*time.Millisecond),
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterDirectWrite(tc.direct),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			switch {
			case tc.returnError:
				require.ErrorIs(t, err, context.Canceled)
			case tc.timeOutSend:
				require.ErrorIs(t, err, sendErr)
			default:
				require.ErrorIs(t, err, io.EOF)
			}
			require.True(t, observed.Load())
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
				"retry_decision": "stop", "status_code": "Canceled", "error_type": "transport_error",
			}
			require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
		})
	}
}

func TestTopicWriterReportsObservedStatusWhenActiveSendReturnsEOF(t *testing.T) {
	for _, tc := range []struct {
		name, decision string
		direct         bool
	}{
		{name: "stop", decision: "stop"},
		{name: "retry", decision: "retry"},
		{name: "direct stop", decision: "stop", direct: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			cancelSession := make(chan struct{})
			server := &cancellingTopicWriterTestServer{afterInit: cancelSession}
			opts := []topicoptions.WriterOption{topicoptions.WithWriterWaitServerAck(true)}
			if tc.direct {
				opts = append(opts, topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true))
			}
			decision := tc.decision
			if decision == "retry" {
				server.first.Store(&topicWriterTestServer{initFailure: Ydb.StatusIds_UNAVAILABLE})
				server.next = &topicWriterTestServer{}
				opts = append(opts, topicoptions.WithWriterCheckRetryErrorFunction(
					func(args topicoptions.CheckErrorRetryArgs) topicoptions.CheckErrorRetryResult {
						if errors.Is(args.Error, io.EOF) || ydb.IsOperationError(args.Error, Ydb.StatusIds_UNAVAILABLE) {
							return topicoptions.CheckErrorRetryDecisionRetry
						}

						return topicoptions.CheckErrorRetryDecisionStop
					},
				))
			} else {
				opts = append(opts, topicoptions.WithWriterStartTimeout(-1))
			}
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			observed := make(chan struct{})
			db, err := ydb.Open(ctx, dsn,
				WithTraces(recordingConfig{registry: registry, details: trace.TopicWriterStreamLifeCycleEvents}),
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						md, _ := metadata.FromOutgoingContext(ctx)
						md.Set(meta.HeaderDatabase, "/local/")
						ctx = metadata.NewOutgoingContext(ctx, md)
					}

					return streamer(ctx, desc, cc, method, opts...)
				}))),
				ydb.WithTraceDriver(trace.Driver{
					OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
						if info.Context.Err() == nil && grpcStatus.Code(info.Error) == grpcCodes.PermissionDenied {
							close(observed)
							<-info.Context.Done()
						}
					},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			writer, err := db.Topic().StartWriter("orders", opts...)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })
			require.NoError(t, writer.WaitInit(ctx))

			close(cancelSession)
			xtest.WaitChannelClosed(t, observed)
			err = writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")})
			if decision == "retry" {
				require.NoError(t, err)
			} else {
				require.ErrorIs(t, err, io.EOF)
			}
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
				"retry_decision": decision, "status_code": "PermissionDenied", "error_type": "transport_error",
			}
			const metric = "ydb.topic.writer.session.errors"
			want := map[string]float64{registry.key(metric, labels): 1}
			if decision == "retry" {
				first := topicLabels(labels, "status_code", "UNAVAILABLE", "error_type", "ydb_error")
				want[registry.key(metric, first)] = 1
			}
			require.Equal(t, want, registry.series(metric))
		})
	}
}

func TestTopicWriterSessionErrorsFollowDetailChanges(t *testing.T) {
	ctx := t.Context()
	var details atomicDetails
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{failFirstWrite: true})
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{registry: registry, details: &details}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterWaitServerAck(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	details.Store(uint64(trace.TopicWriterStreamLifeCycleEvents))
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("payload")}))
	require.NoError(t, writer.Close(ctx))

	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "UNAVAILABLE", "error_type": "ydb_error",
	}
	require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
	require.Empty(t, registry.series("ydb.topic.writer.sending.messages"))
	require.Empty(t, registry.series("ydb.topic.writer.sending.bytes"))
	require.Empty(t, registry.series("ydb.topic.writer.written.messages"))
}

func TestWithTracesSelectsTopicDescriptorRegistry(t *testing.T) {
	type rootConfig struct {
		Config
		RegistryWithDescriptors
	}

	const name = "ydb.topic.reader.session.errors"
	details := trace.TopicListenerStreamEvents

	t.Run("reader and writer prefer their own descriptor registries", func(t *testing.T) {
		reader := topicTestDescriptors{newTopicTestConfig(&details)}
		writer := topicTestDescriptors{newTopicTestConfig(&details)}
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scopes := topicTestScopes{Config: newTopicTestConfig(&details), reader: reader, writer: writer}
		WithTraces(rootConfig{Config: scopes, RegistryWithDescriptors: root})

		require.Empty(t, root.vectors)
		require.Len(t, writer.vectors, 4)
		require.Len(t, reader.vectors, 4)
		for name := range writer.vectors {
			require.True(t, strings.HasPrefix(name, "ydb.topic.writer."), name)
		}
		for name := range reader.vectors {
			require.True(t, strings.HasPrefix(name, "ydb.topic.reader."), name)
		}
	})

	t.Run("root descriptors with legacy scopes", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		WithTraces(rootConfig{Config: newTopicTestConfig(&details), RegistryWithDescriptors: root})
		require.Len(t, root.vectors, 8)
		require.Contains(t, root.vectors, name)
		require.Equal(t, "{error}", root.vectors[name].unit)
	})

	t.Run("only writer falls back to root descriptors", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		reader := topicTestDescriptors{newTopicTestConfig(&details)}
		writer := newTopicTestConfig(&details)
		scopes := topicTestScopes{Config: newTopicTestConfig(&details), reader: reader, writer: writer}
		WithTraces(rootConfig{Config: scopes, RegistryWithDescriptors: root})

		require.Empty(t, writer.vectors)
		require.Len(t, root.vectors, 4)
		require.Len(t, reader.vectors, 4)
		require.Contains(t, reader.vectors, name)
		const writerErrors = "ydb.topic.writer.session.errors"
		require.Contains(t, root.vectors, writerErrors)
		require.Contains(t, root.vectors[writerErrors].names, "writer.name")
		require.Contains(t, root.vectors[writerErrors].names, "error.type")
	})
}

func TestTopicCounterRegistryContract(t *testing.T) {
	for _, tc := range []struct {
		name              string
		readerDescriptors bool
		writerDescriptors bool
	}{
		{name: "descriptor reader and legacy writer", readerDescriptors: true},
		{name: "legacy reader and descriptor writer", writerDescriptors: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			readerEvents := trace.TopicReaderMessageEvents | trace.TopicListenerStreamEvents
			writerEvents := trace.TopicWriterStreamEvents | trace.TopicWriterStreamLifeCycleEvents
			reader := newTopicTestConfig(&readerEvents)
			writer := newTopicTestConfig(&writerEvents)
			scopes := topicTestScopes{
				Config: reader,
				reader: reader.withDescriptors(tc.readerDescriptors),
				writer: writer.withDescriptors(tc.writerDescriptors),
			}
			tr := topic(scopes, nil).bind(topicTestDriver("a/../db"))
			readerContract := topicRegistryContract{config: reader, trace: &tr, descriptors: tc.readerDescriptors}
			writerContract := topicRegistryContract{config: writer, trace: &tr, descriptors: tc.writerDescriptors}
			t.Run("reader and listener", readerContract.testReader)
			t.Run("writer", writerContract.testWriter)

			t.Run("independent detail masks", func(t *testing.T) {
				record := func() {
					gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{}, "orders", 1)
					gtrace.TopicOnWriterWrittenMessages(&tr, trace.TopicWriterInfo{Topic: "orders"}, 1)
				}
				readerBefore, writerBefore := reader.calls(), writer.calls()
				readerEvents = 0
				record()
				require.Equal(t, readerBefore, reader.calls())
				writerAfter := writer.calls()
				require.NotEqual(t, writerBefore, writerAfter)

				readerEvents, writerEvents = trace.TopicReaderMessageEvents, 0
				record()
				require.NotEqual(t, readerBefore, reader.calls())
				require.Equal(t, writerAfter, writer.calls())
			})
		})
	}
}

func TestWriterAcceptedBatchUsesOneDetailMask(t *testing.T) {
	var details atomicDetails
	details.Store(uint64(trace.TopicWriterStreamEvents))
	var messages, bytes topicTestCounter
	vectors := topicCounterVectors{
		writer: topicMetricScope{config: recordingConfig{details: &details}},
		sending: topicTestCounterVec(func(map[string]string) Counter {
			// Disable volume metrics while the first batch is being recorded.
			details.Store(0)

			return &messages
		}),
		sendingBytes: topicTestCounterVec(func(map[string]string) Counter { return &bytes }),
	}
	tr := vectors.bind(topicTestDriver("/db"))
	writer := trace.TopicWriterInfo{Topic: "orders"}
	gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 42)
	gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 2, 84)
	require.Equal(t, []int64{1}, messages.adds)
	require.Equal(t, []int64{42}, bytes.adds)
}

func TestTopicCounterDetails(t *testing.T) {
	const (
		readerPrefix = "custom_ydb_topic_reader_"
		writerPrefix = "custom_ydb_topic_writer_"
	)
	var details trace.Details
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil).bind(topicTestDriver(""))

	for _, tc := range []struct {
		name                         string
		details                      trace.Details
		pullMessages, listener       bool
		writerMessages, writerErrors bool
	}{
		{"disabled", trace.TopicReaderCustomerEvents, false, false, false, false},
		{"pull messages", trace.TopicReaderMessageEvents, true, false, false, false},
		{"pull stream events", trace.TopicReaderStreamEvents, false, false, false, false},
		{"listener", trace.TopicListenerStreamEvents, false, true, false, false},
		{"writer messages", trace.TopicWriterStreamEvents, false, false, true, false},
		{"writer errors", trace.TopicWriterStreamLifeCycleEvents, false, false, false, true},
		{"all", trace.DetailsAll, true, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details = tc.details
			for _, listener := range []bool{false, true} {
				messages := tc.pullMessages
				if listener {
					messages = tc.listener
				}
				before := cfg.calls()
				reader := trace.TopicReaderInfo{Listener: listener}
				gtrace.TopicOnReaderReceivedMessages(&tr, reader, "/orders", 1)
				gtrace.TopicOnReaderDeliveredMessages(&tr, reader, "/orders", 1)
				gtrace.TopicOnReaderReceivedBytes(&tr, reader, 1)
				gtrace.TopicOnReaderSessionError(&tr, reader, false, errors.New("failure"))
				after := cfg.calls()
				for _, name := range []string{
					readerPrefix + "received_messages", readerPrefix + "delivered_messages", readerPrefix + "received_bytes",
				} {
					require.Equal(t, messages, after[name] > before[name], name)
				}
				name := readerPrefix + "session_errors"
				require.Equal(t, listener && tc.listener, after[name] > before[name], name)
			}
			before := cfg.calls()
			writer := trace.TopicWriterInfo{Topic: "/orders"}
			gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 1)
			gtrace.TopicOnWriterWrittenMessages(&tr, writer, 1)
			gtrace.TopicOnWriterSessionError(&tr, writer, false, errors.New("failure"))
			after := cfg.calls()
			for _, name := range []string{
				writerPrefix + "sending_messages", writerPrefix + "sending_bytes", writerPrefix + "written_messages",
			} {
				require.Equal(t, tc.writerMessages, after[name] > before[name], name)
			}
			name := writerPrefix + "session_errors"
			require.Equal(t, tc.writerErrors, after[name] > before[name], name)
		})
	}
}

func TestTopicDriversShareVectorsAndBindSeparateLabels(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	vectors := topic(cfg, nil)
	first := vectors.bind(topicTestDriver("/first"))
	second := vectors.bind(topicTestDriver("/second"))
	require.Len(t, cfg.vectors, 8)
	for name, vec := range cfg.vectors {
		require.Equal(t, 1, vec.registrations, name)
	}
	v := cfg.vectors["custom_ydb_topic_reader_received_bytes"]
	reader := trace.TopicReaderInfo{}
	gtrace.TopicOnReaderReceivedBytes(&first, reader, 100)
	gtrace.TopicOnReaderReceivedBytes(&second, reader, 250)
	gtrace.TopicOnReaderReceivedBytes(&first, reader, 50)
	labels := map[string]string{"endpoint": "node:2135", "consumer": "", "reader_name": "default"}
	require.Equal(t, []*topicTestCounter{
		{labels: topicLabels(labels, "database", "/first"), adds: []int64{100, 50}},
		{labels: topicLabels(labels, "database", "/second"), adds: []int64{250}},
	}, v.counters)

	writer := trace.TopicWriterInfo{Topic: "orders"}
	gtrace.TopicOnWriterAcceptedMessages(&first, writer, 2, 20)
	gtrace.TopicOnWriterAcceptedMessages(&second, writer, 3, 30)
	gtrace.TopicOnWriterWrittenMessages(&first, writer, 1)
	gtrace.TopicOnWriterWrittenMessages(&second, writer, 2)

	writerLabels := map[string]string{"endpoint": "node:2135", "writer_name": "default"}
	for _, tc := range []struct {
		metric        string
		first, second int64
	}{
		{"sending_messages", 2, 3},
		{"sending_bytes", 20, 30},
		{"written_messages", 1, 2},
	} {
		require.Equal(t, []*topicTestCounter{
			{labels: topicLabels(writerLabels, "database", "/first", "topic", "/first/orders"), adds: []int64{tc.first}},
			{labels: topicLabels(writerLabels, "database", "/second", "topic", "/second/orders"), adds: []int64{tc.second}},
		}, cfg.vectors["custom_ydb_topic_writer_"+tc.metric].counters, tc.metric)
	}
}

func TestTopicMessageCountersBindOncePerSeries(t *testing.T) {
	details := trace.TopicReaderMessageEvents | trace.TopicListenerStreamEvents
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil).bind(topicTestDriver(""))
	v := cfg.vectors["custom_ydb_topic_reader_received_messages"]
	gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{}, "/a", 1)
	gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{ReaderName: "default"}, "/a", 2)
	gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{Listener: true}, "/a", 3)
	gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{}, "/b", 4)
	gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{Consumer: "workers"}, "/a", 5)
	gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{ReaderName: "orders"}, "/a", 6)

	labels := map[string]string{"endpoint": "node:2135", "database": "", "consumer": "", "reader_name": "default"}
	require.Equal(t, []*topicTestCounter{
		{labels: topicLabels(labels, "topic", "/a"), adds: []int64{1, 2, 3}},
		{labels: topicLabels(labels, "topic", "/b"), adds: []int64{4}},
		{labels: topicLabels(labels, "topic", "/a", "consumer", "workers"), adds: []int64{5}},
		{labels: topicLabels(labels, "topic", "/a", "reader_name", "orders"), adds: []int64{6}},
	}, v.counters)
}

func TestWriterCountersShareBindingsForEquivalentTopicPaths(t *testing.T) {
	for _, tc := range []struct {
		database string
		topics   []string
		label    string
	}{
		{"/db", []string{"orders", "/db/orders", "./orders", "../db/orders"}, "/db/orders"},
		{"/db", []string{"../orders", "/orders"}, "/orders"},
		{"/", []string{"orders", "/orders"}, "/orders"},
		{"/db", []string{".", "/db", "/db/."}, "/db"},
		{"/db", []string{""}, ""},
		{"", []string{"orders", "./orders"}, "orders"},
		{"", []string{"/orders", "//orders/"}, "/orders"},
	} {
		t.Run(tc.database+" "+tc.label, func(t *testing.T) {
			details := trace.TopicWriterStreamEvents
			cfg := newTopicTestConfig(&details)
			tr := topic(cfg, nil).bind(topicTestDriver(tc.database))
			for _, topic := range tc.topics {
				for _, name := range []string{"", "default"} {
					writer := trace.TopicWriterInfo{Topic: topic, WriterName: name}
					gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 3)
					gtrace.TopicOnWriterWrittenMessages(&tr, writer, 1)
				}
			}
			for _, metric := range []string{"sending_messages", "sending_bytes", "written_messages"} {
				vec := cfg.vectors["custom_ydb_topic_writer_"+metric]
				require.Len(t, vec.counters, 1, metric)
				counter := vec.counters[0]
				require.Equal(t, tc.label, counter.labels[topicPathLabel], metric)
				require.Equal(t, "default", counter.labels["writer_name"], metric)
				require.Len(t, counter.adds, 2*len(tc.topics), metric)
			}
		})
	}
}

func TestTopicCounterCacheKeepsBindingsWhenFull(t *testing.T) {
	const topics = topicCounterCacheLimit + 1
	details := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil).bind(topicTestDriver(""))
	for _, count := range []int{1, 2} {
		for i := range topics {
			gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{}, strconv.Itoa(i), count)
		}
	}

	vec := cfg.vectors["custom_ydb_topic_reader_received_messages"]
	bindingsByTopic := map[string][][]int64{}
	for _, counter := range vec.counters {
		name := counter.labels["topic"]
		bindingsByTopic[name] = append(bindingsByTopic[name], counter.adds)
	}
	require.Len(t, bindingsByTopic, topics)
	for i := range topicCounterCacheLimit {
		require.Equal(t, [][]int64{{1, 2}}, bindingsByTopic[strconv.Itoa(i)], "cached topic %d", i)
	}
	require.Equal(t, [][]int64{{1}, {2}}, bindingsByTopic[strconv.Itoa(topicCounterCacheLimit)], "overflow topic")
}

func TestTopicCounterAddCapabilities(t *testing.T) {
	var incOnly topicTestIncCounter
	var batched topicTestFloatCounter
	counters := map[string]Counter{"/inc": &incOnly, "/float": &batched}
	bindings := map[string]int{}
	vectors := topicCounterVectors{
		reader: topicMetricScope{config: recordingConfig{details: trace.TopicReaderMessageEvents}},
		received: topicTestCounterVec(func(labels map[string]string) Counter {
			topic := labels["topic"]
			bindings[topic]++

			return counters[topic]
		}),
	}
	tr := vectors.bind(topicTestDriver(""))
	for _, count := range []int{1, 2048} {
		for _, topic := range []string{"/inc", "/float", "/nil"} {
			gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{}, topic, count)
		}
	}
	require.Equal(t, []float64{1, 2048}, batched.adds)
	require.Zero(t, batched.incs)
	require.Zero(t, incOnly.incs)
	require.Equal(t, map[string]int{"/inc": 1, "/float": 1, "/nil": 2}, bindings)
}

func TestTopicSessionErrorLabels(t *testing.T) {
	deadline := xerrors.WithStackTrace(grpcStatus.Error(grpcCodes.DeadlineExceeded, "timed out"))
	serverUnknown := grpcStatus.Error(grpcCodes.Unknown, "server failure")
	serverCanceled := grpcStatus.Error(grpcCodes.Canceled, "canceled")
	localCanceled := xerrors.Transport(context.Canceled)
	denied := grpcStatus.Error(grpcCodes.PermissionDenied, "access revoked")
	unauthorized := xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAUTHORIZED))
	for _, tc := range []struct {
		err               error
		status, errorType string
	}{
		{deadline, "DeadlineExceeded", "transport_error"},
		{xerrors.Transport(context.DeadlineExceeded), "DeadlineExceeded", "transport_error"},
		{xerrors.Join(context.DeadlineExceeded, xerrors.Transport(io.ErrClosedPipe)), "DeadlineExceeded", "transport_error"},
		{xerrors.Join(context.Canceled, xerrors.Transport(io.ErrClosedPipe)), "Canceled", "transport_error"},
		{localCanceled, "Canceled", "transport_error"},
		{errors.Join(context.Canceled, context.DeadlineExceeded, serverCanceled), "Canceled", "transport_error"},
		{errors.Join(localCanceled, denied), "PermissionDenied", "transport_error"},
		{xerrors.Join(localCanceled, unauthorized), "UNAUTHORIZED", "ydb_error"},
		{errors.Join(context.DeadlineExceeded, xerrors.Transport(serverUnknown)), "Unknown", "transport_error"},
		{xerrors.Transport(errors.Join(serverUnknown, context.Canceled)), "Unknown", "transport_error"},
		{grpcStatus.Error(grpcCodes.Unauthenticated, "no token"), "Unauthenticated", "transport_error"},
		{grpcStatus.Error(grpcCodes.Code(99), "future code"), "unknown", "transport_error"},
		{xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION)), "BAD_SESSION", "ydb_error"},
		{xerrors.Operation(xerrors.WithStatusCode(499999)), "unknown", "ydb_error"},
		{xerrors.Operation(), "unknown", "ydb_error"},
		{xerrors.WithStackTrace(context.Canceled), "Canceled", "transport_error"},
		{errors.New("unexpected failure"), "unknown", "unknown"},
	} {
		status, errorType := topicErrorLabels(tc.err)
		require.Equal(t, tc.status, status)
		require.Equal(t, tc.errorType, errorType)
	}
}

func requireNoTopicWriterCounters(t *testing.T, registry *recordingRegistry) {
	t.Helper()
	for _, metric := range []string{
		"ydb.topic.writer.sending.messages", "ydb.topic.writer.sending.bytes",
		"ydb.topic.writer.written.messages", "ydb.topic.writer.session.errors",
	} {
		require.Empty(t, registry.series(metric), metric)
	}
}

type topicRegistryContract struct {
	config      topicTestConfig
	trace       *trace.Topic
	descriptors bool
}

func (c topicRegistryContract) testReader(t *testing.T) {
	t.Helper()
	nameLabel, errorLabel := "reader_name", "error_type"
	if c.descriptors {
		nameLabel, errorLabel = "reader.name", "error.type"
	}
	disconnected := grpcStatus.Error(grpcCodes.Unavailable, "disconnected")
	pull := trace.TopicReaderInfo{Consumer: "workers", ReaderName: "orders"}
	listener := trace.TopicReaderInfo{Listener: true}
	for _, n := range []int{0, -1} {
		gtrace.TopicOnReaderReceivedMessages(c.trace, pull, "/orders", n)
		gtrace.TopicOnReaderDeliveredMessages(c.trace, pull, "/orders", n)
		gtrace.TopicOnReaderReceivedBytes(c.trace, pull, n)
	}
	gtrace.TopicOnReaderSessionError(c.trace, listener, true, nil)
	gtrace.TopicOnReaderReceivedMessages(c.trace, pull, "/orders", 12)
	gtrace.TopicOnReaderDeliveredMessages(c.trace, pull, "/orders", 8)
	gtrace.TopicOnReaderReceivedBytes(c.trace, pull, 100)
	gtrace.TopicOnReaderSessionError(c.trace, pull, true, disconnected)
	gtrace.TopicOnReaderReceivedMessages(c.trace, listener, "/payments", 3)
	gtrace.TopicOnReaderDeliveredMessages(c.trace, listener, "/payments", 2)
	gtrace.TopicOnReaderReceivedBytes(c.trace, listener, 40)
	gtrace.TopicOnReaderSessionError(c.trace, listener, false, disconnected)

	pullLabels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "consumer": "workers", nameLabel: "orders",
	}
	listenerLabels := map[string]string{
		"endpoint": "node:2135", "database": "/db", nameLabel: "default",
	}
	if !c.descriptors {
		listenerLabels["consumer"] = ""
	}
	messageLabelNames := []string{"endpoint", "database", "topic", "consumer", nameLabel}
	pullMessages := topicLabels(pullLabels, "topic", "/orders")
	listenerMessages := topicLabels(listenerLabels, "topic", "/payments")
	c.requireCounter(t, "ydb.topic.reader.received.messages", "{message}", messageLabelNames,
		&topicTestCounter{labels: pullMessages, adds: []int64{12}},
		&topicTestCounter{labels: listenerMessages, adds: []int64{3}},
	)
	c.requireCounter(t, "ydb.topic.reader.delivered.messages", "{message}", messageLabelNames,
		&topicTestCounter{labels: pullMessages, adds: []int64{8}},
		&topicTestCounter{labels: listenerMessages, adds: []int64{2}},
	)
	c.requireCounter(t, "ydb.topic.reader.received.bytes", "By",
		[]string{"endpoint", "database", "consumer", nameLabel},
		&topicTestCounter{labels: pullLabels, adds: []int64{100}},
		&topicTestCounter{labels: listenerLabels, adds: []int64{40}},
	)
	listenerError := topicLabels(listenerLabels, "retry_decision", "stop",
		"status_code", "Unavailable", errorLabel, "transport_error")
	c.requireCounter(t, "ydb.topic.reader.session.errors", "{error}",
		[]string{
			"endpoint", "database", "consumer", nameLabel,
			"retry_decision", "status_code", errorLabel,
		},
		&topicTestCounter{labels: listenerError, incs: 1},
	)
}

func (c topicRegistryContract) testWriter(t *testing.T) {
	t.Helper()
	nameLabel, errorLabel := "writer_name", "error_type"
	if c.descriptors {
		nameLabel, errorLabel = "writer.name", "error.type"
	}
	disconnected := grpcStatus.Error(grpcCodes.Unavailable, "disconnected")
	named := trace.TopicWriterInfo{Topic: "orders", WriterName: "billing"}
	unnamed := trace.TopicWriterInfo{Topic: "/db/./orders/"}
	explicitDefault := trace.TopicWriterInfo{Topic: "/db/orders", WriterName: "default"}
	for _, n := range []int{0, -1} {
		gtrace.TopicOnWriterAcceptedMessages(c.trace, named, n, int64(n))
		gtrace.TopicOnWriterWrittenMessages(c.trace, named, n)
	}
	gtrace.TopicOnWriterSessionError(c.trace, named, true, nil)
	gtrace.TopicOnWriterAcceptedMessages(c.trace, named, 5, 500)
	gtrace.TopicOnWriterWrittenMessages(c.trace, named, 4)
	gtrace.TopicOnWriterSessionError(c.trace, named, true, disconnected)
	gtrace.TopicOnWriterAcceptedMessages(c.trace, unnamed, 1, 0)
	gtrace.TopicOnWriterAcceptedMessages(c.trace, unnamed, 2, 20)
	gtrace.TopicOnWriterAcceptedMessages(c.trace, explicitDefault, 3, 30)
	gtrace.TopicOnWriterWrittenMessages(c.trace, unnamed, 1)
	gtrace.TopicOnWriterWrittenMessages(c.trace, explicitDefault, 2)
	gtrace.TopicOnWriterSessionError(c.trace, unnamed, false, disconnected)
	gtrace.TopicOnWriterSessionError(c.trace, explicitDefault, true, disconnected)

	writerLabelNames := []string{"endpoint", "database", "topic", nameLabel}
	namedLabels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", nameLabel: "billing",
	}
	unnamedLabels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", nameLabel: "default",
	}
	c.requireCounter(t, "ydb.topic.writer.sending.messages", "{message}", writerLabelNames,
		&topicTestCounter{labels: namedLabels, adds: []int64{5}},
		&topicTestCounter{labels: unnamedLabels, adds: []int64{1, 2, 3}},
	)
	c.requireCounter(t, "ydb.topic.writer.sending.bytes", "By", writerLabelNames,
		&topicTestCounter{labels: namedLabels, adds: []int64{500}},
		&topicTestCounter{labels: unnamedLabels, adds: []int64{20, 30}},
	)
	c.requireCounter(t, "ydb.topic.writer.written.messages", "{message}", writerLabelNames,
		&topicTestCounter{labels: namedLabels, adds: []int64{4}},
		&topicTestCounter{labels: unnamedLabels, adds: []int64{1, 2}},
	)
	c.requireCounter(t, "ydb.topic.writer.session.errors", "{error}",
		append(writerLabelNames, "retry_decision", "status_code", errorLabel),
		&topicTestCounter{labels: topicLabels(namedLabels, "retry_decision", "retry",
			"status_code", "Unavailable", errorLabel, "transport_error"), incs: 1},
		&topicTestCounter{labels: topicLabels(unnamedLabels, "retry_decision", "stop",
			"status_code", "Unavailable", errorLabel, "transport_error"), incs: 1},
		&topicTestCounter{labels: topicLabels(unnamedLabels, "retry_decision", "retry",
			"status_code", "Unavailable", errorLabel, "transport_error"), incs: 1},
	)
}

func (c topicRegistryContract) requireCounter(
	t *testing.T, name, unit string, names []string, counters ...*topicTestCounter,
) {
	t.Helper()
	if !c.descriptors {
		name = "custom_" + strings.ReplaceAll(name, ".", "_")
		unit = ""
	}
	want := &topicTestVector{registrations: 1, unit: unit, names: names, counters: counters}
	require.Equal(t, want, c.config.vectors[name], name)
}

func topicLabels(base map[string]string, pairs ...string) map[string]string {
	labels := maps.Clone(base)
	for i := 0; i+1 < len(pairs); i += 2 {
		labels[pairs[i]] = pairs[i+1]
	}

	return labels
}

type atomicDetails struct{ atomic.Uint64 }

func (d *atomicDetails) Details() trace.Details { return trace.Details(d.Load()) }

type topicTestConfig struct {
	fuzzConfig

	scope   string
	mask    *trace.Details
	vectors map[string]*topicTestVector
}

func newTopicTestConfig(mask *trace.Details) topicTestConfig {
	return topicTestConfig{scope: "custom_ydb", mask: mask, vectors: make(map[string]*topicTestVector)}
}

func (c topicTestConfig) Details() trace.Details { return *c.mask }

func (c topicTestConfig) WithSystem(scope string) Config {
	c.scope += "_" + scope

	return c
}

func (c topicTestConfig) calls() map[string]int {
	calls := make(map[string]int, len(c.vectors))
	for name, v := range c.vectors {
		for _, counter := range v.counters {
			calls[name] += len(counter.adds) + counter.incs
		}
	}

	return calls
}

func (c topicTestConfig) CounterVec(name string, names ...string) CounterVec {
	return c.vector(c.scope+"_"+name, "", names)
}

func (c topicTestConfig) vector(name, unit string, names []string) CounterVec {
	if v := c.vectors[name]; v != nil {
		v.registrations++

		return v
	}
	v := &topicTestVector{unit: unit, names: names, registrations: 1}
	c.vectors[name] = v

	return v
}

type topicTestScopes struct {
	Config

	reader, writer Config
}

func (c topicTestScopes) WithSystem(name string) Config {
	switch name {
	case "reader":
		return c.reader.WithSystem(name)
	case "writer":
		return c.writer.WithSystem(name)
	default:
		c.Config = c.Config.WithSystem(name)
		c.reader = c.reader.WithSystem(name)
		c.writer = c.writer.WithSystem(name)

		return c
	}
}

func (c topicTestConfig) withDescriptors(enabled bool) Config {
	if enabled {
		return topicTestDescriptors{c}
	}

	return c
}

type topicTestDescriptors struct{ topicTestConfig }

func (c topicTestDescriptors) WithSystem(scope string) Config {
	return topicTestDescriptors{c.topicTestConfig.WithSystem(scope).(topicTestConfig)}
}

func (c topicTestDescriptors) CounterVecWithDescriptor(name, unit string, names ...string) CounterVec {
	return c.vector(name, unit, names)
}

type topicTestVector struct {
	registrations int
	unit          string
	names         []string
	counters      []*topicTestCounter
}

func (v *topicTestVector) With(labels map[string]string) Counter {
	counter := &topicTestCounter{labels: labels}
	v.counters = append(v.counters, counter)

	return counter
}

type topicTestCounter struct {
	labels map[string]string
	adds   []int64
	incs   int
}

func (c *topicTestCounter) Add(n int64) { c.adds = append(c.adds, n) }
func (c *topicTestCounter) Inc()        { c.incs++ }

type topicTestCounterVec func(map[string]string) Counter

func (v topicTestCounterVec) With(labels map[string]string) Counter { return v(labels) }

type topicTestIncCounter struct{ incs int }

func (c *topicTestIncCounter) Inc() { c.incs++ }

type topicTestFloatCounter struct {
	topicTestIncCounter

	adds []float64
}

func (c *topicTestFloatCounter) Add(n float64) { c.adds = append(c.adds, n) }

type topicTestDriver string

func (topicTestDriver) Endpoint() string      { return "node:2135" }
func (database topicTestDriver) Name() string { return string(database) }

func topicSessionErrorValue(
	registry *recordingRegistry, db *ydb.Driver, readerName, decision string, code grpcCodes.Code,
) float64 {
	return registry.value("ydb.topic.reader.session.errors", map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "reader_name": readerName, "consumer": "workers",
		"retry_decision": decision, "status_code": code.String(), "error_type": "transport_error",
	})
}

type topicDeniedServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	denyAfterInit chan struct{}
}

func (s *topicDeniedServer) StreamRead(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}

	if s.denyAfterInit != nil {
		if err := sendTopicTestInit(stream); err != nil {
			return err
		}
		select {
		case <-s.denyAfterInit:
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}

	return grpcStatus.Error(grpcCodes.PermissionDenied, "access denied")
}

func cancelFirstTopicInitSend(block *atomic.Bool, sendErr error) grpc.StreamClientInterceptor {
	return func(
		ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
		streamer grpc.Streamer, opts ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		stream, err := streamer(ctx, desc, cc, method, opts...)
		if err == nil && strings.HasSuffix(method, "/StreamWrite") && block.CompareAndSwap(true, false) {
			return cancelTopicInitStream{ClientStream: stream, done: ctx.Done(), err: sendErr}, nil
		}

		return stream, err
	}
}

type cancelTopicInitStream struct {
	grpc.ClientStream

	done <-chan struct{}
	err  error
}

func (s cancelTopicInitStream) SendMsg(any) error {
	<-s.done

	return s.err
}

func cancelTopicInitDuringSend(
	ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	stream, err := streamer(ctx, desc, cc, method, opts...)
	if err == nil && strings.HasSuffix(method, "/StreamWrite") {
		return cancelledTopicInitStream{ClientStream: stream}, nil
	}

	return stream, err
}

type cancelledTopicInitStream struct {
	grpc.ClientStream
}

func (cancelledTopicInitStream) SendMsg(any) error {
	return grpcStatus.Error(grpcCodes.Canceled, "interceptor cancelled the init send")
}

type cancellingTopicWriterTestServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	beforeInit bool
	afterInit  <-chan struct{}
	first      atomic.Pointer[topicWriterTestServer]
	next       *topicWriterTestServer
	opened     atomic.Bool
}

func (*cancellingTopicWriterTestServer) DescribeTopic(
	ctx context.Context, req *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	return (&topicWriterTestServer{}).DescribeTopic(ctx, req)
}

func (s *cancellingTopicWriterTestServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if first := s.first.Swap(nil); first != nil {
		return first.StreamWrite(stream)
	}
	if s.next != nil && s.opened.Swap(true) {
		return s.next.StreamWrite(stream)
	}
	if !s.beforeInit {
		if _, err := stream.Recv(); err != nil {
			return err
		}
	}
	if s.afterInit != nil {
		if err := sendTopicTestWriterInit(stream); err != nil {
			return err
		}
		select {
		case <-s.afterInit:
			return grpcStatus.Error(grpcCodes.PermissionDenied, "server denied the active session")
		case <-stream.Context().Done():
			return stream.Context().Err()
		}
	}

	return grpcStatus.Error(grpcCodes.Canceled, "server cancelled the write session")
}

type topicTestTransaction struct {
	tx.Identifier

	onCompleted tx.OnTransactionCompletedFunc
}

func (*topicTestTransaction) UnLazy(context.Context) error                { return nil }
func (*topicTestTransaction) SessionID() string                           { return "test-tx-session" }
func (*topicTestTransaction) NodeID() uint32                              { return 0 }
func (*topicTestTransaction) OnBeforeCommit(tx.OnTransactionBeforeCommit) {}

func (t *topicTestTransaction) OnCompleted(callback tx.OnTransactionCompletedFunc) {
	t.onCompleted = callback
}

func (t *topicTestTransaction) Rollback(context.Context) error {
	if callback := t.onCompleted; callback != nil {
		t.onCompleted = nil
		callback(errors.New("transaction rolled back"))
	}

	return nil
}

// topicWriterTestServer can fail the first session during init or on its first write request.
type topicWriterTestServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	stallFirstInit    bool
	firstInitReceived chan struct{}
	failFirstWrite    bool
	stalledInit       atomic.Bool
	failedWrite       atomic.Bool
	transaction       *topicTestTransaction
	initFailure       Ydb.StatusIds_StatusCode
	codecs            []int32
	skipSeqNo         int64
}

func (s *topicWriterTestServer) DescribeTopic(
	_ context.Context,
	req *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	return topicwritetest.DescribeTopicResponse(req.GetPath(), []*Ydb_Topic.DescribeTopicResult_PartitionInfo{
		{PartitionId: 0, Active: true, PartitionLocation: &Ydb_Topic.PartitionLocation{NodeId: 1, Generation: 1}},
	})
}

func (s *topicWriterTestServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if s.initFailure != 0 {
		return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{Status: s.initFailure})
	}
	if s.stallFirstInit && s.stalledInit.CompareAndSwap(false, true) {
		if s.firstInitReceived != nil {
			close(s.firstInitReceived)
		}
		<-stream.Context().Done()

		return stream.Context().Err()
	}
	if err := sendTopicTestWriterInit(stream, s.codecs...); err != nil {
		return err
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		response := &Ydb_Topic.StreamWriteMessage_WriteResponse{
			WriteStatistics: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteStatistics{},
		}
		request := msg.GetWriteRequest()
		if s.failFirstWrite && len(request.GetMessages()) > 0 && s.failedWrite.CompareAndSwap(false, true) {
			return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
				Status: Ydb.StatusIds_UNAVAILABLE,
				Issues: []*Ydb_Issue.IssueMessage{{Message: "first session is unavailable"}},
			})
		}
		if transaction := s.transaction; transaction != nil &&
			(request.GetTx().GetId() != transaction.ID() || request.GetTx().GetSession() != transaction.SessionID()) {
			return grpcStatus.Error(grpcCodes.InvalidArgument, "expected write in the test transaction")
		}
		for _, message := range request.GetMessages() {
			ack := &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck{SeqNo: message.GetSeqNo()}
			switch {
			case s.transaction != nil:
				ack.MessageWriteStatus = &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_WrittenInTx_{
					WrittenInTx: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_WrittenInTx{},
				}
			case message.GetSeqNo() == s.skipSeqNo && s.skipSeqNo != 0:
				ack.MessageWriteStatus = &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Skipped_{
					Skipped: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Skipped{
						Reason: Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Skipped_REASON_ALREADY_WRITTEN,
					},
				}
			default:
				ack.MessageWriteStatus = &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Written_{
					Written: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Written{Offset: message.GetSeqNo()},
				}
			}
			response.Acks = append(response.Acks, ack)
		}
		if len(response.GetAcks()) == 0 {
			continue
		}
		if err := stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
			Status:        Ydb.StatusIds_SUCCESS,
			ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_WriteResponse{WriteResponse: response},
		}); err != nil {
			return err
		}
	}
}

func sendTopicTestWriterInit(stream Ydb_Topic_V1.TopicService_StreamWriteServer, codecs ...int32) error {
	return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamWriteMessage_InitResponse{
				SessionId:       "test",
				SupportedCodecs: &Ydb_Topic.SupportedCodecs{Codecs: codecs},
			},
		},
	})
}

func sendTopicTestInit(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	return stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "test"},
		},
	})
}
