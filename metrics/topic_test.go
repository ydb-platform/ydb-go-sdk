package metrics

import (
	"context"
	"errors"
	"io"
	"maps"
	"strconv"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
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
	const payload = "payload"
	ctx := t.Context()
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
		registry: registry, details: trace.TopicWriterStreamEvents | trace.TopicWriterStreamLifeCycleEvents,
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterWaitServerAck(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	for range 3 {
		require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader(payload)}))
	}
	require.NoError(t, writer.Close(ctx))

	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
	}
	require.Equal(t, float64(3), registry.value("ydb.topic.writer.sending.messages", labels))
	require.Equal(t, float64(3*len(payload)), registry.value("ydb.topic.writer.sending.bytes", labels))
	require.Equal(t, float64(3), registry.value("ydb.topic.writer.written.messages", labels))
	require.Len(t, registry.series("ydb.topic.writer.session.errors"), 1)
	require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", topicLabels(labels,
		"retry_decision", "retry", "status_code", "UNAVAILABLE", "error_type", "ydb_error")))
}

func TestTopicWriterSessionErrorsFollowDetailChanges(t *testing.T) {
	ctx := t.Context()
	var details atomicDetails
	registry := newRecordingRegistry()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicWriterTestServer{})
	db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{registry: registry, details: &details}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterWaitServerAck(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	details.Store(uint64(trace.TopicWriterStreamLifeCycleEvents))
	require.NoError(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("payload")}))
	require.NoError(t, writer.Close(ctx))

	labels := map[string]string{
		"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "default",
		"retry_decision": "retry", "status_code": "UNAVAILABLE", "error_type": "ydb_error",
	}
	require.Equal(t, float64(1), registry.value("ydb.topic.writer.session.errors", labels))
	require.Empty(t, registry.series("ydb.topic.writer.sending.messages"))
	require.Empty(t, registry.series("ydb.topic.writer.written.messages"))
}

func TestWithTracesSelectsTopicDescriptorRegistry(t *testing.T) {
	type rootConfig struct {
		Config
		RegistryWithDescriptors
	}

	const name = "ydb.topic.reader.session.errors"
	details := trace.TopicListenerStreamEvents

	t.Run("root descriptors with legacy scopes", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		WithTraces(rootConfig{Config: newTopicTestConfig(&details), RegistryWithDescriptors: root})
		require.Len(t, root.vectors, 8)
		require.Contains(t, root.vectors, name)
		require.Equal(t, "{error}", root.vectors[name].unit)
	})

	t.Run("scoped descriptors take precedence", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scoped := topicTestDescriptors{newTopicTestConfig(&details)}
		WithTraces(rootConfig{Config: scoped, RegistryWithDescriptors: root})
		require.Empty(t, root.vectors)
		require.Contains(t, scoped.vectors, name)
		require.Equal(t, "{error}", scoped.vectors[name].unit)
	})
}

func TestTopicCounterRegistryContract(t *testing.T) {
	for _, tc := range []struct {
		name                                                string
		received, delivered, bytes, sessionErrors           string
		sending, sendingBytes, written, writerSessionErrors string
		readerNameLabel, writerNameLabel, errorTypeLabel    string
		messageUnit, bytesUnit, errorUnit                   string
		descriptors                                         bool
	}{
		{
			name:                "legacy",
			received:            "custom_ydb_topic_reader_received_messages",
			delivered:           "custom_ydb_topic_reader_delivered_messages",
			bytes:               "custom_ydb_topic_reader_received_bytes",
			sessionErrors:       "custom_ydb_topic_reader_session_errors",
			sending:             "custom_ydb_topic_writer_sending_messages",
			sendingBytes:        "custom_ydb_topic_writer_sending_bytes",
			written:             "custom_ydb_topic_writer_written_messages",
			writerSessionErrors: "custom_ydb_topic_writer_session_errors",
			readerNameLabel:     "reader_name", writerNameLabel: "writer_name", errorTypeLabel: "error_type",
		},
		{
			name:                "descriptor",
			received:            "ydb.topic.reader.received.messages",
			delivered:           "ydb.topic.reader.delivered.messages",
			bytes:               "ydb.topic.reader.received.bytes",
			sessionErrors:       "ydb.topic.reader.session.errors",
			sending:             "ydb.topic.writer.sending.messages",
			sendingBytes:        "ydb.topic.writer.sending.bytes",
			written:             "ydb.topic.writer.written.messages",
			writerSessionErrors: "ydb.topic.writer.session.errors",
			readerNameLabel:     "reader.name", writerNameLabel: "writer.name", errorTypeLabel: "error.type",
			messageUnit: "{message}", bytesUnit: "By", errorUnit: "{error}",
			descriptors: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details := trace.DetailsAll
			cfg := newTopicTestConfig(&details)
			var registry Config = cfg
			pull := map[string]string{
				"endpoint": "node:2135", "database": "/db", "consumer": "workers", tc.readerNameLabel: "orders",
			}
			listener := map[string]string{
				"endpoint": "node:2135", "database": "/db", tc.readerNameLabel: "default",
			}
			if tc.descriptors {
				registry = topicTestDescriptors{cfg}
			} else {
				listener["consumer"] = ""
			}
			emitTopicContractEvents(registry)
			require.Len(t, cfg.vectors, 8)

			messageLabelNames := []string{"endpoint", "database", "topic", "consumer", tc.readerNameLabel}
			pullMessages := topicLabels(pull, "topic", "/orders")
			listenerMessages := topicLabels(listener, "topic", "/payments")
			requireTopicCounter(t, cfg, tc.received, tc.messageUnit, messageLabelNames,
				&topicTestCounter{labels: pullMessages, adds: []int64{12}},
				&topicTestCounter{labels: listenerMessages, adds: []int64{3}},
			)
			requireTopicCounter(t, cfg, tc.delivered, tc.messageUnit, messageLabelNames,
				&topicTestCounter{labels: pullMessages, adds: []int64{8}},
				&topicTestCounter{labels: listenerMessages, adds: []int64{2}},
			)
			requireTopicCounter(t, cfg, tc.bytes, tc.bytesUnit,
				[]string{"endpoint", "database", "consumer", tc.readerNameLabel},
				&topicTestCounter{labels: pull, adds: []int64{100}},
				&topicTestCounter{labels: listener, adds: []int64{40}},
			)
			listenerError := topicLabels(listener, "retry_decision", "stop",
				"status_code", "Unavailable", tc.errorTypeLabel, "transport_error")
			requireTopicCounter(t, cfg, tc.sessionErrors, tc.errorUnit,
				[]string{
					"endpoint", "database", "consumer", tc.readerNameLabel,
					"retry_decision", "status_code", tc.errorTypeLabel,
				},
				&topicTestCounter{labels: listenerError, incs: 1},
			)

			writerLabelNames := []string{"endpoint", "database", "topic", tc.writerNameLabel}
			named := map[string]string{
				"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", tc.writerNameLabel: "billing",
			}
			unnamed := map[string]string{
				"endpoint": "node:2135", "database": "/db", "topic": "/db/payments", tc.writerNameLabel: "default",
			}
			requireTopicCounter(t, cfg, tc.sending, tc.messageUnit, writerLabelNames,
				&topicTestCounter{labels: named, adds: []int64{5}},
				&topicTestCounter{labels: unnamed, adds: []int64{1}},
			)
			requireTopicCounter(t, cfg, tc.sendingBytes, tc.bytesUnit, writerLabelNames,
				&topicTestCounter{labels: named, adds: []int64{500}},
			)
			requireTopicCounter(t, cfg, tc.written, tc.messageUnit, writerLabelNames,
				&topicTestCounter{labels: named, adds: []int64{4}},
			)
			requireTopicCounter(t, cfg, tc.writerSessionErrors, tc.errorUnit,
				append(writerLabelNames, "retry_decision", "status_code", tc.errorTypeLabel),
				&topicTestCounter{labels: topicLabels(named, "retry_decision", "retry",
					"status_code", "Unavailable", tc.errorTypeLabel, "transport_error"), incs: 1},
				&topicTestCounter{labels: topicLabels(unnamed, "retry_decision", "stop",
					"status_code", "Unavailable", tc.errorTypeLabel, "transport_error"), incs: 1},
			)
		})
	}
}

// emitTopicContractEvents reports volume for a named pull reader and for an unnamed listener.
// Only the listener's terminal failure contributes to the session error counter.
// It reports the same for a named writer with a relative topic and an unnamed writer with an absolute one.
func emitTopicContractEvents(registry Config) {
	tr := topic(registry, nil).bind(topicTestDriver("a/../db"))
	pull := trace.TopicReaderInfo{Consumer: "workers", ReaderName: "orders"}
	listener := trace.TopicReaderInfo{Listener: true}
	for _, n := range []int{0, -1} {
		gtrace.TopicOnReaderReceivedMessages(&tr, pull, "/orders", n)
		gtrace.TopicOnReaderDeliveredMessages(&tr, pull, "/orders", n)
		gtrace.TopicOnReaderReceivedBytes(&tr, pull, n)
	}
	gtrace.TopicOnReaderSessionError(&tr, listener, true, nil)
	disconnected := grpcStatus.Error(grpcCodes.Unavailable, "disconnected")
	gtrace.TopicOnReaderReceivedMessages(&tr, pull, "/orders", 12)
	gtrace.TopicOnReaderDeliveredMessages(&tr, pull, "/orders", 8)
	gtrace.TopicOnReaderReceivedBytes(&tr, pull, 100)
	gtrace.TopicOnReaderSessionError(&tr, pull, true, disconnected)
	gtrace.TopicOnReaderReceivedMessages(&tr, listener, "/payments", 3)
	gtrace.TopicOnReaderDeliveredMessages(&tr, listener, "/payments", 2)
	gtrace.TopicOnReaderReceivedBytes(&tr, listener, 40)
	gtrace.TopicOnReaderSessionError(&tr, listener, false, disconnected)

	named := trace.TopicWriterInfo{Topic: "orders", WriterName: "billing"}
	unnamed := trace.TopicWriterInfo{Topic: "/db/./payments/"}
	for _, n := range []int{0, -1} {
		gtrace.TopicOnWriterAcceptedMessages(&tr, named, n, n, 0)
		gtrace.TopicOnWriterWrittenMessages(&tr, named, n)
	}
	gtrace.TopicOnWriterSessionError(&tr, named, true, nil)
	gtrace.TopicOnWriterAcceptedMessages(&tr, named, 5, 500, 0)
	gtrace.TopicOnWriterWrittenMessages(&tr, named, 4)
	gtrace.TopicOnWriterSessionError(&tr, named, true, disconnected)
	gtrace.TopicOnWriterAcceptedMessages(&tr, unnamed, 1, 0, 0)
	gtrace.TopicOnWriterSessionError(&tr, unnamed, false, disconnected)
}

func requireTopicCounter(
	t *testing.T, cfg topicTestConfig, name, unit string, names []string, counters ...*topicTestCounter,
) {
	t.Helper()
	want := &topicTestVector{registrations: 1, unit: unit, names: names, counters: counters}
	require.Equal(t, want, cfg.vectors[name], name)
}

func topicLabels(base map[string]string, pairs ...string) map[string]string {
	labels := maps.Clone(base)
	for i := 0; i+1 < len(pairs); i += 2 {
		labels[pairs[i]] = pairs[i+1]
	}

	return labels
}

func TestTopicCounterDetails(t *testing.T) {
	details := trace.DetailsAll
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
				for _, name := range []string{"received_messages", "delivered_messages", "received_bytes"} {
					require.Equal(t, messages, after[name] > before[name], name)
				}
				require.Equal(t, listener && tc.listener, after["session_errors"] > before["session_errors"])
			}
			before := cfg.calls()
			writer := trace.TopicWriterInfo{Topic: "/orders"}
			gzip := rawtopiccommon.CodecGzip.ToInt32()
			gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 1, time.Second)
			gtrace.TopicOnWriterWrittenMessages(&tr, writer, 1)
			gtrace.TopicOnWriterSessionError(&tr, writer, false, errors.New("failure"))
			gtrace.TopicOnWriterMessageProcessed(&tr, writer, gzip, time.Second, nil)
			gtrace.TopicOnWriterCompressMessages(&tr, nil, writer, "", "", gzip, 0, 1,
				trace.TopicWriterCompressMessagesReasonCompressData)(nil, 0, 0)
			gtrace.TopicOnWriterMessageAcknowledged(&tr, writer, time.Second)
			after := cfg.calls()
			for _, name := range []string{
				"sending_messages", "sending_bytes", "written_messages", "buffer_wait_duration",
				"message_processing_duration", "compression_duration", "message_ack_duration",
			} {
				name = "custom_ydb_topic_writer_" + name
				require.Equal(t, tc.writerMessages, after[name] > before[name], name)
			}
			name := "custom_ydb_topic_writer_session_errors"
			require.Equal(t, tc.writerErrors, after[name] > before[name], name)
		})
	}
}

func TestTopicWriterDurations(t *testing.T) {
	for _, descriptors := range []bool{false, true} {
		details := trace.TopicWriterStreamEvents
		cfg := newTopicTestConfig(&details)
		var registry Config = cfg
		if descriptors {
			registry = topicTestDescriptors{cfg}
		}
		tr := topic(registry, nil).bind(topicTestDriver("/db"))
		writer := trace.TopicWriterInfo{Topic: "orders", WriterName: "billing"}
		failure := errors.New("failure")
		gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 1, 0)
		gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 1, time.Second)
		gzip, lzop := rawtopiccommon.CodecGzip.ToInt32(), rawtopiccommon.CodecLzop.ToInt32()
		gtrace.TopicOnWriterMessageProcessed(&tr, writer, gzip, 2*time.Second, nil)
		gtrace.TopicOnWriterMessageProcessed(&tr, writer, gzip, 3*time.Second, nil)
		gtrace.TopicOnWriterMessageProcessed(&tr, writer, rawtopiccommon.CodecUNSPECIFIED.ToInt32(), 4*time.Second, failure)
		compress := func(codec int32, err error) {
			gtrace.TopicOnWriterCompressMessages(&tr, nil, writer, "", "", codec, 0, 1,
				trace.TopicWriterCompressMessagesReasonCompressData)(err, 0, 0)
		}
		compress(rawtopiccommon.CodecUNSPECIFIED.ToInt32(), nil)
		compress(rawtopiccommon.CodecRaw.ToInt32(), nil)
		compress(gzip, nil)
		compress(gzip, nil)
		compress(lzop, failure)
		gtrace.TopicOnWriterMessageAcknowledged(&tr, writer, 5*time.Second)

		labels := map[string]string{
			"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", "writer_name": "billing",
		}
		names := []string{"endpoint", "database", "topic", "writer_name"}
		codecNames := append(names, "codec", "outcome", "error_type")
		ok := topicLabels(labels, "codec", "gzip", "outcome", "ok", "error_type", "")
		require.Equal(t, &topicTestTimerVec{names: names, timers: []*topicTestTimer{
			{labels: labels, samples: []time.Duration{time.Second}},
		}}, cfg.timers["custom_ydb_topic_writer_buffer_wait_duration"])
		require.Equal(t, &topicTestTimerVec{names: codecNames, timers: []*topicTestTimer{
			{labels: ok, samples: []time.Duration{2 * time.Second, 3 * time.Second}},
			{
				labels:  topicLabels(ok, "codec", "unknown", "outcome", "error", "error_type", "preparation_error"),
				samples: []time.Duration{4 * time.Second},
			},
		}}, cfg.timers["custom_ydb_topic_writer_message_processing_duration"])
		require.Equal(t, &topicTestTimerVec{names: names, timers: []*topicTestTimer{
			{labels: labels, samples: []time.Duration{5 * time.Second}},
		}}, cfg.timers["custom_ydb_topic_writer_message_ack_duration"])
		compression := cfg.timers["custom_ydb_topic_writer_compression_duration"]
		require.Equal(t, codecNames, compression.names)
		require.Len(t, compression.timers, 2)
		require.Equal(t, ok, compression.timers[0].labels)
		require.Len(t, compression.timers[0].samples, 2)
		require.Equal(t, topicLabels(ok, "codec", "lzop", "outcome", "error", "error_type", "encode_error"),
			compression.timers[1].labels)
		require.Len(t, compression.timers[1].samples, 1)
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
		detailer: trace.TopicReaderMessageEvents,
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

type atomicDetails struct{ atomic.Uint64 }

func (d *atomicDetails) Details() trace.Details { return trace.Details(d.Load()) }

type topicTestConfig struct {
	fuzzConfig

	scope   string
	mask    *trace.Details
	vectors map[string]*topicTestVector
	timers  map[string]*topicTestTimerVec
}

func newTopicTestConfig(mask *trace.Details) topicTestConfig {
	return topicTestConfig{
		scope: "custom_ydb", mask: mask,
		vectors: make(map[string]*topicTestVector), timers: make(map[string]*topicTestTimerVec),
	}
}

func (c topicTestConfig) TimerVec(name string, names ...string) TimerVec {
	v := &topicTestTimerVec{names: names}
	c.timers[c.scope+"_"+name] = v

	return v
}

func (c topicTestConfig) Details() trace.Details { return *c.mask }

func (c topicTestConfig) WithSystem(scope string) Config {
	c.scope += "_" + scope

	return c
}

func (c topicTestConfig) calls() map[string]int {
	calls := make(map[string]int, len(c.vectors))
	for name, v := range c.vectors {
		name = strings.TrimPrefix(name, "custom_ydb_topic_reader_")
		for _, counter := range v.counters {
			calls[name] += len(counter.adds) + counter.incs
		}
	}
	for name, v := range c.timers {
		for _, timer := range v.timers {
			calls[name] += len(timer.samples)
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

type topicTestTimerVec struct {
	names  []string
	timers []*topicTestTimer
}

func (v *topicTestTimerVec) With(labels map[string]string) Timer {
	timer := &topicTestTimer{labels: labels}
	v.timers = append(v.timers, timer)

	return timer
}

type topicTestTimer struct {
	labels  map[string]string
	samples []time.Duration
}

func (t *topicTestTimer) Record(d time.Duration) { t.samples = append(t.samples, d) }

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

// topicWriterTestServer fails the first write session on its first write request
// and acknowledges every message afterwards.
type topicWriterTestServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	failed atomic.Bool
}

func (s *topicWriterTestServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamWriteMessage_InitResponse{SessionId: "test"},
		},
	}); err != nil {
		return err
	}
	if s.failed.CompareAndSwap(false, true) {
		if _, err := stream.Recv(); err != nil {
			return err
		}

		return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
			Status: Ydb.StatusIds_UNAVAILABLE,
			Issues: []*Ydb_Issue.IssueMessage{{Message: "first session is unavailable"}},
		})
	}
	for {
		msg, err := stream.Recv()
		if err != nil {
			return err
		}
		response := &Ydb_Topic.StreamWriteMessage_WriteResponse{
			WriteStatistics: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteStatistics{},
		}
		for _, message := range msg.GetWriteRequest().GetMessages() {
			response.Acks = append(response.Acks, &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck{
				SeqNo: message.GetSeqNo(),
				MessageWriteStatus: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Written_{
					Written: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_Written{Offset: message.GetSeqNo()},
				},
			})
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

func sendTopicTestInit(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	return stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "test"},
		},
	})
}
