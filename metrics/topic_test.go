package metrics

import (
	"context"
	"errors"
	"io"
	"maps"
	"runtime"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"weak"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritetest"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topiclistener"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicreader"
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
		name          string
		transactional bool
		mode          topicoptions.WriterOption
	}{
		{"single writer", false, nil},
		{"direct writer", false, topicoptions.WithWriterDirectWrite(true)},
		{"multiwriter", false, topicoptions.WithWriteToManyPartitions()},
		{"transactional single writer", true, nil},
		{"transactional direct writer", true, topicoptions.WithWriterDirectWrite(true)},
		{"transactional multiwriter", true, topicoptions.WithWriteToManyPartitions()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			server := &topicWriterTestServer{}
			if tc.transactional {
				server.transaction = &topicTestTransaction{Identifier: tx.ID("test-transaction")}
			}
			dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
			db, err := ydb.Open(ctx, dsn, WithTraces(recordingConfig{
				registry: registry, details: trace.TopicWriterStreamEvents,
			}))
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })

			const messages = 3
			const payload = "payload"
			counted := make(chan struct{})
			var matched atomic.Int64
			opts := []topicoptions.WriterOption{
				topicoptions.WithWriterName("billing"),
				topicoptions.WithWriterWaitServerAck(true),
				topicoptions.WithWriterTrace(trace.Topic{
					OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) {
						if matched.Add(int64(info.MessagesCount)) == messages {
							close(counted)
						}
					},
				}),
			}
			if tc.mode != nil {
				opts = append(opts, tc.mode)
			}
			var write func(context.Context, ...topicwriter.Message) error
			var finish func(context.Context) error
			if tc.transactional {
				w, err := db.Topic().StartTransactionalWriter(server.transaction, "orders", opts...)
				require.NoError(t, err)
				write, finish = w.Write, server.transaction.Rollback
			} else {
				w, err := db.Topic().StartWriter("orders", opts...)
				require.NoError(t, err)
				write, finish = w.Write, w.Close
			}
			t.Cleanup(func() { _ = finish(context.Background()) })
			for range messages {
				require.NoError(t, write(ctx, topicwriter.Message{Data: strings.NewReader(payload)}))
			}
			if !tc.transactional {
				require.GreaterOrEqual(t, server.firstMessageAttempts.Load(), int64(2), "first message should be resent")
			}
			if tc.mode != nil {
				require.NoError(t, finish(ctx))
				requireNoTopicWriterCounters(t, registry)

				return
			}
			xtest.WaitChannelClosed(t, counted)
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "/local/orders", "writer_name": "billing",
			}
			require.Equal(t, float64(messages), registry.value("ydb.topic.writer.sending.messages", labels))
			require.Equal(t, float64(messages*len(payload)), registry.value("ydb.topic.writer.sending.bytes", labels))
			require.Equal(t, float64(messages), registry.value("ydb.topic.writer.written.messages", labels))
			require.NoError(t, finish(ctx))
			require.Equal(t, float64(messages), registry.value("ydb.topic.writer.written.messages", labels))
		})
	}
}

func TestWithTracesSelectsTopicDescriptorRegistry(t *testing.T) {
	type gaugeRootConfig struct {
		Config
		RegistryWithGaugeDescriptors
	}
	type rootConfig struct {
		Config
		RegistryWithDescriptors
		RegistryWithGaugeDescriptors
	}

	const name, gaugeName = "ydb.topic.reader.session.errors", "ydb.topic.reader.partition_session.count"
	details := trace.TopicListenerStreamEvents

	t.Run("reader and writer prefer their own descriptor registries", func(t *testing.T) {
		reader := topicTestDescriptors{newTopicTestConfig(&details)}
		writer := topicTestDescriptors{newTopicTestConfig(&details)}
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scopes := topicTestScopes{Config: newTopicTestConfig(&details), reader: reader, writer: writer}
		WithTraces(rootConfig{Config: scopes, RegistryWithDescriptors: root, RegistryWithGaugeDescriptors: root})

		require.Empty(t, root.vectors)
		require.Len(t, writer.vectors, 3)
		require.Len(t, reader.vectors, 4)
		require.Empty(t, root.gauges)
		require.Equal(t, "{session}", reader.gauges[gaugeName].unit)
		for name := range writer.vectors {
			require.True(t, strings.HasPrefix(name, "ydb.topic.writer."), name)
		}
		for name := range reader.vectors {
			require.True(t, strings.HasPrefix(name, "ydb.topic.reader."), name)
		}
	})

	t.Run("root descriptors with legacy scopes", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scoped := newTopicTestConfig(&details)
		WithTraces(rootConfig{Config: scoped, RegistryWithDescriptors: root, RegistryWithGaugeDescriptors: root})
		require.Len(t, root.vectors, 7)
		require.Contains(t, root.vectors, name)
		require.Equal(t, "{error}", root.vectors[name].unit)
		require.NotContains(t, scoped.gauges, "custom_ydb_ydb_topic_reader_partition_session_count")
		require.Len(t, root.gauges, 1)
		require.Equal(t, "{session}", root.gauges[gaugeName].unit)
	})

	t.Run("only writer falls back to root descriptors", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		reader := topicTestDescriptors{newTopicTestConfig(&details)}
		writer := newTopicTestConfig(&details)
		scopes := topicTestScopes{Config: newTopicTestConfig(&details), reader: reader, writer: writer}
		WithTraces(rootConfig{Config: scopes, RegistryWithDescriptors: root})

		require.Empty(t, writer.vectors)
		require.Len(t, root.vectors, 3)
		require.Len(t, reader.vectors, 4)
		require.Contains(t, reader.vectors, name)
		const sending = "ydb.topic.writer.sending.messages"
		require.Contains(t, root.vectors, sending)
		require.Contains(t, root.vectors[sending].names, "writer.name")
	})

	t.Run("root gauge descriptors with scoped counter descriptors", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		reader := topicTestDescriptors{newTopicTestConfig(&details)}
		scopes := topicTestScopes{
			Config: newTopicTestConfig(&details),
			reader: topicTestCounterDescriptors{reader.topicTestConfig, reader},
			writer: newTopicTestConfig(&details),
		}
		WithTraces(gaugeRootConfig{Config: scopes, RegistryWithGaugeDescriptors: root})

		require.Contains(t, reader.vectors, name)
		require.Empty(t, reader.gauges)
		require.Contains(t, root.gauges, gaugeName)
		require.Equal(t, "{session}", root.gauges[gaugeName].unit)
	})

	t.Run("root gauge descriptors with legacy counters", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scoped := newTopicTestConfig(&details)
		WithTraces(gaugeRootConfig{Config: scoped, RegistryWithGaugeDescriptors: root})

		require.Contains(t, root.gauges, gaugeName)
		require.Equal(t, "{session}", root.gauges[gaugeName].unit)
		require.NotContains(t, scoped.gauges, "custom_ydb_ydb_topic_reader_partition_session_count")
		require.Contains(t, scoped.vectors, "custom_ydb_ydb_topic_reader_session_errors")
	})
}

func TestTopicDescriptorPartitionSessionGaugeWithLegacyCounters(t *testing.T) {
	details := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, topicDescriptors{gauges: topicTestDescriptors{cfg}}).bind(topicTestDriver("/db"))
	reader := trace.TopicReaderInfo{ReaderName: "orders-reader"}

	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", 1)
	gtrace.TopicOnReaderReceivedMessages(&tr, reader, "/orders", 1)

	const gaugeName = "ydb.topic.reader.partition_session.count"
	require.Contains(t, cfg.gauges, gaugeName)
	gauge := cfg.gauges[gaugeName]
	require.Equal(t, []string{"endpoint", "database", "topic", "consumer", "reader.name"}, gauge.names)
	require.Equal(t, []*topicTestGauge{{
		labels: map[string]string{
			"endpoint": "node:2135", "database": "/db", "topic": "/orders", "reader.name": "orders-reader",
		},
		adds: []float64{1},
	}}, gauge.gauges)
	requireTopicCounter(t, cfg, "custom_ydb_topic_reader_received_messages", "",
		[]string{"endpoint", "database", "topic", "consumer", "reader_name"},
		&topicTestCounter{
			labels: map[string]string{
				"endpoint": "node:2135", "database": "/db", "topic": "/orders",
				"consumer": "", "reader_name": "orders-reader",
			},
			adds: []int64{1},
		},
	)
}

func TestTopicLegacyPartitionSessionGaugeWithDescriptorCounters(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	root := topicTestCounterDescriptors{cfg, topicTestDescriptors{cfg}}
	tr := topic(cfg, topicDescriptors{counters: root}).bind(topicTestDriver("/db"))

	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, trace.TopicReaderInfo{}, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, trace.TopicReaderInfo{}, "/orders", -1)

	gauge := cfg.gauges["custom_ydb_topic_reader_partition_session_count"]
	require.Equal(t, []string{"endpoint", "database", "topic", "consumer", "reader_name"}, gauge.names)
	require.Len(t, gauge.gauges, 1)
	require.Equal(t, map[string]string{
		"endpoint": "node:2135", "database": "/db", "topic": "/orders",
		"consumer": "", "reader_name": "default",
	}, gauge.gauges[0].labels)
	require.Equal(t, []float64{1, -1}, gauge.gauges[0].adds)
}

func TestTopicCounterRegistryContract(t *testing.T) {
	for _, tc := range []struct {
		name                                      string
		received, delivered, bytes, sessionErrors string
		partitionSessions                         string
		readerNameLabel, errorTypeLabel           string
		messageUnit, bytesUnit, errorUnit         string
		sessionUnit                               string
		descriptors                               bool
	}{
		{
			name:              "legacy",
			received:          "custom_ydb_topic_reader_received_messages",
			delivered:         "custom_ydb_topic_reader_delivered_messages",
			bytes:             "custom_ydb_topic_reader_received_bytes",
			sessionErrors:     "custom_ydb_topic_reader_session_errors",
			partitionSessions: "custom_ydb_topic_reader_partition_session_count",
			readerNameLabel:   "reader_name", errorTypeLabel: "error_type",
		},
		{
			name:              "descriptor",
			received:          "ydb.topic.reader.received.messages",
			delivered:         "ydb.topic.reader.delivered.messages",
			bytes:             "ydb.topic.reader.received.bytes",
			sessionErrors:     "ydb.topic.reader.session.errors",
			partitionSessions: "ydb.topic.reader.partition_session.count",
			readerNameLabel:   "reader.name", errorTypeLabel: "error.type",
			messageUnit: "{message}", bytesUnit: "By", errorUnit: "{error}", sessionUnit: "{session}",
			descriptors: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details := trace.TopicReaderMessageEvents | trace.TopicListenerStreamEvents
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
			writerDetails := trace.TopicWriterStreamEvents
			writer := newTopicTestConfig(&writerDetails)
			scopes := topicTestScopes{Config: cfg, reader: registry, writer: writer.withDescriptors(!tc.descriptors)}
			tr := topic(scopes, topicDescriptors{}).bind(topicTestDriver("a/../db"))
			emitTopicContractEvents(tr)
			require.Len(t, cfg.vectors, 4)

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
			require.Equal(t, map[string]*topicTestGaugeVector{tc.partitionSessions: {
				registrations: 1, unit: tc.sessionUnit, names: messageLabelNames,
				gauges: []*topicTestGauge{
					{labels: pullMessages, adds: []float64{1, 1, -1, -1}},
					{labels: listenerMessages, adds: []float64{1}},
				},
			}}, cfg.gauges)
			checkWriterCounters(t, writer, &tr, !tc.descriptors)

			t.Run("independent detail masks", func(t *testing.T) {
				record := func() {
					gtrace.TopicOnReaderReceivedMessages(&tr, trace.TopicReaderInfo{}, "orders", 1)
					gtrace.TopicOnWriterWrittenMessages(&tr, trace.TopicWriterInfo{Topic: "orders"}, 1)
				}
				readerBefore, writerBefore := cfg.calls(), writer.calls()
				details = 0
				record()
				require.Equal(t, readerBefore, cfg.calls())
				writerAfter := writer.calls()
				require.NotEqual(t, writerBefore, writerAfter)

				details, writerDetails = trace.TopicReaderMessageEvents, 0
				record()
				require.NotEqual(t, readerBefore, cfg.calls())
				require.Equal(t, writerAfter, writer.calls())
			})
		})
	}
}

// emitTopicContractEvents reports volume for a named pull reader and for an unnamed listener.
// Only the listener's terminal failure contributes to the session error counter.
func emitTopicContractEvents(tr trace.Topic) {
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
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", -1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", -1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, listener, "/payments", 1)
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

func checkWriterCounters(t *testing.T, cfg topicTestConfig, tr *trace.Topic, descriptors bool) {
	t.Helper()
	nameLabel := "writer_name"
	sending := "custom_ydb_topic_writer_sending_messages"
	bytes := "custom_ydb_topic_writer_sending_bytes"
	written := "custom_ydb_topic_writer_written_messages"
	var messageUnit, byteUnit string
	if descriptors {
		nameLabel = "writer.name"
		sending = "ydb.topic.writer.sending.messages"
		bytes = "ydb.topic.writer.sending.bytes"
		written = "ydb.topic.writer.written.messages"
		messageUnit, byteUnit = "{message}", "By"
	}
	named := trace.TopicWriterInfo{Topic: "orders", WriterName: "billing"}
	unnamed := trace.TopicWriterInfo{Topic: "/db/./orders/"}
	explicitDefault := trace.TopicWriterInfo{Topic: "/db/orders", WriterName: "default"}
	payments := trace.TopicWriterInfo{Topic: "payments"}
	for _, n := range []int{0, -1} {
		gtrace.TopicOnWriterAcceptedMessages(tr, named, n, int64(n))
		gtrace.TopicOnWriterWrittenMessages(tr, named, n)
	}
	gtrace.TopicOnWriterAcceptedMessages(tr, named, 5, 500)
	gtrace.TopicOnWriterWrittenMessages(tr, named, 4)
	gtrace.TopicOnWriterAcceptedMessages(tr, unnamed, 1, 0)
	gtrace.TopicOnWriterAcceptedMessages(tr, unnamed, 2, 20)
	gtrace.TopicOnWriterAcceptedMessages(tr, explicitDefault, 3, 30)
	gtrace.TopicOnWriterWrittenMessages(tr, unnamed, 1)
	gtrace.TopicOnWriterWrittenMessages(tr, explicitDefault, 2)
	gtrace.TopicOnWriterAcceptedMessages(tr, payments, 7, 70)
	gtrace.TopicOnWriterWrittenMessages(tr, payments, 6)

	writerLabelNames := []string{"endpoint", "database", "topic", nameLabel}
	namedLabels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", nameLabel: "billing",
	}
	unnamedLabels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "topic": "/db/orders", nameLabel: "default",
	}
	paymentsLabels := topicLabels(unnamedLabels, "topic", "/db/payments")
	requireTopicCounter(t, cfg, sending, messageUnit, writerLabelNames,
		&topicTestCounter{labels: namedLabels, adds: []int64{5}},
		&topicTestCounter{labels: unnamedLabels, adds: []int64{1, 2, 3}},
		&topicTestCounter{labels: paymentsLabels, adds: []int64{7}},
	)
	requireTopicCounter(t, cfg, bytes, byteUnit, writerLabelNames,
		&topicTestCounter{labels: namedLabels, adds: []int64{500}},
		&topicTestCounter{labels: unnamedLabels, adds: []int64{20, 30}},
		&topicTestCounter{labels: paymentsLabels, adds: []int64{70}},
	)
	requireTopicCounter(t, cfg, written, messageUnit, writerLabelNames,
		&topicTestCounter{labels: namedLabels, adds: []int64{4}},
		&topicTestCounter{labels: unnamedLabels, adds: []int64{1, 2}},
		&topicTestCounter{labels: paymentsLabels, adds: []int64{6}},
	)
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
	tr := topic(cfg, topicDescriptors{}).bind(topicTestDriver(""))

	for _, tc := range []struct {
		name                   string
		details                trace.Details
		pullMessages, listener bool
		writerMessages         bool
	}{
		{"disabled", trace.TopicReaderCustomerEvents, false, false, false},
		{"pull messages", trace.TopicReaderMessageEvents, true, false, false},
		{"pull stream events", trace.TopicReaderStreamEvents, false, false, false},
		{"listener", trace.TopicListenerStreamEvents, false, true, false},
		{"writer messages", trace.TopicWriterStreamEvents, false, false, true},
		{"writer lifecycle", trace.TopicWriterStreamLifeCycleEvents, false, false, false},
		{"all", trace.DetailsAll, true, true, true},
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

				gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", 1)
				details = 0
				gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", 1)
				gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", -1)
				details = tc.details
				gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", -1)
				gauges := cfg.gauges["custom_ydb_topic_reader_partition_session_count"].gauges
				require.Len(t, gauges, 1)
				require.Equal(t, []float64{1, 1, -1, -1}, gauges[0].adds)
				gauges[0].adds = nil
			}
			before := cfg.calls()
			writer := trace.TopicWriterInfo{Topic: "/orders"}
			gtrace.TopicOnWriterAcceptedMessages(&tr, writer, 1, 1)
			gtrace.TopicOnWriterWrittenMessages(&tr, writer, 1)
			after := cfg.calls()
			for _, name := range []string{
				writerPrefix + "sending_messages", writerPrefix + "sending_bytes", writerPrefix + "written_messages",
			} {
				require.Equal(t, tc.writerMessages, after[name] > before[name], name)
			}
		})
	}
}

func TestTopicDriversShareVectorsAndBindSeparateLabels(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	vectors := topic(cfg, topicDescriptors{})
	first := vectors.bind(topicTestDriver("/first"))
	second := vectors.bind(topicTestDriver("/second"))
	require.Len(t, cfg.vectors, 7)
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

	gtrace.TopicOnReaderPartitionSessionsChanged(&first, reader, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&second, reader, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&first, reader, "/orders", -1)
	gauge := cfg.gauges["custom_ydb_topic_reader_partition_session_count"]
	require.Equal(t, 1, gauge.registrations)
	require.Equal(t, []*topicTestGauge{
		{labels: topicLabels(labels, "database", "/first", "topic", "/orders"), adds: []float64{1, -1}},
		{labels: topicLabels(labels, "database", "/second", "topic", "/orders"), adds: []float64{1}},
	}, gauge.gauges)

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
	tr := topic(cfg, topicDescriptors{}).bind(topicTestDriver(""))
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
			tr := topic(cfg, topicDescriptors{}).bind(topicTestDriver(tc.database))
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
	tr := topic(cfg, topicDescriptors{}).bind(topicTestDriver(""))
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

func TestTopicPartitionSessionGaugeSharesReaderNameWithCounters(t *testing.T) {
	const readerName = "orders-reader"
	const gaugeName = "ydb.topic.reader.partition_session.count"
	for _, listener := range []bool{false, true} {
		t.Run(map[bool]string{false: "pull", true: "listener"}[listener], func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			server := &topicSessionServer{breakFirst: make(chan struct{})}
			breakFirstStream := sync.OnceFunc(func() { close(server.breakFirst) })
			defer breakFirstStream()
			counted, ended := make(chan struct{}, 2), make(chan struct{}, 2)
			db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server),
				WithTraces(recordingConfig{registry: registry, details: trace.TopicReaderMessageEvents |
					trace.TopicReaderPartitionEvents | trace.TopicListenerStreamEvents}),
				// Composed after the metrics hook, so it runs once the counter is updated.
				ydb.WithTraceTopic(trace.Topic{
					OnReaderReceivedMessages: func(trace.TopicReaderMessagesInfo) {
						counted <- struct{}{}
					},
					OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
						if info.Delta < 0 {
							ended <- struct{}{}
						}
					},
				}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": topicSessionServerPath,
				"consumer": "workers", "reader_name": readerName,
			}
			gaugeKey := registry.key(gaugeName, labels)
			received := func() float64 { return registry.value("ydb.topic.reader.received.messages", labels) }

			read, closeReader := startTopicSessionReader(t, db, listener, readerName,
				topicoptions.ReadSelectors{{Path: "orders"}, {Path: "idle"}},
			)
			read()
			xtest.Receive(t, counted, "first message counted")
			require.Equal(t, map[string]float64{gaugeKey: 1}, registry.series(gaugeName))
			require.Equal(t, float64(1), received())

			breakFirstStream()
			read()
			xtest.Receive(t, counted, "second message counted")
			require.Equal(t, float64(2), received())
			xtest.Receive(t, ended, "old stream session end")
			require.Equal(t, map[string]float64{gaugeKey: 1}, registry.series(gaugeName))

			require.NoError(t, closeReader(ctx))
			xtest.Receive(t, ended, "replacement stream session end")
			require.Equal(t, map[string]float64{gaugeKey: 0}, registry.series(gaugeName))
		})
	}
}

func TestTopicPartitionSessionGaugeIgnoresLateAssignment(t *testing.T) {
	ctx := t.Context()
	registry := newRecordingRegistry()
	server := &topicSessionServer{firstStreamEnded: make(chan struct{})}
	received, resume := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(resume) })
	defer release()

	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server),
		WithTraces(recordingConfig{registry: registry}),
		ydb.WithTraceTopic(trace.Topic{OnReaderReceiveGRPCMessage: func(info trace.TopicReaderReceiveGRPCMessageInfo) {
			if info.Message.GetStartPartitionSessionRequest() != nil {
				close(received)
				<-resume
			}
		}}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })
	require.NoError(t, reader.WaitInit(ctx))
	xtest.WaitChannelClosed(t, received)

	closed := make(chan error, 1)
	go func() { closed <- reader.Close(ctx) }()
	xtest.WaitChannelClosed(t, server.firstStreamEnded)
	release()
	require.NoError(t, xtest.Receive(t, closed, "reader closed"))
	require.Empty(t, registry.series("ydb.topic.reader.partition_session.count"))
}

func TestTopicPartitionSessionGaugeDuringConcurrentClose(t *testing.T) {
	const metricName = "ydb.topic.reader.partition_session.count"
	for _, listener := range []bool{false, true} {
		t.Run(map[bool]string{false: "pull", true: "listener"}[listener], func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			server := &topicSessionServer{firstStreamEnded: make(chan struct{})}
			started, resume, ended := make(chan struct{}), make(chan struct{}), make(chan struct{})
			resumeStart := sync.OnceFunc(func() { close(resume) })
			defer resumeStart()
			db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server),
				ydb.WithTraceTopic(trace.Topic{OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					if info.Delta > 0 {
						close(started)
						<-resume
					}
				}}),
				WithTraces(recordingConfig{registry: registry}),
				ydb.WithTraceTopic(trace.Topic{OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					if info.Delta < 0 {
						close(ended)
					}
				}}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			_, closeReader := startTopicSessionReader(t, db, listener, "orders-reader", topicoptions.ReadTopic("orders"))
			xtest.WaitChannelClosed(t, started)

			closed := make(chan error, 1)
			go func() { closed <- closeReader(ctx) }()
			xtest.WaitChannelClosed(t, server.firstStreamEnded)
			require.Empty(t, registry.series(metricName), "closing must not publish before the first start")

			resumeStart()
			require.NoError(t, xtest.Receive(t, closed, "reader closed"))
			xtest.WaitChannelClosed(t, ended)
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": topicSessionServerPath,
				"consumer": "workers", "reader_name": "orders-reader",
			}
			require.Equal(t, map[string]float64{registry.key(metricName, labels): 0}, registry.series(metricName))
		})
	}
}

func TestTopicReaderCloseDoesNotWaitForPartitionSessionGauge(t *testing.T) {
	for _, listener := range []bool{false, true} {
		t.Run(map[bool]string{false: "pull", true: "listener"}[listener], func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			reportingEnd, releaseEnd := make(chan struct{}), make(chan struct{})
			release := sync.OnceFunc(func() { close(releaseEnd) })
			defer release()

			db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicSessionServer{}),
				ydb.WithTraceTopic(trace.Topic{OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					if info.Delta < 0 {
						close(reportingEnd)
						<-releaseEnd
					}
				}}),
				WithTraces(recordingConfig{registry: registry}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			read, closeReader := startTopicSessionReader(t, db, listener, "orders-reader", topicoptions.ReadTopic("orders"))
			read()

			closed := make(chan error, 1)
			go func() { closed <- closeReader(ctx) }()
			xtest.WaitChannelClosed(t, reportingEnd)
			require.NoError(t, xtest.Receive(t, closed, "reader closes while the session gauge update is blocked"))

			release()
		})
	}
}

func TestTopicPartitionSessionGaugeReleasesDriverWithRetainedMessage(t *testing.T) {
	message, driver := readMessageFromClosedDriver(t)
	defer runtime.KeepAlive(message)

	runtime.GC()
	runtime.GC()
	require.True(t, driver.Value() == nil, "keeping a topic message must allow its closed driver to be collected")
	require.ErrorIs(t, message.Context().Err(), context.Canceled)
	require.Equal(t, topicSessionServerPath, message.Topic())
	data, err := io.ReadAll(message)
	require.NoError(t, err)
	require.Equal(t, "m", string(data))
}

func requireNoTopicWriterCounters(t *testing.T, registry *recordingRegistry) {
	t.Helper()
	for _, metric := range []string{
		"ydb.topic.writer.sending.messages", "ydb.topic.writer.sending.bytes",
		"ydb.topic.writer.written.messages",
	} {
		require.Empty(t, registry.series(metric), metric)
	}
}

type atomicDetails struct{ atomic.Uint64 }

func (d *atomicDetails) Details() trace.Details { return trace.Details(d.Load()) }

type topicTestConfig struct {
	fuzzConfig

	scope   string
	mask    *trace.Details
	vectors map[string]*topicTestVector
	gauges  map[string]*topicTestGaugeVector
}

func newTopicTestConfig(mask *trace.Details) topicTestConfig {
	return topicTestConfig{
		scope: "custom_ydb", mask: mask,
		vectors: make(map[string]*topicTestVector), gauges: make(map[string]*topicTestGaugeVector),
	}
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

func (c topicTestConfig) GaugeVec(name string, names ...string) GaugeVec {
	return c.gauge(c.scope+"_"+name, "", names)
}

func (c topicTestConfig) gauge(name, unit string, names []string) GaugeVec {
	if v := c.gauges[name]; v != nil {
		v.registrations++

		return v
	}
	v := &topicTestGaugeVector{unit: unit, names: names, registrations: 1}
	c.gauges[name] = v

	return v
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

type topicTestCounterDescriptors struct {
	Config
	RegistryWithDescriptors
}

func (c topicTestCounterDescriptors) WithSystem(scope string) Config {
	return topicTestCounterDescriptors{c.Config.WithSystem(scope), c.RegistryWithDescriptors}
}

func (c topicTestDescriptors) WithSystem(scope string) Config {
	return topicTestDescriptors{c.topicTestConfig.WithSystem(scope).(topicTestConfig)}
}

func (c topicTestDescriptors) CounterVecWithDescriptor(name, unit string, names ...string) CounterVec {
	return c.vector(name, unit, names)
}

func (c topicTestDescriptors) GaugeVecWithDescriptor(name, unit string, names ...string) GaugeVec {
	return c.gauge(name, unit, names)
}

type topicTestGaugeVector struct {
	registrations int
	unit          string
	names         []string
	gauges        []*topicTestGauge
}

func (v *topicTestGaugeVector) With(labels map[string]string) Gauge {
	for _, gauge := range v.gauges {
		if maps.Equal(gauge.labels, labels) {
			return gauge
		}
	}
	gauge := &topicTestGauge{labels: labels}
	v.gauges = append(v.gauges, gauge)

	return gauge
}

type topicTestGauge struct {
	labels map[string]string
	adds   []float64
	sets   []float64
}

func (g *topicTestGauge) Add(delta float64) { g.adds = append(g.adds, delta) }
func (g *topicTestGauge) Set(value float64) { g.sets = append(g.sets, value) }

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

// For ordinary writes the first session fails after storing message 1. Its retry receives a skipped ACK.
type topicWriterTestServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	firstMessageAttempts atomic.Int64
	transaction          *topicTestTransaction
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
	if err := stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamWriteMessage_InitResponse{SessionId: "test"},
		},
	}); err != nil {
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
			case message.GetSeqNo() == 1:
				if s.firstMessageAttempts.Add(1) == 1 {
					return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{Status: Ydb.StatusIds_UNAVAILABLE})
				}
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

func sendTopicTestInit(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	return stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "test"},
		},
	})
}

func startTopicSessionReader(
	t *testing.T, db *ydb.Driver, listener bool, name string, selectors topicoptions.ReadSelectors,
) (read func(), closeReader func(context.Context) error) {
	t.Helper()
	ctx := t.Context()
	if listener {
		messages := make(chan struct{}, 2)
		l, err := db.Topic().StartListener("workers", topicSessionHandler{messages: messages},
			selectors, topicoptions.WithListenerReaderName(name),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = l.Close(context.Background()) })

		return func() { xtest.Receive(t, messages, "listener message") }, l.Close
	}
	reader, err := db.Topic().StartReader("workers", selectors, topicoptions.WithReaderName(name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })

	return func() {
		_, err := reader.ReadMessage(ctx)
		require.NoError(t, err)
	}, reader.Close
}

func readMessageFromClosedDriver(t *testing.T) (*topicreader.Message, weak.Pointer[ydb.Driver]) {
	t.Helper()
	ctx := t.Context()
	ended := make(chan struct{})
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), &topicSessionServer{}),
		WithTraces(recordingConfig{registry: newRecordingRegistry()}),
		ydb.WithTraceTopic(trace.Topic{OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			if info.Delta < 0 {
				close(ended)
			}
		}}),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, db.Close(ctx)) }()
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"))
	require.NoError(t, err)
	defer func() { _ = reader.Close(context.Background()) }()

	message, err := reader.ReadMessage(ctx)
	require.NoError(t, err)
	require.NoError(t, reader.Close(ctx))
	xtest.WaitChannelClosed(t, ended)

	return message, weak.Make(db)
}

type topicSessionHandler struct {
	topiclistener.BaseHandler

	messages chan<- struct{}
}

func (h topicSessionHandler) OnReadMessages(context.Context, *topiclistener.ReadMessages) error {
	h.messages <- struct{}{}

	return nil
}

// The server path is deliberately non-canonical to detect normalization of metric labels.
const topicSessionServerPath = "/local//orders"

// topicSessionServer opens one partition session with one message per stream and breaks the first stream
// when breakFirst is closed.
type topicSessionServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	breakFirst       chan struct{}
	firstStreamEnded chan struct{}
	attempts         atomic.Int64
}

func (s *topicSessionServer) StreamRead(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	session := s.attempts.Add(1)
	if session == 1 && s.firstStreamEnded != nil {
		defer close(s.firstStreamEnded)
	}
	if err := sendTopicTestInit(stream); err != nil {
		return err
	}
	if err := stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_StartPartitionSessionRequest{
			StartPartitionSessionRequest: &Ydb_Topic.StreamReadMessage_StartPartitionSessionRequest{
				PartitionSession: &Ydb_Topic.StreamReadMessage_PartitionSession{
					PartitionSessionId: session,
					Path:               topicSessionServerPath,
				},
				PartitionOffsets: &Ydb_Topic.OffsetsRange{End: 1},
			},
		},
	}); err != nil {
		return err
	}
	if err := waitForTopicSessionRead(stream, session); err != nil {
		if errors.Is(err, io.EOF) {
			return nil
		}

		return err
	}
	if err := stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_ReadResponse{
			ReadResponse: &Ydb_Topic.StreamReadMessage_ReadResponse{
				BytesSize: 1,
				PartitionData: []*Ydb_Topic.StreamReadMessage_ReadResponse_PartitionData{{
					PartitionSessionId: session,
					Batches: []*Ydb_Topic.StreamReadMessage_ReadResponse_Batch{{
						Codec: int32(Ydb_Topic.Codec_CODEC_RAW),
						MessageData: []*Ydb_Topic.StreamReadMessage_ReadResponse_MessageData{
							{Data: []byte("m"), UncompressedSize: 1},
						},
					}},
				}},
			},
		},
	}); err != nil {
		return err
	}
	if session == 1 && s.breakFirst != nil {
		<-s.breakFirst

		return grpcStatus.Error(grpcCodes.Unavailable, "stream lost")
	}
	for {
		if _, err := stream.Recv(); err != nil {
			if errors.Is(err, io.EOF) {
				return nil
			}

			return err
		}
	}
}

func waitForTopicSessionRead(stream Ydb_Topic_V1.TopicService_StreamReadServer, session int64) error {
	var started, hasCredit bool
	for !started || !hasCredit {
		request, err := stream.Recv()
		if err != nil {
			return err
		}
		if response := request.GetStartPartitionSessionResponse(); response != nil {
			if got := response.GetPartitionSessionId(); got != session {
				return grpcStatus.Errorf(grpcCodes.InvalidArgument, "start acknowledgement for session %d, want %d", got, session)
			}
			started = true
		}
		hasCredit = hasCredit || request.GetReadRequest().GetBytesSize() > 0
	}

	return nil
}
