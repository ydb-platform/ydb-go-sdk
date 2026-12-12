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
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topiclistener"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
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

func TestWithTracesSelectsTopicDescriptorRegistry(t *testing.T) {
	type rootConfig struct {
		Config
		RegistryWithDescriptors
		RegistryWithGaugeDescriptors
	}

	const name, gaugeName = "ydb.topic.reader.session.errors", "ydb.topic.reader.partition_session.count"
	details := trace.TopicListenerStreamEvents

	t.Run("root descriptors with legacy scopes", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scoped := newTopicTestConfig(&details)
		WithTraces(rootConfig{Config: scoped, RegistryWithDescriptors: root, RegistryWithGaugeDescriptors: root})
		require.Len(t, root.vectors, 4)
		require.Contains(t, root.vectors, name)
		require.Equal(t, "{error}", root.vectors[name].unit)
		require.NotContains(t, scoped.gauges, "custom_ydb_ydb_topic_reader_partition_session_count")
		require.Len(t, root.gauges, 1)
		require.Equal(t, "{session}", root.gauges[gaugeName].unit)
	})

	t.Run("scoped descriptors take precedence", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scoped := topicTestDescriptors{newTopicTestConfig(&details)}
		WithTraces(rootConfig{Config: scoped, RegistryWithDescriptors: root, RegistryWithGaugeDescriptors: root})
		require.Empty(t, root.vectors)
		require.Contains(t, scoped.vectors, name)
		require.Equal(t, "{error}", scoped.vectors[name].unit)
		require.Empty(t, root.gauges)
		require.Equal(t, "{session}", scoped.gauges[gaugeName].unit)
	})

	t.Run("gauge descriptors need descriptor counters", func(t *testing.T) {
		type gaugeRootConfig struct {
			Config
			RegistryWithGaugeDescriptors
		}
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		scoped := newTopicTestConfig(&details)
		WithTraces(gaugeRootConfig{Config: scoped, RegistryWithGaugeDescriptors: root})
		require.Empty(t, root.gauges)
		require.Equal(t, []string{"endpoint", "database", "topic", "consumer", "reader_name"},
			scoped.gauges["custom_ydb_ydb_topic_reader_partition_session_count"].names)
	})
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
					{labels: pullMessages, adds: []float64{1}},
					{labels: pullMessages, adds: []float64{1}},
					{labels: pullMessages, adds: []float64{-2}},
					{labels: listenerMessages, adds: []float64{1}},
				},
			}}, cfg.gauges)
		})
	}
}

// emitTopicContractEvents reports volume for a named pull reader and for an unnamed listener.
// Only the listener's terminal failure contributes to the session error counter.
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
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", 1)
	gtrace.TopicOnReaderPartitionSessionsChanged(&tr, pull, "/orders", -2)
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

func TestTopicCounterDetails(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil).bind(topicTestDriver(""))

	for _, tc := range []struct {
		name                   string
		details                trace.Details
		pullMessages, listener bool
	}{
		{"disabled", trace.TopicReaderCustomerEvents, false, false},
		{"pull messages", trace.TopicReaderMessageEvents, true, false},
		{"pull stream events", trace.TopicReaderStreamEvents, false, false},
		{"listener", trace.TopicListenerStreamEvents, false, true},
		{"all", trace.DetailsAll, true, true},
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
				gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", 1)
				after := cfg.calls()
				for _, name := range []string{"received_messages", "delivered_messages", "received_bytes"} {
					require.Equal(t, messages, after[name] > before[name], name)
				}
				require.Equal(t, listener && tc.listener, after["session_errors"] > before["session_errors"])
				require.Greater(t, after["partition_session_count"], before["partition_session_count"])
			}
		})
	}
}

func TestTopicPartitionSessionGaugeStaysBalancedAcrossDetailChanges(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil).bind(topicTestDriver(""))
	for _, listener := range []bool{false, true} {
		reader := trace.TopicReaderInfo{Listener: listener}
		gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", 1)
		details = 0
		gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", 1)
		gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", -1)
		details = trace.DetailsAll
		gtrace.TopicOnReaderPartitionSessionsChanged(&tr, reader, "/orders", -1)
	}
	var adds []float64
	for _, gauge := range cfg.gauges["custom_ydb_topic_reader_partition_session_count"].gauges {
		adds = append(adds, gauge.adds...)
	}
	require.Equal(t, []float64{1, 1, -1, -1, 1, 1, -1, -1}, adds)
}

func TestTopicDriversShareVectorsAndBindSeparateLabels(t *testing.T) {
	details := trace.DetailsAll
	cfg := newTopicTestConfig(&details)
	vectors := topic(cfg, nil)
	first := vectors.bind(topicTestDriver("/first"))
	second := vectors.bind(topicTestDriver("/second"))
	require.Len(t, cfg.vectors, 4)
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
		name = strings.TrimPrefix(name, "custom_ydb_topic_reader_")
		for _, counter := range v.counters {
			calls[name] += len(counter.adds) + counter.incs
		}
	}
	for name, v := range c.gauges {
		name = strings.TrimPrefix(name, "custom_ydb_topic_reader_")
		for _, gauge := range v.gauges {
			calls[name] += len(gauge.adds)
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

type topicTestDescriptors struct{ topicTestConfig }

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

func sendTopicTestInit(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	return stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "test"},
		},
	})
}

func TestTopicPartitionSessionGaugeSharesReaderNameWithCounters(t *testing.T) {
	const readerName = "orders-reader"
	for _, listener := range []bool{false, true} {
		t.Run(map[bool]string{false: "pull", true: "listener"}[listener], func(t *testing.T) {
			ctx := t.Context()
			registry := newRecordingRegistry()
			server := &topicSessionServer{breakFirst: make(chan struct{})}
			counted := make(chan struct{}, 2)
			db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server),
				WithTraces(recordingConfig{registry: registry, details: trace.TopicReaderMessageEvents |
					trace.TopicReaderPartitionEvents | trace.TopicListenerStreamEvents}),
				// Composed after the metrics hook, so it runs once the counter is updated.
				ydb.WithTraceTopic(trace.Topic{OnReaderReceivedMessages: func(trace.TopicReaderMessagesInfo) {
					counted <- struct{}{}
				}}),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(context.Background()) })
			labels := map[string]string{
				"endpoint": db.Endpoint(), "database": db.Name(), "topic": "orders",
				"consumer": "workers", "reader_name": readerName,
			}
			value := func(name string) float64 { return registry.value("ydb.topic.reader."+name, labels) }

			read, closeReader := startTopicSessionReader(t, db, listener, readerName)
			read()
			xtest.Receive(t, counted, "first message counted")
			require.Equal(t, float64(1), value("partition_session.count"))
			require.Equal(t, float64(1), value("received.messages"))

			close(server.breakFirst)
			read()
			xtest.Receive(t, counted, "second message counted")
			require.Equal(t, float64(1), value("partition_session.count"), "the lost stream ends its session")
			require.Equal(t, float64(2), value("received.messages"))

			closeReader()
			require.Equal(t, map[string]float64{
				registry.key("ydb.topic.reader.partition_session.count", labels): 0,
			}, registry.series("ydb.topic.reader.partition_session.count"))
		})
	}
}

func startTopicSessionReader(t *testing.T, db *ydb.Driver, listener bool, name string) (read, closeReader func()) {
	t.Helper()
	ctx := t.Context()
	if listener {
		messages := make(chan struct{}, 2)
		l, err := db.Topic().StartListener("workers", topicSessionHandler{messages: messages},
			topicoptions.ReadTopic("orders"), topicoptions.WithListenerReaderName(name),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = l.Close(context.Background()) })

		return func() { xtest.Receive(t, messages, "listener message") }, func() { require.NoError(t, l.Close(ctx)) }
	}
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"), topicoptions.WithReaderName(name))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })

	return func() {
			_, err := reader.ReadMessage(ctx)
			require.NoError(t, err)
		}, func() {
			require.NoError(t, reader.Close(ctx))
		}
}

type topicSessionHandler struct {
	topiclistener.BaseHandler

	messages chan<- struct{}
}

func (h topicSessionHandler) OnReadMessages(context.Context, *topiclistener.ReadMessages) error {
	h.messages <- struct{}{}

	return nil
}

// topicSessionServer opens one partition session with one message per stream and breaks the first stream
// when breakFirst is closed.
type topicSessionServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	breakFirst chan struct{}
	attempts   atomic.Int64
}

func (s *topicSessionServer) StreamRead(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	session := s.attempts.Add(1)
	for _, message := range []*Ydb_Topic.StreamReadMessage_FromServer{
		{ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "test"},
		}},
		{ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_StartPartitionSessionRequest{
			StartPartitionSessionRequest: &Ydb_Topic.StreamReadMessage_StartPartitionSessionRequest{
				PartitionSession: &Ydb_Topic.StreamReadMessage_PartitionSession{PartitionSessionId: session, Path: "orders"},
				PartitionOffsets: &Ydb_Topic.OffsetsRange{End: 1},
			},
		}},
		{ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_ReadResponse{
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
		}},
	} {
		message.Status = Ydb.StatusIds_SUCCESS
		if err := stream.Send(message); err != nil {
			return err
		}
	}
	closed := make(chan error, 1)
	go func() {
		for {
			if _, err := stream.Recv(); err != nil {
				closed <- err

				return
			}
		}
	}()
	breakStream := s.breakFirst
	if session != 1 {
		breakStream = nil
	}
	select {
	case <-breakStream:
		return grpcStatus.Error(grpcCodes.Unavailable, "stream lost")
	case err := <-closed:
		if errors.Is(err, io.EOF) {
			return nil
		}

		return err
	}
}
