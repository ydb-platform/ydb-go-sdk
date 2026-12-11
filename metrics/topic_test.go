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
	}

	const name = "ydb.topic.reader.session.errors"
	details := trace.TopicListenerStreamEvents

	t.Run("root descriptors with legacy scopes", func(t *testing.T) {
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		WithTraces(rootConfig{Config: newTopicTestConfig(&details), RegistryWithDescriptors: root})
		require.Len(t, root.vectors, 6)
		require.Contains(t, root.vectors, name)
		require.Equal(t, "{error}", root.vectors[name].unit)
	})

	t.Run("root gauge descriptors with legacy scopes", func(t *testing.T) {
		type rootGaugeConfig struct {
			Config
			RegistryWithDescriptors
			RegistryWithGaugeDescriptors
		}
		root := topicTestDescriptors{newTopicTestConfig(&details)}
		WithTraces(rootGaugeConfig{
			Config: newTopicTestConfig(&details), RegistryWithDescriptors: root, RegistryWithGaugeDescriptors: root,
		})
		require.Len(t, root.vectors, 8)
		require.Equal(t, "By", root.vectors["ydb.topic.reader.credit_balance_bytes"].unit)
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
		name                                      string
		received, delivered, bytes, sessionErrors string
		queued, acknowledged, buffered, credit    string
		readerNameLabel, errorTypeLabel           string
		messageUnit, bytesUnit, errorUnit         string
		descriptors                               bool
	}{
		{
			name:            "legacy",
			received:        "custom_ydb_topic_reader_received_messages",
			delivered:       "custom_ydb_topic_reader_delivered_messages",
			bytes:           "custom_ydb_topic_reader_received_bytes",
			sessionErrors:   "custom_ydb_topic_reader_session_errors",
			queued:          "custom_ydb_topic_reader_commit_queued",
			acknowledged:    "custom_ydb_topic_reader_commit_acknowledged",
			buffered:        "custom_ydb_topic_reader_local_buffer_messages",
			credit:          "custom_ydb_topic_reader_credit_balance_bytes",
			readerNameLabel: "reader_name", errorTypeLabel: "error_type",
		},
		{
			name:            "descriptor",
			received:        "ydb.topic.reader.received.messages",
			delivered:       "ydb.topic.reader.delivered.messages",
			bytes:           "ydb.topic.reader.received.bytes",
			sessionErrors:   "ydb.topic.reader.session.errors",
			queued:          "ydb.topic.reader.commit.queued",
			acknowledged:    "ydb.topic.reader.commit.acknowledged",
			buffered:        "ydb.topic.reader.local_buffer.messages",
			credit:          "ydb.topic.reader.credit_balance_bytes",
			readerNameLabel: "reader.name", errorTypeLabel: "error.type",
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
			requireTopicCounter(t, cfg, tc.queued, tc.messageUnit, messageLabelNames,
				&topicTestCounter{labels: pullMessages, adds: []int64{5}},
				&topicTestCounter{labels: listenerMessages, adds: []int64{2}},
			)
			requireTopicCounter(t, cfg, tc.acknowledged, tc.messageUnit, messageLabelNames,
				&topicTestCounter{labels: pullMessages, adds: []int64{4}},
				&topicTestCounter{labels: listenerMessages, adds: []int64{2}},
			)
			streamLabelNames := []string{"endpoint", "database", "consumer", tc.readerNameLabel}
			requireTopicCounter(t, cfg, tc.buffered, tc.messageUnit, streamLabelNames,
				&topicTestCounter{labels: pull, adds: []int64{3, -1}},
				&topicTestCounter{labels: listener, adds: []int64{1}},
			)
			requireTopicCounter(t, cfg, tc.credit, tc.bytesUnit, streamLabelNames,
				&topicTestCounter{labels: pull, adds: []int64{100, -60}},
			)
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
		gtrace.TopicOnReaderCommitQueued(&tr, pull, "/orders", n)
		gtrace.TopicOnReaderCommittedNotify(&tr, nil, "", "/orders", 0, 0, 0, pull, int64(n))
	}
	gtrace.TopicOnReaderBalanceChanged(&tr, pull, 0, 0)
	gtrace.TopicOnReaderSessionError(&tr, listener, true, nil)
	disconnected := grpcStatus.Error(grpcCodes.Unavailable, "disconnected")
	gtrace.TopicOnReaderReceivedMessages(&tr, pull, "/orders", 12)
	gtrace.TopicOnReaderDeliveredMessages(&tr, pull, "/orders", 8)
	gtrace.TopicOnReaderReceivedBytes(&tr, pull, 100)
	gtrace.TopicOnReaderSessionError(&tr, pull, true, disconnected)
	gtrace.TopicOnReaderCommitQueued(&tr, pull, "/orders", 5)
	gtrace.TopicOnReaderCommittedNotify(&tr, nil, "", "/orders", 0, 0, 0, pull, 4)
	gtrace.TopicOnReaderBalanceChanged(&tr, pull, 3, 100)
	gtrace.TopicOnReaderBalanceChanged(&tr, pull, -1, -60)
	gtrace.TopicOnReaderReceivedMessages(&tr, listener, "/payments", 3)
	gtrace.TopicOnReaderDeliveredMessages(&tr, listener, "/payments", 2)
	gtrace.TopicOnReaderReceivedBytes(&tr, listener, 40)
	gtrace.TopicOnReaderSessionError(&tr, listener, false, disconnected)
	gtrace.TopicOnReaderCommitQueued(&tr, listener, "/payments", 2)
	gtrace.TopicOnReaderCommittedNotify(&tr, nil, "", "/payments", 0, 0, 0, listener, 2)
	gtrace.TopicOnReaderBalanceChanged(&tr, listener, 1, 0)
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
		name                                string
		details                             trace.Details
		pullMessages, pullCommits, listener bool
	}{
		{"disabled", trace.TopicReaderCustomerEvents, false, false, false},
		{"pull messages", trace.TopicReaderMessageEvents, true, false, false},
		{"pull stream events", trace.TopicReaderStreamEvents, false, true, false},
		{"listener", trace.TopicListenerStreamEvents, false, false, true},
		{"all", trace.DetailsAll, true, true, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details = tc.details
			for _, listener := range []bool{false, true} {
				messages, commits := tc.pullMessages, tc.pullCommits
				if listener {
					messages, commits = tc.listener, tc.listener
				}
				before := cfg.calls()
				reader := trace.TopicReaderInfo{Listener: listener}
				gtrace.TopicOnReaderReceivedMessages(&tr, reader, "/orders", 1)
				gtrace.TopicOnReaderDeliveredMessages(&tr, reader, "/orders", 1)
				gtrace.TopicOnReaderReceivedBytes(&tr, reader, 1)
				gtrace.TopicOnReaderSessionError(&tr, reader, false, errors.New("failure"))
				gtrace.TopicOnReaderCommitQueued(&tr, reader, "/orders", 1)
				gtrace.TopicOnReaderCommittedNotify(&tr, nil, "", "/orders", 0, 0, 0, reader, 1)
				gtrace.TopicOnReaderBalanceChanged(&tr, reader, 1, 1)
				after := cfg.calls()
				for _, name := range []string{"received_messages", "delivered_messages", "received_bytes"} {
					require.Equal(t, messages, after[name] > before[name], name)
				}
				for _, name := range []string{"commit_queued", "commit_acknowledged"} {
					require.Equal(t, commits, after[name] > before[name], name)
				}
				for _, name := range []string{"local_buffer_messages", "credit_balance_bytes"} {
					require.Greater(t, after[name], before[name], name)
				}
				require.Equal(t, listener && tc.listener, after["session_errors"] > before["session_errors"])
			}
		})
	}
}

func TestTopicBalanceGaugesStayBalancedAcrossDetailChanges(t *testing.T) {
	details := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil).bind(topicTestDriver(""))
	reader := trace.TopicReaderInfo{}
	gtrace.TopicOnReaderBalanceChanged(&tr, reader, 3, 100)
	details = 0
	gtrace.TopicOnReaderBalanceChanged(&tr, reader, -1, -60)
	details = trace.TopicReaderMessageEvents
	gtrace.TopicOnReaderBalanceChanged(&tr, reader, -2, -40)
	require.Equal(t, []int64{3, -1, -2}, cfg.vectors["custom_ydb_topic_reader_local_buffer_messages"].counters[0].adds)
	require.Equal(t, []int64{100, -60, -40}, cfg.vectors["custom_ydb_topic_reader_credit_balance_bytes"].counters[0].adds)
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
		name = strings.TrimPrefix(name, "custom_ydb_topic_reader_")
		for _, counter := range v.counters {
			calls[name] += len(counter.adds) + counter.incs
		}
	}

	return calls
}

func (c topicTestConfig) CounterVec(name string, names ...string) CounterVec {
	return c.vector(c.scope+"_"+name, "", names)
}

func (c topicTestConfig) GaugeVec(name string, names ...string) GaugeVec {
	return topicTestGaugeVec{c.vector(c.scope+"_"+name, "", names)}
}

func (c topicTestConfig) vector(name, unit string, names []string) *topicTestVector {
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
	return topicTestGaugeVec{c.vector(name, unit, names)}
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

type topicTestGaugeVec struct{ *topicTestVector }

func (v topicTestGaugeVec) With(labels map[string]string) Gauge {
	return topicTestGauge{v.topicTestVector.With(labels).(*topicTestCounter)}
}

type topicTestGauge struct{ counter *topicTestCounter }

func (g topicTestGauge) Add(delta float64) { g.counter.adds = append(g.counter.adds, int64(delta)) }
func (topicTestGauge) Set(float64)         {}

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
