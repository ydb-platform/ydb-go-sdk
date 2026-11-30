package metrics

import (
	"errors"
	"maps"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicCounterRegistryContract(t *testing.T) {
	for _, format := range []struct {
		name, prefix, separator, readerName, errorType string
	}{
		{"legacy", "custom_ydb_topic_reader_", "_", "reader_name", "error_type"},
		{"descriptor", "ydb.topic.reader.", ".", "reader.name", "error.type"},
	} {
		t.Run(format.name, func(t *testing.T) {
			details := trace.DetailsAll
			cfg := newTopicTestConfig(&details)
			var registry Config = cfg
			descriptors := format.name == "descriptor"
			if descriptors {
				registry = topicTestDescriptors{cfg}
			}
			factory := topicReaderMetrics(registry)
			require.Len(t, cfg.vectors, 6)
			for i, consumer := range []string{"workers", ""} {
				m := factory(internalConfig.TopicReaderLabels{
					Endpoint: "node:2135", Database: "/db", Consumer: consumer, ReaderName: "orders",
				}, i == 1)
				commit := m.BindCommit("/orders")
				for _, n := range []int{0, -1} {
					m.Received("/orders", n)
					m.Delivered("/orders", n)
					m.ReceivedBytes(n)
					commit.Queued(int64(n))
					commit.Acknowledged(int64(n))
				}
				m.SessionError(false, nil)
				m.Received("/orders", 12)
				m.Delivered("/orders", 8)
				m.ReceivedBytes(100)
				const queued int64 = 1<<53 + 1
				commit.Queued(queued)
				commit.Acknowledged(queued - 2)
				m.SessionError(i == 0, grpcStatus.Error(grpcCodes.Unavailable, "disconnected"))

				base := map[string]string{"endpoint": "node:2135", "database": "/db", format.readerName: "orders"}
				if consumer != "" || !descriptors {
					base["consumer"] = consumer
				}
				messages := maps.Clone(base)
				messages["topic"] = "/orders"
				session := maps.Clone(base)
				session["retry_decision"] = "retry"
				if i == 1 {
					session["retry_decision"] = "stop"
				}
				session["status_code"], session[format.errorType] = "Unavailable", "transport_error"
				messageNames := []string{"endpoint", "database", "topic", "consumer", format.readerName}
				streamNames := []string{"endpoint", "database", "consumer", format.readerName}
				check := func(suffix, unit string, names []string, labels map[string]string, add int64, incs int) {
					t.Helper()
					name := format.prefix + strings.ReplaceAll(suffix, ".", format.separator)
					vec := cfg.vectors[name]
					require.NotNil(t, vec, name)
					if descriptors {
						require.Equal(t, unit, vec.unit, name)
					}
					require.Equal(t, names, vec.names, name)
					require.Equal(t, labels, vec.labels, name)
					require.Equal(t, incs*(i+1), vec.incs, name)
					require.Equal(t, i+1, len(vec.adds)+vec.incs, name)
					if incs == 0 {
						require.Equal(t, add, vec.adds[i], name)
					}
				}
				check("received.messages", "{message}", messageNames, messages, 12, 0)
				check("delivered.messages", "{message}", messageNames, messages, 8, 0)
				check("received.bytes", "By", streamNames, base, 100, 0)
				check("commit.queued", "{message}", messageNames, messages, queued, 0)
				check("commit.acknowledged", "{message}", messageNames, messages, queued-2, 0)
				errorNames := append(streamNames, "retry_decision", "status_code", format.errorType)
				check("session.errors", "{error}", errorNames, session, 0, 1)
			}
		})
	}
}

func TestTopicGaugeRegistryContract(t *testing.T) {
	// A registry can implement either descriptor interface independently.
	for _, format := range []struct {
		name, prefix, separator, readerName string
	}{
		{"counter descriptors only", "custom_ydb_topic_reader_", "_", "reader_name"},
		{"gauge descriptors only", "ydb.topic.reader.", ".", "reader.name"},
	} {
		t.Run(format.name, func(t *testing.T) {
			details := trace.DetailsAll
			cfg := newTopicTestConfig(&details)
			var registry Config = topicTestDescriptors{cfg}
			descriptors := format.name == "gauge descriptors only"
			if descriptors {
				registry = topicTestGaugeDescriptors{cfg}
			}
			factory := topicReaderMetrics(registry)
			require.Len(t, cfg.gauges, 2)
			for i, consumer := range []string{"workers", ""} {
				m := factory(internalConfig.TopicReaderLabels{
					Endpoint: "node:2135", Database: "/db", Consumer: consumer, ReaderName: "orders",
				}, i == 1)
				m.BufferMessages(0)
				m.BufferMessages(5)
				m.BufferMessages(-2)
				m.CreditBalance(0)
				m.CreditBalance(-16)
				m.CreditBalance(24)

				labels := map[string]string{"endpoint": "node:2135", "database": "/db", format.readerName: "orders"}
				if consumer != "" || !descriptors {
					labels["consumer"] = consumer
				}
				check := func(suffix, unit string, deltas []float64) {
					t.Helper()
					name := format.prefix + strings.ReplaceAll(suffix, ".", format.separator)
					vec := cfg.gauges[name]
					require.NotNil(t, vec, name)
					if descriptors {
						require.Equal(t, unit, vec.unit, name)
					}
					require.Equal(t, []string{"endpoint", "database", "consumer", format.readerName}, vec.names)
					require.Equal(t, labels, vec.labels)
					require.Equal(t, i+1, vec.bindings)
					require.Equal(t, 2*(i+1), len(vec.deltas))
					require.Equal(t, deltas, vec.deltas[2*i:])
				}
				check("local_buffer.messages", "{message}", []float64{5, -2})
				check("credit_balance_bytes", "By", []float64{-16, 24})
			}
		})
	}
}

func TestTopicReaderMetricDetails(t *testing.T) {
	for _, tc := range []struct {
		name                               string
		details                            trace.Details
		pullMessages, pullStream, listener bool
		counters, gauges                   int
	}{
		{"disabled", trace.TopicReaderCustomerEvents, false, false, false, 0, 0},
		{"pull messages", trace.TopicReaderMessageEvents, true, false, false, 3, 2},
		{"pull stream", trace.TopicReaderStreamEvents, false, true, false, 3, 0},
		{"listener", trace.TopicListenerStreamEvents, false, false, true, 6, 2},
		{"all", trace.DetailsAll, true, true, true, 6, 2},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details := tc.details
			cfg := newTopicTestConfig(&details)
			factory := topicReaderMetrics(cfg)
			details = ^details
			require.Len(t, cfg.vectors, tc.counters)
			require.Len(t, cfg.gauges, tc.gauges)
			if tc.counters == 0 {
				require.Nil(t, factory)

				return
			}
			pull := factory(internalConfig.TopicReaderLabels{}, false)
			require.Equal(t, tc.pullMessages, pull.Received != nil)
			require.Equal(t, tc.pullMessages, pull.Delivered != nil)
			require.Equal(t, tc.pullMessages, pull.ReceivedBytes != nil)
			require.Equal(t, tc.pullMessages, pull.BufferMessages != nil)
			require.Equal(t, tc.pullMessages, pull.CreditBalance != nil)
			require.Equal(t, tc.pullStream, pull.SessionError != nil)
			require.Equal(t, tc.pullStream, pull.BindCommit != nil)
			listener := factory(internalConfig.TopicReaderLabels{}, true)
			require.Equal(t, tc.listener, listener.Received != nil)
			require.Equal(t, tc.listener, listener.Delivered != nil)
			require.Equal(t, tc.listener, listener.ReceivedBytes != nil)
			require.Equal(t, tc.listener, listener.BufferMessages != nil)
			require.Equal(t, tc.listener, listener.CreditBalance != nil)
			require.Equal(t, tc.listener, listener.BindCommit != nil)
			require.Equal(t, tc.listener, listener.SessionError != nil)
		})
	}
}

func TestTopicReceivedBytesBindsOncePerReader(t *testing.T) {
	details := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&details)
	m := topicReaderMetrics(cfg)(internalConfig.TopicReaderLabels{}, false)
	v := cfg.vectors["custom_ydb_topic_reader_received_bytes"]
	require.Equal(t, 1, v.bindings)
	m.ReceivedBytes(100)
	m.ReceivedBytes(250)
	require.Equal(t, []int64{100, 250}, v.adds)
	require.Equal(t, 1, v.bindings)
}

func TestTopicMessageCountersBindOncePerTopic(t *testing.T) {
	details := trace.TopicReaderMessageEvents | trace.TopicReaderStreamEvents
	cfg := newTopicTestConfig(&details)
	m := topicReaderMetrics(cfg)(internalConfig.TopicReaderLabels{}, false)
	for _, topic := range []string{"/a", "/b", "/a", "/b"} {
		m.Received(topic, 2)
		commit := m.BindCommit(topic)
		commit.Queued(2)
		commit.Acknowledged(2)
	}
	for _, name := range []string{"received_messages", "commit_queued", "commit_acknowledged"} {
		v := cfg.vectors["custom_ydb_topic_reader_"+name]
		require.Equal(t, []int64{2, 2, 2, 2}, v.adds, name)
		require.Equal(t, 2, v.bindings, name)
	}
}

func TestTopicCommitBindingDetectsCounterCapabilities(t *testing.T) {
	details := trace.TopicReaderStreamEvents
	cfg := newTopicTestConfig(&details)
	m := topicReaderMetrics(cfg)(internalConfig.TopicReaderLabels{}, false)
	queued := cfg.vectors["custom_ydb_topic_reader_commit_queued"]
	ack := cfg.vectors["custom_ydb_topic_reader_commit_acknowledged"]
	var inc topicTestIncCounter
	var bulk topicTestFloatCounter
	queued.counter, ack.counter = &inc, &inc
	first := m.BindCommit("/inc-only")
	require.Nil(t, first.Queued)
	require.Nil(t, first.Acknowledged)

	queued.counter = &bulk
	mixed := m.BindCommit("/mixed")
	require.Nil(t, mixed.Acknowledged)
	mixed.Queued(5)
	require.Equal(t, []float64{5}, bulk.adds)

	queued.counter, ack.counter = &inc, &bulk
	other := m.BindCommit("/other")
	require.Nil(t, other.Queued)
	other.Acknowledged(7)
	require.Equal(t, []float64{5, 7}, bulk.adds)
	require.Nil(t, m.BindCommit("/inc-only").Acknowledged)
	require.Nil(t, m.BindCommit("/mixed").Acknowledged)
	require.Equal(t, 3, queued.bindings)
	require.Equal(t, 3, ack.bindings)
	require.Zero(t, inc.incs)
}

func TestTopicCounterAddCapabilities(t *testing.T) {
	var floatCounter topicTestFloatCounter
	addTopicCounter(&floatCounter, 2048)
	require.Equal(t, []float64{2048}, floatCounter.adds)
	require.Zero(t, floatCounter.incs)

	var incOnly topicTestIncCounter
	addTopicCounter(&incOnly, 1)
	addTopicCounter(&incOnly, 2048)
	require.Zero(t, incOnly.incs)
}

func TestTopicSessionErrorLabels(t *testing.T) {
	deadline := xerrors.WithStackTrace(grpcStatus.Error(grpcCodes.DeadlineExceeded, "timed out"))
	for _, tc := range []struct {
		err               error
		status, errorType string
	}{
		{deadline, "DeadlineExceeded", "transport_error"},
		{grpcStatus.Error(grpcCodes.Unauthenticated, "no token"), "Unauthenticated", "transport_error"},
		{grpcStatus.Error(grpcCodes.Code(99), "future code"), "unknown", "transport_error"},
		{xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION)), "BAD_SESSION", "ydb_error"},
		{xerrors.Operation(xerrors.WithStatusCode(499999)), "unknown", "ydb_error"},
		{xerrors.Operation(), "unknown", "ydb_error"},
		{errors.New("unexpected failure"), "unknown", "unknown"},
	} {
		status, errorType := topicErrorLabels(tc.err)
		require.Equal(t, tc.status, status)
		require.Equal(t, tc.errorType, errorType)
	}
}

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

func (c topicTestConfig) CounterVec(name string, names ...string) CounterVec {
	return c.vector(c.scope+"_"+name, "", names)
}

func (c topicTestConfig) vector(name, unit string, names []string) CounterVec {
	v := &topicTestVector{unit: unit, names: names}
	c.vectors[name] = v

	return v
}

func (c topicTestConfig) GaugeVec(name string, names ...string) GaugeVec {
	return c.gaugeVector(c.scope+"_"+name, "", names)
}

func (c topicTestConfig) gaugeVector(name, unit string, names []string) GaugeVec {
	v := &topicTestGaugeVector{unit: unit, names: names}
	c.gauges[name] = v

	return v
}

type topicTestDescriptors struct{ topicTestConfig }

func (c topicTestDescriptors) WithSystem(scope string) Config {
	return topicTestDescriptors{c.topicTestConfig.WithSystem(scope).(topicTestConfig)}
}

func (c topicTestDescriptors) CounterVecWithDescriptor(name, unit string, names ...string) CounterVec {
	return c.vector(name, unit, names)
}

type topicTestGaugeDescriptors struct{ topicTestConfig }

func (c topicTestGaugeDescriptors) WithSystem(scope string) Config {
	return topicTestGaugeDescriptors{c.topicTestConfig.WithSystem(scope).(topicTestConfig)}
}

func (c topicTestGaugeDescriptors) GaugeVecWithDescriptor(name, unit string, names ...string) GaugeVec {
	return c.gaugeVector(name, unit, names)
}

type topicTestGaugeVector struct {
	noopGauge

	unit     string
	names    []string
	labels   map[string]string
	deltas   []float64
	bindings int
}

func (v *topicTestGaugeVector) With(labels map[string]string) Gauge {
	v.labels = labels
	v.bindings++

	return v
}

func (v *topicTestGaugeVector) Add(n float64) { v.deltas = append(v.deltas, n) }

type topicTestVector struct {
	unit     string
	names    []string
	labels   map[string]string
	adds     []int64
	incs     int
	bindings int
	counter  Counter
}

func (v *topicTestVector) With(labels map[string]string) Counter {
	v.labels = labels
	v.bindings++
	if v.counter != nil {
		return v.counter
	}

	return v
}

func (v *topicTestVector) Add(n int64) { v.adds = append(v.adds, n) }
func (v *topicTestVector) Inc()        { v.incs++ }

type topicTestIncCounter struct{ incs int }

func (c *topicTestIncCounter) Inc() { c.incs++ }

type topicTestFloatCounter struct {
	topicTestIncCounter

	adds []float64
}

func (c *topicTestFloatCounter) Add(n float64) { c.adds = append(c.adds, n) }
