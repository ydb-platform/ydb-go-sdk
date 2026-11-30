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
			require.Len(t, cfg.vectors, 4)
			for i, consumer := range []string{"workers", ""} {
				m := factory(internalConfig.TopicReaderLabels{
					Endpoint: "node:2135", Database: "/db", Consumer: consumer, ReaderName: "orders",
				}, i == 1)
				for _, n := range []int{0, -1} {
					m.Received("/orders", n)
					m.Delivered("/orders", n)
					m.ReceivedBytes(n)
				}
				m.SessionError(false, nil)
				m.Received("/orders", 12)
				m.Delivered("/orders", 8)
				m.ReceivedBytes(100)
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
				errorNames := append(streamNames, "retry_decision", "status_code", format.errorType)
				check("session.errors", "{error}", errorNames, session, 0, 1)
			}
		})
	}
}

func TestTopicCounterDetails(t *testing.T) {
	for _, tc := range []struct {
		name                              string
		details                           trace.Details
		pullMessages, pullError, listener bool
		vectors                           int
	}{
		{"disabled", trace.TopicReaderCustomerEvents, false, false, false, 0},
		{"pull messages", trace.TopicReaderMessageEvents, true, false, false, 3},
		{"pull errors", trace.TopicReaderStreamEvents, false, true, false, 1},
		{"listener", trace.TopicListenerStreamEvents, false, false, true, 4},
		{"all", trace.DetailsAll, true, true, true, 4},
	} {
		t.Run(tc.name, func(t *testing.T) {
			details := tc.details
			cfg := newTopicTestConfig(&details)
			factory := topicReaderMetrics(cfg)
			details = ^details
			require.Len(t, cfg.vectors, tc.vectors)
			if tc.vectors == 0 {
				require.Nil(t, factory)

				return
			}
			pull := factory(internalConfig.TopicReaderLabels{}, false)
			require.Equal(t, tc.pullMessages, pull.Received != nil)
			require.Equal(t, tc.pullMessages, pull.Delivered != nil)
			require.Equal(t, tc.pullMessages, pull.ReceivedBytes != nil)
			require.Equal(t, tc.pullError, pull.SessionError != nil)
			listener := factory(internalConfig.TopicReaderLabels{}, true)
			require.Equal(t, tc.listener, listener.Received != nil)
			require.Equal(t, tc.listener, listener.Delivered != nil)
			require.Equal(t, tc.listener, listener.ReceivedBytes != nil)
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
	details := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&details)
	m := topicReaderMetrics(cfg)(internalConfig.TopicReaderLabels{}, false)
	v := cfg.vectors["custom_ydb_topic_reader_received_messages"]
	for _, topic := range []string{"/a", "/b", "/a", "/b"} {
		m.Received(topic, 2)
	}
	require.Equal(t, []int64{2, 2, 2, 2}, v.adds)
	require.Equal(t, 2, v.bindings)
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
}

func newTopicTestConfig(mask *trace.Details) topicTestConfig {
	return topicTestConfig{scope: "custom_ydb", mask: mask, vectors: make(map[string]*topicTestVector)}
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

type topicTestDescriptors struct{ topicTestConfig }

func (c topicTestDescriptors) WithSystem(scope string) Config {
	return topicTestDescriptors{c.topicTestConfig.WithSystem(scope).(topicTestConfig)}
}

func (c topicTestDescriptors) CounterVecWithDescriptor(name, unit string, names ...string) CounterVec {
	return c.vector(name, unit, names)
}

type topicTestVector struct {
	unit     string
	names    []string
	labels   map[string]string
	adds     []int64
	incs     int
	bindings int
}

func (v *topicTestVector) With(labels map[string]string) Counter {
	v.labels = labels
	v.bindings++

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
