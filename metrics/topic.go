package metrics

import (
	"context"
	"path"
	"sync"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	internalTopic "github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

const (
	consumerLabel         = "consumer"
	databaseLabel         = "database"
	topicPathLabel        = "topic"
	legacyReaderNameLabel = "reader_name"
	transportErrorType    = "transport_error"
)

type topicDriver interface {
	Endpoint() string
	Name() string
}

type topicCounterKey struct {
	consumer string
	name     string
	topic    string
}

// Each volume counter retains its existing bindings when this per-driver cache limit is reached.
const topicCounterCacheLimit = 128

type topicCounterCache struct {
	bindings xsync.Map[topicCounterKey, func(int64)]
	mu       sync.Mutex
	size     int
}

func (c *topicCounterCache) add(key topicCounterKey, count int64, counter func() Counter) {
	add, ok := c.bindings.Get(key)
	if !ok {
		add = c.bind(key, counter())
	}
	if add != nil {
		add(count)
	}
}

func (c *topicCounterCache) bind(key topicCounterKey, counter Counter) func(int64) {
	var add func(int64)
	switch counter := counter.(type) {
	case interface{ Add(delta int64) }:
		add = counter.Add
	case interface{ Add(delta float64) }:
		add = func(delta int64) { counter.Add(float64(delta)) }
	case nil:
		return nil
	}
	// An existing counter without Add is cached with a nil adder.

	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, ok := c.bindings.Get(key); ok {
		return existing
	}
	if c.size == topicCounterCacheLimit {
		return add
	}
	c.bindings.Set(key, add)
	c.size++

	return add
}

type topicDescriptors struct {
	counters RegistryWithDescriptors
	gauges   RegistryWithGaugeDescriptors
}

func withTopicMetrics(config Config, root topicDescriptors) ydb.Option {
	vectors := topic(config, root)

	return func(ctx context.Context, d *ydb.Driver) error {
		return ydb.WithTraceTopic(vectors.bind(d))(ctx, d)
	}
}

type topicMetricScope struct {
	config         Config
	descriptors    RegistryWithDescriptors
	prefix         string
	nameLabel      string
	errorTypeLabel string
}

func newTopicMetricScope(topic Config, role string, root RegistryWithDescriptors) topicMetricScope {
	scoped := topic.WithSystem(role)
	registry, ok := scoped.(RegistryWithDescriptors)
	if !ok {
		registry = root
	}
	s := topicMetricScope{
		config: scoped, descriptors: registry, prefix: "ydb.topic." + role + ".",
		nameLabel: role + "_name", errorTypeLabel: "error_type",
	}
	if registry != nil {
		s.nameLabel, s.errorTypeLabel = role+".name", "error.type"
	}

	return s
}

func (s *topicMetricScope) counter(scope, name, unit string, labels ...string) CounterVec {
	if s.descriptors != nil {
		return s.descriptors.CounterVecWithDescriptor(s.prefix+scope+"."+name, unit, labels...)
	}

	return s.config.WithSystem(scope).CounterVec(name, labels...)
}

type topicSessionGauge struct {
	vector    GaugeVec
	nameLabel string
}

func (s *topicMetricScope) partitionSessionGauge(root RegistryWithGaugeDescriptors) topicSessionGauge {
	gauges := root
	if scoped, ok := s.config.(RegistryWithGaugeDescriptors); ok {
		gauges = scoped
	}
	if gauges == nil {
		return topicSessionGauge{
			vector: s.config.WithSystem("partition_session").GaugeVec("count",
				endpointLabel, databaseLabel, topicPathLabel, consumerLabel, legacyReaderNameLabel),
			nameLabel: legacyReaderNameLabel,
		}
	}

	const nameLabel = "reader.name"

	return topicSessionGauge{
		vector: gauges.GaugeVecWithDescriptor("ydb.topic.reader.partition_session.count", "{session}",
			endpointLabel, databaseLabel, topicPathLabel, consumerLabel, nameLabel),
		nameLabel: nameLabel,
	}
}

// topic captures the registry configuration and binds a separate trace to each driver.
func topic(config Config, root topicDescriptors) *topicCounterVectors {
	topicConfig := config.WithSystem("topic")
	reader := newTopicMetricScope(topicConfig, "reader", root.counters)
	writer := newTopicMetricScope(topicConfig, "writer", root.counters)
	vectors := topicCounterVectors{reader: reader, writer: writer}

	names := []string{endpointLabel, databaseLabel, topicPathLabel, consumerLabel, reader.nameLabel}
	vectors.received = reader.counter("received", "messages", "{message}", names...)
	vectors.delivered = reader.counter("delivered", "messages", "{message}", names...)
	vectors.bytes = reader.counter("received", "bytes", "By",
		endpointLabel, databaseLabel, consumerLabel, reader.nameLabel)
	vectors.sessionErrors = reader.counter("session", "errors", "{error}", endpointLabel, databaseLabel, consumerLabel,
		reader.nameLabel, "retry_decision", "status_code", reader.errorTypeLabel)

	vectors.partitionSessions = reader.partitionSessionGauge(root.gauges)

	writerLabels := []string{endpointLabel, databaseLabel, topicPathLabel, writer.nameLabel}
	vectors.sending = writer.counter("sending", "messages", "{message}", writerLabels...)
	vectors.sendingBytes = writer.counter("sending", "bytes", "By", writerLabels...)
	vectors.written = writer.counter("written", "messages", "{message}", writerLabels...)

	return &vectors
}

type topicCounterVectors struct {
	reader, writer                            topicMetricScope
	received, delivered, bytes, sessionErrors CounterVec
	sending, sendingBytes, written            CounterVec
	partitionSessions                         topicSessionGauge
}

func (v *topicCounterVectors) bind(driver topicDriver) (t trace.Topic) {
	cached := func(vec CounterVec, topicLabel bool) func(trace.TopicReaderInfo, string, int) {
		var counters topicCounterCache

		return func(info trace.TopicReaderInfo, topic string, count int) {
			events := trace.TopicReaderMessageEvents
			if info.Listener {
				events = trace.TopicListenerStreamEvents
			}
			if count <= 0 || v.reader.config.Details()&events == 0 {
				return
			}
			key := topicCounterKey{consumer: info.Consumer, name: normalizeTopicClientName(info.ReaderName), topic: topic}
			counters.add(key, int64(count), func() Counter {
				values := topicReaderLabels(driver, info, v.reader.nameLabel)
				if topicLabel {
					values[topicPathLabel] = topic
				}

				return vec.With(values)
			})
		}
	}
	if v.received != nil {
		received := cached(v.received, true)
		delivered := cached(v.delivered, true)
		bytes := cached(v.bytes, false)
		t.OnReaderReceivedMessages = func(info trace.TopicReaderMessagesInfo) {
			received(info.Reader, info.Topic, info.MessagesCount)
		}
		t.OnReaderDeliveredMessages = func(info trace.TopicReaderMessagesInfo) {
			delivered(info.Reader, info.Topic, info.MessagesCount)
		}
		t.OnReaderReceivedBytes = func(info trace.TopicReaderReceivedBytesInfo) {
			bytes(info.Reader, "", info.BytesSize)
		}
	}
	if v.sessionErrors != nil {
		t.OnReaderSessionError = func(info trace.TopicReaderSessionErrorInfo) {
			if !info.Reader.Listener || info.Error == nil || v.reader.config.Details()&trace.TopicListenerStreamEvents == 0 {
				return
			}
			values := topicReaderLabels(driver, info.Reader, v.reader.nameLabel)
			values["retry_decision"] = "stop"
			if info.Retry {
				values["retry_decision"] = "retry"
			}
			values["status_code"], values[v.reader.errorTypeLabel] = topicErrorLabels(info.Error)
			v.sessionErrors.With(values).Inc()
		}
	}
	if v.partitionSessions.vector != nil {
		t.OnReaderPartitionSessionsChanged = v.partitionSessionsChanged(driver)
	}
	v.bindWriter(driver, &t)

	return t
}

// partitionSessionsChanged applies every delta regardless of the detail mask:
// a mask switched while sessions are open would otherwise leave the gauge unbalanced.
func (v *topicCounterVectors) partitionSessionsChanged(
	driver topicDriver,
) func(trace.TopicReaderPartitionSessionsInfo) {
	return func(info trace.TopicReaderPartitionSessionsInfo) {
		values := topicReaderLabels(driver, info.Reader, v.partitionSessions.nameLabel)
		values[topicPathLabel] = info.Topic
		v.partitionSessions.vector.With(values).Add(float64(info.Delta))
	}
}

func topicReaderLabels(driver topicDriver, info trace.TopicReaderInfo, nameLabel string) map[string]string {
	values := driverLabels(driver)
	values[nameLabel] = normalizeTopicClientName(info.ReaderName)
	if info.Consumer != "" || nameLabel == legacyReaderNameLabel {
		values[consumerLabel] = info.Consumer
	}

	return values
}

func driverLabels(driver topicDriver) map[string]string {
	database := driver.Name()
	if database != "" {
		database = path.Clean("/" + database)
	}

	return map[string]string{endpointLabel: driver.Endpoint(), databaseLabel: database}
}

func normalizeTopicClientName(name string) string {
	if name == "" {
		return "default"
	}

	return name
}

// topicErrorLabels reports unrecognized numeric codes as unknown, so status_code stays bounded.
func topicErrorLabels(err error) (statusCode, errorType string) {
	local, cause := internalTopic.ClassifySessionError(err)
	if transport := xerrors.TransportError(cause); transport != nil {
		code := grpcCodes.Code(transport.Code())
		if code > grpcCodes.Unauthenticated {
			return unknownErrorLabel, transportErrorType
		}
		// Transport wraps local errors as Unknown. An explicit gRPC status takes precedence.
		if code == grpcCodes.Unknown && local {
			code = grpcStatus.FromContextError(cause).Code()
		}

		return code.String(), transportErrorType
	}
	if operation := xerrors.OperationError(cause); operation != nil {
		statusCode = unknownErrorLabel
		code := Ydb.StatusIds_StatusCode(operation.Code())
		if _, known := Ydb.StatusIds_StatusCode_name[int32(code)]; known && code != Ydb.StatusIds_STATUS_CODE_UNSPECIFIED {
			statusCode = code.String()
		}

		return statusCode, "ydb_error"
	}
	if local {
		return grpcStatus.FromContextError(cause).Code().String(), transportErrorType
	}

	return unknownErrorLabel, unknownErrorLabel
}
