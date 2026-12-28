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
	consumerLabel      = "consumer"
	databaseLabel      = "database"
	topicPathLabel     = "topic"
	transportErrorType = "transport_error"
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

func withTopicMetrics(
	config Config, rootDescriptors RegistryWithDescriptors, rootGaugeDescriptors RegistryWithGaugeDescriptors,
) ydb.Option {
	vectors := topic(config, rootDescriptors, rootGaugeDescriptors)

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

// topic captures the registry configuration and binds a separate trace to each driver.
func topic(
	config Config, rootDescriptors RegistryWithDescriptors, rootGaugeDescriptors RegistryWithGaugeDescriptors,
) *topicCounterVectors {
	topicConfig := config.WithSystem("topic")
	reader := newTopicMetricScope(topicConfig, "reader", rootDescriptors)
	writer := newTopicMetricScope(topicConfig, "writer", rootDescriptors)
	vectors := topicCounterVectors{reader: reader, writer: writer}

	names := []string{endpointLabel, databaseLabel, topicPathLabel, consumerLabel, reader.nameLabel}
	vectors.received = reader.counter("received", "messages", "{message}", names...)
	vectors.delivered = reader.counter("delivered", "messages", "{message}", names...)
	vectors.bytes = reader.counter("received", "bytes", "By",
		endpointLabel, databaseLabel, consumerLabel, reader.nameLabel)
	vectors.queued = reader.counter("commit", "queued", "{message}", names...)
	vectors.acknowledged = reader.counter("commit", "acknowledged", "{message}", names...)
	vectors.sessionErrors = reader.counter("session", "errors", "{error}", endpointLabel, databaseLabel, consumerLabel,
		reader.nameLabel, "retry_decision", "status_code", reader.errorTypeLabel)

	writerLabels := []string{endpointLabel, databaseLabel, topicPathLabel, writer.nameLabel}
	vectors.sending = writer.counter("sending", "messages", "{message}", writerLabels...)
	vectors.sendingBytes = writer.counter("sending", "bytes", "By", writerLabels...)
	vectors.written = writer.counter("written", "messages", "{message}", writerLabels...)

	gauges, ok := reader.config.(RegistryWithGaugeDescriptors)
	if !ok {
		gauges = rootGaugeDescriptors
	}
	vectors.gaugeReaderName, vectors.gaugeDescriptors = "reader_name", gauges != nil
	if gauges != nil {
		vectors.gaugeReaderName = "reader.name"
		labels := []string{endpointLabel, databaseLabel, consumerLabel, vectors.gaugeReaderName}
		vectors.bufferMessages = gauges.GaugeVecWithDescriptor(
			"ydb.topic.reader.local_buffer.messages", "{message}", labels...,
		)
		vectors.creditBalance = gauges.GaugeVecWithDescriptor("ydb.topic.reader.credit_balance_bytes", "By", labels...)
	} else {
		labels := []string{endpointLabel, databaseLabel, consumerLabel, vectors.gaugeReaderName}
		vectors.bufferMessages = reader.config.WithSystem("local_buffer").GaugeVec("messages", labels...)
		vectors.creditBalance = reader.config.GaugeVec("credit_balance_bytes", labels...)
	}

	return &vectors
}

type topicCounterVectors struct {
	reader, writer                            topicMetricScope
	gaugeDescriptors                          bool
	gaugeReaderName                           string
	received, delivered, bytes, sessionErrors CounterVec
	queued, acknowledged                      CounterVec
	sending, sendingBytes, written            CounterVec
	bufferMessages, creditBalance             GaugeVec
}

func (v *topicCounterVectors) bindCommitMetrics(driver topicDriver) func(
	trace.TopicReaderCommitMetricsStartInfo,
) func(trace.TopicReaderCommitMetricsUpdateInfo) {
	var queued, acknowledged topicCounterCache
	bindCommit := func(cache *topicCounterCache, vec CounterVec, info trace.TopicReaderInfo, topic string) func(int64) {
		if vec == nil {
			return nil
		}
		key := topicCounterKey{consumer: info.Consumer, name: normalizeTopicClientName(info.ReaderName), topic: topic}
		if add, ok := cache.bindings.Get(key); ok {
			return add
		}
		values := v.labels(driver, info)
		values[topicPathLabel] = topic

		return cache.bind(key, vec.With(values))
	}

	return func(info trace.TopicReaderCommitMetricsStartInfo) func(trace.TopicReaderCommitMetricsUpdateInfo) {
		events := trace.TopicReaderStreamEvents
		if info.Reader.Listener {
			events = trace.TopicListenerStreamEvents
		}
		ack := bindCommit(&acknowledged, v.acknowledged, info.Reader, info.Topic)
		if ack != nil && info.TrackAcknowledged != nil {
			*info.TrackAcknowledged = true
		}

		return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
			if v.reader.config.Details()&events == 0 {
				return
			}
			if update.TrackAcknowledged != nil {
				if ack != nil {
					*update.TrackAcknowledged = true
				}

				return
			}
			if update.Queued > 0 {
				if add := bindCommit(&queued, v.queued, info.Reader, info.Topic); add != nil {
					add(update.Queued)
				}
			}
			if update.Acknowledged > 0 && ack != nil {
				ack(update.Acknowledged)
			}
		}
	}
}

func (v *topicCounterVectors) bindStreamGauge(driver topicDriver) func(
	trace.TopicReaderStreamGaugeStartInfo,
) func(trace.TopicReaderStreamGaugeUpdateInfo) {
	return func(info trace.TopicReaderStreamGaugeStartInfo) func(trace.TopicReaderStreamGaugeUpdateInfo) {
		var vec GaugeVec
		switch info.Kind {
		case trace.TopicReaderLocalBufferMessages:
			vec = v.bufferMessages
		case trace.TopicReaderCreditBalanceBytes:
			vec = v.creditBalance
		default:
			return nil
		}
		if vec == nil {
			return nil
		}
		gauge := vec.With(topicReaderLabels(driver, info.Reader, v.gaugeReaderName, v.gaugeDescriptors))
		if gauge == nil {
			return nil
		}
		if info.Enabled != nil {
			*info.Enabled = true
		}
		events := trace.TopicReaderMessageEvents
		if info.Reader.Listener {
			events = trace.TopicListenerStreamEvents
		}
		var previous int64

		return func(update trace.TopicReaderStreamGaugeUpdateInfo) {
			value := update.Value
			if v.reader.config.Details()&events == 0 {
				value = 0
			}
			if delta := value - previous; delta != 0 {
				gauge.Add(float64(delta))
				previous = value
			}
		}
	}
}

func (v *topicCounterVectors) bindStateMetrics(t *trace.Topic, driver topicDriver) {
	if v.queued != nil || v.acknowledged != nil {
		t.OnReaderCommitMetrics = v.bindCommitMetrics(driver)
	}
	if v.bufferMessages != nil || v.creditBalance != nil {
		t.OnReaderStreamGauge = v.bindStreamGauge(driver)
	}
}

func (v *topicCounterVectors) bind(driver topicDriver) (t trace.Topic) {
	v.bindStateMetrics(&t, driver)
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
				values := v.labels(driver, info)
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
			values := v.labels(driver, info.Reader)
			values["retry_decision"] = "stop"
			if info.Retry {
				values["retry_decision"] = "retry"
			}
			values["status_code"], values[v.reader.errorTypeLabel] = topicErrorLabels(info.Error)
			v.sessionErrors.With(values).Inc()
		}
	}
	v.bindWriter(driver, &t)

	return t
}

func (v *topicCounterVectors) labels(driver topicDriver, info trace.TopicReaderInfo) map[string]string {
	return topicReaderLabels(driver, info, v.reader.nameLabel, v.reader.descriptors != nil)
}

func topicReaderLabels(
	driver topicDriver, info trace.TopicReaderInfo, nameLabel string, descriptors bool,
) map[string]string {
	values := driverLabels(driver)
	values[nameLabel] = normalizeTopicClientName(info.ReaderName)
	if info.Consumer != "" || !descriptors {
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
