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
	transportErrorType = "transport_error"
)

type topicDriver interface {
	Endpoint() string
	Name() string
}

type topicCounterKey struct {
	consumer   string
	readerName string
	topic      string
}

// Each volume counter retains its existing bindings when this per-driver cache limit is reached.
const topicCounterCacheLimit = 128

type topicCounterCache struct {
	bindings xsync.Map[topicCounterKey, func(int64)]
	mu       sync.Mutex
	size     int
}

func (c *topicCounterCache) bind(key topicCounterKey, counter any) func(int64) {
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

func withTopicMetrics(config Config, rootDescriptors RegistryWithDescriptors) ydb.Option {
	vectors := topic(config, rootDescriptors)

	return func(ctx context.Context, d *ydb.Driver) error {
		return ydb.WithTraceTopic(vectors.bind(d))(ctx, d)
	}
}

// topic captures the registry configuration and binds a separate trace to each driver.
func topic(config Config, rootDescriptors RegistryWithDescriptors) *topicCounterVectors {
	reader := config.WithSystem("topic").WithSystem("reader")

	registry, ok := reader.(RegistryWithDescriptors)
	if !ok {
		registry = rootDescriptors
	}
	// Gauges use descriptors only with descriptor counters, so every instrument receives the same attribute names.
	var gauges RegistryWithGaugeDescriptors
	if registry != nil {
		if gauges, ok = reader.(RegistryWithGaugeDescriptors); !ok {
			gauges, _ = rootDescriptors.(RegistryWithGaugeDescriptors)
		}
	}
	vectors := topicCounterVectors{
		detailer: reader, descriptors: registry != nil,
		readerName: "reader_name", errorType: "error_type",
	}
	if registry != nil {
		vectors.readerName, vectors.errorType = "reader.name", "error.type"
	}
	counter := func(scope, name, unit string, labels ...string) CounterVec {
		if registry != nil {
			return registry.CounterVecWithDescriptor("ydb.topic.reader."+scope+"."+name, unit, labels...)
		}

		return reader.WithSystem(scope).CounterVec(name, labels...)
	}
	names := []string{endpointLabel, databaseLabel, "topic", consumerLabel, vectors.readerName}
	vectors.received = counter("received", "messages", "{message}", names...)
	vectors.delivered = counter("delivered", "messages", "{message}", names...)
	vectors.bytes = counter("received", "bytes", "By", endpointLabel, databaseLabel, consumerLabel, vectors.readerName)
	vectors.sessionErrors = counter("session", "errors", "{error}", endpointLabel, databaseLabel, consumerLabel,
		vectors.readerName, "retry_decision", "status_code", vectors.errorType)
	vectors.queued = counter("commit", "queued", "{message}", names...)
	vectors.acknowledged = counter("commit", "acknowledged", "{message}", names...)
	stream := []string{endpointLabel, databaseLabel, consumerLabel, vectors.readerName}
	if gauges != nil {
		vectors.buffered = gauges.GaugeVecWithDescriptor("ydb.topic.reader.local_buffer.messages", "{message}", stream...)
		vectors.credit = gauges.GaugeVecWithDescriptor("ydb.topic.reader.credit_balance_bytes", "By", stream...)
	} else {
		vectors.buffered = reader.WithSystem("local_buffer").GaugeVec("messages", stream...)
		vectors.credit = reader.GaugeVec("credit_balance_bytes", stream...)
	}

	return &vectors
}

type topicCounterVectors struct {
	detailer                                  trace.Detailer
	descriptors                               bool
	readerName, errorType                     string
	received, delivered, bytes, sessionErrors CounterVec
	queued, acknowledged                      CounterVec
	buffered, credit                          GaugeVec
}

func (v *topicCounterVectors) bind(driver topicDriver) (t trace.Topic) {
	if v.received != nil {
		received := v.counter(driver, v.received, true, trace.TopicReaderMessageEvents)
		delivered := v.counter(driver, v.delivered, true, trace.TopicReaderMessageEvents)
		bytes := v.counter(driver, v.bytes, false, trace.TopicReaderMessageEvents)
		t.OnReaderReceivedMessages = func(info trace.TopicReaderMessagesInfo) {
			received(info.Reader, info.Topic, info.MessagesCount)
		}
		t.OnReaderDeliveredMessages = func(info trace.TopicReaderMessagesInfo) {
			delivered(info.Reader, info.Topic, info.MessagesCount)
		}
		t.OnReaderReceivedBytes = func(info trace.TopicReaderReceivedBytesInfo) {
			bytes(info.Reader, "", info.BytesSize)
		}
		// Gauges apply every signed change regardless of the mask: a skipped change would never be compensated.
		buffered, credit := v.gauge(driver, v.buffered), v.gauge(driver, v.credit)
		t.OnReaderBalanceChanged = func(info trace.TopicReaderBalanceInfo) {
			buffered(info.Reader, info.BufferedMessages)
			credit(info.Reader, info.CreditBytes)
		}
	}
	if v.queued != nil {
		queued := v.counter(driver, v.queued, true, trace.TopicReaderStreamEvents)
		acknowledged := v.counter(driver, v.acknowledged, true, trace.TopicReaderStreamEvents)
		t.OnReaderCommitQueued = func(info trace.TopicReaderMessagesInfo) {
			queued(info.Reader, info.Topic, info.MessagesCount)
		}
		t.OnReaderCommittedNotify = func(info trace.TopicReaderCommittedNotifyInfo) {
			acknowledged(info.Reader, info.Topic, int(info.MessagesCount))
		}
	}
	if v.sessionErrors != nil {
		t.OnReaderSessionError = func(info trace.TopicReaderSessionErrorInfo) {
			if !info.Reader.Listener || info.Error == nil || v.detailer.Details()&trace.TopicListenerStreamEvents == 0 {
				return
			}
			values := v.labels(driver, info.Reader)
			values["retry_decision"] = "stop"
			if info.Retry {
				values["retry_decision"] = "retry"
			}
			values["status_code"], values[v.errorType] = topicErrorLabels(info.Error)
			v.sessionErrors.With(values).Inc()
		}
	}

	return t
}

// counter checks the pull detail bit for pull readers and TopicListenerStreamEvents for listeners.
func (v *topicCounterVectors) counter(
	driver topicDriver, vec CounterVec, topicLabel bool, pull trace.Details,
) func(trace.TopicReaderInfo, string, int) {
	var counters topicCounterCache

	return func(info trace.TopicReaderInfo, topic string, count int) {
		events := pull
		if info.Listener {
			events = trace.TopicListenerStreamEvents
		}
		if count <= 0 || v.detailer.Details()&events == 0 {
			return
		}
		key := topicCounterKey{consumer: info.Consumer, readerName: normalizeTopicReaderName(info.ReaderName), topic: topic}
		add, ok := counters.bindings.Get(key)
		if !ok {
			values := v.labels(driver, info)
			if topicLabel {
				values["topic"] = topic
			}
			add = counters.bind(key, vec.With(values))
		}
		if add != nil {
			add(int64(count))
		}
	}
}

// gauge applies signed changes through a binding cache shaped like the counters' one.
func (v *topicCounterVectors) gauge(driver topicDriver, vec GaugeVec) func(trace.TopicReaderInfo, int64) {
	var gauges topicCounterCache

	return func(info trace.TopicReaderInfo, delta int64) {
		if delta == 0 {
			return
		}
		key := topicCounterKey{consumer: info.Consumer, readerName: normalizeTopicReaderName(info.ReaderName)}
		add, ok := gauges.bindings.Get(key)
		if !ok {
			add = gauges.bind(key, vec.With(v.labels(driver, info)))
		}
		if add != nil {
			add(delta)
		}
	}
}

func (v *topicCounterVectors) labels(driver topicDriver, info trace.TopicReaderInfo) map[string]string {
	database := driver.Name()
	if database != "" {
		database = path.Clean("/" + database)
	}
	values := map[string]string{
		endpointLabel: driver.Endpoint(), databaseLabel: database, v.readerName: normalizeTopicReaderName(info.ReaderName),
	}
	if info.Consumer != "" || !v.descriptors {
		values[consumerLabel] = info.Consumer
	}

	return values
}

func normalizeTopicReaderName(name string) string {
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
