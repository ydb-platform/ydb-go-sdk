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
	codec    string
	outcome  string
}

// Each volume counter retains its existing bindings when this per-driver cache limit is reached.
const topicCounterCacheLimit = 128

type topicCounterCache struct {
	bindings xsync.Map[topicCounterKey, func(int64)]
	mu       sync.Mutex
	size     int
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

	return c.store(key, add)
}

func (c *topicCounterCache) store(key topicCounterKey, add func(int64)) func(int64) {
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
	writer := config.WithSystem("topic").WithSystem("writer")

	registry, ok := reader.(RegistryWithDescriptors)
	if !ok {
		registry = rootDescriptors
	}
	vectors := topicCounterVectors{
		detailer: reader, writerDetailer: writer, descriptors: registry != nil,
		readerName: "reader_name", writerName: "writer_name", errorType: "error_type",
	}
	if registry != nil {
		vectors.readerName, vectors.writerName, vectors.errorType = "reader.name", "writer.name", "error.type"
	}
	counters := func(kind Config, prefix string) func(scope, name, unit string, labels ...string) CounterVec {
		return func(scope, name, unit string, labels ...string) CounterVec {
			if registry != nil {
				return registry.CounterVecWithDescriptor(prefix+scope+"."+name, unit, labels...)
			}

			return kind.WithSystem(scope).CounterVec(name, labels...)
		}
	}
	counter := counters(reader, "ydb.topic.reader.")
	names := []string{endpointLabel, databaseLabel, topicPathLabel, consumerLabel, vectors.readerName}
	vectors.received = counter("received", "messages", "{message}", names...)
	vectors.delivered = counter("delivered", "messages", "{message}", names...)
	vectors.bytes = counter("received", "bytes", "By", endpointLabel, databaseLabel, consumerLabel, vectors.readerName)
	vectors.sessionErrors = counter("session", "errors", "{error}", endpointLabel, databaseLabel, consumerLabel,
		vectors.readerName, "retry_decision", "status_code", vectors.errorType)
	writerCounter := counters(writer, "ydb.topic.writer.")
	writerLabels := []string{endpointLabel, databaseLabel, topicPathLabel, vectors.writerName}
	vectors.sending = writerCounter("sending", "messages", "{message}", writerLabels...)
	vectors.sendingBytes = writerCounter("sending", "bytes", "By", writerLabels...)
	vectors.written = writerCounter("written", "messages", "{message}", writerLabels...)
	vectors.writerSessionErrors = writerCounter("session", "errors", "{error}",
		append(writerLabels, "retry_decision", "status_code", vectors.errorType)...)
	timerLabels := []string{endpointLabel, databaseLabel, topicPathLabel, writerNameLabel}
	codecLabels := append(timerLabels, codecLabel, outcomeLabel, "error_type")
	message := writer.WithSystem("message")
	vectors.bufferWait = writer.WithSystem("buffer").WithSystem("wait").TimerVec("duration", timerLabels...)
	vectors.processing = message.WithSystem("processing").TimerVec("duration", codecLabels...)
	vectors.compression = writer.WithSystem("compression").TimerVec("duration", codecLabels...)
	vectors.ack = message.WithSystem("ack").TimerVec("duration", timerLabels...)

	return &vectors
}

type topicCounterVectors struct {
	detailer, writerDetailer                  trace.Detailer
	descriptors                               bool
	readerName, writerName, errorType         string
	received, delivered, bytes, sessionErrors CounterVec

	sending, sendingBytes, written, writerSessionErrors CounterVec
	bufferWait, processing, compression, ack            TimerVec
}

func (v *topicCounterVectors) bind(driver topicDriver) (t trace.Topic) {
	cached := func(vec CounterVec, topicLabel bool) func(trace.TopicReaderInfo, string, int) {
		var counters topicCounterCache

		return func(info trace.TopicReaderInfo, topic string, count int) {
			events := trace.TopicReaderMessageEvents
			if info.Listener {
				events = trace.TopicListenerStreamEvents
			}
			if count <= 0 || v.detailer.Details()&events == 0 {
				return
			}
			key := topicCounterKey{consumer: info.Consumer, name: normalizeTopicClientName(info.ReaderName), topic: topic}
			add, ok := counters.bindings.Get(key)
			if !ok {
				values := v.labels(driver, info)
				if topicLabel {
					values[topicPathLabel] = topic
				}
				add = counters.bind(key, vec.With(values))
			}
			if add != nil {
				add(int64(count))
			}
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
			if !info.Reader.Listener || info.Error == nil || v.detailer.Details()&trace.TopicListenerStreamEvents == 0 {
				return
			}
			v.sessionErrors.With(v.sessionErrorLabels(v.labels(driver, info.Reader), info.Retry, info.Error)).Inc()
		}
	}
	v.bindWriter(driver, &t)

	return t
}

func (v *topicCounterVectors) sessionErrorLabels(values map[string]string, retry bool, err error) map[string]string {
	values["retry_decision"] = "stop"
	if retry {
		values["retry_decision"] = "retry"
	}
	values["status_code"], values[v.errorType] = topicErrorLabels(err)

	return values
}

func (v *topicCounterVectors) labels(driver topicDriver, info trace.TopicReaderInfo) map[string]string {
	values := driverLabels(driver)
	values[v.readerName] = normalizeTopicClientName(info.ReaderName)
	if info.Consumer != "" || !v.descriptors {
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
