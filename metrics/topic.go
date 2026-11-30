package metrics

import (
	"maps"
	"sync"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"

	internalConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

const (
	topicMessageEvents = trace.TopicReaderMessageEvents | trace.TopicListenerStreamEvents
	topicStreamEvents  = trace.TopicReaderStreamEvents | trace.TopicListenerStreamEvents
	consumerLabel      = "consumer"
	databaseLabel      = "database"
	topicReaderPrefix  = "ydb.topic.reader."
	messageUnit        = "{message}"
	byteUnit           = "By"
)

type topicReaderVectors struct {
	received, delivered, bytes, sessionErrors, queued, acknowledged CounterVec
	bufferMessages, creditBalance                                   GaugeVec
	counters, gauges                                                topicLabelFormat
}

func topicReaderMetrics(config Config) internalConfig.TopicReaderMetricsFactory {
	reader := config.WithSystem("topic").WithSystem("reader")
	details := reader.Details() & (topicMessageEvents | topicStreamEvents)
	if details == 0 {
		return nil
	}

	v := newTopicReaderVectors(reader, details)

	return func(info internalConfig.TopicReaderLabels, listener bool) internalConfig.TopicReaderMetrics {
		kind := trace.TopicReaderEvents
		if listener {
			kind = trace.TopicListenerStreamEvents
		}
		if details&kind == 0 {
			return internalConfig.TopicReaderMetrics{}
		}

		return v.bind(info, details&kind)
	}
}

func newTopicReaderVectors(reader Config, details trace.Details) (v topicReaderVectors) {
	registry, descriptors := reader.(RegistryWithDescriptors)
	v.counters = topicLabels(descriptors)
	counter := func(scope, name, unit string, labels ...string) CounterVec {
		if descriptors {
			return registry.CounterVecWithDescriptor(topicReaderPrefix+scope+"."+name, unit, labels...)
		}

		return reader.WithSystem(scope).CounterVec(name, labels...)
	}
	messages := []string{endpointLabel, databaseLabel, "topic", consumerLabel, v.counters.readerName}
	if details&topicMessageEvents != 0 {
		v.received = counter("received", "messages", messageUnit, messages...)
		v.delivered = counter("delivered", "messages", messageUnit, messages...)
		v.bytes = counter("received", "bytes", byteUnit, v.counters.streamNames()...)
		v.registerGauges(reader)
	}
	if details&topicStreamEvents != 0 {
		v.queued = counter("commit", "queued", messageUnit, messages...)
		v.acknowledged = counter("commit", "acknowledged", messageUnit, messages...)
		v.sessionErrors = counter("session", "errors", "{error}",
			append(v.counters.streamNames(), "retry_decision", "status_code", v.counters.errorType)...)
	}

	return v
}

func (v *topicReaderVectors) registerGauges(reader Config) {
	registry, descriptors := reader.(RegistryWithGaugeDescriptors)
	v.gauges = topicLabels(descriptors)
	names := v.gauges.streamNames()
	if descriptors {
		v.bufferMessages = registry.GaugeVecWithDescriptor(topicReaderPrefix+"local_buffer.messages", messageUnit, names...)
		v.creditBalance = registry.GaugeVecWithDescriptor(topicReaderPrefix+"credit_balance_bytes", byteUnit, names...)

		return
	}
	v.bufferMessages = reader.WithSystem("local_buffer").GaugeVec("messages", names...)
	v.creditBalance = reader.GaugeVec("credit_balance_bytes", names...)
}

type topicLabelFormat struct {
	readerName, errorType string
	optionalConsumer      bool
}

func topicLabels(descriptors bool) topicLabelFormat {
	if descriptors {
		return topicLabelFormat{readerName: "reader.name", errorType: "error.type", optionalConsumer: true}
	}

	return topicLabelFormat{readerName: "reader_name", errorType: "error_type"}
}

func (f topicLabelFormat) streamNames() []string {
	return []string{endpointLabel, databaseLabel, consumerLabel, f.readerName}
}

func (f topicLabelFormat) values(info internalConfig.TopicReaderLabels) map[string]string {
	labels := map[string]string{endpointLabel: info.Endpoint, databaseLabel: info.Database, f.readerName: info.ReaderName}
	if info.Consumer != "" || !f.optionalConsumer {
		labels[consumerLabel] = info.Consumer
	}

	return labels
}

func (v *topicReaderVectors) bind(
	info internalConfig.TopicReaderLabels, details trace.Details,
) (m internalConfig.TopicReaderMetrics) {
	labels := v.counters.values(info)
	if details&topicMessageEvents != 0 {
		m.Received = bindTopicMessages(v.received, labels)
		m.Delivered = bindTopicMessages(v.delivered, labels)
		bytesCounter := v.bytes.With(maps.Clone(labels))
		m.ReceivedBytes = func(count int) {
			if count > 0 {
				addTopicCounter(bytesCounter, int64(count))
			}
		}
		m.BufferMessages = bindTopicGauge(v.bufferMessages.With(v.gauges.values(info)))
		m.CreditBalance = bindTopicGauge(v.creditBalance.With(v.gauges.values(info)))
	}
	if details&topicStreamEvents != 0 {
		m.BindCommit = v.bindCommits(labels)
		m.SessionError = func(retry bool, err error) {
			if err == nil {
				return
			}
			values := maps.Clone(labels)
			values["retry_decision"] = "stop"
			if retry {
				values["retry_decision"] = "retry"
			}
			values["status_code"], values[v.counters.errorType] = topicErrorLabels(err)
			v.sessionErrors.With(values).Inc()
		}
	}

	return m
}

func bindTopicMessages(vec CounterVec, labels map[string]string) func(string, int) {
	// Bound per topic for this reader; its selectors bound the topic set.
	var byTopic sync.Map

	return func(topic string, count int) {
		if count <= 0 {
			return
		}
		counter, ok := byTopic.Load(topic)
		if !ok {
			values := maps.Clone(labels)
			values["topic"] = topic
			counter, _ = byTopic.LoadOrStore(topic, vec.With(values))
		}
		if counter, ok := counter.(Counter); ok {
			addTopicCounter(counter, int64(count))
		}
	}
}

func (v *topicReaderVectors) bindCommits(labels map[string]string) func(string) internalConfig.TopicCommitMetrics {
	var mu sync.Mutex
	byTopic := make(map[string]internalConfig.TopicCommitMetrics)

	return func(topic string) internalConfig.TopicCommitMetrics {
		mu.Lock()
		defer mu.Unlock()
		if pair, ok := byTopic[topic]; ok {
			return pair
		}
		values := maps.Clone(labels)
		values["topic"] = topic
		pair := internalConfig.TopicCommitMetrics{
			Queued:       bindCommitCounter(v.queued.With(maps.Clone(values))),
			Acknowledged: bindCommitCounter(v.acknowledged.With(values)),
		}
		byTopic[topic] = pair

		return pair
	}
}

func bindCommitCounter(counter Counter) func(int64) {
	var add func(int64)
	switch counter := counter.(type) {
	case interface{ Add(delta int64) }:
		add = counter.Add
	case interface{ Add(delta float64) }:
		add = func(n int64) { counter.Add(float64(n)) }
	default:
		return nil
	}

	return func(count int64) {
		if count > 0 {
			add(count)
		}
	}
}

func addTopicCounter(counter Counter, count int64) {
	switch counter := counter.(type) {
	case interface{ Add(delta int64) }:
		counter.Add(count)
	case interface{ Add(delta float64) }:
		counter.Add(float64(count))
	}
}

func bindTopicGauge(gauge Gauge) func(int64) {
	return func(delta int64) {
		if delta != 0 {
			gauge.Add(float64(delta))
		}
	}
}

// topicErrorLabels reports unrecognized numeric codes as unknown, so status_code stays bounded.
func topicErrorLabels(err error) (statusCode, errorType string) {
	if transport := xerrors.TransportError(err); transport != nil {
		statusCode = unknownErrorLabel
		if code := grpcCodes.Code(transport.Code()); code <= grpcCodes.Unauthenticated {
			statusCode = code.String()
		}

		return statusCode, "transport_error"
	}
	if operation := xerrors.OperationError(err); operation != nil {
		statusCode = unknownErrorLabel
		code := Ydb.StatusIds_StatusCode(operation.Code())
		if _, known := Ydb.StatusIds_StatusCode_name[int32(code)]; known && code != Ydb.StatusIds_STATUS_CODE_UNSPECIFIED {
			statusCode = code.String()
		}

		return statusCode, "ydb_error"
	}

	return unknownErrorLabel, unknownErrorLabel
}
