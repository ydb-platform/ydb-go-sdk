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
	topicErrorEvents   = trace.TopicReaderStreamEvents | trace.TopicListenerStreamEvents
	consumerLabel      = "consumer"
	databaseLabel      = "database"
)

type topicReaderCounters struct {
	received, delivered, bytes, sessionErrors CounterVec
}

func topicReaderMetrics(config Config) internalConfig.TopicReaderMetricsFactory {
	reader := config.WithSystem("topic").WithSystem("reader")
	details := reader.Details() & (topicMessageEvents | topicErrorEvents)
	if details == 0 {
		return nil
	}

	registry, descriptors := reader.(RegistryWithDescriptors)
	readerName, errorType := "reader_name", "error_type"
	if descriptors {
		readerName, errorType = "reader.name", "error.type"
	}
	counter := func(scope, name, unit string, labels ...string) CounterVec {
		if descriptors {
			return registry.CounterVecWithDescriptor("ydb.topic.reader."+scope+"."+name, unit, labels...)
		}

		return reader.WithSystem(scope).CounterVec(name, labels...)
	}
	var c topicReaderCounters
	if details&topicMessageEvents != 0 {
		labels := []string{endpointLabel, databaseLabel, "topic", consumerLabel, readerName}
		c.received = counter("received", "messages", "{message}", labels...)
		c.delivered = counter("delivered", "messages", "{message}", labels...)
		c.bytes = counter("received", "bytes", "By", endpointLabel, databaseLabel, consumerLabel, readerName)
	}
	if details&topicErrorEvents != 0 {
		c.sessionErrors = counter("session", "errors", "{error}", endpointLabel, databaseLabel, consumerLabel,
			readerName, "retry_decision", "status_code", errorType)
	}

	return func(info internalConfig.TopicReaderLabels, listener bool) internalConfig.TopicReaderMetrics {
		kind := trace.TopicReaderEvents
		if listener {
			kind = trace.TopicListenerStreamEvents
		}
		if details&kind == 0 {
			return internalConfig.TopicReaderMetrics{}
		}
		labels := map[string]string{endpointLabel: info.Endpoint, databaseLabel: info.Database, readerName: info.ReaderName}
		if info.Consumer != "" || !descriptors {
			labels[consumerLabel] = info.Consumer
		}

		return c.bind(labels, errorType, details&kind)
	}
}

func (c *topicReaderCounters) bind(
	labels map[string]string, errorType string, details trace.Details,
) (m internalConfig.TopicReaderMetrics) {
	if details&topicMessageEvents != 0 {
		messages := func(vec CounterVec) func(string, int) {
			// Bound per topic for this reader (racing first uses may bind twice); its selectors bound the topic set.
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
					addTopicCounter(counter, count)
				}
			}
		}
		m.Received = messages(c.received)
		m.Delivered = messages(c.delivered)
		bytesCounter := c.bytes.With(maps.Clone(labels))
		m.ReceivedBytes = func(count int) {
			if count > 0 {
				addTopicCounter(bytesCounter, count)
			}
		}
	}
	if details&topicErrorEvents != 0 {
		m.SessionError = func(retry bool, err error) {
			if err == nil {
				return
			}
			values := maps.Clone(labels)
			values["retry_decision"] = "stop"
			if retry {
				values["retry_decision"] = "retry"
			}
			values["status_code"], values[errorType] = topicErrorLabels(err)
			c.sessionErrors.With(values).Inc()
		}
	}

	return m
}

func addTopicCounter(counter Counter, count int) {
	switch counter := counter.(type) {
	case interface{ Add(delta int64) }:
		counter.Add(int64(count))
	case interface{ Add(delta float64) }:
		counter.Add(float64(count))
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
