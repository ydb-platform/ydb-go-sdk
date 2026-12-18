package metrics

import (
	"path"
	"strings"
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func (v *topicCounterVectors) bindWriter(driver topicDriver, t *trace.Topic) {
	// Driver options bind traces before the final database is available.
	labels := sync.OnceValue(func() writerMetricLabels {
		values := driverLabels(driver)
		database := values[databaseLabel]

		return writerMetricLabels{
			endpoint: values[endpointLabel], database: database,
			databasePrefix: strings.TrimSuffix(database, "/") + "/", nameLabel: v.writer.nameLabel,
		}
	})
	if v.sending != nil {
		var messages, bytes, written topicCounterCache
		add := func(cache *topicCounterCache, vec CounterVec, key topicCounterKey, count int64) {
			if count > 0 {
				cache.add(key, count, func() Counter { return vec.With(labels().values(key)) })
			}
		}
		t.OnWriterAcceptedMessages = func(info trace.TopicWriterAcceptedMessagesInfo) {
			if v.writer.config.Details()&trace.TopicWriterStreamEvents == 0 {
				return
			}
			key := labels().key(info.Writer)
			add(&messages, v.sending, key, int64(info.MessagesCount))
			add(&bytes, v.sendingBytes, key, info.BytesSize)
		}
		t.OnWriterWrittenMessages = func(info trace.TopicWriterWrittenMessagesInfo) {
			if v.writer.config.Details()&trace.TopicWriterStreamEvents != 0 {
				add(&written, v.written, labels().key(info.Writer), int64(info.MessagesCount))
			}
		}
	}
	if v.writerSessionErrors != nil {
		t.OnWriterSessionError = func(info trace.TopicWriterSessionErrorInfo) {
			if info.Error == nil || v.writer.config.Details()&trace.TopicWriterStreamLifeCycleEvents == 0 {
				return
			}
			writer := labels()
			values := writer.values(writer.key(info.Writer))
			v.writerSessionErrors.With(v.writer.sessionErrorLabels(values, info.Retry, info.Error)).Inc()
		}
	}
}

type writerMetricLabels struct {
	endpoint, database, databasePrefix, nameLabel string
}

func (l writerMetricLabels) key(info trace.TopicWriterInfo) topicCounterKey {
	return topicCounterKey{
		name:  normalizeTopicClientName(info.WriterName),
		topic: l.topicKey(info.Topic),
	}
}

func (l writerMetricLabels) values(key topicCounterKey) map[string]string {
	topic := key.topic
	if topic != "" && !path.IsAbs(topic) {
		topic = path.Join(l.database, topic)
	}

	return map[string]string{
		endpointLabel: l.endpoint, databaseLabel: l.database, topicPathLabel: topic, l.nameLabel: key.name,
	}
}

// Use a database-relative key for topics inside the database. A clean relative path
// can then hit the cache without allocating an absolute path on every message.
func (l writerMetricLabels) topicKey(topic string) string {
	if topic == "" {
		return ""
	}
	topic = path.Clean(topic)
	if l.database == "" {
		return topic
	}
	if topic == ".." || strings.HasPrefix(topic, "../") {
		topic = path.Join(l.database, topic)
	}
	if topic == l.database {
		return "."
	}

	return strings.TrimPrefix(topic, l.databasePrefix)
}
