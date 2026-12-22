package metrics

import (
	"path"
	"strings"
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func (v *topicCounterVectors) bindWriter(driver topicDriver, t *trace.Topic) {
	if v.sending == nil {
		return
	}
	// The driver resolves its database after binding the trace.
	database := sync.OnceValues(func() (string, string) {
		db := driverLabels(driver)[databaseLabel]

		return db, strings.TrimSuffix(db, "/") + "/"
	})
	key := func(w trace.TopicWriterInfo) topicCounterKey {
		db, prefix := database()

		return topicCounterKey{name: normalizeTopicClientName(w.WriterName), topic: writerTopicKey(w.Topic, db, prefix)}
	}
	var messages, bytes, written topicCounterCache
	add := func(cache *topicCounterCache, vec CounterVec, k topicCounterKey, count int64) {
		if count > 0 {
			cache.add(k, count, func() Counter {
				db, _ := database()
				topic := k.topic
				if topic != "" && !path.IsAbs(topic) {
					topic = path.Join(db, topic)
				}

				return vec.With(map[string]string{
					endpointLabel: driver.Endpoint(), databaseLabel: db, topicPathLabel: topic, v.writer.nameLabel: k.name,
				})
			})
		}
	}
	t.OnWriterAcceptedMessages = func(info trace.TopicWriterAcceptedMessagesInfo) {
		if v.writer.config.Details()&trace.TopicWriterStreamEvents == 0 {
			return
		}
		k := key(info.Writer)
		add(&messages, v.sending, k, int64(info.MessagesCount))
		add(&bytes, v.sendingBytes, k, info.BytesSize)
	}
	t.OnWriterWrittenMessages = func(info trace.TopicWriterWrittenMessagesInfo) {
		if v.writer.config.Details()&trace.TopicWriterStreamEvents != 0 {
			add(&written, v.written, key(info.Writer), int64(info.MessagesCount))
		}
	}
}

// Use a database-relative key for topics inside the database. A clean relative path
// can then hit the cache without allocating an absolute path on every message.
func writerTopicKey(topic, db, prefix string) string {
	if topic == "" {
		return ""
	}
	topic = path.Clean(topic)
	if db == "" {
		return topic
	}
	if topic == ".." || strings.HasPrefix(topic, "../") {
		topic = path.Join(db, topic)
	}
	if topic == db {
		return "."
	}

	return strings.TrimPrefix(topic, prefix)
}
