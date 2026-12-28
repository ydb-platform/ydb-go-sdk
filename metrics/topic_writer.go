package metrics

import (
	"path"
	"strings"
	"sync"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

// Timer vectors have no descriptor form, so every registry receives their labels in the legacy spelling.
const (
	writerNameLabel     = "writer_name"
	codecLabel          = "codec"
	outcomeLabel        = "outcome"
	timerErrorTypeLabel = "error_type"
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
	labels := func(k topicCounterKey, nameLabel string) map[string]string {
		db, _ := database()
		topic := k.topic
		if topic != "" && !path.IsAbs(topic) {
			topic = path.Join(db, topic)
		}

		return map[string]string{
			endpointLabel: driver.Endpoint(), databaseLabel: db, topicPathLabel: topic, nameLabel: k.name,
		}
	}
	var messages, bytes, written topicCounterCache
	add := func(cache *topicCounterCache, vec CounterVec, k topicCounterKey, count int64) {
		if count > 0 {
			cache.add(k, count, func() Counter { return vec.With(labels(k, v.writer.nameLabel)) })
		}
	}
	bufferWait := topicWriterTimer(v.bufferWait, "", labels)
	t.OnWriterAcceptedMessages = func(info trace.TopicWriterAcceptedMessagesInfo) {
		if v.writer.config.Details()&trace.TopicWriterStreamEvents == 0 {
			return
		}
		k := key(info.Writer)
		add(&messages, v.sending, k, int64(info.MessagesCount))
		add(&bytes, v.sendingBytes, k, info.BytesSize)
		// The series appears with the first admission even if no write ever waits.
		if record := bufferWait(k, 0, nil); info.BufferWait > 0 {
			record(int64(info.BufferWait))
		}
	}
	t.OnWriterWrittenMessages = func(info trace.TopicWriterWrittenMessagesInfo) {
		if v.writer.config.Details()&trace.TopicWriterStreamEvents != 0 {
			add(&written, v.written, key(info.Writer), int64(info.MessagesCount))
		}
	}
	v.bindWriterDurations(t, key, labels)
}

// bindWriterDurations binds the histograms that record one sample per message or per compressed batch.
func (v *topicCounterVectors) bindWriterDurations(
	t *trace.Topic,
	key func(trace.TopicWriterInfo) topicCounterKey,
	labels func(topicCounterKey, string) map[string]string,
) {
	processing := topicWriterTimer(v.processing, "preparation_error", labels)
	compression := topicWriterTimer(v.compression, "encode_error", labels)
	ack := topicWriterTimer(v.ack, "", labels)
	t.OnWriterMessageProcessed = func(info trace.TopicWriterMessageProcessedInfo) {
		if v.writer.config.Details()&trace.TopicWriterStreamEvents != 0 {
			processing(key(info.Writer), info.Codec, info.Error)(int64(info.Duration))
		}
	}
	t.OnWriterCompressMessages = func(
		start trace.TopicWriterCompressMessagesStartInfo,
	) func(trace.TopicWriterCompressMessagesDoneInfo) {
		// Direct writers and multiwriters report compression without an identity.
		if start.Writer == (trace.TopicWriterInfo{}) || rawtopiccommon.Codec(start.Codec) <= rawtopiccommon.CodecRaw ||
			v.writer.config.Details()&trace.TopicWriterStreamEvents == 0 {
			return nil
		}
		begin := time.Now()

		return func(done trace.TopicWriterCompressMessagesDoneInfo) {
			compression(key(start.Writer), start.Codec, done.Error)(int64(time.Since(begin)))
		}
	}
	t.OnWriterMessageAcknowledged = func(info trace.TopicWriterMessageAcknowledgedInfo) {
		if v.writer.config.Details()&trace.TopicWriterStreamEvents != 0 {
			ack(key(info.Writer), 0, nil)(int64(info.Duration))
		}
	}
}

// topicWriterTimer binds the duration series of each writer, and of each codec and outcome when failure names the
// error type of failed samples. The returned recorder takes nanoseconds.
func topicWriterTimer(
	vec TimerVec, failure string, labels func(topicCounterKey, string) map[string]string,
) func(topicCounterKey, int32, error) func(int64) {
	var timers topicCounterCache

	return func(k topicCounterKey, codec int32, err error) func(int64) {
		errorType := ""
		if failure != "" {
			k.codec, k.outcome = topicCodecLabel(codec), "ok"
			if err != nil {
				k.outcome, errorType = "error", failure
			}
		}
		if record, ok := timers.bindings.Get(k); ok {
			return record
		}
		values := labels(k, writerNameLabel)
		if failure != "" {
			values[codecLabel], values[outcomeLabel], values[timerErrorTypeLabel] = k.codec, k.outcome, errorType
		}
		timer := vec.With(values)

		return timers.store(k, func(nanoseconds int64) { timer.Record(time.Duration(nanoseconds)) })
	}
}

func topicCodecLabel(codec int32) string {
	switch rawtopiccommon.Codec(codec) {
	case rawtopiccommon.CodecGzip:
		return "gzip"
	case rawtopiccommon.CodecLzop:
		return "lzop"
	case rawtopiccommon.CodecZstd:
		return "zstd"
	default:
		return unknownErrorLabel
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
