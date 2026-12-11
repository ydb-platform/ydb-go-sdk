package metrics

import (
	"path"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

const (
	writerNameLabel = "writer_name"
	codecLabel      = "codec"
	outcomeLabel    = "outcome"
)

func (v *topicCounterVectors) bindWriter(driver topicDriver, t *trace.Topic) {
	if v.sending != nil {
		messages := v.writerCounter(driver, v.sending)
		bytes := v.writerCounter(driver, v.sendingBytes)
		written := v.writerCounter(driver, v.written)
		bufferWait := v.writerTimer(driver, v.bufferWait, "")
		processing := v.writerTimer(driver, v.processing, "preparation_error")
		compression := v.writerTimer(driver, v.compression, "encode_error")
		ack := v.writerTimer(driver, v.ack, "")
		t.OnWriterAcceptedMessages = func(info trace.TopicWriterAcceptedMessagesInfo) {
			messages(info.Writer, info.MessagesCount)
			bytes(info.Writer, info.BytesSize)
			// The series appears with the first admission even if no write ever waits.
			if record := bufferWait(info.Writer, 0, nil); info.BufferWait > 0 {
				record(int64(info.BufferWait))
			}
		}
		t.OnWriterWrittenMessages = func(info trace.TopicWriterWrittenMessagesInfo) {
			written(info.Writer, info.MessagesCount)
		}
		t.OnWriterMessageProcessed = func(info trace.TopicWriterMessageProcessedInfo) {
			processing(info.Writer, info.Codec, info.Error)(int64(info.Duration))
		}
		t.OnWriterCompressMessages = func(
			start trace.TopicWriterCompressMessagesStartInfo,
		) func(trace.TopicWriterCompressMessagesDoneInfo) {
			if rawtopiccommon.Codec(start.Codec) <= rawtopiccommon.CodecRaw ||
				v.writerDetailer.Details()&trace.TopicWriterStreamEvents == 0 {
				return nil
			}
			begin := time.Now()

			return func(done trace.TopicWriterCompressMessagesDoneInfo) {
				compression(start.Writer, start.Codec, done.Error)(int64(time.Since(begin)))
			}
		}
		t.OnWriterMessageAcknowledged = func(info trace.TopicWriterMessageAcknowledgedInfo) {
			ack(info.Writer, 0, nil)(int64(info.Duration))
		}
	}
	if v.writerSessionErrors != nil {
		t.OnWriterSessionError = func(info trace.TopicWriterSessionErrorInfo) {
			if info.Error == nil || v.writerDetailer.Details()&trace.TopicWriterStreamLifeCycleEvents == 0 {
				return
			}
			values := v.writerLabels(driver, info.Writer, v.writerName)
			v.writerSessionErrors.With(v.sessionErrorLabels(values, info.Retry, info.Error)).Inc()
		}
	}
}

func (v *topicCounterVectors) writerCounter(driver topicDriver, vec CounterVec) func(trace.TopicWriterInfo, int) {
	var counters topicCounterCache

	return func(info trace.TopicWriterInfo, count int) {
		if count <= 0 || v.writerDetailer.Details()&trace.TopicWriterStreamEvents == 0 {
			return
		}
		key := topicCounterKey{name: normalizeTopicClientName(info.WriterName), topic: info.Topic}
		add, ok := counters.bindings.Get(key)
		if !ok {
			add = counters.bind(key, vec.With(v.writerLabels(driver, info, v.writerName)))
		}
		if add != nil {
			add(int64(count))
		}
	}
}

// writerTimer binds the duration series of each writer, and of each codec and outcome when failure names the
// error type of failed samples. The returned recorder takes nanoseconds.
func (v *topicCounterVectors) writerTimer(
	driver topicDriver, vec TimerVec, failure string,
) func(trace.TopicWriterInfo, int32, error) func(int64) {
	var timers topicCounterCache

	return func(info trace.TopicWriterInfo, codec int32, err error) func(int64) {
		if v.writerDetailer.Details()&trace.TopicWriterStreamEvents == 0 {
			return func(int64) {}
		}
		key := topicCounterKey{name: normalizeTopicClientName(info.WriterName), topic: info.Topic}
		errorType := ""
		if failure != "" {
			key.codec, key.outcome = topicCodecLabel(codec), "ok"
			if err != nil {
				key.outcome, errorType = "error", failure
			}
		}
		if record, ok := timers.bindings.Get(key); ok {
			return record
		}
		values := v.writerLabels(driver, info, writerNameLabel)
		if failure != "" {
			values[codecLabel], values[outcomeLabel], values["error_type"] = key.codec, key.outcome, errorType
		}
		timer := vec.With(values)

		return timers.store(key, func(nanoseconds int64) { timer.Record(time.Duration(nanoseconds)) })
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

func (v *topicCounterVectors) writerLabels(
	driver topicDriver, info trace.TopicWriterInfo, nameLabel string,
) map[string]string {
	values := driverLabels(driver)
	topic := info.Topic
	if path.IsAbs(topic) {
		topic = path.Clean(topic)
	} else if topic != "" {
		topic = path.Join(values[databaseLabel], topic)
	}
	values[topicPathLabel], values[nameLabel] = topic, normalizeTopicClientName(info.WriterName)

	return values
}
