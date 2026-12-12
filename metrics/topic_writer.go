package metrics

import (
	"path"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func (v *topicCounterVectors) bindWriter(driver topicDriver, t *trace.Topic) {
	if v.sending != nil {
		messages := v.writerCounter(driver, v.sending)
		bytes := v.writerCounter(driver, v.sendingBytes)
		written := v.writerCounter(driver, v.written)
		t.OnWriterAcceptedMessages = func(info trace.TopicWriterAcceptedMessagesInfo) {
			messages(info.Writer, info.MessagesCount)
			bytes(info.Writer, info.BytesSize)
		}
		t.OnWriterWrittenMessages = func(info trace.TopicWriterWrittenMessagesInfo) {
			written(info.Writer, info.MessagesCount)
		}
	}
	if v.writerSessionErrors != nil {
		t.OnWriterSessionError = func(info trace.TopicWriterSessionErrorInfo) {
			if info.Error == nil || v.writerDetailer.Details()&trace.TopicWriterStreamLifeCycleEvents == 0 {
				return
			}
			v.writerSessionErrors.With(v.sessionErrorLabels(v.writerLabels(driver, info.Writer), info.Retry, info.Error)).Inc()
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
			add = counters.bind(key, vec.With(v.writerLabels(driver, info)))
		}
		if add != nil {
			add(int64(count))
		}
	}
}

func (v *topicCounterVectors) writerLabels(driver topicDriver, info trace.TopicWriterInfo) map[string]string {
	values := driverLabels(driver)
	topic := info.Topic
	if path.IsAbs(topic) {
		topic = path.Clean(topic)
	} else if topic != "" {
		topic = path.Join(values[databaseLabel], topic)
	}
	values[topicPathLabel], values[v.writerName] = topic, normalizeTopicClientName(info.WriterName)

	return values
}
