package topicwriterinternal

import (
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
)

// newMessageTimings returns nil unless the queue tracer reports message processing or acknowledgement durations.
// Processing is not measured for the RAW codec.
func (q *messageQueue) newMessageTimings(count int, codec rawtopiccommon.Codec) []topicwritercommon.MessageTiming {
	if q.tracer == nil {
		return nil
	}
	processed := q.tracer.OnWriterMessageProcessed != nil && codec != rawtopiccommon.CodecRaw
	if !processed && q.tracer.OnWriterMessageAcknowledged == nil {
		return nil
	}
	var start time.Time
	if processed {
		start = q.clock.Now()
	}

	return topicwritercommon.NewMessageTimings(count, start)
}

// finishProcessing ends the processing of messages at admission with a fixed codec or when a write fails.
func (q *messageQueue) finishProcessing(
	codec rawtopiccommon.Codec,
	timings []topicwritercommon.MessageTiming,
	err error,
) {
	if len(timings) == 0 || q.tracer.OnWriterMessageProcessed == nil {
		return
	}
	now := q.clock.Now()
	for i := range timings {
		if duration, ok := timings[i].FinishProcessing(now); ok {
			gtrace.TopicOnWriterMessageProcessed(q.tracer, q.writer, codec.ToInt32(), duration, err)
		}
	}
}

// finishRequestProcessing ends the processing of messages whose codec was chosen for their first request.
func (q *messageQueue) finishRequestProcessing(codec rawtopiccommon.Codec, messages []messageWithDataContent) {
	if q.tracer == nil || q.tracer.OnWriterMessageProcessed == nil {
		return
	}
	var now time.Time
	for i := range messages {
		timing := messages[i].Timing
		if timing == nil {
			continue
		}
		if now.IsZero() {
			now = q.clock.Now()
		}
		if duration, ok := timing.FinishProcessing(now); ok && codec != rawtopiccommon.CodecRaw {
			gtrace.TopicOnWriterMessageProcessed(q.tracer, q.writer, codec.ToInt32(), duration, nil)
		}
	}
}

func (q *messageQueue) markSent(messages []messageWithDataContent) {
	if q.tracer == nil || q.tracer.OnWriterMessageAcknowledged == nil {
		return
	}
	var now time.Time
	for i := range messages {
		timing := messages[i].Timing
		if timing == nil {
			continue
		}
		if now.IsZero() {
			now = q.clock.Now()
		}
		timing.MarkSent(now)
	}
}
