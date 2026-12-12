package topicwriterinternal

import (
	"context"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/ydb-platform/ydb-go-sdk/v3/credentials"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type WritersCommonConfig struct {
	trace.TopicWriterInfo

	producerID         string
	writerMeta         map[string]string
	partitioning       rawtopicwriter.Partitioning
	compressorCount    int
	maxBytesPerMessage int

	LogContext         context.Context //nolint:containedctx
	Tracer             *trace.Topic
	rawTopicClient     *rawtopic.Client
	cred               credentials.Credentials
	credUpdateInterval time.Duration
	clock              clockwork.Clock
	forceCodec         rawtopiccommon.Codec
}

func (c *WritersCommonConfig) PartitionID() (int64, bool) {
	switch c.partitioning.Type {
	case rawtopicwriter.PartitioningPartitionID,
		rawtopicwriter.PartitioningPartitionWithGeneration:
		return c.partitioning.PartitionID, true
	default:
		return 0, false
	}
}

func (c *WritersCommonConfig) ProducerID() string {
	return c.producerID
}

func (c *WritersCommonConfig) Now() time.Time {
	return c.clock.Now()
}

// NewMessageTimings returns nil unless the tracer reports message processing or acknowledgement durations.
// Processing is not measured for the RAW codec.
func (c *WritersCommonConfig) NewMessageTimings(count int) []topicwritercommon.MessageTiming {
	processed := c.Tracer.OnWriterMessageProcessed != nil && c.forceCodec != rawtopiccommon.CodecRaw
	if !processed && c.Tracer.OnWriterMessageAcknowledged == nil {
		return nil
	}
	var start time.Time
	if processed {
		start = c.clock.Now()
	}

	return topicwritercommon.NewMessageTimings(count, start)
}

// FinishProcessing ends the processing of messages with the configured codec, at admission with a fixed codec
// or when a write fails.
func (c *WritersCommonConfig) FinishProcessing(timings []topicwritercommon.MessageTiming, err error) {
	if len(timings) == 0 || c.Tracer.OnWriterMessageProcessed == nil {
		return
	}
	now := c.clock.Now()
	for i := range timings {
		if duration, ok := timings[i].FinishProcessing(now); ok {
			gtrace.TopicOnWriterMessageProcessed(c.Tracer, c.TopicWriterInfo, c.forceCodec.ToInt32(), duration, err)
		}
	}
}

// finishRequestProcessing ends the processing of messages whose codec was chosen for their first request.
func (c *WritersCommonConfig) finishRequestProcessing(codec rawtopiccommon.Codec, messages []messageWithDataContent) {
	if c.Tracer.OnWriterMessageProcessed == nil {
		return
	}
	var now time.Time
	for i := range messages {
		timing := messages[i].Timing
		if timing == nil {
			continue
		}
		if now.IsZero() {
			now = c.clock.Now()
		}
		if duration, ok := timing.FinishProcessing(now); ok && codec != rawtopiccommon.CodecRaw {
			gtrace.TopicOnWriterMessageProcessed(c.Tracer, c.TopicWriterInfo, codec.ToInt32(), duration, nil)
		}
	}
}

func (c *WritersCommonConfig) markSent(messages []messageWithDataContent) {
	if c.Tracer.OnWriterMessageAcknowledged == nil {
		return
	}
	var now time.Time
	for i := range messages {
		timing := messages[i].Timing
		if timing == nil {
			continue
		}
		if now.IsZero() {
			now = c.clock.Now()
		}
		timing.MarkSent(now)
	}
}
