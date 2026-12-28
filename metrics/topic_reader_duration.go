package metrics

import (
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

const (
	readerDurationNameLabel      = "reader_name"
	readerDurationErrorTypeLabel = "error_type"
)

type readerDurationKey struct {
	consumer, readerName, topic, codec string
	failed                             bool
}

type readerDurationPair struct {
	processing, compression Timer
}

// Reader duration bindings are shared by both timers and bounded per driver.
type readerDurationCache struct {
	mu       sync.RWMutex
	bindings map[readerDurationKey]readerDurationPair
}

func (c *readerDurationCache) get(key readerDurationKey) (readerDurationPair, bool) {
	c.mu.RLock()
	defer c.mu.RUnlock()

	pair, ok := c.bindings[key]

	return pair, ok
}

func (c *readerDurationCache) store(key readerDurationKey, pair readerDurationPair) readerDurationPair {
	c.mu.Lock()
	defer c.mu.Unlock()

	if existing, ok := c.bindings[key]; ok {
		return existing
	}
	if len(c.bindings) == topicCounterCacheLimit {
		return pair
	}
	if c.bindings == nil {
		c.bindings = make(map[readerDurationKey]readerDurationPair)
	}
	c.bindings[key] = pair

	return pair
}

func (v *topicCounterVectors) bindReaderDurations(driver topicDriver, t *trace.Topic) {
	if v.readerProcessing == nil && v.readerCompression == nil {
		return
	}
	var timers readerDurationCache
	t.OnReaderMessageProcessed = func(info trace.TopicReaderMessageProcessedInfo) {
		if rawtopiccommon.Codec(info.Codec) == rawtopiccommon.CodecRaw {
			return
		}
		events := trace.TopicReaderMessageEvents
		if info.Reader.Listener {
			events = trace.TopicListenerStreamEvents
		}
		if v.reader.config.Details()&events == 0 {
			return
		}
		key := readerDurationKey{
			consumer: info.Reader.Consumer, readerName: normalizeTopicClientName(info.Reader.ReaderName),
			topic: info.Topic, codec: readerDurationCodecLabel(info.Codec), failed: info.Error != nil,
		}
		pair, ok := timers.get(key)
		if !ok {
			labels := driverLabels(driver)
			labels[readerDurationNameLabel], labels[consumerLabel] = key.readerName, key.consumer
			labels[topicPathLabel], labels["codec"] = key.topic, key.codec
			labels["outcome"], labels[readerDurationErrorTypeLabel] = "ok", ""
			if key.failed {
				labels["outcome"], labels[readerDurationErrorTypeLabel] = "error", "decode_error"
			}
			if v.readerProcessing != nil {
				pair.processing = v.readerProcessing.With(labels)
			}
			if v.readerCompression != nil {
				pair.compression = v.readerCompression.With(labels)
			}
			if (v.readerProcessing == nil || pair.processing != nil) &&
				(v.readerCompression == nil || pair.compression != nil) {
				pair = timers.store(key, pair)
			}
		}
		if pair.processing != nil {
			pair.processing.Record(info.ProcessingDuration)
		}
		if pair.compression != nil {
			pair.compression.Record(info.CompressionDuration)
		}
	}
}

func readerDurationCodecLabel(codec int32) string {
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
