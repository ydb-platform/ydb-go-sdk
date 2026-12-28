package metrics

import (
	"errors"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestReaderDurationLabelsAndDetails(t *testing.T) {
	for _, tc := range []struct {
		name        string
		descriptors bool
	}{{"legacy", false}, {"descriptors", true}} {
		t.Run(tc.name, func(t *testing.T) {
			testReaderDurationLabelsAndDetails(t, tc.descriptors)
		})
	}
}

func testReaderDurationLabelsAndDetails(t *testing.T, descriptors bool) {
	t.Helper()
	mask := trace.Details(0)
	cfg := newTopicTestConfig(&mask)
	tr := topic(cfg.withDescriptors(descriptors), nil).bind(topicTestDriver("a/../db"))
	labels := []string{"endpoint", "database", "topic", "consumer", "reader_name", "codec", "outcome", "error_type"}
	processing := cfg.timers["custom_ydb_topic_reader_message_processing_duration"]
	compression := cfg.timers["custom_ydb_topic_reader_compression_duration"]
	require.NotNil(t, processing)
	require.NotNil(t, compression)
	require.Equal(t, labels, processing.names)
	require.Equal(t, labels, compression.names)

	info := trace.TopicReaderMessageProcessedInfo{
		Reader: trace.TopicReaderInfo{Consumer: "workers"}, Topic: "/orders", Codec: int32(rawtopiccommon.CodecGzip),
		ProcessingDuration: 12 * time.Millisecond, CompressionDuration: 3 * time.Millisecond,
	}
	tr.OnReaderMessageProcessed(info)
	require.Empty(t, processing.timers)
	mask = trace.TopicReaderMessageEvents
	tr.OnReaderMessageProcessed(info)
	tr.OnReaderMessageProcessed(info)
	info.Error = errors.New("bad compressed data")
	tr.OnReaderMessageProcessed(info)
	info.Reader.Listener = true
	tr.OnReaderMessageProcessed(info)
	mask = trace.TopicListenerStreamEvents
	info.Codec = int32(rawtopiccommon.CodecLzop)
	tr.OnReaderMessageProcessed(info)
	info.Codec = int32(rawtopiccommon.CodecZstd)
	tr.OnReaderMessageProcessed(info)
	info.Codec = -100
	tr.OnReaderMessageProcessed(info)
	info.Codec = int32(rawtopiccommon.CodecRaw)
	tr.OnReaderMessageProcessed(info)

	base := map[string]string{
		"endpoint": "node:2135", "database": "/db", "topic": "/orders", "consumer": "workers",
		"reader_name": "default", "codec": "gzip", "outcome": "ok", "error_type": "",
	}
	failed := topicLabels(base, "outcome", "error", "error_type", "decode_error")
	want := []*topicTestTimer{
		{labels: base, samples: []time.Duration{12 * time.Millisecond, 12 * time.Millisecond}},
		{labels: failed, samples: []time.Duration{12 * time.Millisecond}},
		{labels: topicLabels(failed, "codec", "lzop"), samples: []time.Duration{12 * time.Millisecond}},
		{labels: topicLabels(failed, "codec", "zstd"), samples: []time.Duration{12 * time.Millisecond}},
		{labels: topicLabels(failed, "codec", "unknown"), samples: []time.Duration{12 * time.Millisecond}},
	}
	require.Equal(t, want, processing.timers)
	require.Len(t, compression.timers, len(want))
	for i, timer := range compression.timers {
		require.Equal(t, want[i].labels, timer.labels)
		require.Len(t, timer.samples, len(want[i].samples))
		for _, sample := range timer.samples {
			require.Equal(t, 3*time.Millisecond, sample)
		}
	}

	info.Error = nil
	info.Codec = int32(rawtopiccommon.CodecGzip)
	info.Topic = "/payments"
	tr.OnReaderMessageProcessed(info)
	require.Len(t, processing.timers, len(want)+1)
	require.Equal(t, topicLabels(base, "topic", "/payments"), processing.timers[len(want)].labels)

	info.Reader.Consumer = ""
	tr.OnReaderMessageProcessed(info)
	emptyConsumer := topicLabels(base, "topic", "/payments", "consumer", "")
	require.Equal(t, emptyConsumer, processing.timers[len(want)+1].labels)
	require.Equal(t, emptyConsumer, compression.timers[len(want)+1].labels)
}

func TestReaderDurationCacheLimitAndNilTimers(t *testing.T) {
	mask := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&mask)
	v := topic(cfg, nil)
	v.readerCompression = nil
	tr := v.bind(topicTestDriver("/db"))
	for range 2 {
		for i := range topicCounterCacheLimit + 1 {
			tr.OnReaderMessageProcessed(trace.TopicReaderMessageProcessedInfo{
				Topic: strconv.Itoa(i), Codec: int32(rawtopiccommon.CodecGzip),
			})
		}
	}
	processing := cfg.timers["custom_ydb_topic_reader_message_processing_duration"]
	require.Len(t, processing.timers, topicCounterCacheLimit+2)
	var samples int
	for _, timer := range processing.timers {
		samples += len(timer.samples)
	}
	require.Equal(t, 2*(topicCounterCacheLimit+1), samples)
}

func TestReaderDurationRetriesNilTimer(t *testing.T) {
	mask := trace.TopicReaderMessageEvents
	cfg := newTopicTestConfig(&mask)
	v := topic(cfg, nil)
	processing := cfg.timers["custom_ydb_topic_reader_message_processing_duration"]
	compression := cfg.timers["custom_ydb_topic_reader_compression_duration"]
	first := true
	v.readerProcessing = topicTestTimerFunc(func(labels map[string]string) Timer {
		if first {
			first = false

			return nil
		}

		return processing.With(labels)
	})
	tr := v.bind(topicTestDriver("/db"))
	info := trace.TopicReaderMessageProcessedInfo{Codec: int32(rawtopiccommon.CodecGzip)}
	tr.OnReaderMessageProcessed(info)
	require.Empty(t, processing.timers)
	require.Len(t, compression.timers[0].samples, 1)
	tr.OnReaderMessageProcessed(info)
	tr.OnReaderMessageProcessed(info)
	require.Len(t, processing.timers, 1)
	require.Len(t, processing.timers[0].samples, 2)
	require.Len(t, compression.timers, 2)
	require.Len(t, compression.timers[1].samples, 2)
}

type topicTestTimerFunc func(map[string]string) Timer

func (f topicTestTimerFunc) With(labels map[string]string) Timer { return f(labels) }
