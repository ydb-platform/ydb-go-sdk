package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderCommitMetrics(t *testing.T) {
	details := trace.TopicReaderCustomerEvents
	cfg := newTopicTestConfig(&details)
	tr := topic(cfg, nil, nil).bind(topicTestDriver("a/../db"))
	reader := trace.TopicReaderInfo{Consumer: "workers", ReaderName: "orders"}
	var track bool
	update := tr.OnReaderCommitMetrics(trace.TopicReaderCommitMetricsStartInfo{
		Reader: reader, Topic: "/orders", TrackAcknowledged: &track,
	})
	require.True(t, track)
	query := func() bool {
		var enabled bool
		update(trace.TopicReaderCommitMetricsUpdateInfo{TrackAcknowledged: &enabled})

		return enabled
	}
	require.False(t, query())
	update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: 3, Acknowledged: 2})
	details = trace.TopicReaderStreamEvents
	require.True(t, query())
	update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: 4, Acknowledged: 2})
	update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: -1, Acknowledged: 1})
	details = trace.TopicListenerStreamEvents
	require.False(t, query())
	update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: 5, Acknowledged: 3})
	details = trace.TopicReaderStreamEvents
	require.True(t, query())
	update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: 1})

	labels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "consumer": "workers", "reader_name": "orders", "topic": "/orders",
	}
	names := []string{"endpoint", "database", "topic", "consumer", "reader_name"}
	requireTopicCounter(t, cfg, "custom_ydb_topic_reader_commit_queued", "", names,
		&topicTestCounter{labels: labels, adds: []int64{4, 1}},
	)
	requireTopicCounter(t, cfg, "custom_ydb_topic_reader_commit_acknowledged", "", names,
		&topicTestCounter{labels: labels, adds: []int64{2, 1}},
	)
}

func TestTopicReaderCommitMetricsCapabilities(t *testing.T) {
	var floatCounter topicTestFloatCounter
	var incCounter topicTestIncCounter
	for _, tc := range []struct {
		name string
		ack  CounterVec
		want bool
	}{
		{"absent vector", nil, false},
		{"absent counter", topicTestCounterVec(func(map[string]string) Counter { return nil }), false},
		{"inc only", topicTestCounterVec(func(map[string]string) Counter { return &incCounter }), false},
		{"float add", topicTestCounterVec(func(map[string]string) Counter { return &floatCounter }), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			v := topicCounterVectors{
				reader:       topicMetricScope{config: recordingConfig{details: trace.TopicReaderStreamEvents}},
				acknowledged: tc.ack,
				queued:       topicTestCounterVec(func(map[string]string) Counter { return &incCounter }),
			}
			tr := v.bind(topicTestDriver(""))
			var track bool
			update := tr.OnReaderCommitMetrics(trace.TopicReaderCommitMetricsStartInfo{
				TrackAcknowledged: &track,
			})
			require.Equal(t, tc.want, track)
			var enabled bool
			update(trace.TopicReaderCommitMetricsUpdateInfo{TrackAcknowledged: &enabled})
			require.Equal(t, tc.want, enabled)
			update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: 1, Acknowledged: 7})
		})
	}
	require.Equal(t, []float64{7}, floatCounter.adds)
	require.Zero(t, incCounter.incs)
	v := topicCounterVectors{
		reader: topicMetricScope{config: recordingConfig{details: trace.TopicReaderStreamEvents}},
	}
	require.Nil(t, v.bind(topicTestDriver("")).OnReaderCommitMetrics)
}

func TestTopicReaderCommitDescriptors(t *testing.T) {
	details := trace.TopicListenerStreamEvents
	cfg := newTopicTestConfig(&details)
	counters := topicTestDescriptors{cfg}
	tr := topic(cfg, counters, nil).bind(topicTestDriver("/db"))
	var track bool
	update := tr.OnReaderCommitMetrics(trace.TopicReaderCommitMetricsStartInfo{
		Reader: trace.TopicReaderInfo{Listener: true}, Topic: "/orders", TrackAcknowledged: &track,
	})
	require.True(t, track)
	update(trace.TopicReaderCommitMetricsUpdateInfo{Queued: 2, Acknowledged: 1})
	labels := map[string]string{
		"endpoint": "node:2135", "database": "/db", "reader.name": "default", "topic": "/orders",
	}
	names := []string{"endpoint", "database", "topic", "consumer", "reader.name"}
	requireTopicCounter(t, cfg, "ydb.topic.reader.commit.queued", "{message}", names,
		&topicTestCounter{labels: labels, adds: []int64{2}},
	)
	requireTopicCounter(t, cfg, "ydb.topic.reader.commit.acknowledged", "{message}", names,
		&topicTestCounter{labels: labels, adds: []int64{1}},
	)
}

func TestTopicReaderStreamGauges(t *testing.T) {
	details := trace.TopicReaderCustomerEvents
	cfg := newTopicTestConfig(&details)
	descriptor := topicTestGaugeDescriptors{cfg}
	tr := topic(cfg, nil, descriptor).bind(topicTestDriver("/db"))
	reader := trace.TopicReaderInfo{Listener: true}
	for _, kind := range []trace.TopicReaderStreamGaugeKind{
		trace.TopicReaderLocalBufferMessages, trace.TopicReaderCreditBalanceBytes,
	} {
		var enabled bool
		update := tr.OnReaderStreamGauge(trace.TopicReaderStreamGaugeStartInfo{Reader: reader, Kind: kind, Enabled: &enabled})
		require.True(t, enabled)
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 9})
		details = trace.TopicListenerStreamEvents
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 9})
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 4})
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: -2})
		details = trace.TopicReaderCustomerEvents
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 10})
		details = trace.TopicListenerStreamEvents
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 3})
		update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 0})
		details = trace.TopicReaderCustomerEvents
	}
	for name, unit := range map[string]string{
		"ydb.topic.reader.local_buffer.messages": "{message}", "ydb.topic.reader.credit_balance_bytes": "By",
	} {
		vec := cfg.gauges[name]
		require.NotNil(t, vec)
		require.Equal(t, unit, vec.unit)
		require.Equal(t, []string{"endpoint", "database", "consumer", "reader.name"}, vec.names)
		require.Equal(t, []*topicTestGauge{{
			labels: map[string]string{"endpoint": "node:2135", "database": "/db", "reader.name": "default"},
			adds:   []float64{9, -5, -6, 2, 3, -3},
		}}, vec.gauges)
	}
	var enabled bool
	require.Nil(t, tr.OnReaderStreamGauge(trace.TopicReaderStreamGaugeStartInfo{Kind: -1, Enabled: &enabled}))
	require.False(t, enabled)
}

func TestTopicGaugeDescriptorPrecedenceAndLegacyLabels(t *testing.T) {
	details := trace.DetailsAll
	legacy := newTopicTestConfig(&details)
	root := topicTestGaugeDescriptors{newTopicTestConfig(&details)}
	scoped := topicTestGaugeDescriptors{newTopicTestConfig(&details)}
	topic(scoped, nil, root)
	require.Empty(t, root.gauges)
	require.Len(t, scoped.gauges, 2)

	tr := topic(legacy, nil, nil).bind(topicTestDriver("db"))
	var enabled bool
	update := tr.OnReaderStreamGauge(trace.TopicReaderStreamGaugeStartInfo{
		Reader: trace.TopicReaderInfo{}, Kind: trace.TopicReaderLocalBufferMessages, Enabled: &enabled,
	})
	require.True(t, enabled)
	update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 1})
	update(trace.TopicReaderStreamGaugeUpdateInfo{Value: 0})
	vec := legacy.gauges["custom_ydb_topic_reader_local_buffer_messages"]
	require.NotNil(t, vec)
	require.Equal(t, []string{"endpoint", "database", "consumer", "reader_name"}, vec.names)
	require.Equal(t, map[string]string{
		"endpoint": "node:2135", "database": "/db", "consumer": "", "reader_name": "default",
	}, vec.gauges[0].labels)
	require.Equal(t, []float64{1, -1}, vec.gauges[0].adds)
}
