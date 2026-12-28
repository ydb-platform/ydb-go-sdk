package topicreadercommon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestCommitMetricsRetainRetiredSessionUntilFinalAck(t *testing.T) {
	ctx := t.Context()
	var storage PartitionSessionStorage
	s := newTestPartitionSession(ctx, 1)
	var queued, ack int64
	enabled := true
	tracer := testCommitMetricsTracer(&queued, &ack, &enabled)
	c := NewCommitterStopped(tracer, ctx, CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	c.SetCommitMetrics(&storage)
	s.BindCommitMetrics(tracer, trace.TopicReaderInfo{})
	require.NoError(t, storage.Add(s))

	r := CommitRange{PartitionSession: s, CommitOffsetEnd: 3}
	s.Close()
	require.NoError(t, c.Commit(ctx, r))
	_, err := storage.Remove(s.StreamPartitionSessionID)
	require.NoError(t, err)
	expired := time.Now().Add(2 * compactionIntervalTime)
	storage.doCompactionNeedLock(expired)
	tracked, err := storage.Get(s.StreamPartitionSessionID)
	require.NoError(t, err)
	require.Same(t, s, tracked)
	require.EqualValues(t, 3, queued)
	c.Acknowledge(tracked, 3)
	require.EqualValues(t, 3, ack)
	require.Nil(t, c.pending)

	storage.doCompactionNeedLock(expired)
	_, err = storage.Get(s.StreamPartitionSessionID)
	require.Error(t, err)
	r.CommitOffsetEnd = 4
	require.NoError(t, c.Commit(ctx, r))
	require.EqualValues(t, 3, queued)
	require.Nil(t, c.pending)
}

func TestCommitMetricsRevokeAndShutdownSealAdmission(t *testing.T) {
	ctx := t.Context()
	var queued, ack int64
	enabled := true
	tracer := testCommitMetricsTracer(&queued, &ack, &enabled)
	c := NewCommitterStopped(tracer, ctx, CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	c.SetCommitMetrics(&PartitionSessionStorage{})
	r := CommitRange{PartitionSession: newTestPartitionSession(ctx, 1), CommitOffsetEnd: 7}
	r.PartitionSession.BindCommitMetrics(tracer, trace.TopicReaderInfo{})
	canceled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, c.Commit(canceled, r), context.Canceled)
	require.NoError(t, c.Commit(ctx, r))
	unstarted := c.NewCommitRequest(CommitRange{PartitionSession: r.PartitionSession, CommitOffsetEnd: 5})
	c.ForceStop(r.PartitionSession, 5)
	require.ErrorIs(t, unstarted.Wait(ctx), ErrPublicCommitSessionToExpiredSession)
	require.NoError(t, c.Commit(ctx, r))
	require.Nil(t, c.pending)
	require.EqualValues(t, 7, queued)

	r.PartitionSession = newTestPartitionSession(ctx, 2)
	r.PartitionSession.BindCommitMetrics(tracer, trace.TopicReaderInfo{})
	require.NoError(t, c.Commit(ctx, r))
	require.NotEmpty(t, c.pending)
	c.ReleasePendingCommits()
	require.Nil(t, c.pending)
	require.NoError(t, c.Commit(ctx, r))
	c.Acknowledge(r.PartitionSession, 7)
	require.Nil(t, c.pending)
	require.EqualValues(t, 14, queued)
}

func TestCommitMetricsSkipUnsupportedTopic(t *testing.T) {
	var queued, ack int64
	tracer := &trace.Topic{OnReaderCommitMetrics: func(
		info trace.TopicReaderCommitMetricsStartInfo,
	) func(trace.TopicReaderCommitMetricsUpdateInfo) {
		return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
			require.Nil(t, update.TrackAcknowledged)
			queued += update.Queued
			ack += update.Acknowledged
		}
	}}
	c := NewCommitterStopped(tracer, t.Context(), CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	var storage PartitionSessionStorage
	c.SetCommitMetrics(&storage)
	s := newTestPartitionSession(t.Context(), 1)
	s.BindCommitMetrics(tracer, trace.TopicReaderInfo{})
	require.NoError(t, c.Commit(t.Context(), CommitRange{PartitionSession: s, CommitOffsetEnd: 2}))
	require.Nil(t, c.pending)
	require.True(t, storage.canForget(s))
	c.ForceStop(s, 1)
	require.Nil(t, c.pending)
	require.Zero(t, ack)
}

func TestCommitMetricsQueryPanicDoesNotBlockAdmission(t *testing.T) {
	var panics int
	tracer := gtrace.Compose(&trace.Topic{
		OnReaderCommitMetrics: func(
			info trace.TopicReaderCommitMetricsStartInfo,
		) func(trace.TopicReaderCommitMetricsUpdateInfo) {
			*info.TrackAcknowledged = true

			return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
				if update.TrackAcknowledged != nil {
					panic("query failed")
				}
			}
		},
	}, &trace.Topic{}, gtrace.WithTopicPanicCallback(func(any) { panics++ }))
	c := NewCommitterStopped(tracer, t.Context(), CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	s := newTestPartitionSession(t.Context(), 1)
	s.BindCommitMetrics(tracer, trace.TopicReaderInfo{})
	request := c.NewCommitRequest(CommitRange{PartitionSession: s, CommitOffsetEnd: 3})
	request.Confirm()
	require.Equal(t, 1, panics)
	require.Nil(t, c.pending)
}

func TestCommitMetricsTracksOnlyWhileEnabled(t *testing.T) {
	var queued, ack int64
	enabled := false
	tracer := testCommitMetricsTracer(&queued, &ack, &enabled)
	c := NewCommitterStopped(tracer, t.Context(), CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	s := newTestPartitionSession(t.Context(), 1)
	s.BindCommitMetrics(tracer, trace.TopicReaderInfo{})
	commit := func(end rawtopiccommon.Offset) {
		require.NoError(t, c.Commit(t.Context(), CommitRange{PartitionSession: s, CommitOffsetEnd: end}))
	}
	commit(2)
	require.Nil(t, c.pending)
	enabled = true
	commit(3)
	require.NotNil(t, c.pending)
	enabled = false
	commit(4)
	c.Acknowledge(s, 3)
	require.Nil(t, c.pending)
	require.EqualValues(t, 3, ack)
}

func testCommitMetricsTracer(queued, ack *int64, enabled *bool) *trace.Topic {
	return &trace.Topic{OnReaderCommitMetrics: func(
		info trace.TopicReaderCommitMetricsStartInfo,
	) func(trace.TopicReaderCommitMetricsUpdateInfo) {
		*info.TrackAcknowledged = true

		return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
			if update.TrackAcknowledged != nil {
				*update.TrackAcknowledged = *enabled

				return
			}
			*queued += update.Queued
			*ack += update.Acknowledged
		}
	}}
}

func BenchmarkCommitMetricsIncrementalAck(b *testing.B) {
	for _, n := range []int{10_000, 30_000} {
		b.Run(fmt.Sprint(n), func(b *testing.B) {
			b.ReportAllocs()
			var ackTime time.Duration
			for b.Loop() {
				var pending *commitRangeNode
				for end := n; end > 0; end-- {
					pending = pending.add(rawtopiccommon.Offset(end), 1)
				}
				start := time.Now()
				var total int64
				for end := 1; end <= n; end++ {
					var got int64
					pending, got = pending.removeThrough(rawtopiccommon.Offset(end))
					total += got
				}
				ackTime += time.Since(start)
				require.EqualValues(b, n, total)
			}
			b.ReportMetric(float64(ackTime.Nanoseconds())/float64(b.N*n), "ack-ns/range")
		})
	}
}
