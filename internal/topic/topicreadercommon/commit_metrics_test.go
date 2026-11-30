package topicreadercommon

import (
	"context"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestCommitMetricsRetainRetiredSessionUntilFinalAck(t *testing.T) {
	ctx := t.Context()
	var storage PartitionSessionStorage
	s := newTestPartitionSession(ctx, 1)
	c := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	var queued, ack int64
	metrics := &config.TopicReaderMetrics{BindCommit: func(string) config.TopicCommitMetrics {
		return config.TopicCommitMetrics{
			Queued:       func(n int64) { queued += n },
			Acknowledged: func(n int64) { ack += n },
		}
	}}
	c.SetMetrics(metrics, &storage)
	s.BindCommitMetrics(metrics.BindCommit)
	require.NoError(t, storage.Add(s))

	r := CommitRange{PartitionSession: s, CommitOffsetEnd: 3}
	s.Close() // a graceful stop after the public check, before committer admission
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
	c := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync, nil)
	t.Cleanup(func() { require.NoError(t, c.Close(context.Background(), nil)) })
	var queued int64
	metrics := &config.TopicReaderMetrics{BindCommit: func(string) config.TopicCommitMetrics {
		return config.TopicCommitMetrics{
			Queued:       func(n int64) { queued += n },
			Acknowledged: func(int64) { t.Fatal("unexpected ACK after shutdown") },
		}
	}}
	c.SetMetrics(metrics, &PartitionSessionStorage{})
	r := CommitRange{PartitionSession: newTestPartitionSession(ctx, 1), CommitOffsetEnd: 7}
	r.PartitionSession.BindCommitMetrics(metrics.BindCommit)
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
	r.PartitionSession.BindCommitMetrics(metrics.BindCommit)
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
	var c Committer
	var storage PartitionSessionStorage
	metrics := &config.TopicReaderMetrics{BindCommit: func(string) config.TopicCommitMetrics {
		return config.TopicCommitMetrics{}
	}}
	c.SetMetrics(metrics, &storage)
	s := newTestPartitionSession(t.Context(), 1)
	s.BindCommitMetrics(metrics.BindCommit)
	require.Zero(t, c.trackCommitNeedLock(CommitRange{PartitionSession: s, CommitOffsetEnd: 2}))
	require.True(t, storage.canForget(s))
	c.ForceStop(s, 1)
	require.False(t, s.commitMetricsClosed)
	require.Nil(t, c.pending)
}

func TestCommitRangeIndexAggregatesDuplicateEnds(t *testing.T) {
	const distinct = 127
	var pending *commitRangeNode
	var totals [distinct]int64
	for i := range 5 * distinct {
		end := i * 17 % distinct
		count := int64(i%7 + 1)
		pending = pending.add(rawtopiccommon.Offset(end), count)
		totals[end] += count
	}
	require.Equal(t, distinct, countCommitRangeNodes(pending))
	for end, want := range totals {
		var got int64
		pending, got = pending.removeThrough(rawtopiccommon.Offset(end))
		require.Equal(t, want, got)
	}
	require.Nil(t, pending)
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

func countCommitRangeNodes(n *commitRangeNode) int {
	if n == nil {
		return 0
	}

	return 1 + countCommitRangeNodes(n.left) + countCommitRangeNodes(n.right)
}
