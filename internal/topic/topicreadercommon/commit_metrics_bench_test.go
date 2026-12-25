package topicreadercommon

import (
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func BenchmarkCommitCumulativeAcknowledgement(b *testing.B) {
	for _, n := range []rawtopiccommon.Offset{1, 100_000, 500_000} {
		for _, ack := range []rawtopiccommon.Offset{n, n / 2} {
			b.Run(fmt.Sprintf("pending=%d/ack=%d", n, ack), func(b *testing.B) {
				tracer := &trace.Topic{OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {}}
				var acknowledging time.Duration
				b.ReportAllocs()
				// The timer also covers rebuilding the backlog. Excluding it would let b.N
				// follow the sub-microsecond ACK, and one run would rebuild the backlog for hours.
				for range b.N {
					session := NewPartitionSession(b.Context(), "topic", 1, 1, "stream", 1, 1, 0)
					session.SetupCommitMetrics(tracer, trace.TopicReaderInfo{})
					for i := range n {
						RegisterCommitQueued(CommitRange{
							PartitionSession: session, CommitOffsetStart: i, CommitOffsetEnd: i + 1,
						})
					}
					start := time.Now()
					got := RegisterCommitAcknowledged(session, ack)
					acknowledging += time.Since(start)
					require.Equal(b, int64(ack), got)
					session.Close()
				}
				reportCommitAcknowledgement(b, acknowledging)
			})
		}
	}
}

func BenchmarkCommitMessageTrackerIncrementalAck(b *testing.B) {
	for _, n := range []rawtopiccommon.Offset{10000, 30000} {
		b.Run(fmt.Sprintf("ranges=%d", n), func(b *testing.B) {
			for range b.N {
				tracker := newCommitMessageTracker(0)
				for i := range n {
					tracker.Queue(i, i+1)
				}
				for i := range n {
					tracker.Acknowledge(i + 1)
				}
			}
		})
	}
}

func BenchmarkCommitAdversarialPartialAcknowledgement(b *testing.B) {
	const n rawtopiccommon.Offset = 100_000
	var acknowledging time.Duration
	b.ReportAllocs()
	for range b.N {
		tracker := newCommitMessageTracker(0)
		tracker.Queue(n+1, n+2)
		for end := n; end > 0; end-- {
			tracker.Queue(end-1, end)
		}
		start := time.Now()
		got := tracker.Acknowledge(n)
		acknowledging += time.Since(start)
		require.EqualValues(b, n, got)
		require.EqualValues(b, 1, tracker.Acknowledge(n+2))
	}
	reportCommitAcknowledgement(b, acknowledging)
}

func BenchmarkCommitTrackerQueue(b *testing.B) {
	b.Run("in_order", func(b *testing.B) {
		tracker := newCommitMessageTracker(0)
		tracker.Queue(0, 1)
		tracker.Queue(1, 2)
		b.ReportAllocs()
		for b.Loop() {
			// Measure Queue with spare capacity in the tail chunk, excluding growth.
			tracker.Queue(1, 2)
			tracker.ordered.chunks[0] = tracker.ordered.chunks[0][:1]
			tracker.total = 1
		}
	})
	b.Run("out_of_order", func(b *testing.B) {
		tracker := newCommitMessageTracker(0)
		tracker.Queue(2, 3)
		b.ReportAllocs()
		for b.Loop() {
			tracker.Queue(0, 1)
			tracker.pending = nil
			tracker.total = 1
		}
	})
}

func BenchmarkCommitOrderedPartialAcknowledgement(b *testing.B) {
	const pending rawtopiccommon.Offset = 500_000
	for _, survivors := range []rawtopiccommon.Offset{1, 1_000, 250_000} {
		b.Run(fmt.Sprintf("survivors=%d", survivors), func(b *testing.B) {
			ack := pending - survivors
			var acknowledging time.Duration
			b.ReportAllocs()
			for range b.N {
				tracker := newCommitMessageTracker(0)
				for i := range pending {
					tracker.Queue(i, i+1)
				}
				start := time.Now()
				got := tracker.Acknowledge(ack)
				acknowledging += time.Since(start)
				require.EqualValues(b, ack, got)
				require.EqualValues(b, survivors, tracker.Acknowledge(pending))
			}
			reportCommitAcknowledgement(b, acknowledging)
		})
	}
}

func BenchmarkCommitOrderedQueueAmortized(b *testing.B) {
	const batch rawtopiccommon.Offset = 500_000
	tracker := newCommitMessageTracker(0)
	var i rawtopiccommon.Offset
	b.ReportAllocs()
	for b.Loop() {
		if i == batch {
			tracker.clear()
			i = 0
		}
		tracker.Queue(i, i+1)
		i++
	}
}

func reportCommitAcknowledgement(b *testing.B, total time.Duration) {
	b.Helper()
	b.ReportMetric(float64(total.Nanoseconds())/float64(b.N), "ack-ns/op")
}

func newCommitMessageTracker(offset rawtopiccommon.Offset) *commitMessageTracker {
	session := &PartitionSession{}
	session.SetInitialCommitOffset(offset)

	return &commitMessageTracker{session: session}
}
