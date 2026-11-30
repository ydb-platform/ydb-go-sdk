package topicreadercommon

import (
	"math/rand/v2"
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type partitionSessionCommitMetrics struct {
	tracer     *trace.Topic
	readerInfo ReaderInfo
	tracker    *commitMessageTracker
}

// SetupCommitMetrics enables commit range trace events and acknowledgement
// tracking for the partition session when queued-commit tracing is enabled for
// its reader kind. It must be called before messages are delivered.
func (s *PartitionSession) SetupCommitMetrics(tracer *trace.Topic, readerInfo ReaderInfo) {
	if s == nil || tracer == nil {
		return
	}
	if s.ctx != nil && s.ctx.Err() != nil {
		return
	}
	queued := tracer.OnReaderCommitQueued
	if readerInfo.Listener {
		queued = tracer.OnListenerCommitQueued
	}
	if queued == nil {
		return
	}
	if s.commitMetrics != nil {
		return
	}

	s.commitMetrics = &partitionSessionCommitMetrics{
		tracer:     tracer,
		readerInfo: readerInfo,
		tracker:    &commitMessageTracker{session: s},
	}
}

func commitRangeMessageCount(start, end rawtopiccommon.Offset) int64 {
	if end <= start {
		return 0
	}

	return int64(end - start)
}

// RegisterCommitQueued records an accepted commit and returns its range span.
// Callers that need to synchronize admission with another lock must call this
// before making the commit visible to a sender.
func RegisterCommitQueued(commitRange CommitRange) int64 {
	session := commitRange.PartitionSession
	if session == nil || session.commitMetrics == nil {
		return 0
	}

	return session.commitMetrics.tracker.Queue(commitRange.CommitOffsetStart, commitRange.CommitOffsetEnd)
}

func traceCommitQueued(commitRange CommitRange, messagesCount int64) {
	if messagesCount <= 0 {
		return
	}

	session := commitRange.PartitionSession
	ctx := session.Context()
	metrics := session.commitMetrics

	emit := gtrace.TopicOnReaderCommitQueued
	if metrics.readerInfo.Listener {
		emit = gtrace.TopicOnListenerCommitQueued
	}
	emit(
		metrics.tracer,
		&ctx,
		metrics.readerInfo,
		session.Topic,
		session.PartitionID,
		session.StreamPartitionSessionID.ToInt64(),
		messagesCount,
	)
}

// RegisterCommitAcknowledged records a successful commit acknowledgement and
// returns only the newly completed range span. It publishes the new watermark
// before returning, so callers may now wake commit waiters.
func RegisterCommitAcknowledged(session *PartitionSession, exclusiveOffset rawtopiccommon.Offset) int64 {
	if session == nil {
		return 0
	}
	if session.commitMetrics == nil {
		session.SetCommittedOffsetForward(exclusiveOffset)

		return 0
	}

	return session.commitMetrics.tracker.Acknowledge(exclusiveOffset)
}

// ForceStop publishes the server's final watermark and retires the session.
// No further commits can take effect for this assignment.
func (s *PartitionSession) ForceStop(exclusiveOffset rawtopiccommon.Offset, readerConnectionID string) {
	s.SetCommittedOffsetForward(exclusiveOffset)
	s.Close()
	metrics := s.commitMetrics
	if metrics == nil {
		return
	}

	count := metrics.tracker.finishThrough(exclusiveOffset)
	if count > 0 && metrics.tracer.OnReaderCommittedNotify != nil {
		ctx := s.Context()
		gtrace.TopicOnReaderCommittedNotify(
			metrics.tracer, &ctx, metrics.readerInfo, readerConnectionID, s.Topic, s.PartitionID,
			s.StreamPartitionSessionID.ToInt64(), exclusiveOffset.ToInt64(), count,
		)
	}
}

// commitMessageTracker tracks accepted commit ranges until the server
// acknowledges them.
//
// The acknowledgement offset is an exclusive upper bound. Each fully covered submission counts once.
// Queue and Acknowledge are safe to call
// concurrently. The tracker does not emit metrics; callers use their returned
// counts for that purpose. An acknowledgement can still arrive after the
// session context is canceled. A full acknowledgement releases all storage.
type commitMessageTracker struct {
	mu sync.Mutex

	session *PartitionSession
	owner   *pendingCommitTrackers
	ordered orderedCommitRanges
	total   int64
	// pending indexes ends below the last ordered end.
	pending *commitRangeNode

	// Protected by the owner's mutex until close detaches the list.
	prev, next *commitMessageTracker
	linked     bool
}

type commitMetricRange struct {
	end   rawtopiccommon.Offset
	count int64
}

// Queue records a submitted commit range and returns its offset span. Ranges
// ending at or before the committed watermark are already complete; they
// need no new ACK and must not contribute to either counter.
func (t *commitMessageTracker) Queue(start, end rawtopiccommon.Offset) int64 {
	count := commitRangeMessageCount(start, end)
	if count == 0 {
		return 0
	}

	t.mu.Lock()
	defer t.mu.Unlock()

	// Check under the tracker lock so admission cannot re-link a forced stop.
	if t.session.ctx != nil && t.session.ctx.Err() != nil {
		return 0
	}
	if end <= t.session.CommittedOffset() {
		return 0
	}
	if len(t.ordered.chunks) == 0 && t.owner != nil && !t.owner.add(t) {
		return 0
	}

	t.total += count
	if !t.ordered.queue(commitMetricRange{end: end, count: count}) {
		// Priorities must be unpredictable: a known sequence lets an admission
		// order degrade the treap into a list. The runtime source takes no lock.
		t.pending = t.pending.insert(commitMetricRange{end: end, count: count}, rand.Uint64())
	}

	return count
}

// Acknowledge advances the committed watermark and counts pending ordinary
// ranges newly covered by this stream ACK. A transaction may already have
// advanced the watermark without completing those ranges.
func (t *commitMessageTracker) Acknowledge(exclusiveOffset rawtopiccommon.Offset) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	t.session.SetCommittedOffsetForward(exclusiveOffset)
	chunks := t.ordered.chunks
	if len(chunks) == 0 {
		return 0
	}
	// The last ordered end is also the maximum across both structures.
	if exclusiveOffset >= lastCommitRange(chunks[len(chunks)-1]).end {
		acknowledged := t.total
		t.clearAndUnlink()

		return acknowledged
	}

	acknowledged := t.ordered.removeThrough(exclusiveOffset)
	var covered int64
	t.pending, covered = t.pending.removeThrough(exclusiveOffset)
	acknowledged += covered
	t.total -= acknowledged

	return acknowledged
}

func (t *commitMessageTracker) finishThrough(exclusiveOffset rawtopiccommon.Offset) int64 {
	t.mu.Lock()
	defer t.mu.Unlock()

	chunks := t.ordered.chunks
	if len(chunks) == 0 {
		return 0
	}
	count := t.total
	if exclusiveOffset < lastCommitRange(chunks[len(chunks)-1]).end {
		_, _, ordered := t.ordered.coveredThrough(exclusiveOffset)
		count = ordered + t.pending.sumThrough(exclusiveOffset)
	}
	t.clearAndUnlink()

	return count
}

func (t *commitMessageTracker) discard() {
	t.mu.Lock()
	defer t.mu.Unlock()
	t.clear()
}

func (t *commitMessageTracker) clearAndUnlink() {
	t.clear()
	if t.owner != nil {
		t.owner.remove(t)
	}
}

func (t *commitMessageTracker) clear() {
	t.ordered = orderedCommitRanges{}
	t.pending = nil
	t.total = 0
}
