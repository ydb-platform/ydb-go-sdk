package topicreadercommon

import (
	"math/rand/v2"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

// SetMetrics configures commit retention before the stream starts receiving messages.
func (c *Committer) SetMetrics(metrics *config.TopicReaderMetrics, sessions *PartitionSessionStorage) {
	c.metrics = metrics
	if metrics != nil && metrics.BindCommit != nil {
		sessions.canForget = c.canForgetSession
	}
}

// BindCommitMetrics resolves the topic's counters before the session is published.
func (s *PartitionSession) BindCommitMetrics(bind func(string) config.TopicCommitMetrics) {
	if bind != nil {
		s.commitMetrics = bind(s.Topic)
	}
}

func (s *PartitionSession) hasCommitMetrics() bool {
	return s.commitMetrics.Queued != nil || s.commitMetrics.Acknowledged != nil
}

// Compaction holds the storage lock. Commit admission never takes that lock
// while holding c.m. Seal a drained assignment so an in-flight call cannot
// register new work after its ID is removed.
func (c *Committer) canForgetSession(s *PartitionSession) bool {
	if !s.hasCommitMetrics() {
		return true
	}
	c.m.Lock()
	defer c.m.Unlock()
	if c.pending[s] != nil {
		return false
	}
	s.commitMetricsClosed = true

	return true
}

// Track at admission, before Flush can merge ranges or expose them to the server.
func (c *Committer) trackCommitNeedLock(r CommitRange) int64 {
	s := r.PartitionSession
	if s == nil || !s.hasCommitMetrics() || c.metricsClosed || s.commitMetricsClosed ||
		r.CommitOffsetEnd <= r.CommitOffsetStart || r.CommitOffsetEnd <= s.CommittedOffset() {
		return 0
	}
	count := int64(r.CommitOffsetEnd - r.CommitOffsetStart)
	if s.commitMetrics.Acknowledged != nil {
		if c.pending == nil {
			c.pending = make(map[*PartitionSession]*commitRangeNode)
		}
		c.pending[s] = c.pending[s].add(r.CommitOffsetEnd, count)
	}

	return count
}

func (r CommitRange) reportQueued(count int64) {
	if count > 0 && r.PartitionSession.commitMetrics.Queued != nil {
		r.PartitionSession.commitMetrics.Queued(count)
	}
}

// Acknowledge counts ordinary submissions covered by this server watermark. A
// transaction can advance the session's offset without acknowledging those submissions.
func (c *Committer) Acknowledge(s *PartitionSession, offset rawtopiccommon.Offset) {
	s.SetCommittedOffsetForward(offset)
	c.applyCommitOffset(s, offset, false)
}

// ForceStop closes the assignment and counts submissions covered by its final watermark.
// Commit waiters continue to observe the last ordinary or transactional offset.
func (c *Committer) ForceStop(s *PartitionSession, offset rawtopiccommon.Offset) {
	c.applyCommitOffset(s, offset, true)
}

func (c *Committer) applyCommitOffset(s *PartitionSession, offset rawtopiccommon.Offset, final bool) {
	var count int64
	if s.commitMetrics.Acknowledged != nil || (final && s.commitMetrics.Queued != nil) {
		count = c.acknowledgePending(s, offset, final)
	}
	if final {
		s.Close()
	}
	if count > 0 {
		s.commitMetrics.Acknowledged(count)
	}
}

func (c *Committer) acknowledgePending(s *PartitionSession, offset rawtopiccommon.Offset, final bool) int64 {
	c.m.Lock()
	defer c.m.Unlock()
	if final {
		s.commitMetricsClosed = true
	}
	remaining, covered := c.pending[s].removeThrough(offset)
	if remaining != nil && !final {
		c.pending[s] = remaining
	} else {
		delete(c.pending, s)
		if len(c.pending) == 0 {
			c.pending = nil
		}
	}

	return covered
}

// ReleasePendingCommits ends tracking when the stream can no longer receive ACKs.
func (c *Committer) ReleasePendingCommits() {
	if c.metrics == nil || c.metrics.BindCommit == nil {
		return
	}
	c.m.WithLock(func() {
		c.metricsClosed = true
		c.pending = nil
	})
}

// An end-keyed treap holds one node per distinct exclusive end. The subtree
// sums let a cumulative ACK discard a covered prefix by walking one search path.
type commitRangeNode struct {
	left, right *commitRangeNode
	end         rawtopiccommon.Offset
	count, sum  int64
	priority    uint64
}

func (n *commitRangeNode) subtreeSum() int64 {
	if n == nil {
		return 0
	}

	return n.sum
}

func (n *commitRangeNode) updateSum() {
	n.sum = n.count + n.left.subtreeSum() + n.right.subtreeSum()
}

func (n *commitRangeNode) add(end rawtopiccommon.Offset, count int64) *commitRangeNode {
	if n == nil {
		return &commitRangeNode{end: end, count: count, sum: count, priority: rand.Uint64()}
	}
	switch {
	case end < n.end:
		n.left = n.left.add(end, count)
		if left := n.left; left.priority > n.priority {
			n.left, left.right = left.right, n
			n.updateSum()
			n = left
		}
	case end > n.end:
		n.right = n.right.add(end, count)
		if right := n.right; right.priority > n.priority {
			n.right, right.left = right.left, n
			n.updateSum()
			n = right
		}
	default:
		n.count += count
	}
	n.updateSum()

	return n
}

func (n *commitRangeNode) removeThrough(end rawtopiccommon.Offset) (*commitRangeNode, int64) {
	if n == nil {
		return nil, 0
	}
	if n.end <= end {
		right, covered := n.right.removeThrough(end)

		return right, covered + n.count + n.left.subtreeSum()
	}
	var covered int64
	n.left, covered = n.left.removeThrough(end)
	n.updateSum()

	return n, covered
}
