package topicreadercommon

import "github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"

// SetCommitMetrics enables retention of assignments with outstanding ACKs.
func (c *Committer) SetCommitMetrics(sessions *PartitionSessionStorage) {
	if c.tracer != nil && c.tracer.OnReaderCommitMetrics != nil {
		sessions.canForget = c.canForgetSession
	}
}

// Compaction holds the storage lock. Commit admission never takes that lock
// while holding c.m. Seal a drained assignment before removing its ID.
func (c *Committer) canForgetSession(s *PartitionSession) bool {
	if s.commitMetrics == nil {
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
func (r CommitRange) shouldTrackAcknowledged() bool {
	s := r.PartitionSession

	if s == nil || !s.trackAcknowledged {
		return false
	}
	var enabled bool
	s.commitMetrics(0, 0, &enabled)

	return enabled
}

func (c *Committer) trackCommitNeedLock(r CommitRange, trackAcknowledged bool) int64 {
	s := r.PartitionSession
	if s == nil || s.commitMetrics == nil || c.metricsClosed || s.commitMetricsClosed ||
		r.CommitOffsetEnd <= r.CommitOffsetStart || r.CommitOffsetEnd <= s.CommittedOffset() {
		return 0
	}
	count := int64(r.CommitOffsetEnd - r.CommitOffsetStart)
	if trackAcknowledged {
		if c.pending == nil {
			c.pending = make(map[*PartitionSession]*commitRangeNode)
		}
		c.pending[s] = c.pending[s].add(r.CommitOffsetEnd, count)
	}

	return count
}

func (r CommitRange) reportQueued(count int64) {
	if count > 0 {
		r.PartitionSession.commitMetrics(count, 0, nil)
	}
}

// Acknowledge counts ordinary submissions covered by this server watermark.
// Transactional offsets may advance the session without acknowledging them.
func (c *Committer) Acknowledge(s *PartitionSession, offset rawtopiccommon.Offset) {
	s.SetCommittedOffsetForward(offset)
	c.applyCommitOffset(s, offset, false)
}

// ForceStop counts submissions covered by the final watermark and seals the assignment.
func (c *Committer) ForceStop(s *PartitionSession, offset rawtopiccommon.Offset) {
	c.applyCommitOffset(s, offset, true)
}

func (c *Committer) applyCommitOffset(s *PartitionSession, offset rawtopiccommon.Offset, final bool) {
	var count int64
	if s.trackAcknowledged || (final && s.commitMetrics != nil) {
		count = c.acknowledgePending(s, offset, final)
	}
	if final {
		s.Close()
	}
	if count > 0 {
		s.commitMetrics(0, count, nil)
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
	if c.tracer == nil || c.tracer.OnReaderCommitMetrics == nil {
		return
	}
	c.m.WithLock(func() {
		c.metricsClosed = true
		c.pending = nil
	})
}
