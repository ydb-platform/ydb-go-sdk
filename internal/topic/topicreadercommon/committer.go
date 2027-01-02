package topicreadercommon

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var (
	ErrCommitDisabled             = xerrors.Wrap(errors.New("ydb: commits disabled"))
	ErrWrongCommitOrderInSyncMode = xerrors.Wrap(errors.New("ydb: wrong commit order in sync mode. It means you skipped committing some messages. Out-of-order commits are OK for async mode - you can commit the messages later. But im sync mode, it means deadlock: the code waits for a commit ack from the server, but the server waits for the commits of the skipped message. In sync mode, ensure that you commit messages/batches in the same order as you read them")) //nolint:lll
)

type SendMessageToServerFunc func(msg rawtopicreader.ClientMessage) error

type PublicCommitMode int

const (
	CommitModeAsync PublicCommitMode = iota // default
	CommitModeNone
	CommitModeSync
)

func (m PublicCommitMode) CommitsEnabled() bool {
	return m != CommitModeNone
}

type Committer struct {
	BufferTimeLagTrigger time.Duration // 0 mean no additional time lag
	BufferCountTrigger   int

	send SendMessageToServerFunc
	mode PublicCommitMode

	clock            clockwork.Clock
	commitLoopSignal empty.Chan
	backgroundWorker background.Worker
	tracer           *trace.Topic

	flushM   xsync.Mutex
	m        xsync.Mutex
	waiters  []commitWaiter
	commits  CommitRanges
	requests []*commitRequest
	sent     CommitRanges
	sendErr  error
}

func NewCommitterStopped(
	tracer *trace.Topic,
	lifeContext context.Context, //nolint:revive
	mode PublicCommitMode,
	send SendMessageToServerFunc,
) *Committer {
	res := &Committer{
		mode:             mode,
		clock:            clockwork.NewRealClock(),
		send:             send,
		backgroundWorker: *background.NewWorker(lifeContext, "ydb-topic-reader-committer"),
		tracer:           tracer,
	}
	res.initChannels()

	return res
}

func (c *Committer) initChannels() {
	c.commitLoopSignal = make(empty.Chan, 1)
}

func (c *Committer) Start() {
	c.backgroundWorker.Start("commit pusher", c.pushCommitsLoop)
}

func (c *Committer) Close(ctx context.Context, err error) error {
	return c.backgroundWorker.Close(ctx, err)
}

// HasPendingCommits reports whether a live session still needs an acknowledgement.
// Check before canceling the stream, which also expires its partition sessions.
func (c *Committer) HasPendingCommits() bool {
	c.m.Lock()
	defer c.m.Unlock()

	return slices.ContainsFunc(c.sent.Ranges, needsCommitAck) || slices.ContainsFunc(c.commits.Ranges, needsCommitAck)
}

func needsCommitAck(commit CommitRange) bool {
	session := commit.PartitionSession
	offset := session.CommittedOffset()

	return session.Context().Err() == nil && commit.CommitOffsetStart <= offset && offset < commit.CommitOffsetEnd
}

// WaitForSentCommits waits for the contiguous prefix sent by Close and earlier flushes.
func (c *Committer) WaitForSentCommits(ctx context.Context) error {
	var sent CommitRanges
	var sendErr error
	// A partition stop may still be flushing after the commit loop has stopped.
	c.flushM.WithLock(func() {
		sent.Ranges = slices.Clone(c.sent.Ranges)
		sendErr = c.sendErr
	})
	if sendErr != nil {
		return sendErr
	}

	sent.Optimize()
	for _, commit := range sent.Ranges {
		if !needsCommitAck(commit) {
			continue
		}

		session := commit.PartitionSession
		waiter := newCommitWaiter(session, commit.CommitOffsetEnd)
		c.m.WithLock(func() {
			c.addWaiterNeedLock(waiter)
		})
		if err := c.waitCommitAck(ctx, waiter); err != nil {
			// The acknowledgement and cancellation can both be ready when the waiter wakes up.
			if session.CommittedOffset() >= commit.CommitOffsetEnd || session.Context().Err() != nil {
				continue
			}

			return xerrors.WithStackTrace(context.Cause(ctx))
		}
	}

	return nil
}

func (c *Committer) Commit(ctx context.Context, commitRange CommitRange) error {
	if !c.mode.CommitsEnabled() {
		return xerrors.WithStackTrace(ErrCommitDisabled)
	}
	if err := ctx.Err(); err != nil {
		return err
	}
	if c.mode == CommitModeSync && commitRange.PartitionSession != nil &&
		commitRange.PartitionSession.Context().Err() != nil {
		return xerrors.WithStackTrace(ErrPublicCommitSessionToExpiredSession)
	}

	waiter, err := c.pushCommit(commitRange)
	if err != nil {
		return err
	}

	if c.mode != CommitModeSync {
		return nil
	}

	return c.waitCommitAck(ctx, waiter)
}

func (c *Committer) pushCommit(commitRange CommitRange) (commitWaiter, error) {
	var resErr error
	waiter := newCommitWaiter(commitRange.PartitionSession, commitRange.CommitOffsetEnd)
	c.m.WithLock(func() {
		if err := c.backgroundWorker.Context().Err(); err != nil {
			resErr = err

			return
		}

		c.commits.Append(&commitRange)
		if c.mode == CommitModeSync {
			c.addWaiterNeedLock(waiter)
		}
	})

	select {
	case c.commitLoopSignal <- struct{}{}:
	default:
	}

	return waiter, resErr
}

func (c *Committer) pushRequest(request *commitRequest) {
	commitRange := request.commitRange
	if !c.mode.CommitsEnabled() {
		request.finishSend(xerrors.WithStackTrace(ErrCommitDisabled))

		return
	}
	if c.mode == CommitModeSync && commitRange.PartitionSession != nil &&
		commitRange.PartitionSession.Context().Err() != nil {
		request.finishSend(xerrors.WithStackTrace(ErrPublicCommitSessionToExpiredSession))

		return
	}

	var resErr error
	c.m.WithLock(func() {
		if err := c.backgroundWorker.Context().Err(); err != nil {
			resErr = err

			return
		}

		c.commits.Append(&commitRange)
		c.requests = append(c.requests, request)
	})
	if resErr != nil {
		request.finishSend(resErr)

		return
	}
	select {
	case c.commitLoopSignal <- struct{}{}:
	default:
	}
}

func (c *Committer) pushCommitsLoop(ctx context.Context) {
	for {
		c.waitSendTrigger(ctx)

		var commitsLen int
		c.m.WithLock(func() {
			commitsLen = c.commits.Len()
		})

		if commitsLen == 0 && c.backgroundWorker.Context().Err() != nil {
			// committer closed with empty buffer - target close state
			return
		}

		if commitsLen == 0 {
			continue
		}

		if err := c.Flush(); err != nil {
			_ = c.backgroundWorker.Close(ctx, err)
			var requests []*commitRequest
			c.m.WithLock(func() {
				requests = c.requests
				c.requests = nil
				c.commits = CommitRanges{}
			})
			for _, request := range requests {
				request.finishSend(err)
			}

			return
		}
	}
}

// Record the ranges before Send, which can itself trigger stream shutdown.
// Compact only when more space is needed so gaps do not make every flush
// rescan the entire history. The final snapshot is always sorted and merged.
func (c *Committer) trackCommits(commits CommitRanges) {
	if c.sent.Len()+commits.Len() > cap(c.sent.Ranges) {
		c.sent.Ranges = slices.DeleteFunc(c.sent.Ranges, func(commit CommitRange) bool {
			session := commit.PartitionSession

			return session.Context().Err() != nil || commit.CommitOffsetEnd <= session.CommittedOffset()
		})
		c.sent.Optimize()
		// Leave room for another batch even if compaction only removed a few ranges.
		c.sent.Ranges = slices.Grow(c.sent.Ranges, max(c.sent.Len(), commits.Len()))
	}
	c.sent.AppendCommitRanges(commits.Ranges)
}

// Flush processes all pending commit operations by clearing the internal buffer,
// optimizing the commit ranges, and sending them to the server.
//
// The caller must not hold the Committer's mutex ([Committer.m]) when calling this method.
// This method is thread-safe. Concurrent Flush calls are serialized, so returning
// also guarantees that an earlier flush has finished sending its commits.
func (c *Committer) Flush() error {
	c.flushM.Lock()
	defer c.flushM.Unlock()

	var commits CommitRanges
	var requests []*commitRequest

	c.m.WithLock(func() {
		commits = c.commits
		if c.mode == CommitModeAsync && commits.Len() != 0 {
			c.trackCommits(commits)
		}
		c.commits = NewCommitRangesWithCapacity(commits.Len() * 2) //nolint:mnd
		requests = c.requests
		c.requests = nil
	})

	if commits.Len() == 0 {
		return nil
	}

	commits.Optimize()

	ctx := c.backgroundWorker.Context()
	onDone := gtrace.TopicOnReaderSendCommitMessage(
		c.tracer,
		&ctx,
		&commits,
	)
	err := c.send(commits.ToRawMessage())
	if c.mode == CommitModeAsync && err != nil {
		c.sendErr = err
	}
	onDone(err)
	for _, request := range requests {
		request.finishSend(err)
	}

	return err
}

func (c *Committer) waitSendTrigger(ctx context.Context) {
	ctxDone := ctx.Done()
	select {
	case <-ctxDone:
		return
	case <-c.commitLoopSignal:
	}

	// In sync mode, ignore time lag trigger and send immediately,
	// because we need to wait for commit ack from the server and can't get
	// more commit messages until the ack is received.
	if c.mode == CommitModeSync {
		return
	}

	if c.BufferTimeLagTrigger == 0 {
		return
	}

	bufferTimeLagTriggerTimer := c.clock.NewTimer(c.BufferTimeLagTrigger)
	defer bufferTimeLagTriggerTimer.Stop()

	finish := bufferTimeLagTriggerTimer.Chan()
	if c.BufferCountTrigger == 0 {
		select {
		case <-ctxDone:
		case <-finish:
		}

		return
	}

	for {
		var commitsLen int
		c.m.WithLock(func() {
			commitsLen = c.commits.Len()
		})
		if commitsLen >= c.BufferCountTrigger {
			return
		}

		select {
		case <-ctxDone:
			return
		case <-finish:
			return
		case <-c.commitLoopSignal:
			// check count on next loop iteration
		}
	}
}

func (c *Committer) waitCommitAck(ctx context.Context, waiter commitWaiter) error {
	defer c.m.WithLock(func() {
		c.removeWaiterByIDNeedLock(waiter.ID)
	})
	if waiter.checkCondition(waiter.Session, waiter.Session.CommittedOffset()) {
		return nil
	}

	select {
	case <-ctx.Done():
		return xerrors.WithStackTrace(ctx.Err())
	case <-waiter.Session.Context().Done():
		return xerrors.WithStackTrace(ErrPublicCommitSessionToExpiredSession)
	case <-waiter.Committed:
		return nil
	}
}

func (c *Committer) OnCommitNotify(session *PartitionSession, offset rawtopiccommon.Offset) {
	c.m.WithLock(func() {
		for i := range c.waiters {
			waiter := c.waiters[i]
			if waiter.checkCondition(session, offset) {
				select {
				case waiter.Committed <- struct{}{}:
				default:
				}
			}
		}
	})
}

func (c *Committer) addWaiterNeedLock(waiter commitWaiter) {
	c.waiters = append(c.waiters, waiter)
}

func (c *Committer) removeWaiterByIDNeedLock(id int64) {
	newWaiters := c.waiters[:0]
	for i := range c.waiters {
		if c.waiters[i].ID == id {
			continue
		}

		newWaiters = append(newWaiters, c.waiters[i])
	}
	c.waiters = newWaiters
}

type commitWaiter struct {
	ID        int64
	Session   *PartitionSession
	EndOffset rawtopiccommon.Offset
	Committed empty.Chan
}

func (w *commitWaiter) checkCondition(
	session *PartitionSession,
	offset rawtopiccommon.Offset,
) (finished bool) {
	return session == w.Session && offset >= w.EndOffset
}

var commitWaiterLastID atomic.Int64

func newCommitWaiter(session *PartitionSession, endOffset rawtopiccommon.Offset) commitWaiter {
	id := commitWaiterLastID.Add(1)

	return commitWaiter{
		ID:        id,
		Session:   session,
		EndOffset: endOffset,
		Committed: make(empty.Chan, 1),
	}
}
