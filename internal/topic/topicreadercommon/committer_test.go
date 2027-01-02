package topicreadercommon

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestCommitterCommit(t *testing.T) {
	t.Run("CommitWithCancelledContext", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)
		c.send = func(msg rawtopicreader.ClientMessage) error {
			t.Fatalf("must not call")

			return nil
		}

		ctx, cancel := xcontext.WithCancel(ctx)
		cancel()

		err := c.Commit(ctx, CommitRange{})
		require.ErrorIs(t, err, context.Canceled)
	})

	t.Run("ExpiredSession", func(t *testing.T) {
		ctx := xtest.Context(t)
		committerCtx, cancelCommitter := context.WithCancel(ctx)
		committer := NewCommitterStopped(&trace.Topic{}, committerCtx, CommitModeSync, nil)
		session := newTestPartitionSession(ctx, 1)

		cancelCommitter()
		session.Close()

		err := committer.Commit(ctx, CommitRange{PartitionSession: session})
		require.ErrorIs(t, err, ErrPublicCommitSessionToExpiredSession)
	})

	t.Run("CanceledCallerAndExpiredSession", func(t *testing.T) {
		ctx := xtest.Context(t)
		committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync, nil)
		session := newTestPartitionSession(ctx, 1)
		session.Close()
		callCtx, cancel := context.WithCancel(ctx)
		cancel()

		err := committer.Commit(callCtx, CommitRange{PartitionSession: session})
		require.ErrorIs(t, err, context.Canceled)
	})
}

func TestWaitForSentCommitsRespectsCancellation(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync,
		func(rawtopicreader.ClientMessage) error { return nil })
	t.Cleanup(func() { require.NoError(t, committer.Close(ctx, nil)) })
	require.NoError(t, committer.Commit(ctx, CommitRange{PartitionSession: session, CommitOffsetEnd: 1}))
	require.NoError(t, committer.Flush())

	waitCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, committer.WaitForSentCommits(waitCtx), context.Canceled)
	require.Empty(t, committer.waiters)

	session.SetCommittedOffsetForward(1)
	require.NoError(t, committer.WaitForSentCommits(waitCtx))
}

func TestWaitForSentCommitsReturnsCancellationCause(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync,
		func(rawtopicreader.ClientMessage) error { return nil })
	t.Cleanup(func() { require.NoError(t, committer.Close(ctx, nil)) })
	require.NoError(t, committer.Commit(ctx, CommitRange{PartitionSession: session, CommitOffsetEnd: 1}))
	require.NoError(t, committer.Flush())

	waitCtx, cancel := context.WithCancelCause(ctx)
	recvErr := errors.New("read stream failed")
	cancel(recvErr)

	require.ErrorIs(t, committer.WaitForSentCommits(waitCtx), recvErr)

	session.Close()
	require.NoError(t, committer.WaitForSentCommits(waitCtx))
}

func TestWaitForSentCommitsReturnsSendError(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	sendErr := errors.New("commit send failed")
	sending, release := make(chan struct{}), make(chan struct{})
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync,
		func(rawtopicreader.ClientMessage) error {
			close(sending)
			<-release

			return sendErr
		})
	t.Cleanup(func() { require.NoError(t, committer.Close(ctx, nil)) })
	require.NoError(t, committer.Commit(ctx, CommitRange{PartitionSession: session, CommitOffsetEnd: 1}))

	// A graceful partition stop can flush independently of the commit loop.
	waitCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	go func() {
		defer cancel()
		_ = committer.Flush()
	}()
	<-sending
	close(release)
	require.ErrorIs(t, committer.WaitForSentCommits(waitCtx), sendErr)

	session.Close()
	require.ErrorIs(t, committer.WaitForSentCommits(ctx), sendErr)
}

func TestCommitterFlushWaitsForConcurrentFlush(t *testing.T) {
	ctx := xtest.Context(t)
	sendStarted := make(chan struct{})
	releaseSend := make(chan struct{})
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			close(sendStarted)
			<-releaseSend

			return nil
		},
	)
	_, err := committer.pushCommit(CommitRange{
		PartitionSession:  newTestPartitionSession(ctx, 0),
		CommitOffsetStart: 1,
		CommitOffsetEnd:   2,
	})
	require.NoError(t, err)

	firstFlush := make(chan error, 1)
	go func() {
		firstFlush <- committer.Flush()
	}()
	<-sendStarted

	secondFlush := make(chan error, 1)
	go func() {
		secondFlush <- committer.Flush()
	}()
	select {
	case err := <-secondFlush:
		t.Fatalf("second Flush returned before the active send completed: %v", err)
	case <-time.After(20 * time.Millisecond):
	}

	close(releaseSend)
	require.NoError(t, <-firstFlush)
	require.NoError(t, <-secondFlush)
}

func TestCommitRequestKeepsSendError(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	commitRange := CommitRange{PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2}
	sendErr := errors.New("send failed")
	sends := 0
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			sends++

			return sendErr
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(commitRange)

	request.Confirm()
	request.Confirm()
	require.ErrorIs(t, request.Wait(ctx), sendErr)
	require.Equal(t, 1, sends)
}

func TestCommitRequestConfirmDoesNotWaitForSend(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	sendStarted := make(chan struct{})
	releaseSend := make(chan struct{})
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			close(sendStarted)
			<-releaseSend

			return nil
		})
	committer.Start()
	defer func() {
		close(releaseSend)
		_ = committer.Close(ctx, nil)
	}()
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})

	confirmDone := make(chan struct{})
	go func() {
		request.Confirm()
		close(confirmDone)
	}()
	<-sendStarted
	select {
	case <-confirmDone:
	case <-time.After(time.Second):
		t.Fatal("Confirm waited for the blocked send")
	}
}

func TestCommitRequestKeepsSendErrorAfterSessionClose(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	sendErr := errors.New("send failed")
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error { return sendErr })
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})

	request.Confirm()
	<-request.sendDone
	session.Close()

	require.ErrorIs(t, request.Wait(ctx), sendErr)
}

func TestCommitRequestAcknowledgedBeforeSessionCloseSucceeds(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			t.Fatal("acknowledged commit must not be resent")

			return nil
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})
	session.SetCommittedOffsetForward(2)
	session.Close()

	require.NoError(t, request.Wait(ctx))
}

func TestCommitRequestAcknowledgedAfterConfirmBeforeSessionCloseSucceeds(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error { return nil })
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})

	request.Confirm()
	<-request.sendDone
	session.SetCommittedOffsetForward(2)
	session.Close()

	require.NoError(t, request.Wait(ctx))
}

func TestCommitRequestWaitAcknowledgedDuringSendBeforeSessionClose(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			session.SetCommittedOffsetForward(2)
			session.Close()

			return nil
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})

	require.NoError(t, request.Wait(ctx))
}

func TestCommitRequestQueuedDuringFailedFlushCompletes(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	sendErr := errors.New("commit send failed")
	sendStarted := make(chan struct{})
	releaseSend := make(chan struct{})
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			close(sendStarted)
			<-releaseSend

			return sendErr
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()

	first := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})
	firstDone := make(chan struct{})
	go func() {
		first.Confirm()
		close(firstDone)
	}()
	<-sendStarted

	second := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 2, CommitOffsetEnd: 3,
	})
	waitCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	secondResult := make(chan error, 1)
	go func() { secondResult <- second.Wait(waitCtx) }()
	require.Eventually(t, func() bool {
		var queued bool
		committer.m.WithLock(func() { queued = len(committer.requests) == 1 })

		return queued
	}, time.Second, time.Millisecond)

	close(releaseSend)
	<-firstDone
	require.ErrorIs(t, first.Wait(ctx), sendErr)
	require.ErrorIs(t, <-secondResult, sendErr)
}

func TestCommitRequestCancellationDoesNotResend(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	commitRange := CommitRange{PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2}
	sendStarted := make(chan struct{})
	releaseSend := make(chan struct{})
	sends := 0
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			sends++
			close(sendStarted)
			<-releaseSend

			return nil
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(commitRange)
	confirmDone := make(chan struct{})
	go func() {
		request.Confirm()
		close(confirmDone)
	}()
	<-sendStarted
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, request.Wait(cancelled), context.Canceled)
	close(releaseSend)
	<-confirmDone
	session.SetCommittedOffsetForward(commitRange.CommitOffsetEnd)
	committer.OnCommitNotify(session, commitRange.CommitOffsetEnd)
	require.NoError(t, request.Wait(ctx))
	require.Equal(t, 1, sends)
}

func TestCommitRequestAlreadyAcknowledgedDoesNotSend(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	commitRange := CommitRange{PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2}
	session.SetCommittedOffsetForward(commitRange.CommitOffsetEnd)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			t.Fatal("already acknowledged commit must not be sent")

			return nil
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(commitRange)

	require.NoError(t, request.Wait(ctx))
	request.Confirm()
	require.NoError(t, request.Wait(ctx))
}

func TestCommitRequestConcurrentWaitsShareSend(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	commitRange := CommitRange{PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2}
	sends := 0
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			sends++

			return nil
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(commitRange)
	first, second := make(chan error, 1), make(chan error, 1)
	go func() { first <- request.Wait(ctx) }()
	go func() { second <- request.Wait(ctx) }()
	require.Eventually(t, func() bool {
		var waiting bool
		committer.m.WithLock(func() {
			waiting = len(committer.waiters) == 2
		})

		return waiting
	}, time.Second, time.Millisecond)
	session.SetCommittedOffsetForward(commitRange.CommitOffsetEnd)
	committer.OnCommitNotify(session, commitRange.CommitOffsetEnd)
	require.NoError(t, <-first)
	require.NoError(t, <-second)
	require.Equal(t, 1, sends)
}

func TestCommitRequestClosedCommitterReturnsCancellation(t *testing.T) {
	ctx := xtest.Context(t)
	committerCtx, cancelCommitter := context.WithCancel(ctx)
	committer := NewCommitterStopped(&trace.Topic{}, committerCtx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			t.Fatal("commit must not be sent after the committer has closed")

			return nil
		})
	cancelCommitter()
	session := newTestPartitionSession(ctx, 1)
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession:  session,
		CommitOffsetStart: 1,
		CommitOffsetEnd:   2,
	})

	request.Confirm()
	require.NoError(t, session.Context().Err(), "partition session may still be open during shutdown")
	require.ErrorIs(t, request.Wait(ctx), context.Canceled)
}

func TestCommitRequestCloseDuringSendReturnsSendError(t *testing.T) {
	ctx := xtest.Context(t)
	committerCtx, cancelCommitter := context.WithCancel(ctx)
	sendErr := errors.New("closed stream")
	committer := NewCommitterStopped(&trace.Topic{}, committerCtx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error { return sendErr })
	session := newTestPartitionSession(ctx, 1)
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession:  session,
		CommitOffsetStart: 1,
		CommitOffsetEnd:   2,
	})
	result := make(chan error, 1)
	go func() { result <- request.Wait(ctx) }()
	require.Eventually(t, func() bool {
		var queued bool
		committer.m.WithLock(func() {
			queued = len(committer.requests) == 1
		})

		return queued
	}, time.Second, time.Millisecond)
	cancelCommitter()
	require.ErrorIs(t, committer.Flush(), sendErr)
	require.NoError(t, session.Context().Err())
	require.ErrorIs(t, <-result, sendErr)
}

func TestCommitterCommitDisabled(t *testing.T) {
	ctx := xtest.Context(t)
	c := &Committer{mode: CommitModeNone}
	err := c.Commit(ctx, CommitRange{})
	require.ErrorIs(t, err, ErrCommitDisabled)
}

func TestCommitRequestWaitRejectsMissingSession(t *testing.T) {
	ctx := xtest.Context(t)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync, nil)

	require.ErrorIs(t, committer.NewCommitRequest(CommitRange{}).Wait(ctx),
		ErrPublicCommitSessionToExpiredSession)
}

func TestCommitRequestWaitAsyncWaitsForAck(t *testing.T) {
	ctx := xtest.Context(t)
	session := newTestPartitionSession(ctx, 1)
	sent := make(chan struct{})
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync,
		func(rawtopicreader.ClientMessage) error {
			close(sent)

			return nil
		})
	committer.Start()
	defer func() { _ = committer.Close(ctx, nil) }()
	request := committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})
	result := make(chan error, 1)
	go func() { result <- request.Wait(ctx) }()
	_ = xtest.Receive(t, sent, "async commit send")
	require.Eventually(t, func() bool {
		var waiting bool
		committer.m.WithLock(func() { waiting = len(committer.waiters) == 1 })

		return waiting
	}, time.Second, time.Millisecond)
	session.SetCommittedOffsetForward(2)
	committer.OnCommitNotify(session, 2)
	require.NoError(t, xtest.Receive(t, result, "async commit ACK"))
}

func TestCommitRequestWaitRejectsDisabledModeWithoutQueuing(t *testing.T) {
	ctx := xtest.Context(t)
	committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeNone, nil)
	session := newTestPartitionSession(ctx, 1)
	commitRange := CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	}

	require.ErrorIs(t, committer.NewCommitRequest(commitRange).Wait(ctx), ErrCommitDisabled)
	committer.m.WithLock(func() {
		require.Empty(t, committer.waiters)
		require.Empty(t, committer.requests)
		require.Zero(t, committer.commits.Len())
	})
}

func TestCommitterCommitAsync(t *testing.T) {
	t.Run("ExpiredSessionStillQueuesCommit", func(t *testing.T) {
		ctx := xtest.Context(t)
		session := newTestPartitionSession(ctx, 1)
		committer := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync, nil)
		session.Close()

		err := committer.Commit(ctx, CommitRange{
			PartitionSession:  session,
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
		})
		require.NoError(t, err)
		committer.m.WithLock(func() {
			require.Equal(t, 1, committer.commits.Len())
		})
	})

	t.Run("SendCommit", func(t *testing.T) {
		ctx := xtest.Context(t)
		session := newTestPartitionSession(context.Background(), 1)

		cRange := CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
			PartitionSession:  session,
		}

		sendCalled := make(empty.Chan)
		c := newTestCommitter(ctx, t)
		c.mode = CommitModeAsync
		c.send = func(msg rawtopicreader.ClientMessage) error {
			close(sendCalled)
			require.Equal(t,
				&rawtopicreader.CommitOffsetRequest{
					CommitOffsets: testNewCommitRanges(&cRange).ToPartitionsOffsets(),
				},
				msg)

			return nil
		}
		require.NoError(t, c.Commit(ctx, cRange))
		<-sendCalled
	})
}

func TestCommitterCommitSync(t *testing.T) {
	t.Run("SendCommit", func(t *testing.T) {
		ctx := xtest.Context(t)
		session := newTestPartitionSession(context.Background(), 1)

		cRange := CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
			PartitionSession:  session,
		}

		sendCalled := false
		c := newTestCommitter(ctx, t)
		c.mode = CommitModeSync
		c.send = func(msg rawtopicreader.ClientMessage) error {
			sendCalled = true
			require.Equal(t,
				&rawtopicreader.CommitOffsetRequest{
					CommitOffsets: testNewCommitRanges(&cRange).ToPartitionsOffsets(),
				},
				msg)
			c.OnCommitNotify(session, cRange.CommitOffsetEnd)

			return nil
		}
		require.NoError(t, c.Commit(ctx, cRange))
		require.True(t, sendCalled)
	})

	xtest.TestManyTimesWithName(t, "SuccessCommitWithNotifyAfterCommit", func(t testing.TB) {
		ctx := xtest.Context(t)
		session := newTestPartitionSession(context.Background(), 1)

		cRange := CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
			PartitionSession:  session,
		}

		commitSended := make(empty.Chan)
		c := newTestCommitter(ctx, t)
		c.mode = CommitModeSync
		c.send = func(msg rawtopicreader.ClientMessage) error {
			close(commitSended)

			return nil
		}

		commitCompleted := make(empty.Chan)
		go func() {
			require.NoError(t, c.Commit(ctx, cRange))
			close(commitCompleted)
		}()

		notifySended := false
		go func() {
			<-commitSended
			notifySended = true
			c.OnCommitNotify(session, rawtopiccommon.Offset(2))
		}()

		<-commitCompleted
		require.True(t, notifySended)
	})

	t.Run("SuccessCommitPreviousCommitted", func(t *testing.T) {
		ctx := xtest.Context(t)
		session := newTestPartitionSession(context.Background(), 1)
		session.SetCommittedOffsetForward(2)

		cRange := CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
			PartitionSession:  session,
		}

		c := newTestCommitter(ctx, t)
		require.NoError(t, c.Commit(ctx, cRange))
	})

	xtest.TestManyTimesWithName(t, "SessionClosed", func(t testing.TB) {
		ctx := xtest.Context(t)

		sessionCtx, sessionCancel := xcontext.WithCancel(ctx)

		session := newTestPartitionSession(sessionCtx, 1)
		session.SetCommittedOffsetForward(1)
		cRange := CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
			PartitionSession:  session,
		}

		c := newTestCommitter(ctx, t)
		c.mode = CommitModeSync

		waitErr := make(chan error)
		go func() {
			commitErr := c.Commit(ctx, cRange)
			waitErr <- commitErr
		}()

		sessionCancel()

		commitErr := <-waitErr
		require.ErrorIs(t, commitErr, ErrPublicCommitSessionToExpiredSession)
	})
}

func TestCommitterBuffer(t *testing.T) {
	t.Run("SendZeroLag", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)

		sendCalled := make(empty.Chan)
		clock := clockwork.NewFakeClock()
		c.clock = clock
		c.send = func(msg rawtopicreader.ClientMessage) error {
			close(sendCalled)

			return nil
		}

		_, err := c.pushCommit(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 2,
		)})
		require.NoError(t, err)
		<-sendCalled
	})
	t.Run("TimeLagTrigger", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)

		sendCalled := make(empty.Chan)
		isSended := func() bool {
			select {
			case <-sendCalled:
				return true
			default:
				return false
			}
		}

		clock := clockwork.NewFakeClock()
		c.clock = clock
		c.BufferTimeLagTrigger = time.Second
		c.send = func(msg rawtopicreader.ClientMessage) error {
			commitMess := msg.(*rawtopicreader.CommitOffsetRequest)
			require.Len(t, commitMess.CommitOffsets, 2)
			close(sendCalled)

			return nil
		}

		_, err := c.pushCommit(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 1,
		)})
		require.NoError(t, err)
		_, err = c.pushCommit(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 2,
		)})
		require.NoError(t, err)
		require.False(t, isSended())

		err = clock.BlockUntilContext(ctx, 1)
		require.NoError(t, err)

		clock.Advance(time.Second - 1)
		time.Sleep(time.Millisecond)
		require.False(t, isSended())

		clock.Advance(1)
		<-sendCalled
	})
	t.Run("CountAndTimeFireCountMoreThenNeed", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)

		sendCalled := make(empty.Chan)

		clock := clockwork.NewFakeClock()
		c.clock = clock
		c.BufferTimeLagTrigger = time.Second // for prevent send
		c.BufferCountTrigger = 2
		c.send = func(msg rawtopicreader.ClientMessage) error {
			commitMess := msg.(*rawtopicreader.CommitOffsetRequest)
			require.Len(t, commitMess.CommitOffsets, 4)
			close(sendCalled)

			return nil
		}
		c.commits.AppendCommitRanges([]CommitRange{
			{PartitionSession: newTestPartitionSession(
				context.Background(), 1,
			)},
			{PartitionSession: newTestPartitionSession(
				context.Background(), 2,
			)},
			{PartitionSession: newTestPartitionSession(
				context.Background(), 3,
			)},
		})

		_, err := c.pushCommit(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 4,
		)})
		require.NoError(t, err)
		<-sendCalled
	})
	t.Run("CountAndTimeFireCountOnAdd", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)

		sendCalled := make(empty.Chan)
		isSended := func() bool {
			select {
			case <-sendCalled:
				return true
			default:
				return false
			}
		}

		clock := clockwork.NewFakeClock()
		c.clock = clock
		c.BufferTimeLagTrigger = time.Second // for prevent send
		c.BufferCountTrigger = 4
		c.send = func(msg rawtopicreader.ClientMessage) error {
			commitMess := msg.(*rawtopicreader.CommitOffsetRequest)
			require.Len(t, commitMess.CommitOffsets, 4)
			close(sendCalled)

			return nil
		}

		for i := range 3 {
			_, err := c.pushCommit(
				CommitRange{
					PartitionSession: newTestPartitionSession(
						context.Background(), rawtopicreader.PartitionSessionID(i),
					),
				},
			)
			require.NoError(t, err)
		}

		// wait notify consumed
		xtest.SpinWaitCondition(t, &c.m, func() bool {
			return len(c.commits.Ranges) == 3
		})
		require.False(t, isSended())

		_, err := c.pushCommit(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 3,
		)})
		require.NoError(t, err)
		<-sendCalled
	})
	t.Run("CountAndTimeFireTime", func(t *testing.T) {
		ctx := xtest.Context(t)
		clock := clockwork.NewFakeClock()
		c := newTestCommitter(ctx, t)
		c.clock = clock
		c.BufferCountTrigger = 2
		c.BufferTimeLagTrigger = time.Second

		sendCalled := make(empty.Chan)
		c.send = func(msg rawtopicreader.ClientMessage) error {
			close(sendCalled)

			return nil
		}
		_, err := c.pushCommit(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 0,
		)})
		require.NoError(t, err)

		err = clock.BlockUntilContext(ctx, 1)
		require.NoError(t, err)
		clock.Advance(time.Second)
		<-sendCalled
	})
	t.Run("FireWithEmptyBuffer", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)
		c.send = func(msg rawtopicreader.ClientMessage) error {
			t.Fatal()

			return nil
		}
		c.commitLoopSignal <- empty.Struct{} // to buffer
		c.commitLoopSignal <- empty.Struct{} // if send - first message consumed by send loop
		c.commitLoopSignal <- empty.Struct{} // if send - second message consumed and first processed
	})
	t.Run("FlushOnClose", func(t *testing.T) {
		ctx := xtest.Context(t)
		c := newTestCommitter(ctx, t)

		sendCalled := false
		c.send = func(msg rawtopicreader.ClientMessage) error {
			sendCalled = true

			return nil
		}
		c.commits.AppendCommitRange(CommitRange{PartitionSession: newTestPartitionSession(
			context.Background(), 0,
		)})
		require.NoError(t, c.Close(ctx, nil))
		require.True(t, sendCalled)
	})
}

func newTestCommitter(ctx context.Context, t testing.TB) *Committer {
	res := NewCommitterStopped(&trace.Topic{}, ctx, CommitModeAsync, func(msg rawtopicreader.ClientMessage) error {
		return nil
	})
	res.Start()
	t.Cleanup(func() {
		if err := res.Close(ctx, errors.New("test committer closed")); err != nil {
			require.ErrorIs(t, err, background.ErrAlreadyClosed)
		}
	})

	return res
}

func newTestPartitionSession(
	ctx context.Context,
	partitionSessionID rawtopicreader.PartitionSessionID,
) *PartitionSession {
	return NewPartitionSession(
		ctx,
		"",
		0,
		-1,
		"",
		partitionSessionID,
		int64(partitionSessionID)+100,
		0,
	)
}

func testNewCommitRanges(commitable ...PublicCommitRangeGetter) *CommitRanges {
	var res CommitRanges
	res.Append(commitable...)

	return &res
}
