package topicreaderinternal

import (
	"context"
	"errors"
	"fmt"
	"runtime"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var (
	errReconnectRequestOutdated = xerrors.Wrap(errors.New("ydb: reconnect request outdated"))
	errReconnect                = xerrors.Wrap(errors.New("ydb: reconnect to topic grpc stream"))
	errConnectionTimeout        = xerrors.Wrap(errors.New("ydb: topic reader connection timeout for stream"))
)

type readerConnectFunc func(ctx context.Context) (batchedStreamReader, error)

type readerReconnector struct {
	background                 background.Worker
	clock                      clockwork.Clock
	logContext                 context.Context //nolint:containedctx
	retrySettings              topic.RetrySettings
	streamVal                  batchedStreamReader
	streamConnectedAt          time.Time
	streamContextCancel        context.CancelCauseFunc
	streamErr                  error
	initErr                    error
	tracer                     *trace.Topic
	readerConnect              readerConnectFunc
	reconnectFromBadStream     chan reconnectRequest
	connectTimeout             time.Duration
	readerID                   int64
	streamConnectionInProgress empty.Chan // opened if connection in progress, closed if connection established
	initDoneCh                 empty.Chan
	closeDone                  empty.Chan
	m                          xsync.RWMutex
	initDone                   bool
	reconnectQueueClosed       bool
}

func newReaderReconnector(
	logContext context.Context,
	readerID int64,
	connector readerConnectFunc,
	connectTimeout time.Duration,
	retrySettings topic.RetrySettings,
	tracer *trace.Topic,
) *readerReconnector {
	res := &readerReconnector{
		readerID:       readerID,
		clock:          clockwork.NewRealClock(),
		readerConnect:  connector,
		streamErr:      errUnconnected,
		connectTimeout: connectTimeout,
		logContext:     logContext,
		tracer:         tracer,
		retrySettings:  retrySettings,
	}

	if res.connectTimeout == 0 {
		res.connectTimeout = value.InfiniteDuration
	}

	res.initChannelsAndClock()
	res.start()

	return res
}

// readSessionIDer is a local interface to retrieve the read session ID from the
// underlying stream without adding it to the broader batchedStreamReader contract.
type readSessionIDer interface {
	ReadSessionID() string
}

func (r *readerReconnector) ReadSessionID() string {
	// RLock is required: streamVal may be replaced by the reconnect goroutine.
	// No deadlock risk: ReadSessionID() on the underlying stream is a simple getter
	// with no locking of its own.
	var sessionID string
	r.m.WithRLock(func() {
		if p, ok := r.streamVal.(readSessionIDer); ok {
			sessionID = p.ReadSessionID()
		}
	})

	return sessionID
}

func (r *readerReconnector) TopicOnReaderStart(consumer string, err error) {
	logCtx := r.logContext
	gtrace.TopicOnReaderStart(r.tracer, &logCtx, r.readerID, consumer, err)
}

func (r *readerReconnector) SetLogContext(ctx context.Context) {
	r.logContext = ctx
}

func (r *readerReconnector) PopMessagesBatchTx(
	ctx context.Context,
	tx tx.Transaction,
	opts ReadMessageBatchOptions,
) (
	*topicreadercommon.PublicBatch,
	error,
) {
	return r.readWithReconnections(
		ctx,
		func(
			ctx context.Context,
			stream batchedStreamReader,
		) (
			*topicreadercommon.PublicBatch,
			error,
		) {
			return stream.PopMessagesBatchTx(ctx, tx, opts)
		},
	)
}

func (r *readerReconnector) ReadMessageBatch(
	ctx context.Context,
	opts ReadMessageBatchOptions,
) (
	*topicreadercommon.PublicBatch,
	error,
) {
	return r.readWithReconnections(
		ctx,
		func(
			ctx context.Context,
			stream batchedStreamReader,
		) (
			*topicreadercommon.PublicBatch,
			error,
		) {
			return stream.ReadMessageBatch(ctx, opts)
		},
	)
}

func (r *readerReconnector) readWithReconnections(
	ctx context.Context,
	read func(
		ctx context.Context,
		stream batchedStreamReader,
	) (*topicreadercommon.PublicBatch, error),
) (
	*topicreadercommon.PublicBatch,
	error,
) {
	if ctx.Err() != nil {
		return nil, ctx.Err()
	}

	attempt := 0

	for {
		if attempt > 0 {
			if err := r.waitBackoff(ctx, backoff.Fast.Delay(attempt)); err != nil {
				return nil, err
			}
		}

		attempt++
		stream, err := r.stream(ctx)
		if err != nil {
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, ctxErr
			}
			if closeReason := r.background.CloseReason(); closeReason != nil {
				return nil, closeReason
			}
			if r.isRetriableError(err) {
				// Only the reconnect loop schedules retries for connection attempts.
				continue
			}

			return nil, err
		}

		res, err := read(ctx, stream)
		if r.isRetriableError(err) {
			r.fireReconnectOnRetryableError(stream, err)
			runtime.Gosched()

			continue
		}

		return res, err
	}
}

func (r *readerReconnector) Commit(
	ctx context.Context,
	commitRange topicreadercommon.CommitRange,
) error {
	stream, err := r.stream(ctx)
	if err != nil {
		return err
	}

	err = stream.Commit(ctx, commitRange)
	r.fireReconnectOnRetryableError(stream, err)

	return err
}

func (r *readerReconnector) CloseWithError(ctx context.Context, reason error) error {
	closed, err := r.tryClose(ctx, reason)
	if closed {
		return err
	}
	select {
	case <-r.closeDone:
		return nil
	case <-ctx.Done():
		select {
		case <-r.closeDone:
			return nil
		default:
			return ctx.Err()
		}
	}
}

// tryClose leaves cleanup to the caller that stopped the worker. A worker
// calling it during shutdown must be able to return while that caller waits.
func (r *readerReconnector) tryClose(ctx context.Context, reason error) (bool, error) {
	closeErr := r.background.Close(ctx, reason)
	if errors.Is(closeErr, background.ErrAlreadyClosed) {
		return false, nil
	}
	defer close(r.closeDone)

	var streamVal batchedStreamReader
	var streamCancel context.CancelCauseFunc
	r.m.WithRLock(func() {
		streamVal = r.streamVal
		streamCancel = r.streamContextCancel
	})
	if streamVal != nil {
		streamCloseErr := streamVal.CloseWithError(ctx, xerrors.WithStackTrace(errReaderClosed))
		if streamCancel != nil {
			streamCancel(errReaderClosed)
		}
		if closeErr == nil {
			closeErr = streamCloseErr
		}
	}

	r.m.WithLock(func() {
		if !r.initDone {
			r.initErr = reason
			close(r.initDoneCh)
		}
	})

	return true, closeErr
}

func (r *readerReconnector) start() {
	r.background.Start("reconnector-loop", r.reconnectionLoop)

	// start first connection
	r.reconnectFromBadStream <- newReconnectRequest(nil, nil)
}

func (r *readerReconnector) initChannelsAndClock() {
	if r.clock == nil {
		r.clock = clockwork.NewRealClock()
	}
	r.reconnectFromBadStream = make(chan reconnectRequest, 1)
	r.streamConnectionInProgress = make(empty.Chan)
	r.initDoneCh = make(empty.Chan)
	r.closeDone = make(empty.Chan)
	close(r.streamConnectionInProgress) // no progress at start
}

func (r *readerReconnector) reconnectionLoop(ctx context.Context) {
	var pending reconnectRequest
	defer r.handlePanic(ctx)
	defer func() { r.finishReconnectRequests(ctx, pending) }()

	var retriesStarted time.Time
	attempt := 0
	for {
		select {
		case <-ctx.Done():
			return

		case pending = <-r.reconnectFromBadStream:
		}

		stream, connectedAt := r.currentStream()
		if pending.oldReader != stream {
			reason := pending.reason
			pending = reconnectRequest{}
			r.startReconnectTrace(reason)(errReconnectRequestOutdated)

			continue
		}
		if ctx.Err() != nil {
			return
		}
		now := r.clock.Now()
		healthyUntil := now
		if active, ok := stream.(*topicStreamReaderImpl); ok {
			healthyUntil = active.healthyUntil(now)
		}
		if retriesStarted.IsZero() || (!connectedAt.IsZero() &&
			topic.CheckResetReconnectionCounters(connectedAt, healthyUntil, r.connectTimeout)) {
			attempt = 0
			retriesStarted = now
		} else {
			attempt++
		}
		if pending.reason != nil {
			retryBackoff, stopRetryReason := r.checkErrRetryMode(
				pending.reason,
				r.clock.Since(retriesStarted),
			)
			if stopRetryReason != nil {
				_, _ = r.tryClose(ctx, stopRetryReason)

				return
			}
			if err := r.waitBackoff(ctx, retryBackoff.Delay(attempt)); err != nil {
				return
			}
		}

		request := pending
		pending = reconnectRequest{}
		_ = r.reconnect(ctx, request)
	}
}

func (r *readerReconnector) waitBackoff(ctx context.Context, delay time.Duration) error {
	timer := r.clock.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-timer.Chan():
		return nil
	}
}

func (r *readerReconnector) finishReconnectRequests(ctx context.Context, pending reconnectRequest) {
	var queued reconnectRequest
	var active batchedStreamReader
	r.m.WithLock(func() {
		r.reconnectQueueClosed = true
		if r.streamErr == nil {
			active = r.streamVal
		}
		select {
		case queued = <-r.reconnectFromBadStream:
		default:
		}
	})
	for _, request := range [...]reconnectRequest{pending, queued} {
		if request.oldReader == nil {
			continue
		}
		if request.oldReader != active {
			r.startReconnectTrace(request.reason)(errReconnectRequestOutdated)

			continue
		}
		err := ctx.Err()
		if err == nil {
			err = context.Canceled
		}
		r.startReconnectTrace(request.reason)(err)
	}
}

func (r *readerReconnector) currentStream() (batchedStreamReader, time.Time) {
	r.m.RLock()
	defer r.m.RUnlock()
	if r.streamErr != nil {
		// The previous stream is retained for cleanup while a replacement is pending.
		return nil, time.Time{}
	}

	return r.streamVal, r.streamConnectedAt
}

func (r *readerReconnector) startReconnectTrace(reason error) func(error) {
	logCtx := r.logContext

	return gtrace.TopicOnReaderReconnect(r.tracer, &logCtx, reason)
}

func (r *readerReconnector) reconnect(ctx context.Context, request reconnectRequest) (err error) {
	if err = ctx.Err(); err != nil {
		r.traceCanceledReconnect(request, err)

		return err
	}

	if r.background.CloseReason() != nil {
		r.traceCanceledReconnect(request, context.Canceled)

		return nil
	}

	var retiredRequest reconnectRequest
	var retired bool
	defer func() {
		if retired {
			r.startReconnectTrace(retiredRequest.reason)(errReconnectRequestOutdated)
		}
	}()
	onDone := r.startReconnectTrace(request.reason)
	defer func() { onDone(err) }()
	// Close may cancel the worker while the start hook runs.
	if err = ctx.Err(); err != nil {
		return err
	}

	connectionInProgress := make(empty.Chan)
	defer close(connectionInProgress)

	r.m.WithLock(func() {
		r.streamConnectionInProgress = connectionInProgress
	})

	if request.oldReader != nil {
		_ = request.oldReader.CloseWithError(ctx, xerrors.WithStackTrace(errReconnect))
	}

	newStream, newStreamClose, err := r.connectWithTimeout()
	if err != nil {
		r.onConnectError(ctx, err)

		return err
	}
	retiredRequest, retired, err = r.publishStream(newStream, newStreamClose)
	if err != nil {
		newStreamClose(err)
		if newStream != nil {
			_ = newStream.CloseWithError(ctx, err)
		}
	}

	return err
}

func (r *readerReconnector) traceCanceledReconnect(request reconnectRequest, err error) {
	if request.oldReader != nil {
		r.startReconnectTrace(request.reason)(err)
	}
}

func (r *readerReconnector) onConnectError(ctx context.Context, err error) {
	if r.isRetriableError(err) {
		r.background.Start("ydb topic reader send reconnect message", func(ctx context.Context) {
			sent := false
			select {
			case r.reconnectFromBadStream <- newReconnectRequest(nil, err):
				sent = true
			case <-ctx.Done():
			}
			logCtx := r.logContext
			gtrace.TopicOnReaderReconnectRequest(r.tracer, &logCtx, err, sent)
		})
	} else {
		_, _ = r.tryClose(ctx, err)
	}
	r.m.WithLock(func() {
		r.streamErr = err
	})
}

func (r *readerReconnector) publishStream(stream batchedStreamReader, cancel context.CancelCauseFunc) (
	retiredRequest reconnectRequest, retired bool, err error,
) {
	r.m.Lock()
	defer r.m.Unlock()
	if closeReason := r.background.CloseReason(); closeReason != nil {
		return reconnectRequest{}, false, closeReason
	}
	// Reserve the queue for the new stream before publishing it.
	select {
	case retiredRequest = <-r.reconnectFromBadStream:
		retired = true
	default:
	}
	r.streamErr = nil
	r.streamVal = stream
	r.streamConnectedAt = r.clock.Now()
	r.streamContextCancel = cancel
	if !r.initDone {
		r.initDone = true
		close(r.initDoneCh)
	}

	return retiredRequest, retired, nil
}

func (r *readerReconnector) isRetriableError(err error) bool {
	_, stopReason := topic.RetryDecision(err, r.retrySettings, 0)

	return stopReason == nil
}

func (r *readerReconnector) checkErrRetryMode(err error, retriesDuration time.Duration) (
	backoffType backoff.Backoff,
	stopRetryReason error,
) {
	return topic.RetryDecision(err, r.retrySettings, retriesDuration)
}

func (r *readerReconnector) connectWithTimeout() (_ batchedStreamReader, _ context.CancelCauseFunc, err error) {
	bgContext := r.background.Context()

	if err = bgContext.Err(); err != nil {
		return nil, nil, err
	}

	connectionContext, cancel := context.WithCancelCause(xcontext.ValueOnly(bgContext))

	type connectResult struct {
		stream batchedStreamReader
		err    error
	}
	result := make(chan connectResult, 1)

	go func() {
		stream, err := r.readerConnect(connectionContext)
		result <- connectResult{stream: stream, err: err}
	}()

	connectionTimoutTimer := r.clock.NewTimer(r.connectTimeout)
	defer connectionTimoutTimer.Stop()

	var res connectResult
	select {
	case <-bgContext.Done():
		reason := r.background.CloseReason()
		if reason == nil {
			reason = context.Cause(bgContext)
		}
		cancel(reason)
		res = <-result
	case <-connectionTimoutTimer.Chan():
		// cancel connection context only if timeout exceed while connection
		// because if cancel context after connect - it will break
		cancel(xerrors.WithStackTrace(errConnectionTimeout))
		res = <-result
	case res = <-result:
		// pass
	}

	if res.err == nil {
		return res.stream, cancel, nil
	}

	cancel(res.err)

	return nil, nil, res.err
}

func (r *readerReconnector) WaitInit(ctx context.Context) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-r.initDoneCh:
		return r.initErr
	case <-r.background.Done():
		return r.background.CloseReason()
	}
}

func (r *readerReconnector) fireReconnectOnRetryableError(stream batchedStreamReader, err error) {
	if !r.isRetriableError(err) {
		return
	}

	sent := r.sendStreamReconnectRequest(newReconnectRequest(stream, err))
	logCtx := r.logContext
	gtrace.TopicOnReaderReconnectRequest(r.tracer, &logCtx, err, sent)
}

func (r *readerReconnector) sendStreamReconnectRequest(request reconnectRequest) bool {
	r.m.RLock()
	defer r.m.RUnlock()
	if r.reconnectQueueClosed || r.streamErr != nil || request.oldReader != r.streamVal ||
		r.background.CloseReason() != nil {
		return false
	}
	select {
	case r.reconnectFromBadStream <- request:
		return true
	default:
		return false
	}
}

func (r *readerReconnector) stream(ctx context.Context) (batchedStreamReader, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}

	var err error
	var connectionChan empty.Chan
	r.m.WithRLock(func() {
		connectionChan = r.streamConnectionInProgress
		err = r.background.CloseReason()
	})
	if err != nil {
		return nil, err
	}

	select {
	case <-ctx.Done():
		return nil, ctx.Err()
	case <-r.background.Done():
		return nil, r.background.CloseReason()
	case <-connectionChan:
		var reader batchedStreamReader
		r.m.WithRLock(func() {
			reader = r.streamVal
			err = r.streamErr
		})

		return reader, err
	}
}

func (r *readerReconnector) handlePanic(ctx context.Context) {
	if p := recover(); p != nil {
		_, _ = r.tryClose(ctx, xerrors.WithStackTrace(fmt.Errorf("handled panic: %v", p)))
	}
}

type reconnectRequest struct {
	oldReader batchedStreamReader
	reason    error
}

func newReconnectRequest(oldReader batchedStreamReader, reason error) reconnectRequest {
	return reconnectRequest{
		oldReader: oldReader,
		reason:    reason,
	}
}
