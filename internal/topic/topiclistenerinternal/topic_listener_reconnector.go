package topiclistenerinternal

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

var (
	ErrUserCloseTopic      = errors.New("ydb: user closed topic listener")
	errTopicListenerClosed = errors.New("ydb: the topic listener already closed")
)

type TopicListenerReconnector struct {
	streamConfig *StreamListenerConfig
	client       TopicClient
	handler      EventHandler

	background background.Worker

	connectionResult    error
	connectionCompleted empty.Chan
	stopped             empty.Chan
	connectionIDCounter atomic.Int64
	closing             atomic.Bool

	m              sync.Mutex
	streamListener *streamListener
	streamCloseErr error
	stopErr        error
}

func NewTopicListenerReconnector(
	client TopicClient,
	streamConfig *StreamListenerConfig,
	handler EventHandler,
) (*TopicListenerReconnector, error) {
	res := &TopicListenerReconnector{
		streamConfig:        streamConfig,
		client:              client,
		handler:             handler,
		connectionCompleted: make(empty.Chan),
		stopped:             make(empty.Chan),
	}

	res.background.Start("connection", res.run)

	return res, nil
}

func (lr *TopicListenerReconnector) ReadSessionID() string {
	lr.m.Lock()
	sl := lr.streamListener
	lr.m.Unlock()
	if sl != nil && !sl.closing.Load() {
		return sl.ReadSessionID()
	}

	return ""
}

func (lr *TopicListenerReconnector) Close(ctx context.Context, reason error) error {
	if !lr.closing.CompareAndSwap(false, true) {
		return errTopicListenerClosed
	}
	var closeErrors []error
	err := lr.background.Close(ctx, reason)
	if !errors.Is(err, background.ErrAlreadyClosed) {
		closeErrors = append(closeErrors, err)
	}

	lr.m.Lock()
	streamCloseErr := lr.streamCloseErr
	lr.m.Unlock()
	if streamCloseErr != nil {
		closeErrors = append(closeErrors, streamCloseErr)
	}

	return errors.Join(closeErrors...)
}

func (lr *TopicListenerReconnector) run(ctx context.Context) {
	defer close(lr.stopped)

	var stop bool
	sl, err := lr.connectStream(ctx)
	if err != nil {
		sl, stop, err = lr.retryConnect(ctx, err)
	}
	lr.completeConnection(err)

	for err == nil {
		reconnect, reason := lr.waitAndRetireStream(ctx, sl)
		if !reconnect {
			return
		}
		sl, stop, err = lr.retryConnect(ctx, reason)
	}
	if stop {
		lr.stopWithError(ctx, err)
	}
}

func (lr *TopicListenerReconnector) waitAndRetireStream(
	ctx context.Context,
	sl *streamListener,
) (bool, error) {
	select {
	case <-ctx.Done():
		lr.closeStream(sl, lr.background.CloseReason())

		return false, nil
	case <-sl.background.StopDone():
	}

	reason := sl.background.CloseReason()
	lr.closeStream(sl, reason)

	return ctx.Err() == nil, reason
}

func (lr *TopicListenerReconnector) closeStream(sl *streamListener, reason error) {
	closeErr := sl.Close(context.Background(), reason)
	lr.m.Lock()
	defer lr.m.Unlock()
	if lr.streamListener == sl {
		lr.streamListener = nil
	}
	if closeErr != nil {
		lr.streamCloseErr = errors.Join(lr.streamCloseErr, closeErr)
	}
}

func (lr *TopicListenerReconnector) stopWithError(ctx context.Context, reason error) {
	lr.m.Lock()
	lr.stopErr = errors.Join(lr.stopErr, reason)
	lr.m.Unlock()
	ctx = context.WithoutCancel(ctx)
	go func() {
		_ = lr.background.Close(ctx, reason)
	}()
	<-lr.background.Done()
}

// The boolean reports a terminal failure. A caller cancellation also returns an error.
func (lr *TopicListenerReconnector) retryConnect(ctx context.Context, reason error) (*streamListener, bool, error) {
	firstAttempt := true
	retryOptions := append(slices.Clip(lr.streamConfig.retryOptions), retry.WithIdempotent(true))

	stream, err := retry.RetryWithResult(ctx, func(ctx context.Context) (*streamListener, error) {
		if firstAttempt {
			firstAttempt = false

			// The first invocation feeds the existing failure to the retry policy.
			return nil, lr.asRetryError(reason)
		}

		lr.countSessionError(ctx, true, reason)
		sl, err := lr.connectStream(ctx)
		if err == nil {
			return sl, nil
		}
		reason = err

		return nil, lr.asRetryError(reason)
	}, retryOptions...)
	ctxErr := ctx.Err()
	stop := err != nil && (ctxErr == nil || !errors.Is(err, ctxErr))
	if stop {
		lr.countSessionError(ctx, false, reason)
	}

	return stream, stop, err
}

func (lr *TopicListenerReconnector) countSessionError(ctx context.Context, retry bool, reason error) {
	cfg := lr.streamConfig
	if cfg.Tracer.OnReaderSessionError == nil || reason == nil {
		return
	}
	if retry && ctx.Err() != nil {
		return
	}
	if !retry && topic.IsLocalSessionCancellation(reason) {
		return
	}
	if xerrors.Is(reason, ErrUserCloseTopic, errTopicListenerClosed, errPartitionQueueClosed) {
		return
	}
	gtrace.TopicOnReaderSessionError(cfg.Tracer, cfg.TopicReaderInfo, retry, reason)
}

// asRetryError adapts the topic retry policy to the standard retryer. Transport
// errors drive classification, while the user callback still receives the full
// listener error with its surrounding context.
func (lr *TopicListenerReconnector) asRetryError(reason error) error {
	retryReason := reason
	if transportErr := xerrors.TransportError(reason); transportErr != nil {
		retryReason = errors.Join(transportErr, reason)
	}

	decision := topic.PublicRetryDecisionDefault
	if checkError := lr.streamConfig.CheckError; checkError != nil {
		decision = checkError(topic.NewCheckRetryArgs(reason))
	}

	switch decision {
	case topic.PublicRetryDecisionDefault:
		if errors.Is(reason, io.EOF) && xerrors.RetryableError(reason) == nil {
			return retry.RetryableError(reason, retry.WithBackoff(retry.TypeSlowBackoff))
		}

		return retryReason
	case topic.PublicRetryDecisionRetry:
		if retry.Check(retryReason).MustRetry(true) {
			return retryReason
		}

		// A forced retry has no applicable backoff from the standard policy.
		// Use slow backoff to avoid a tight reconnect loop.
		return retry.RetryableError(retryReason, retry.WithBackoff(retry.TypeSlowBackoff))
	case topic.PublicRetryDecisionStop:
		return listenerRetryStopError{reason: fmt.Errorf(
			"ydb: topic listener unretriable error by check error callback: %w", reason,
		)}
	default:
		panic(fmt.Errorf("unexpected retry decision: %v", decision))
	}
}

// listenerRetryStopError preserves the original error identity and status while
// hiding its retry metadata from retry.Check after the topic policy decides to stop.
type listenerRetryStopError struct {
	reason error
}

func (e listenerRetryStopError) Error() string {
	return e.reason.Error()
}

func (e listenerRetryStopError) Is(target error) bool {
	return errors.Is(e.reason, target)
}

func (e listenerRetryStopError) As(target any) bool {
	if _, ok := target.(*xerrors.Error); ok {
		return false
	}

	return errors.As(e.reason, target)
}

func (lr *TopicListenerReconnector) connectStream(ctx context.Context) (*streamListener, error) {
	sl, err := newStreamListener(ctx, lr.client, lr.handler, lr.streamConfig, &lr.connectionIDCounter)

	lr.m.Lock()
	defer lr.m.Unlock()

	lr.streamListener = sl
	if err == nil {
		lr.streamCloseErr = nil
	}

	return sl, err
}

func (lr *TopicListenerReconnector) completeConnection(err error) {
	lr.m.Lock()
	defer lr.m.Unlock()

	lr.connectionResult = err
	close(lr.connectionCompleted)
}

func (lr *TopicListenerReconnector) WaitInit(ctx context.Context) error {
	select {
	case <-ctx.Done():
		// pass
	case <-lr.connectionCompleted:
		// pass
	}

	if err := ctx.Err(); err != nil {
		return err
	}

	return lr.connectionResult
}

func (lr *TopicListenerReconnector) WaitStop(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-lr.stopped:
		lr.m.Lock()
		stopErr, streamCloseErr := lr.stopErr, lr.streamCloseErr
		lr.m.Unlock()
		if stopErr != nil {
			return errors.Join(stopErr, streamCloseErr)
		}
		err := lr.background.CloseReason()
		if errors.Is(err, ErrUserCloseTopic) {
			return streamCloseErr
		}

		return errors.Join(err, streamCloseErr)
	}
}
