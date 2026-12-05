package balancer

import (
	"context"
	"errors"
	"time"

	"google.golang.org/grpc/codes"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

const (
	pollTimeout     = time.Minute
	minPollInterval = 250 * time.Millisecond
)

var discoveryBackoff = backoff.New(
	backoff.WithSlotDuration(500*time.Millisecond),
	backoff.WithCeiling(6),
	backoff.WithJitterLimit(1),
)

type discoveryAttempt struct {
	event string
	hash  []byte
}

type discoveryWorker struct {
	ctx  context.Context //nolint:containedctx // Worker lifetime, independent of the caller.
	stop func()

	wait      context.Context //nolint:containedctx // Shared by the wait and its following poll.
	interrupt context.CancelFunc
	pollAt    time.Time
}

func (b *Balancer) startDiscovery(hash []byte) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	w := &discoveryWorker{ctx: ctx}
	w.stop = func() {
		cancel()
		<-done
	}
	w.wait, w.interrupt = context.WithCancel(ctx)
	b.discoveryLoop = w
	go func() {
		defer close(done)
		b.runDiscovery(w, hash)
	}()
}

func (b *Balancer) forceDiscovery() {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	if w := b.discoveryLoop; w != nil {
		w.interrupt()
	}
}

// A full response satisfies pending requests. A force after this point must
// interrupt the next wait, even if publishing the endpoints is still in progress.
func (b *Balancer) acknowledgeDiscovery() {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	if w := b.discoveryLoop; w != nil && w.wait.Err() != nil {
		w.wait, w.interrupt = context.WithCancel(w.ctx)
	}
}

func discoveryCanceled(ctx context.Context, err error) bool {
	return errors.Is(ctx.Err(), context.Canceled) &&
		(errors.Is(err, context.Canceled) || xerrors.IsTransportError(err, codes.Canceled))
}

func (a discoveryAttempt) traceError(ctx context.Context, err error) error {
	if a.event == discovery.EventTick || a.event == discovery.EventForce {
		if discoveryCanceled(ctx, err) || errors.Is(err, errBalancerClosed) {
			return nil
		}
	}

	return err
}

func (b *Balancer) waitForDiscovery(w *discoveryWorker, fullAt time.Time, hash []byte, failures int) {
	ctx := w.wait
	clock := b.discoveryConfig.Clock()
	now := clock.Now()
	delay := fullAt.Sub(now)
	if failures > 0 {
		ctx = w.ctx
		delay = min(delay, discoveryBackoff.Delay(failures))
	} else if len(hash) > 0 {
		delay = min(delay, w.pollAt.Sub(now))
	}
	if delay > 0 {
		timer := clock.NewTimer(delay)
		defer timer.Stop()

		select {
		case <-ctx.Done():
		case <-timer.Chan():
		}
	}
}

func (b *Balancer) runDiscovery(w *discoveryWorker, hash []byte) {
	clock := b.discoveryConfig.Clock()
	interval := b.discoveryConfig.Interval()
	failures := 0
	pollFailed := false
	fullAt := clock.Now().Add(interval)

	for {
		b.waitForDiscovery(w, fullAt, hash, failures)
		if w.ctx.Err() != nil {
			return
		}

		now := clock.Now()
		parent := w.ctx
		timeout := pollTimeout
		attempt := discoveryAttempt{event: discovery.EventTick}
		switch {
		case !now.Before(fullAt):
			// Skip missed ticks while keeping the original cadence.
			fullAt = now.Add(interval - now.Sub(fullAt)%interval)
		case failures > 0 || w.wait.Err() != nil:
			attempt.event = discovery.EventForce
		case len(hash) > 0:
			attempt.hash = hash
			parent = w.wait
			timeout = min(timeout, fullAt.Sub(now))
		}

		nextHash, err := b.refreshDiscovery(parent, attempt, timeout)
		if len(attempt.hash) > 0 {
			if discoveryCanceled(w.wait, err) {
				continue
			}
			if next := clock.Now().Add(interval); err != nil && pollFailed && next.After(w.pollAt) {
				w.pollAt = next
			}
			pollFailed = err != nil
		}
		if err != nil {
			failures++
			hash = nil

			continue
		}
		failures = 0
		hash = nextHash
	}
}

func (b *Balancer) refreshDiscovery(
	ctx context.Context, attempt discoveryAttempt, timeout time.Duration,
) ([]byte, error) {
	ctx, cancel := context.WithTimeout(discovery.WithEvent(ctx, attempt.event), timeout)
	defer cancel()

	done := gtrace.DriverOnRepeaterWakeUp(b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).refreshDiscovery"),
		"discovery", attempt.event,
	)
	nextHash, err := b.clusterDiscoveryAttemptWithDial(ctx, attempt)
	done(attempt.traceError(ctx, err))

	return nextHash, err
}
