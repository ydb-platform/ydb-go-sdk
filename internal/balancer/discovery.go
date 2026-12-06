package balancer

import (
	"context"
	"errors"
	"time"

	"github.com/jonboulle/clockwork"
	"google.golang.org/grpc/codes"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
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

type discoveryWorker struct {
	clock clockwork.Clock
	ctx   context.Context //nolint:containedctx // Worker lifetime, independent of the caller.
	stop  func()

	wait      context.Context //nolint:containedctx // Shared by the wait and its following poll.
	interrupt context.CancelFunc
	pollAt    time.Time
}

func (b *Balancer) startDiscovery(cfg *discoveryConfig.Config, hash []byte) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	w := &discoveryWorker{ctx: ctx, clock: cfg.Clock()}
	w.stop = func() {
		cancel()
		<-done
	}
	w.resetWait()
	b.discoveryLoop = w
	go func() {
		defer close(done)
		w.run(b, cfg.Interval(), hash)
	}()
}

func (w *discoveryWorker) resetWait() {
	w.wait, w.interrupt = context.WithCancel(w.ctx)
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
		w.resetWait()
	}
}

func discoveryCanceled(ctx context.Context, err error) bool {
	return errors.Is(ctx.Err(), context.Canceled) &&
		(errors.Is(err, context.Canceled) || xerrors.IsTransportError(err, codes.Canceled))
}

func (b *Balancer) discoveryTraceError(ctx context.Context, err error) error {
	if b.discoveryLoop != nil && (discoveryCanceled(ctx, err) || errors.Is(err, errBalancerClosed)) {
		return nil
	}

	return err
}

func (w *discoveryWorker) delayPoll(delay time.Duration) {
	next := w.clock.Now().Add(delay)
	if next.After(w.pollAt) {
		w.pollAt = next
	}
}

func (w *discoveryWorker) waitForDiscovery(fullAt time.Time, hash []byte, failures int) {
	ctx := w.wait
	now := w.clock.Now()
	delay := fullAt.Sub(now)
	if failures > 0 {
		ctx = w.ctx
		delay = min(delay, discoveryBackoff.Delay(failures))
	} else if len(hash) > 0 {
		delay = min(delay, w.pollAt.Sub(now))
	}
	if delay > 0 {
		timer := w.clock.NewTimer(delay)
		defer timer.Stop()

		select {
		case <-ctx.Done():
		case <-timer.Chan():
		}
	}
}

func (w *discoveryWorker) run(b *Balancer, interval time.Duration, hash []byte) {
	failures := 0
	var previousFailed, previousFast bool
	fullAt := w.clock.Now().Add(interval)

	for {
		w.waitForDiscovery(fullAt, hash, failures)
		if w.ctx.Err() != nil {
			return
		}

		now := w.clock.Now()
		parent := w.ctx
		timeout := pollTimeout
		event := discovery.EventTick
		switch {
		case !now.Before(fullAt):
			// Skip missed ticks while keeping the original cadence.
			fullAt = now.Add(interval - now.Sub(fullAt)%interval)
			hash = nil
		case failures > 0 || w.wait.Err() != nil:
			event = discovery.EventForce
			hash = nil
		case len(hash) > 0:
			parent = w.wait
			timeout = min(timeout, fullAt.Sub(now))
		}

		ctx, cancel := context.WithTimeout(parent, timeout)
		nextHash, err := b.refreshDiscovery(ctx, event, hash)
		answered := ctx.Err() == nil && len(nextHash) > 0
		cancel()
		if len(hash) > 0 {
			if discoveryCanceled(w.wait, err) {
				continue
			}
			// Replicas can alternate hashes even when the endpoint list is stable.
			fast := answered && w.clock.Now().Before(w.pollAt)
			if (err != nil && previousFailed) || (fast && previousFast) {
				w.delayPoll(interval)
			}
			previousFailed, previousFast = err != nil, fast
		}
		hash = nextHash
		if err != nil {
			failures++
		} else {
			failures = 0
		}
	}
}

func (b *Balancer) refreshDiscovery(ctx context.Context, event string, hash []byte) ([]byte, error) {
	ctx = discovery.WithEvent(ctx, event)
	done := gtrace.DriverOnRepeaterWakeUp(b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).refreshDiscovery"),
		"discovery", event,
	)
	nextHash, err := b.clusterDiscoveryAttemptWithDial(ctx, hash)
	done(b.discoveryTraceError(ctx, err))

	return nextHash, err
}
