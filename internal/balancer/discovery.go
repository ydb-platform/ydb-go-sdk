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

type discoveryWorker struct {
	ctx  context.Context //nolint:containedctx // Worker lifetime, independent of the caller.
	stop func()

	wait      context.Context //nolint:containedctx // Shared by the wait and its following poll.
	interrupt context.CancelFunc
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

// A full snapshot satisfies requests made while it was in flight. Rearm before
// publishing it so a Force triggered by the new state cannot be lost.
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

func discoveryTraceError(ctx context.Context, err error) error {
	if event := discovery.EventType(ctx); event == discovery.EventTick || event == discovery.EventForce {
		if discoveryCanceled(ctx, err) || errors.Is(err, errBalancerClosed) {
			return nil
		}
	}

	return err
}

func (b *Balancer) waitForDiscovery(w *discoveryWorker, fullAt time.Time, hash []byte, retry bool) string {
	ctx := w.wait
	if retry {
		ctx = w.ctx
	}

	next := fullAt
	if len(hash) > 0 && b.pollAt.Before(next) {
		next = b.pollAt
	}

	clock := b.discoveryConfig.Clock()
	if delay := next.Sub(clock.Now()); delay > 0 {
		timer := clock.NewTimer(delay)
		defer timer.Stop()

		select {
		case <-ctx.Done():
		case <-timer.Chan():
		}
	}
	if retry || w.wait.Err() != nil {
		return discovery.EventForce
	}

	return discovery.EventTick
}

func (b *Balancer) runDiscovery(w *discoveryWorker, hash []byte) {
	clock := b.discoveryConfig.Clock()
	interval := b.discoveryConfig.Interval()
	retry := backoff.New(
		backoff.WithSlotDuration(500*time.Millisecond),
		backoff.WithCeiling(6),
		backoff.WithJitterLimit(1),
	)
	failures := 0
	pollFailed := false
	fullAt := clock.Now().Add(interval)

	for {
		event := b.waitForDiscovery(w, fullAt, hash, failures > 0)
		if w.ctx.Err() != nil {
			return
		}

		now := clock.Now()
		parent := w.ctx
		timeout := pollTimeout
		poll := event == discovery.EventTick && len(hash) > 0 && now.Before(fullAt)
		if poll {
			parent = w.wait
			timeout = min(timeout, fullAt.Sub(now))
		} else {
			hash = nil
		}

		nextHash, err := b.refreshDiscovery(parent, event, timeout, hash)
		if poll && discoveryCanceled(w.wait, err) {
			continue
		}

		now = clock.Now()
		if poll {
			if err != nil && pollFailed && now.Add(interval).After(b.pollAt) {
				b.pollAt = now.Add(interval)
			}
			pollFailed = err != nil
		}
		if err != nil {
			failures++
			fullAt = now.Add(min(interval, retry.Delay(failures)))
			hash = nil

			continue
		}
		failures = 0
		hash = nextHash
		if !poll || len(hash) == 0 {
			fullAt = now.Add(interval)
		}
	}
}

func (b *Balancer) refreshDiscovery(
	ctx context.Context, event string, timeout time.Duration, hash []byte,
) ([]byte, error) {
	ctx, cancel := context.WithTimeout(discovery.WithEvent(ctx, event), timeout)
	defer cancel()

	done := gtrace.DriverOnRepeaterWakeUp(b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).refreshDiscovery"),
		"discovery", event,
	)
	nextHash, err := b.clusterDiscoveryAttemptWithDial(ctx, hash)
	done(discoveryTraceError(ctx, err))

	return nextHash, err
}
