package balancer

import (
	"context"
	"sync"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
)

const (
	pollTimeout     = time.Minute
	minPollInterval = 250 * time.Millisecond
)

type discoveryController interface {
	Force()
	Stop()
}

type discoveryWorker struct {
	stop context.CancelFunc
	done chan struct{}

	mu        sync.Mutex
	interrupt context.CancelFunc
}

func (b *Balancer) startDiscovery(hash []byte) *discoveryWorker {
	ctx, stop := context.WithCancel(context.Background())
	w := &discoveryWorker{stop: stop, done: make(chan struct{})}
	wait := w.reset(ctx)
	go b.runDiscovery(ctx, wait, w, hash)

	return w
}

func (w *discoveryWorker) Stop() {
	w.stop()
	<-w.done
}

func (w *discoveryWorker) Force() {
	w.mu.Lock()
	defer w.mu.Unlock()

	w.interrupt()
}

// Force interrupts the wait or long poll. Only Stop interrupts a full refresh.
func (w *discoveryWorker) reset(ctx context.Context) context.Context {
	w.mu.Lock()
	defer w.mu.Unlock()

	wait, cancel := context.WithCancel(ctx)
	w.interrupt = cancel

	return wait
}

func (b *Balancer) waitForDiscovery(ctx context.Context, fullAt, pollAt time.Time, hash []byte) {
	next := fullAt
	if len(hash) > 0 && pollAt.Before(next) {
		next = pollAt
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
}

func (b *Balancer) runDiscovery(ctx, wait context.Context, w *discoveryWorker, hash []byte) {
	defer close(w.done)

	clock := b.discoveryConfig.Clock()
	interval := b.discoveryConfig.Interval()
	retry := backoff.New(
		backoff.WithSlotDuration(500*time.Millisecond),
		backoff.WithCeiling(6),
		backoff.WithJitterLimit(1),
	)
	failures := 0
	fullAt := clock.Now().Add(interval)
	var pollAt time.Time

	for {
		b.waitForDiscovery(wait, fullAt, pollAt, hash)
		if ctx.Err() != nil {
			return
		}

		event := discovery.EventTick
		if wait.Err() != nil {
			wait = w.reset(ctx)
			event = discovery.EventForce
			hash = nil
		}

		now := clock.Now()
		parent := ctx
		timeout := pollTimeout
		poll := len(hash) > 0 && now.Before(fullAt)
		if poll {
			parent = wait
			timeout = min(timeout, fullAt.Sub(now))
			pollAt = now.Add(minPollInterval)
		} else {
			hash = nil
		}

		nextHash, err := b.refreshDiscovery(parent, event, timeout, hash)
		if wait.Err() != nil {
			continue
		}

		now = clock.Now()
		if err != nil {
			failures++
			fullAt = now.Add(min(interval, retry.Delay(failures)))
			if poll && now.Add(interval).After(pollAt) {
				pollAt = now.Add(interval)
			}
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
	done(err)

	return nextHash, err
}
