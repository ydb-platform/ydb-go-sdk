package balancer

import (
	"context"
	"sync"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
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
	stop  context.CancelFunc
	done  chan struct{}
	force chan struct{}

	mu        sync.Mutex
	interrupt context.CancelFunc
}

func (b *Balancer) startDiscovery(parent context.Context, hash []byte) *discoveryWorker {
	ctx, stop := context.WithCancel(xcontext.ValueOnly(parent))
	w := &discoveryWorker{
		stop:  stop,
		done:  make(chan struct{}),
		force: make(chan struct{}, 1),
	}
	go b.runDiscovery(ctx, w, hash)

	return w
}

func (w *discoveryWorker) Stop() {
	w.stop()
	<-w.done
}

func (w *discoveryWorker) Force() {
	select {
	case w.force <- struct{}{}:
	default:
	}

	w.mu.Lock()
	interrupt := w.interrupt
	w.mu.Unlock()

	if interrupt != nil {
		interrupt()
	}
}

func waitDiscovery(
	ctx context.Context,
	w *discoveryWorker,
	clock clockwork.Clock,
	hash []byte,
	fullAt time.Time,
	pollAt time.Time,
) (forced, stopped bool) {
	now := clock.Now()
	next := fullAt
	if len(hash) > 0 && pollAt.Before(next) {
		next = pollAt
	}
	delay := next.Sub(now)
	if delay <= 0 {
		return false, false
	}

	timer := clock.NewTimer(delay)
	select {
	case <-ctx.Done():
		timer.Stop()

		return false, true
	case <-w.force:
		timer.Stop()

		return true, false
	case <-timer.Chan():
		return false, false
	}
}

func (b *Balancer) discoveryAttempt(
	ctx context.Context,
	w *discoveryWorker,
	event discovery.Event,
	hash []byte,
	fullAt time.Time,
) ([]byte, error) {
	attempt := discovery.WithEvent(ctx, event)
	cancel := func() {}
	if len(hash) > 0 {
		timeout := min(pollTimeout, fullAt.Sub(b.discoveryConfig.Clock().Now()))
		attempt, cancel = context.WithTimeout(attempt, timeout)
	}

	w.mu.Lock()
	w.interrupt = cancel
	w.mu.Unlock()
	nextHash, err := b.clusterDiscoveryAttemptWithDial(attempt, hash)
	cancel()
	w.mu.Lock()
	w.interrupt = nil
	w.mu.Unlock()

	return nextHash, err
}

func (b *Balancer) runDiscovery(ctx context.Context, w *discoveryWorker, hash []byte) { //nolint:funlen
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

	for ctx.Err() == nil {
		forced, stopped := waitDiscovery(ctx, w, clock, hash, fullAt, pollAt)
		if stopped {
			return
		}

		event := discovery.EventTick
		if forced {
			event = discovery.EventForce
			hash = nil
			fullAt = clock.Now()
			forced = false
		}
		now := clock.Now()
		if !now.Before(fullAt) {
			hash = nil
		}

		poll := len(hash) > 0
		if poll {
			pollAt = now.Add(minPollInterval)
		}

		nextHash, err := b.discoveryAttempt(ctx, w, event, hash, fullAt)

		if ctx.Err() != nil {
			return
		}
		select {
		case <-w.force:
			forced = true
		default:
		}
		if forced {
			hash = nil
			fullAt = clock.Now()

			continue
		}

		now = clock.Now()
		if err != nil {
			failures++
			fullAt = now.Add(min(interval, retry.Delay(failures)))
			if poll {
				pollAt = now.Add(interval)
			}
			hash = nil

			continue
		}
		failures = 0
		hash = nextHash
		if len(hash) > 0 {
			pollAt = now.Add(minPollInterval)
		}
		if !poll || len(hash) == 0 {
			fullAt = now.Add(interval)
		}
	}
}
