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

func (b *Balancer) startDiscovery(cfg *discoveryConfig.Config, hash []byte) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	b.stopDiscovery = func() {
		cancel()
		<-done
	}
	go func() {
		defer close(done)
		b.runDiscovery(ctx, cfg.Clock(), cfg.Interval(), hash)
	}()
}

func (b *Balancer) discoveryTraceError(ctx context.Context, err error) error {
	if b.stopDiscovery == nil {
		return err
	}
	canceled := errors.Is(ctx.Err(), context.Canceled) &&
		(errors.Is(err, context.Canceled) || xerrors.IsTransportError(err, codes.Canceled))
	if canceled || errors.Is(err, errBalancerClosed) {
		return nil
	}

	return err
}

func (b *Balancer) runDiscovery(ctx context.Context, clock clockwork.Clock, interval time.Duration, hash []byte) {
	nextTick := clock.Now().Add(interval)
	var previousFailed, previousFast bool
	failures := 0

	for {
		now := clock.Now()
		delay := nextTick.Sub(now)
		if len(hash) > 0 {
			delay = b.nextPoll.Sub(now)
		} else if failures > 0 {
			delay = min(delay, discoveryBackoff.Delay(failures))
		}
		if delay > 0 {
			timer := clock.NewTimer(delay)
			select {
			case <-ctx.Done():
				timer.Stop()
			case <-timer.Chan():
			}
		}

		if ctx.Err() != nil {
			return
		}

		now = clock.Now()
		if len(hash) == 0 && !now.Before(nextTick) {
			// Skip missed periodic ticks without shifting the schedule.
			nextTick = now.Add(interval - now.Sub(nextTick)%interval)
		}
		nextHash, err := b.refreshDiscovery(ctx, hash)
		if len(hash) > 0 {
			now = clock.Now()
			nextTick = now.Add(interval)
			fast := len(nextHash) > 0 && now.Before(b.nextPoll)
			// Replicas can alternate hashes even when the endpoint list is stable.
			if nextTick.After(b.nextPoll) && ((err != nil && previousFailed) || (fast && previousFast)) {
				b.nextPoll = nextTick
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

func (b *Balancer) refreshDiscovery(ctx context.Context, hash []byte) ([]byte, error) {
	ctx, cancel := context.WithTimeout(discovery.WithEvent(ctx, discovery.EventTick), pollTimeout)
	defer cancel()

	done := gtrace.DriverOnRepeaterWakeUp(b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).refreshDiscovery"),
		"discovery", discovery.EventTick,
	)
	nextHash, err := b.clusterDiscoveryAttemptWithDial(ctx, hash)
	done(b.discoveryTraceError(ctx, err))

	return nextHash, err
}
