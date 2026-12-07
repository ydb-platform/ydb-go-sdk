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

func (b *Balancer) startDiscovery(clock clockwork.Clock, schedule *discoverySchedule) {
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan struct{})
	b.stopDiscovery = func() {
		cancel()
		<-done
	}
	go func() {
		defer close(done)
		schedule.nextTick = clock.Now().Add(schedule.interval)
		for waitDiscovery(ctx, clock, schedule.delay(clock.Now())) {
			start := clock.Now()
			hash, err := b.refreshDiscovery(ctx, schedule.hash)
			schedule.record(start, clock.Now(), hash, err)
		}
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

func waitDiscovery(ctx context.Context, clock clockwork.Clock, delay time.Duration) bool {
	if delay > 0 {
		timer := clock.NewTimer(delay)
		select {
		case <-ctx.Done():
			timer.Stop()
		case <-timer.Chan():
		}
	}

	return ctx.Err() == nil
}

type discoverySchedule struct {
	interval           time.Duration
	hash               discovery.Hash
	nextTick           time.Time
	nextPoll           time.Time
	failures           int
	previousPollFailed bool
	previousPollFast   bool
}

func (s *discoverySchedule) delay(now time.Time) time.Duration {
	if s.hash.SupportsLongPolling() {
		return s.nextPoll.Sub(now)
	}
	delay := s.nextTick.Sub(now)
	if s.failures > 0 {
		return min(delay, discoveryBackoff.Delay(s.failures))
	}

	return delay
}

func (s *discoverySchedule) record(start, now time.Time, hash discovery.Hash, err error) {
	poll := s.hash.SupportsLongPolling()
	s.hash = hash
	if err != nil {
		s.failures++
	} else {
		s.failures = 0
	}

	if !poll {
		// Skip missed periodic ticks without shifting the schedule.
		if !start.Before(s.nextTick) {
			s.nextTick = start.Add(s.interval - start.Sub(s.nextTick)%s.interval)
		}

		return
	}

	s.nextTick = now.Add(s.interval)
	fast := hash.SupportsLongPolling() && now.Before(s.nextPoll)
	// Replicas can alternate hashes even when the endpoint list is stable.
	pause := (err != nil && s.previousPollFailed) || (fast && s.previousPollFast)
	if pause && s.nextTick.After(s.nextPoll) {
		s.nextPoll = s.nextTick
	}
	s.previousPollFailed, s.previousPollFast = err != nil, fast
}

func (b *Balancer) refreshDiscovery(ctx context.Context, hash discovery.Hash) (discovery.Hash, error) {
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
