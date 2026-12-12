package balancer

import (
	"context"
	"errors"
	"net/url"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestDiscoveryPeriodicSchedule(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "")
	d.advance(interval)
	first := d.next("")
	d.clock.Advance(4 * time.Second)
	first.reply <- discoveryReply{node: 1}

	d.advance(6 * time.Second)
	slow := d.next("")
	d.clock.Advance(24 * time.Second)
	slow.reply <- discoveryReply{node: 1}
	d.next("").reply <- discoveryReply{node: 1}
	d.advance(6 * time.Second)
	d.next("")
}

func TestDiscoveryScheduledRefreshInterruptsBackoff(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "")
	unavailable := status.Error(codes.Unavailable, "discovery unavailable")

	d.advance(interval)
	slow := d.next("")
	d.clock.Advance(24 * time.Second)
	slow.reply <- discoveryReply{err: unavailable}

	next := d.next("")
	d.clock.Advance(5 * time.Second)
	next.reply <- discoveryReply{err: unavailable}
	d.advance(time.Second)
	d.next("").reply <- discoveryReply{err: unavailable}

	d.advance(4 * time.Second)
	d.next("")
}

func TestAdaptiveDiscovery(t *testing.T) {
	const interval = 2 * time.Second
	d := newDiscoveryTest(t, interval, "")
	d.advance(interval)
	d.next("").reply <- discoveryReply{node: 1}
	d.advance(interval)
	d.next("").reply <- discoveryReply{hash: "A", node: 2}

	pollA := d.next("A")
	require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
	d.clock.Advance(10 * time.Millisecond)
	pollA.reply <- discoveryReply{hash: "B", node: 3}
	d.advance(240 * time.Millisecond)
	pollB := d.next("B")
	require.Equal(t, []uint32{3}, activeNodeIDs(d.balancer))
	d.clock.Advance(500 * time.Millisecond)
	pollB.reply <- discoveryReply{hash: "C", node: 4}
	d.next("C").reply <- discoveryReply{node: 5}

	d.advance(interval)
	periodic := d.next("")
	require.Equal(t, []uint32{5}, activeNodeIDs(d.balancer))
	periodic.reply <- discoveryReply{hash: "D", node: 6}
	pollD := d.next("D")
	require.Equal(t, []uint32{6}, activeNodeIDs(d.balancer))
	d.close()
	d.waitCanceled(pollD)
}

func TestAdaptiveConnectionsGrowDuringDiscoveryPoll(t *testing.T) {
	nodeIDs := make([]uint32, 13)
	for i := range nodeIDs {
		nodeIDs[i] = uint32(i + 1)
	}
	d := newDiscoveryTestWithNodes(t, time.Minute, "A", nodeIDs,
		config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 12)),
	)
	b := d.balancer
	poll := d.next("A")
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var held []*balancerConn
	defer func() {
		for _, cc := range held {
			b.releaseConn(cc)
		}
	}()
	reserve := func(total int) {
		t.Helper()
		for len(held) < total {
			cc, err := b.acquireConn(ctx)
			require.NoError(t, err)
			held = append(held, cc)
		}
	}

	initial := activeNodeIDs(b)
	require.Len(t, initial, 2)
	reserve(49)
	require.Equal(t, initial, activeNodeIDs(b))
	reserve(50)
	grown := activeNodeIDs(b)
	require.Len(t, grown, 4)
	require.Subset(t, grown, initial)

	previous := b.connections()
	previousElection := previous.snapshot.Load()
	discovered := previous.All()
	endpoints := make([]endpoint.Endpoint, 0, len(discovered))
	for _, cc := range discovered {
		endpoints = append(endpoints, cc.Endpoint())
	}
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints[:1], ""))
	require.Len(t, activeNodeIDs(b), 1)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	require.Len(t, activeNodeIDs(b), 4)

	d.clock.Advance(time.Second - time.Nanosecond)
	reserve(100)
	require.Len(t, activeNodeIDs(b), 4)
	for _, cc := range held[98:] {
		b.releaseConn(cc)
	}
	held = held[:98]
	d.clock.Advance(time.Nanosecond)
	// A reservation made before discovery can finish selecting after the new state is published.
	b.maybeGrow(previous, 100)
	require.Same(t, previousElection, previous.snapshot.Load())
	reserve(99)
	require.Len(t, activeNodeIDs(b), 4)
	reserve(100)
	require.Len(t, activeNodeIDs(b), 6)

	for _, step := range []struct{ load, before, after int }{
		{150, 6, 8}, {200, 8, 11}, {275, 11, 12},
	} {
		d.clock.Advance(time.Second)
		reserve(step.load - 1)
		require.Len(t, activeNodeIDs(b), step.before)
		reserve(step.load)
		require.Len(t, activeNodeIDs(b), step.after)
	}

	capped := b.connections().snapshot.Load()
	d.clock.Advance(time.Second)
	reserve(300)
	require.Same(t, capped, b.connections().snapshot.Load())

	d.close()
	d.waitCanceled(poll)
}

func TestAdaptiveConnectionsShrinkOnDiscovery(t *testing.T) {
	deadlines, opt := discoveryDeadlines()
	d := newDiscoveryTestWithNodes(t, time.Minute, "A", []uint32{1, 2, 3, 4}, opt)
	b := d.balancer
	poll := d.next("A")
	var held []*balancerConn
	setLoad := func(n int) {
		t.Helper()
		for len(held) < n {
			cc, err := b.acquireConn(t.Context())
			require.NoError(t, err)
			held = append(held, cc)
		}
		for _, cc := range held[n:] {
			b.releaseConn(cc)
		}
		held = held[:n]
	}
	defer setLoad(0)
	setLoad(60)
	require.Len(t, activeNodeIDs(b), 4)
	setLoad(59)

	d.expire(poll, deadlines, time.Minute)
	poll = d.next("A")
	require.Len(t, activeNodeIDs(b), 4, "a peak of 15 RPCs per endpoint keeps the set")
	d.clock.Advance(10 * time.Second)
	poll.reply <- discoveryReply{hash: "B", node: 1}
	poll = d.next("B")
	require.Len(t, activeNodeIDs(b), 4, "a quick topology update must not shrink the set")

	d.expire(poll, deadlines, time.Minute)
	poll = d.next("B")
	require.Len(t, activeNodeIDs(b), 3)
	d.expire(poll, deadlines, time.Minute)
	poll = d.next("B")
	require.Len(t, activeNodeIDs(b), 3, "long-running RPCs still count after shrinking")
	setLoad(0)
	d.expire(poll, deadlines, time.Minute)
	poll = d.next("B")
	require.Len(t, activeNodeIDs(b), 3, "the previous sample was busy")
	d.clock.Advance(time.Minute)
	selections := 0
	b.shuffle = func(int, func(int, int)) { selections++ }
	poll.reply <- discoveryReply{hash: "C", node: 1}
	poll = d.next("C")
	require.Equal(t, 1, selections, "full discovery should select the smaller set in one pass")
	require.Len(t, activeNodeIDs(b), 2)
	d.expire(poll, deadlines, time.Minute)
	d.next("C")
	require.Len(t, activeNodeIDs(b), 2)
}

func TestDiscoveryRateLimitsFastPolls(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "A")
	d.next("A").reply <- discoveryReply{hash: "B", node: 1}
	d.advance(250 * time.Millisecond)
	poll := d.next("B")
	d.clock.Advance(50 * time.Millisecond)
	poll.reply <- discoveryReply{hash: "C", node: 2}

	d.advance(200 * time.Millisecond)
	d.next("C")
	require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
}

func TestDiscoveryPollIntervalStartsWithRequest(t *testing.T) {
	clock := make(chan *discoveryTestClock, 1)
	var once sync.Once
	d := newDiscoveryTest(t, time.Minute, "A", config.WithTrace(trace.Driver{
		OnRepeaterWakeUp: func(info trace.DriverRepeaterWakeUpStartInfo) func(trace.DriverRepeaterWakeUpDoneInfo) {
			once.Do(func() {
				select {
				case c := <-clock:
					c.Advance(time.Second)
				case <-(*info.Context).Done():
				}
			})

			return nil
		},
	}))
	clock <- d.clock
	d.next("A").reply <- discoveryReply{hash: "B", node: 2}
	d.advance(250 * time.Millisecond)
	d.next("B")
}

func TestDiscoveryPollErrorRecovery(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "A")
	unavailable := status.Error(codes.Unavailable, "discovery unavailable")
	first := d.next("A")
	banned := d.balancer.connections().connByNodeID[1]
	d.balancer.ban(t.Context(), banned, unavailable)
	first.reply <- discoveryReply{err: status.Error(codes.DeadlineExceeded, "server deadline")}

	d.advance(time.Second)
	full := d.next("")
	require.True(t, banned.banned.Load())
	require.Empty(t, activeNodeIDs(d.balancer))
	require.Same(t, banned, d.balancer.connections().Next())
	full.reply <- discoveryReply{hash: "B", node: 2}
	poll := d.next("B")
	d.clock.Advance(500 * time.Millisecond)
	poll.reply <- discoveryReply{err: unavailable}

	d.advance(time.Second)
	d.next("").reply <- discoveryReply{hash: "C", node: 3}
	d.advance(interval - time.Second)
	poll = d.next("C")
	require.Equal(t, []uint32{3}, activeNodeIDs(d.balancer))
	d.clock.Advance(500 * time.Millisecond)
	poll.reply <- discoveryReply{hash: "D", node: 4}
	d.next("D").reply <- discoveryReply{err: unavailable}

	d.advance(time.Second)
	d.next("").reply <- discoveryReply{hash: "E", node: 5}
	d.next("E")
	require.Equal(t, []uint32{5}, activeNodeIDs(d.balancer))
}

func TestDiscoveryPollRetryBackoff(t *testing.T) {
	for _, tt := range []struct {
		interval time.Duration
		delays   []int
	}{
		{3 * time.Second, []int{1, 2, 3, 3}},
		{2 * time.Minute, []int{1, 2, 4, 8, 16, 32, 32, 25}},
	} {
		t.Run(tt.interval.String(), func(t *testing.T) {
			d := newDiscoveryTest(t, tt.interval, "A")
			unavailable := status.Error(codes.Unavailable, "discovery unavailable")
			request := d.next("A")
			for _, delay := range tt.delays {
				request.reply <- discoveryReply{err: unavailable}
				d.advance(time.Duration(delay) * time.Second)
				request = d.next("")
			}
			require.Equal(t, []uint32{1}, activeNodeIDs(d.balancer))
			request.reply <- discoveryReply{hash: "B", node: 2}
			d.next("B")
			require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
		})
	}
}

func TestDiscoveryTrace(t *testing.T) {
	var starts, finishes, wakeups []string
	var failure error
	d := newDiscoveryTest(t, time.Minute, "", config.WithTrace(trace.Driver{
		OnBalancerClusterDiscoveryAttempt: func(info trace.DriverBalancerClusterDiscoveryAttemptStartInfo) func(
			trace.DriverBalancerClusterDiscoveryAttemptDoneInfo,
		) {
			event := discovery.EventType(*info.Context)
			starts = append(starts, event)

			return func(done trace.DriverBalancerClusterDiscoveryAttemptDoneInfo) {
				finishes = append(finishes, event)
				failure = errors.Join(failure, done.Error)
			}
		},
		OnRepeaterWakeUp: func(info trace.DriverRepeaterWakeUpStartInfo) func(trace.DriverRepeaterWakeUpDoneInfo) {
			wakeups = append(wakeups, info.Event)

			return func(done trace.DriverRepeaterWakeUpDoneInfo) {
				failure = errors.Join(failure, done.Error)
			}
		},
	}))
	d.advance(time.Minute)
	d.next("").reply <- discoveryReply{hash: "A", node: 2}
	poll := d.next("A")
	d.close()
	d.waitCanceled(poll)

	require.NoError(t, failure)
	require.Equal(t, []string{"tick", "tick"}, wakeups)
	require.Equal(t, []string{"init", "tick", "tick"}, starts)
	require.Equal(t, starts, finishes)
}

func TestDiscoveryPollDeadlineKeepsSnapshot(t *testing.T) {
	const interval = 10 * time.Second
	deadlines, opt := discoveryDeadlines()
	var updates int
	var allows []trace.DriverConnAllowStartInfo
	var allowStates []trace.ConnState
	var failure error
	d := newDiscoveryTestWithNodes(t, interval, "A", []uint32{1, 2}, opt,
		config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)),
		config.WithTrace(trace.Driver{
			OnBalancerUpdate: func(trace.DriverBalancerUpdateStartInfo) func(trace.DriverBalancerUpdateDoneInfo) {
				updates++

				return nil
			},
			OnConnAllow: func(info trace.DriverConnAllowStartInfo) func(trace.DriverConnAllowDoneInfo) {
				allows = append(allows, info)

				return func(done trace.DriverConnAllowDoneInfo) {
					allowStates = append(allowStates, done.State)
				}
			},
			OnRepeaterWakeUp: func(trace.DriverRepeaterWakeUpStartInfo) func(trace.DriverRepeaterWakeUpDoneInfo) {
				return func(done trace.DriverRepeaterWakeUpDoneInfo) {
					failure = errors.Join(failure, done.Error)
				}
			},
		}),
	)
	poll := d.next("A")
	connections := d.balancer.connections()
	first := connections.connByNodeID[1]
	second := connections.connByNodeID[2]
	require.NotNil(t, first)
	require.NotNil(t, second)
	first.InFlight.Store(3)
	second.InFlight.Store(4)
	previousState := first.State()

	d.balancer.ban(t.Context(), first, errors.New("temporary failure"))
	require.True(t, first.banned.Load())
	require.Same(t, second, connections.Next())

	for range 2 {
		d.expire(poll, deadlines, time.Minute)
		poll = d.next("A")
		require.Same(t, connections, d.balancer.connections())
		require.Same(t, first, d.balancer.connections().connByNodeID[1])
		require.Same(t, first, connections.Next())
		require.False(t, first.banned.Load())
		require.Equal(t, previousState, first.State())
		require.EqualValues(t, 3, first.InFlight.Load())
	}
	d.close()
	d.waitCanceled(poll)

	require.NoError(t, failure)
	require.Equal(t, 1, updates, "only bootstrap publishes endpoints")
	require.Len(t, allows, 1)
	require.EqualValues(t, 1, allows[0].Endpoint.NodeID())
	require.Equal(t, state.Banned, allows[0].State)
	require.Equal(t, []trace.ConnState{previousState}, allowStates)
}

func TestDiscoveryPollClosesDroppedConnections(t *testing.T) {
	const interval = 4 * time.Second
	d := newDiscoveryTest(t, interval, "A")
	poll := d.next("A")
	dropped := d.balancer.connections().connByNodeID[1]
	require.NotNil(t, dropped)

	d.clock.Advance(time.Second)
	poll.reply <- discoveryReply{hash: "B", node: 2}
	poll = d.next("B")
	require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
	require.Equal(t, state.Destroyed, dropped.State())

	d.clock.Advance(time.Second)
	poll.reply <- discoveryReply{hash: "C", node: 1}
	d.next("C")
	require.Equal(t, []uint32{1}, activeNodeIDs(d.balancer))
	require.NotSame(t, dropped.Conn, d.balancer.connections().connByNodeID[1].Conn)
}

func TestDiscoveryFullDeadlineAndClose(t *testing.T) {
	const interval = 2 * time.Minute
	deadlines, opt := discoveryDeadlines()
	d := newDiscoveryTest(t, interval, "", opt)
	d.advance(interval)
	d.expire(d.next(""), deadlines, time.Minute)
	d.advance(time.Second)
	retry := d.next("")
	require.Equal(t, []uint32{1}, activeNodeIDs(d.balancer))
	d.close()
	d.waitCanceled(retry)
}

func TestDiscoveryCloseWhileWaiting(t *testing.T) {
	const interval = 10 * time.Second
	t.Run("periodic", func(t *testing.T) {
		d := newDiscoveryTest(t, interval, "")
		d.wait(interval)
		d.close()
	})
	t.Run("backoff", func(t *testing.T) {
		d := newDiscoveryTest(t, interval, "")
		d.advance(interval)
		d.next("").reply <- discoveryReply{err: status.Error(codes.Unavailable, "discovery unavailable")}
		d.wait(time.Second)
		d.close()
	})
}

func TestDiscoveryMalformedResultKeepsSnapshot(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "A", config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
		ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		request, _ := req.(*Ydb_Discovery.ListEndpointsRequest)
		res, _ := reply.(*Ydb_Discovery.ListEndpointsResponse)
		if err == nil && string(request.GetSnapshotHash()) == "A" {
			res.GetOperation().GetResult().Value = []byte{0xff}
		}

		return err
	})))
	poll := d.next("A")
	poll.reply <- discoveryReply{hash: "invalid", node: 2}
	d.advance(time.Second)
	full := d.next("")
	require.Equal(t, []uint32{1}, activeNodeIDs(d.balancer))
	full.reply <- discoveryReply{hash: "B", node: 3}
	d.next("B")
	require.Equal(t, []uint32{3}, activeNodeIDs(d.balancer))
}

type discoveryReply struct {
	hash string
	node uint32
	err  error
}

type discoveryRequest struct {
	hash     string
	started  time.Time
	deadline time.Time
	done     <-chan struct{}
	reply    chan discoveryReply
}

type discoveryTestClock struct {
	*clockwork.FakeClock

	waits chan time.Duration
}

func (c *discoveryTestClock) NewTimer(delay time.Duration) clockwork.Timer {
	timer := c.FakeClock.NewTimer(delay)
	c.waits <- delay

	return timer
}

type discoveryTest struct {
	t        *testing.T
	timedOut <-chan struct{}
	clock    *discoveryTestClock
	requests <-chan discoveryRequest
	balancer *Balancer
}

func newDiscoveryTest(t *testing.T, interval time.Duration, initialHash string, opts ...config.Option) *discoveryTest {
	t.Helper()

	return newDiscoveryTestWithNodes(t, interval, initialHash, nil, opts...)
}

func newDiscoveryTestWithNodes(
	t *testing.T, interval time.Duration, initialHash string, nodes []uint32, opts ...config.Option,
) *discoveryTest {
	t.Helper()
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	clock := &discoveryTestClock{FakeClock: clockwork.NewFakeClock(), waits: make(chan time.Duration, 16)}
	requests := make(chan discoveryRequest, 1)
	var calls atomic.Uint32
	server := mock.Server(t, mock.WithClusterNodes(nodes...), mock.WithListEndpoints(func(
		ctx context.Context, req *Ydb_Discovery.ListEndpointsRequest, res *Ydb_Discovery.ListEndpointsResult,
	) error {
		deadline, _ := ctx.Deadline()
		request := discoveryRequest{
			hash:     string(req.GetSnapshotHash()),
			started:  time.Now(),
			deadline: deadline,
			done:     ctx.Done(),
			reply:    make(chan discoveryReply, 1),
		}
		bootstrap := calls.Add(1) == 1
		select {
		case requests <- request:
		case <-ctx.Done():
			return ctx.Err()
		}
		if bootstrap {
			res.SnapshotHash = []byte(initialHash)

			return nil
		}
		select {
		case result := <-request.reply:
			if result.err != nil {
				return result.err
			}
			res.GetEndpoints()[0].NodeId = result.node
			res.SnapshotHash = []byte(result.hash)

			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	address, err := url.Parse(server.ConnString())
	require.NoError(t, err)
	cfg := config.New(append([]config.Option{
		config.WithEndpoint(address.Host),
		config.WithDatabase(address.Path),
		config.WithBalancer(userBalancers.RandomChoice()),
		config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
	}, opts...)...)
	pool := conn.NewPool(ctx, cfg)
	t.Cleanup(func() { require.NoError(t, pool.RemoveRef(context.Background())) })
	b, err := New(ctx, cfg, pool, discoveryConfig.WithInterval(interval), discoveryConfig.WithClock(clock))
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close(context.Background()) })

	d := &discoveryTest{t: t, timedOut: ctx.Done(), clock: clock, requests: requests, balancer: b}
	d.next("")

	return d
}

func (d *discoveryTest) next(hash string) discoveryRequest {
	d.t.Helper()
	select {
	case request := <-d.requests:
		require.Equal(d.t, hash, request.hash)
		require.False(d.t, request.deadline.IsZero(), "discovery request must have a deadline")

		return request
	case <-d.timedOut:
		d.t.Fatalf("no discovery request with hash %q", hash)

		return discoveryRequest{}
	}
}

func (d *discoveryTest) wait(delay time.Duration) {
	d.t.Helper()
	select {
	case actual := <-d.clock.waits:
		require.Equal(d.t, delay, actual)
	case request := <-d.requests:
		d.t.Fatalf("discovery request with hash %q started without waiting %s", request.hash, delay)
	case <-d.timedOut:
		d.t.Fatalf("discovery did not wait for %s", delay)
	}
}

func (d *discoveryTest) advance(delay time.Duration) {
	d.t.Helper()
	d.wait(delay)
	d.clock.Advance(delay)
}

func (d *discoveryTest) waitCanceled(request discoveryRequest) {
	d.t.Helper()
	select {
	case <-request.done:
	case <-d.timedOut:
		d.t.Fatalf("discovery request with hash %q was not canceled", request.hash)
	}
}

func (d *discoveryTest) expire(
	request discoveryRequest, deadlines *atomic.Pointer[context.CancelCauseFunc], elapsed time.Duration,
) {
	d.t.Helper()
	require.WithinDuration(d.t, request.started.Add(elapsed), request.deadline, time.Second)
	cancel := deadlines.Load()
	require.NotNil(d.t, cancel)
	d.clock.Advance(elapsed)
	(*cancel)(context.DeadlineExceeded)
	d.waitCanceled(request)
}

func (d *discoveryTest) close() {
	d.t.Helper()
	done := make(chan error, 1)
	go func() { done <- d.balancer.Close(d.t.Context()) }()
	select {
	case err := <-done:
		require.NoError(d.t, err)
	case <-d.timedOut:
		d.t.Fatal("balancer did not close")
	}
}

// Keep the real deadline visible to gRPC, and let the test expire it in flight.
func discoveryDeadlines() (*atomic.Pointer[context.CancelCauseFunc], config.Option) {
	var deadlines atomic.Pointer[context.CancelCauseFunc]

	return &deadlines, config.WithTrace(trace.Driver{
		OnRepeaterWakeUp: func(info trace.DriverRepeaterWakeUpStartInfo) func(trace.DriverRepeaterWakeUpDoneInfo) {
			canceled, cancel := context.WithCancelCause(*info.Context)
			*info.Context = discoveryDeadlineContext{Context: *info.Context, canceled: canceled}
			deadlines.Store(&cancel)

			return func(trace.DriverRepeaterWakeUpDoneInfo) { cancel(nil) }
		},
	})
}

//nolint:containedctx // The test context adopts the real deadline and controls when it expires.
type discoveryDeadlineContext struct {
	context.Context

	canceled context.Context
}

func (c discoveryDeadlineContext) Done() <-chan struct{} { return c.canceled.Done() }
func (c discoveryDeadlineContext) Err() error            { return context.Cause(c.canceled) }
