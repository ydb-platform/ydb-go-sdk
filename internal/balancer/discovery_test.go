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

	d.advance(interval - 750*time.Millisecond)
	periodic := d.next("")
	require.Equal(t, []uint32{5}, activeNodeIDs(d.balancer))
	periodic.reply <- discoveryReply{hash: "D", node: 6}
	pollD := d.next("D")
	require.Equal(t, []uint32{6}, activeNodeIDs(d.balancer))
	d.balancer.forceDiscovery()
	d.waitCanceled(pollD)
	d.next("").reply <- discoveryReply{hash: "E", node: 7}
	d.advance(250 * time.Millisecond)
	pollE := d.next("E")
	require.Equal(t, []uint32{7}, activeNodeIDs(d.balancer))
	d.close()
	d.waitCanceled(pollE)
}

func TestDiscoveryAlternatingHashes(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "A")
	d.next("A").reply <- discoveryReply{hash: "B", node: 1}
	d.advance(250 * time.Millisecond)
	d.next("B").reply <- discoveryReply{hash: "A", node: 1}

	d.advance(interval - 250*time.Millisecond)
	d.next("").reply <- discoveryReply{hash: "C", node: 2}
	d.advance(250 * time.Millisecond)
	d.next("C")
	require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
}

func TestDiscoveryPollErrorRecovery(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "A")
	unavailable := status.Error(codes.Unavailable, "discovery unavailable")
	d.next("A").reply <- discoveryReply{err: status.Error(codes.DeadlineExceeded, "server deadline")}

	d.advance(time.Second)
	full := d.next("")
	require.Equal(t, []uint32{1}, activeNodeIDs(d.balancer))
	full.reply <- discoveryReply{hash: "B", node: 2}
	d.next("B").reply <- discoveryReply{err: unavailable}

	d.advance(time.Second)
	d.next("").reply <- discoveryReply{hash: "C", node: 3}
	d.advance(interval - 2*time.Second)
	d.next("").reply <- discoveryReply{hash: "C", node: 3}
	d.advance(time.Second)
	d.next("C").reply <- discoveryReply{hash: "D", node: 4}
	d.advance(250 * time.Millisecond)
	d.next("D").reply <- discoveryReply{err: unavailable}

	d.advance(time.Second)
	d.next("").reply <- discoveryReply{hash: "E", node: 5}
	d.next("E")
	require.Equal(t, []uint32{5}, activeNodeIDs(d.balancer))
}

func TestDiscoveryTrace(t *testing.T) {
	var starts, finishes, wakeups []string
	var failure error
	starting := make(chan struct{})
	d := newDiscoveryTest(t, time.Minute, "A", config.WithTrace(trace.Driver{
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
			if info.Event == discovery.EventTick {
				close(starting)
				<-(*info.Context).Done()
			}

			return func(done trace.DriverRepeaterWakeUpDoneInfo) {
				failure = errors.Join(failure, done.Error)
			}
		},
	}))
	select {
	case <-starting:
	case <-d.timedOut:
		t.Fatal("poll did not start")
	}
	d.balancer.forceDiscovery()
	full := d.next("")
	d.close()
	d.waitCanceled(full)

	require.NoError(t, failure)
	require.Equal(t, []string{"tick", "force"}, wakeups)
	require.Equal(t, []string{"init", "tick", "force"}, starts)
	require.Equal(t, starts, finishes)
}

func TestDiscoveryForceCoalesces(t *testing.T) {
	const interval = 2 * time.Second
	// Simulate a slow setup before the first RPC starts.
	clock := make(chan *discoveryTestClock, 1)
	var once sync.Once
	d := newDiscoveryTest(t, interval, "A", config.WithTrace(trace.Driver{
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
	d.wait(250 * time.Millisecond)
	d.clock.Advance(250*time.Millisecond - time.Nanosecond)
	d.balancer.forceDiscovery()
	full := d.next("")

	d.forceConcurrently()
	d.clock.Advance(time.Nanosecond)
	full.reply <- discoveryReply{hash: "C", node: 3}
	d.next("C")
	require.Equal(t, []uint32{3}, activeNodeIDs(d.balancer))
}

func TestDiscoveryForceAfterPublication(t *testing.T) {
	force := make(chan func(), 1)
	d := newDiscoveryTest(t, time.Minute, "", config.WithTrace(trace.Driver{
		OnBalancerUpdate: func(trace.DriverBalancerUpdateStartInfo) func(trace.DriverBalancerUpdateDoneInfo) {
			return func(trace.DriverBalancerUpdateDoneInfo) {
				select {
				case f := <-force:
					f()
				default:
				}
			}
		},
	}))
	force <- d.balancer.forceDiscovery
	d.balancer.forceDiscovery()
	d.next("").reply <- discoveryReply{hash: "A", node: 2}
	d.next("")
	require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
}

func TestDiscoveryForcePreservesBackoff(t *testing.T) {
	const interval = 10 * time.Second
	d := newDiscoveryTest(t, interval, "")
	unavailable := status.Error(codes.Unavailable, "discovery unavailable")

	d.wait(interval)
	d.balancer.forceDiscovery()
	full := d.next("")
	d.forceConcurrently()
	full.reply <- discoveryReply{err: unavailable}

	d.wait(time.Second)
	d.forceConcurrently()
	d.clock.Advance(time.Second)
	d.next("").reply <- discoveryReply{err: unavailable}
	d.wait(2 * time.Second)
	d.forceConcurrently()
	d.clock.Advance(2 * time.Second)
	recovery := d.next("")
	require.Equal(t, []uint32{1}, activeNodeIDs(d.balancer))
	recovery.reply <- discoveryReply{node: 2}

	d.advance(interval - 3*time.Second)
	d.next("").reply <- discoveryReply{err: unavailable}
	d.advance(time.Second)
	d.next("")
	require.Equal(t, []uint32{2}, activeNodeIDs(d.balancer))
}

func TestDiscoveryPollDeadlineKeepsSnapshot(t *testing.T) {
	const interval = 2*time.Minute + 10*time.Second
	deadlines, opt := discoveryDeadlines()
	d := newDiscoveryTest(t, interval, "A", opt)
	unavailable := status.Error(codes.Unavailable, "discovery unavailable")

	d.next("A").reply <- discoveryReply{err: unavailable}
	d.advance(time.Second)
	d.next("").reply <- discoveryReply{hash: "B", node: 2}

	poll := d.next("B")
	state := d.balancer.connections()
	for range 2 {
		d.expire(poll, deadlines, time.Minute)
		poll = d.next("B")
		require.Same(t, state, d.balancer.connections())
	}
	d.expire(poll, deadlines, 9*time.Second)
	full := d.next("")
	require.Same(t, state, d.balancer.connections())
	full.reply <- discoveryReply{hash: "C", node: 3}

	d.next("C").reply <- discoveryReply{err: unavailable}
	d.advance(time.Second)
	d.next("").reply <- discoveryReply{hash: "D", node: 4}
	d.next("D")
	require.Equal(t, []uint32{4}, activeNodeIDs(d.balancer))
}

func TestDiscoveryPollClosesDroppedConnections(t *testing.T) {
	const interval = 4 * time.Second
	d := newDiscoveryTest(t, interval, "A")
	poll := d.next("A")
	dropped := connByNodeID(d.balancer, 1)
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
	require.NotSame(t, dropped.Conn, connByNodeID(d.balancer, 1).Conn)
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
		forceDone := make(chan struct{})
		go func() {
			defer close(forceDone)
			d.forceConcurrently()
		}()
		d.close()
		select {
		case <-forceDone:
		case <-d.timedOut:
			t.Fatal("concurrent Force calls did not finish")
		}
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
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	t.Cleanup(cancel)
	clock := &discoveryTestClock{FakeClock: clockwork.NewFakeClock(), waits: make(chan time.Duration, 16)}
	requests := make(chan discoveryRequest, 1)
	var calls atomic.Uint32
	server := mock.Server(t, mock.WithListEndpoints(func(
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

func (d *discoveryTest) forceConcurrently() {
	var wg sync.WaitGroup
	for range 8 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			d.balancer.forceDiscovery()
		}()
	}
	wg.Wait()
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
