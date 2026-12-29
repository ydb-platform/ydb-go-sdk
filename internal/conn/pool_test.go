package conn

import (
	"context"
	"fmt"
	"net"
	"os"
	"os/exec"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/resolver/manual"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestPool_Get(t *testing.T) {
	t.Run("SharesChannelAcrossEndpointSnapshots", func(t *testing.T) {
		pool := newTestPool(t, &mockConfig{})
		firstEndpoint := endpoint.New("node.example:2135",
			endpoint.WithLocation("first"),
			endpoint.WithLastUpdated(time.Unix(1, 0)),
		)
		secondEndpoint := firstEndpoint.Copy(
			endpoint.WithLocation("second"),
			endpoint.WithLastUpdated(time.Unix(2, 0)),
		)

		first := getTestConn(t, pool, firstEndpoint)
		second := getTestConn(t, pool, secondEndpoint)
		require.NotSame(t, first, second)
		require.Same(t, initTestChannel(t, first), initTestChannel(t, second))
		require.Same(t, firstEndpoint, first.Endpoint())
		require.Same(t, secondEndpoint, second.Endpoint())
	})

	t.Run("SeparatesChannelKeys", func(t *testing.T) {
		pool := newTestPool(t, &mockConfig{})
		e := endpoint.New("node.example:2135", endpoint.WithID(1), endpoint.WithIPV6([]string{"2001:db8::1"}))
		first := getTestConn(t, pool, e)
		channel := initTestChannel(t, first)
		for _, other := range []endpoint.Endpoint{
			endpoint.New("node.example:2135", endpoint.WithID(1), endpoint.WithIPV6([]string{"2001:db8::2"})),
			e.Copy(endpoint.WithID(2)),
			e.Copy(endpoint.WithSslTargetNameOverride("override.example")),
		} {
			second := getTestConn(t, pool, other)
			require.NotSame(t, channel, initTestChannel(t, second))
		}
	})

	t.Run("ReportsChannelConstructionErrorOnRPC", func(t *testing.T) {
		pool := newTestPool(t, &mockConfig{
			grpcDialOpts: []grpc.DialOption{
				grpc.WithTransportCredentials(insecure.NewCredentials()),
				grpc.WithDefaultServiceConfig("{"),
			},
		})

		c := getTestConn(t, pool, endpoint.New("node.example:2135"))
		client := healthpb.NewHealthClient(c)
		var finished []error
		onFinish := grpc.OnFinish(func(err error) { finished = append(finished, err) })
		_, unaryErr := client.Check(t.Context(), &healthpb.HealthCheckRequest{}, onFinish)
		_, streamErr := client.Watch(t.Context(), &healthpb.HealthCheckRequest{}, onFinish)
		require.Equal(t, []error{unaryErr, streamErr}, finished)
		for _, err := range []error{unaryErr, streamErr} {
			require.ErrorContains(t, err, "the provided default service config is invalid")
			require.ErrorContains(t, err, "node.example:2135")
			require.False(t, xerrors.IsRetryableError(err))
			require.False(t, xerrors.IsTransportError(err))
		}

		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		var penalties []error
		ctx = WithPenaltyCallback(ctx, func(err error) { penalties = append(penalties, err) })
		finished = nil
		_, err := client.Check(ctx, &healthpb.HealthCheckRequest{}, onFinish)
		require.ErrorIs(t, err, context.Canceled)
		_, err = client.Watch(ctx, &healthpb.HealthCheckRequest{}, onFinish)
		require.ErrorIs(t, err, context.Canceled)
		_, err = client.Watch(WithoutWrapping(ctx), &healthpb.HealthCheckRequest{}, onFinish)
		require.Equal(t, codes.Canceled, status.Code(err))
		require.Len(t, penalties, 3)
		for _, cause := range penalties {
			require.ErrorContains(t, cause, "the provided default service config is invalid")
		}
		require.Len(t, finished, 3)
		for _, result := range finished {
			require.Equal(t, codes.Canceled, status.Code(result))
		}
		require.Nil(t, c.value.existingChannel())
	})
}

func TestPool_ResolverTargets(t *testing.T) {
	pool := newTestPool(t, &mockConfig{
		grpcDialOpts: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithResolvers(manual.NewBuilderWithScheme("test-resolver")),
		},
	})
	for address, target := range map[string]string{
		"node.example:2135":        "passthrough:///node.example:2135",
		"node.example:ydb":         "passthrough:///node.example:ydb",
		"dns":                      ":///dns",
		"[::1]:2135":               "passthrough:///[::1]:2135",
		"test-resolver:///123":     "test-resolver:///123",
		"unix-abstract:ydb.sock":   "unix-abstract:///ydb.sock",
		"unix:123":                 "unix:///123",
		"dns:///node.example:2135": "dns:///node.example:2135",
	} {
		t.Run(address, func(t *testing.T) {
			c := getTestConn(t, pool, endpoint.New(address))
			require.Equal(t, target, initTestChannel(t, c).CanonicalTarget())
		})
	}
}

func TestPool_DefaultResolver(t *testing.T) {
	const child = "YDB_TEST_DEFAULT_RESOLVER"
	if os.Getenv(child) == "" {
		// SetDefaultScheme changes process-wide gRPC behavior even if the previous scheme is restored.
		cmd := exec.CommandContext(t.Context(), os.Args[0], "-test.run=^"+t.Name()+"$")
		cmd.Env = append(os.Environ(), child+"=1")
		output, err := cmd.CombinedOutput()
		require.NoError(t, err, "%s", output)

		return
	}

	resolver.SetDefaultScheme("test-default")
	pool := newTestPool(t, &mockConfig{
		grpcDialOpts: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithResolvers(manual.NewBuilderWithScheme("test-default")),
		},
	})
	c := getTestConn(t, pool, endpoint.New("node.example:2135"))
	require.Equal(t, "test-default:///node.example:2135", initTestChannel(t, c).CanonicalTarget())
}

func TestPool_DialsOnFirstRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	const address = "node.invalid:ydb"
	dialed := make(chan string, 1)
	var closes atomic.Int32
	pool := newTestPool(t, &mockConfig{
		grpcDialOpts: []grpc.DialOption{
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(_ context.Context, target string) (net.Conn, error) {
				select {
				case dialed <- target:
				default:
				}

				return nil, fmt.Errorf("test dial failure for %s", target)
			}),
		},
		driverTrace: traceChannelCloses(&closes),
	})
	c := getTestConn(t, pool, endpoint.New(address))
	require.Equal(t, state.Offline, c.State())
	require.Nil(t, c.value.existingChannel())
	require.Empty(t, dialed)
	pool.Put(ctx, c)
	require.Equal(t, state.Destroyed, c.State())
	require.Zero(t, closes.Load())

	stale := healthpb.NewHealthClient(c)
	c = getTestConn(t, pool, endpoint.New(address))
	_, err := stale.Check(ctx, &healthpb.HealthCheckRequest{})
	require.True(t, xerrors.IsRetryableError(err))
	require.Empty(t, dialed)

	_, err = healthpb.NewHealthClient(c).Check(WithoutWrapping(ctx), &healthpb.HealthCheckRequest{})
	require.ErrorContains(t, err, "test dial failure")
	require.Equal(t, address, <-dialed)
	require.NotNil(t, c.value.existingChannel())
}

func TestPool_ReleasedBeforeFirstRPC(t *testing.T) {
	ctx := t.Context()
	var streamFinishes []error
	pool := newTestPool(t, &mockConfig{driverTrace: &trace.Driver{
		OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
			streamFinishes = append(streamFinishes, info.Error)
		},
	}})
	c := getTestConn(t, pool, endpoint.New("node:2135"))
	pool.Put(ctx, c)
	stale := healthpb.NewHealthClient(c)

	var finished []error
	onFinish := grpc.OnFinish(func(err error) { finished = append(finished, err) })
	canceled, stop := context.WithCancel(ctx)
	stop()
	_, err := stale.Watch(WithoutWrapping(canceled), &healthpb.HealthCheckRequest{}, onFinish)
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Equal(t, []error{err}, finished)
	require.Equal(t, []error{err}, streamFinishes)
	_, err = stale.Check(canceled, &healthpb.HealthCheckRequest{})
	require.ErrorIs(t, err, context.Canceled)
	expired, cancelDeadline := context.WithTimeout(WithoutWrapping(ctx), 0)
	defer cancelDeadline()
	_, err = stale.Check(expired, &healthpb.HealthCheckRequest{})
	require.ErrorIs(t, err, context.DeadlineExceeded)
	_, err = stale.Watch(expired, &healthpb.HealthCheckRequest{})
	require.Equal(t, codes.DeadlineExceeded, status.Code(err))

	const traceID = "released-before-first-rpc"
	traced := meta.WithTraceID(ctx, traceID)
	_, err = stale.Check(traced, &healthpb.HealthCheckRequest{})
	assert.ErrorContains(t, err, "retryable/Invoke")
	assert.ErrorContains(t, err, traceID)
	_, err = stale.Watch(traced, &healthpb.HealthCheckRequest{})
	assert.ErrorContains(t, err, "retryable/NewStream")
	assert.ErrorContains(t, err, traceID)
	_, err = stale.Watch(WithoutWrapping(ctx), &healthpb.HealthCheckRequest{})
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Nil(t, c.value.existingChannel())
}

func TestPool_CanceledRPCDuringOtherChannelCreation(t *testing.T) {
	ctx, stop := context.WithTimeout(t.Context(), 5*time.Second)
	defer stop()

	creds := newBlockingInfoCredentials()
	pool := newTestPool(t, &mockConfig{grpcDialOpts: []grpc.DialOption{
		grpc.WithTransportCredentials(creds),
	}})
	first := getTestConn(t, pool, endpoint.New("first:2135"))
	second := healthpb.NewHealthClient(getTestConn(t, pool, endpoint.New("second:2135")))
	creds.pauseCreation(t, first)

	canceled, cancel := context.WithCancel(ctx)
	cancel()
	secondDone := make(chan error, 1)
	go func() {
		_, err := second.Check(canceled, &healthpb.HealthCheckRequest{})
		secondDone <- err
	}()
	select {
	case err := <-secondDone:
		require.ErrorIs(t, err, context.Canceled)
	case <-ctx.Done():
		t.Fatal("canceled RPC blocked during creation of another channel")
	}
}

func TestPool_ConcurrentFirstRPCsShareTransport(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var opened atomic.Int32
	pool := newTestPool(t, &mockConfig{
		grpcDialOpts: healthDialOptions(t),
		driverTrace: &trace.Driver{
			OnConnStateChange: func(start trace.DriverConnStateChangeStartInfo) func(trace.DriverConnStateChangeDoneInfo) {
				return func(done trace.DriverConnStateChangeDoneInfo) {
					if start.State.String() == "created" && done.State.String() == "online" {
						opened.Add(1)
					}
				}
			},
		},
	})
	e := endpoint.New("node:2135")
	start := make(chan struct{})
	results := make(chan error, 8)
	for range cap(results) {
		client := healthpb.NewHealthClient(getTestConn(t, pool, e))
		go func() {
			<-start
			_, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
			results <- err
		}()
	}
	close(start)
	for range cap(results) {
		select {
		case err := <-results:
			require.NoError(t, err)
		case <-ctx.Done():
			t.Fatal("concurrent first RPCs did not complete")
		}
	}
	require.EqualValues(t, 1, opened.Load())
}

func TestPool_ConnectionTTL(t *testing.T) {
	const ttl = 50 * time.Millisecond

	dialOpts := healthDialOptions(t)

	t.Run("IdlesAndReusesChannel", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		pool := newTestPool(t, &mockConfig{
			connectionTTL: ttl,
			grpcDialOpts:  append(dialOpts, grpc.WithIdleTimeout(0)),
		})

		e := endpoint.New("passthrough:///idle")
		c := getTestConn(t, pool, e)
		client := healthpb.NewHealthClient(c)

		streamCtx, stopStream := context.WithCancel(ctx)
		defer stopStream()
		stream, err := client.Watch(streamCtx, &healthpb.HealthCheckRequest{})
		require.NoError(t, err)
		_, err = stream.Recv()
		require.NoError(t, err)
		channel := c.value.existingChannel()
		require.Never(t, func() bool {
			return channel.GetState() != connectivity.Ready
		}, 3*ttl, time.Millisecond)

		stopStream()
		require.Eventually(t, func() bool {
			return channel.GetState() == connectivity.Idle
		}, time.Second, time.Millisecond)

		other := getTestConn(t, pool, e)
		_, err = healthpb.NewHealthClient(other).Check(ctx, &healthpb.HealthCheckRequest{})
		require.NoError(t, err)
		require.Same(t, channel, other.value.existingChannel())

		pool.Put(ctx, c)
		pool.Put(ctx, other)
		require.Equal(t, connectivity.Shutdown, channel.GetState())
	})

	t.Run("ZeroPreservesConfiguredIdleTimeout", func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		pool := newTestPool(t, &mockConfig{
			grpcDialOpts: append(dialOpts, grpc.WithIdleTimeout(ttl)),
		})

		c := getTestConn(t, pool, endpoint.New("passthrough:///no-idle-timeout"))
		_, err := healthpb.NewHealthClient(c).Check(ctx, &healthpb.HealthCheckRequest{})
		require.NoError(t, err)
		require.Eventually(t, func() bool {
			return c.value.existingChannel().GetState() == connectivity.Idle
		}, time.Second, time.Millisecond)
	})
}

func TestPool_ClosesChannelWithOpeningEndpoint(t *testing.T) {
	for _, closeBy := range []string{"Put", "RemoveRef"} {
		t.Run(closeBy, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()

			var opened atomic.Value
			var closed trace.EndpointInfo
			pool := newTestPool(t, &mockConfig{
				grpcDialOpts: healthDialOptions(t),
				driverTrace: &trace.Driver{
					OnConnStateChange: func(info trace.DriverConnStateChangeStartInfo) func(trace.DriverConnStateChangeDoneInfo) {
						if info.State == state.Created {
							opened.Store(info.Endpoint)
						}

						return nil
					},
					OnConnClose: func(info trace.DriverConnCloseStartInfo) func(trace.DriverConnCloseDoneInfo) {
						closed = info.Endpoint

						return nil
					},
				},
			})

			east := endpoint.New("node:2135", endpoint.WithLocation("east"))
			west := east.Copy(endpoint.WithLocation("west"))
			eastConn := getTestConn(t, pool, east)
			westConn := getTestConn(t, pool, west)
			_, err := healthpb.NewHealthClient(westConn).Check(ctx, &healthpb.HealthCheckRequest{})
			require.NoError(t, err)
			require.Same(t, west, opened.Load())

			if closeBy == "Put" {
				pool.Put(ctx, westConn)
				require.Nil(t, closed)
				pool.Put(ctx, eastConn)
			} else {
				require.NoError(t, pool.RemoveRef(ctx))
			}
			require.Same(t, west, closed)
		})
	}
}

func TestPool_PutClosesChannelAfterLastReference(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	var closes atomic.Int32
	pool := newTestPool(t, &mockConfig{
		grpcDialOpts: healthDialOptions(t),
		driverTrace:  traceChannelCloses(&closes),
	})

	e := endpoint.New("node:2135")
	first := getTestConn(t, pool, e)
	second := getTestConn(t, pool, e.Copy(endpoint.WithLocation("new-location")))
	stream, err := healthpb.NewHealthClient(first).Watch(WithoutWrapping(ctx), &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)
	channel := first.value.existingChannel()

	pool.Put(ctx, first)
	require.Zero(t, closes.Load())
	_, err = healthpb.NewHealthClient(second).Check(ctx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)

	pool.Put(ctx, second)
	require.Equal(t, connectivity.Shutdown, channel.GetState())
	require.EqualValues(t, 1, closes.Load())
	_, err = stream.Recv()
	require.Error(t, err)
	require.NoError(t, ctx.Err())

	replacement := getTestConn(t, pool, e)
	require.NotSame(t, first.value, replacement.value)
	_, err = healthpb.NewHealthClient(second).Check(ctx, &healthpb.HealthCheckRequest{})
	require.Error(t, err)
	pool.Put(ctx, second)
	require.Nil(t, replacement.value.existingChannel())
	require.Equal(t, state.Offline, replacement.State())
	require.EqualValues(t, 1, closes.Load())
}

func TestPool_PutClosesOutsidePoolMutex(t *testing.T) {
	ctx := t.Context()
	closeStarted := make(chan struct{})
	closeContinue := make(chan struct{})
	blockClose := sync.OnceFunc(func() {
		close(closeStarted)
		<-closeContinue
	})
	pool := newTestPool(t, &mockConfig{driverTrace: &trace.Driver{
		OnConnClose: func(trace.DriverConnCloseStartInfo) func(trace.DriverConnCloseDoneInfo) {
			blockClose()

			return nil
		},
	}})
	unblockClose := sync.OnceFunc(func() { close(closeContinue) })
	defer unblockClose()

	e := endpoint.New("slow-close:2135")
	first := getTestConn(t, pool, e)
	channel := initTestChannel(t, first)
	putDone := make(chan struct{})
	go func() {
		defer close(putDone)
		pool.Put(ctx, first)
	}()

	select {
	case <-closeStarted:
	case <-time.After(2 * time.Second):
		t.Fatal("Put did not reach channel close")
	}

	type result struct {
		conn *Conn
		err  error
	}
	got := make(chan result, 1)
	go func() {
		c, err := pool.Get(e)
		got <- result{conn: c, err: err}
	}()
	select {
	case next := <-got:
		require.NoError(t, next.err)
		require.NotSame(t, first.value, next.conn.value)
	case <-time.After(2 * time.Second):
		t.Fatal("Get blocked while Put was closing the channel")
	}

	unblockClose()
	select {
	case <-putDone:
	case <-time.After(2 * time.Second):
		t.Fatal("Put did not finish")
	}
	require.Equal(t, connectivity.Shutdown, channel.GetState())
}

func TestPool_ConcurrentGetPut(t *testing.T) {
	pool := newTestPool(t, &mockConfig{})
	e := endpoint.New("node:2135")

	var wg sync.WaitGroup
	for range 16 {
		wg.Add(1)
		go func() {
			defer wg.Done()
			for range 64 {
				c, err := pool.Get(e)
				if !assert.NoError(t, err) {
					return
				}
				assert.Equal(t, state.Offline, c.State())
				pool.Put(t.Context(), c)
			}
		}()
	}
	wg.Wait()

	require.Empty(t, pool.conns)
}

func TestPool_ConcurrentFirstUseAndPut(t *testing.T) {
	creds := newBlockingInfoCredentials()
	var closes atomic.Int32
	pool := newTestPool(t, &mockConfig{
		grpcDialOpts: []grpc.DialOption{grpc.WithTransportCredentials(creds)},
		driverTrace:  traceChannelCloses(&closes),
	})
	c := getTestConn(t, pool, endpoint.New("node:2135"))
	resume := creds.pauseCreation(t, c)

	putDone := make(chan struct{})
	go func() {
		defer close(putDone)
		pool.Put(t.Context(), c)
	}()
	require.Eventually(t, func() bool { return !c.inPool() }, time.Second, time.Millisecond)
	resume()
	<-putDone

	require.Equal(t, connectivity.Shutdown, c.value.existingChannel().GetState())
	require.EqualValues(t, 1, closes.Load())
}

func TestPool_RemoveRef(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t, &mockConfig{})
	first := getTestConn(t, pool, endpoint.New("node1:2135"))
	second := getTestConn(t, pool, endpoint.New("node2:2135"))
	unused := getTestConn(t, pool, endpoint.New("node3:2135"))
	firstChannel := initTestChannel(t, first)
	secondChannel := initTestChannel(t, second)

	require.NoError(t, pool.AddRef(ctx))
	require.NoError(t, pool.RemoveRef(ctx))
	require.Equal(t, connectivity.Idle, firstChannel.GetState())
	require.Equal(t, connectivity.Idle, secondChannel.GetState())

	require.NoError(t, pool.RemoveRef(ctx))
	require.Equal(t, connectivity.Shutdown, firstChannel.GetState())
	require.Equal(t, connectivity.Shutdown, secondChannel.GetState())
	require.Equal(t, state.Destroyed, unused.State())
	require.Nil(t, unused.value.existingChannel())
	require.ErrorIs(t, pool.AddRef(ctx), ErrClosedPool)
	c, err := pool.Get(first.Endpoint())
	require.ErrorIs(t, err, ErrClosedPool)
	require.Nil(t, c)
	pool.Put(ctx, first)
	pool.Put(ctx, nil)
}

func TestPool_RemoveRefReturnsCloseErrors(t *testing.T) {
	pool := newTestPool(t, &mockConfig{})
	closed := getTestConn(t, pool, endpoint.New("closed:2135"))
	open := getTestConn(t, pool, endpoint.New("open:2135"))
	require.NoError(t, initTestChannel(t, closed).Close())
	openChannel := initTestChannel(t, open)

	err := pool.RemoveRef(t.Context())
	require.ErrorContains(t, err, "connection pool close failed")
	require.Equal(t, codes.Canceled, status.Code(err))
	require.Equal(t, connectivity.Shutdown, openChannel.GetState())
}

func TestPool_ConcurrentGetAndRemoveRef(t *testing.T) {
	ctx := t.Context()
	pool := newTestPool(t, &mockConfig{})
	e := endpoint.New("node:2135")

	var wg sync.WaitGroup
	wg.Add(2)
	go func() {
		defer wg.Done()
		for range 128 {
			c, err := pool.Get(e)
			if err != nil {
				assert.ErrorIs(t, err, ErrClosedPool)

				return
			}
			pool.Put(ctx, c)
		}
	}()
	go func() {
		defer wg.Done()
		assert.NoError(t, pool.RemoveRef(ctx))
	}()
	wg.Wait()

	c, err := pool.Get(e)
	require.ErrorIs(t, err, ErrClosedPool)
	require.Nil(t, c)
}

type blockingInfoCredentials struct {
	credentials.TransportCredentials

	called  atomic.Bool
	started chan struct{}
	resume  chan struct{}
}

func newBlockingInfoCredentials() *blockingInfoCredentials {
	return &blockingInfoCredentials{
		TransportCredentials: insecure.NewCredentials(),
		started:              make(chan struct{}),
		resume:               make(chan struct{}),
	}
}

func (c *blockingInfoCredentials) pauseCreation(t *testing.T, conn *Conn) func() {
	t.Helper()

	done := make(chan error, 1)
	go func() {
		_, err := conn.getOrCreateChannel()
		done <- err
	}()
	resume := sync.OnceFunc(func() {
		close(c.resume)
		require.NoError(t, <-done)
	})
	t.Cleanup(resume)

	select {
	case <-c.started:
	case <-time.After(5 * time.Second):
		t.Fatal("channel creation did not start")
	}

	return resume
}

func (c *blockingInfoCredentials) Info() credentials.ProtocolInfo {
	if !c.called.Swap(true) {
		close(c.started)
		<-c.resume
	}

	return c.TransportCredentials.Info()
}

type mockConfig struct {
	connectionTTL time.Duration
	driverTrace   *trace.Driver
	grpcDialOpts  []grpc.DialOption
}

func (m *mockConfig) ConnectionTTL() time.Duration {
	return m.connectionTTL
}

func (m *mockConfig) Trace() *trace.Driver {
	if m.driverTrace == nil {
		return &trace.Driver{}
	}

	return m.driverTrace
}

func (m *mockConfig) GrpcDialOptions() []grpc.DialOption {
	return m.grpcDialOpts
}

func newTestPool(t testing.TB, config *mockConfig) *Pool {
	t.Helper()

	if len(config.grpcDialOpts) == 0 {
		config.grpcDialOpts = []grpc.DialOption{grpc.WithTransportCredentials(insecure.NewCredentials())}
	}
	p := NewPool(t.Context(), config)
	t.Cleanup(func() { require.NoError(t, p.RemoveRef(context.Background())) })

	return p
}

func getTestConn(t testing.TB, p *Pool, e endpoint.Endpoint) *Conn {
	t.Helper()

	c, err := p.Get(e)
	require.NoError(t, err)

	return c
}

func initTestChannel(t *testing.T, c *Conn) *grpc.ClientConn {
	t.Helper()

	cc, err := c.getOrCreateChannel()
	require.NoError(t, err)

	return cc
}

func traceChannelCloses(closes *atomic.Int32) *trace.Driver {
	return &trace.Driver{
		OnConnClose: func(trace.DriverConnCloseStartInfo) func(trace.DriverConnCloseDoneInfo) {
			closes.Add(1)

			return nil
		},
	}
}

func healthDialOptions(t *testing.T) []grpc.DialOption {
	t.Helper()
	listener := bufconn.Listen(1 << 20)
	server := grpc.NewServer()
	healthpb.RegisterHealthServer(server, health.NewServer())
	t.Cleanup(server.Stop)
	t.Cleanup(func() { _ = listener.Close() })
	go func() { _ = server.Serve(listener) }()

	return []grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
			return listener.DialContext(ctx)
		}),
	}
}
