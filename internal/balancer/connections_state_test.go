package balancer

import (
	"context"
	"errors"
	"math"
	"net"
	"strconv"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func TestConnectionsStatePolicyGroups(t *testing.T) {
	connections := []*balancerConn{
		testBalancerConn(t, endpoint.New("local", endpoint.WithID(1), endpoint.WithLocation("local")), false),
		testBalancerConn(t, endpoint.New("remote", endpoint.WithID(2), endpoint.WithLocation("remote")), false),
	}
	p := policy.Prefer(
		policy.Policy{}, "LocalDC",
		func(info policy.Info, candidate endpoint.Info) bool {
			return candidate.Location() == info.SelfLocation
		},
	)
	b := &Balancer{policy: p}
	s := b.newConnectionsStateWithPolicy(connections, policy.Info{SelfLocation: "local"})

	require.Equal(t, []policy.EndpointPriority{
		{Key: connections[0].Endpoint().Key()},
		{Key: connections[1].Endpoint().Key(), Excluded: true},
	}, connectionPriorities(s.All()))
}

func TestConnectionsStateKeepsActiveDuplicate(t *testing.T) {
	e := endpoint.New("node", endpoint.WithID(1))
	active := testBalancerConn(t, e, false)
	overflow := testBalancerConn(t, e, false)
	overflow.priority.Excluded = true

	s := makeConnectionsState([]*balancerConn{active, overflow})
	require.Same(t, active, s.byKey(e.Key()))
	require.Same(t, active, s.connByNodeID[1])
	require.Same(t, active, s.Next())
}

func TestConnectionsStateByNodeID(t *testing.T) {
	connections := []*balancerConn{
		testBalancerConn(t, endpoint.New("zero"), false),
		testBalancerConn(t, endpoint.New("ten", endpoint.WithID(10)), false),
	}
	s := makeConnectionsState(connections)
	require.Equal(t, map[uint32]*balancerConn{0: connections[0], 10: connections[1]}, s.connByNodeID)
}

func TestConnectionsStatePinUsesDiscoveryOrder(t *testing.T) {
	ctx := t.Context()
	cfg := config.New(config.WithBalancer(policy.WithMaxConnections(policy.Policy{}, 2)))
	balancer := newTestBalancer(t, cfg)
	balancer.shuffle = noShuffle
	a := endpoint.New("node-a:2135", endpoint.WithID(1))
	b := endpoint.New("node-b:2135", endpoint.WithID(1))
	c := endpoint.New("node-c:2135", endpoint.WithID(2))
	pin := endpoint.WithNodeID(ctx, a.NodeID(), endpoint.WithFallback(false))

	require.NoError(t, balancer.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{a, c, b}, ""))
	balancer.connections().intN = func(int) int { return 0 }
	selected, err := balancer.nextConn(pin)
	require.NoError(t, err)
	require.Equal(t, b.Key(), selected.Endpoint().Key())
	require.NotContains(t, balancer.connections().snapshot.Load().active, selected)

	require.True(t, balancer.markBanned(selected))
	_, err = balancer.nextConn(pin)
	require.ErrorIs(t, err, ErrNoEndpoints)
	active, err := balancer.nextConn(ctx)
	require.NoError(t, err)
	require.Equal(t, a.Key(), active.Endpoint().Key())

	require.NoError(t, balancer.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{b, c, a}, ""))
	selected, err = balancer.nextConn(pin)
	require.NoError(t, err)
	require.Equal(t, a.Key(), selected.Endpoint().Key())
}

func TestConnectionsStateAcrossDiscoveryUpdates(t *testing.T) {
	ctx := context.WithoutCancel(t.Context())
	cfg := config.New(config.WithSecure(false))
	balancer := newTestBalancer(t, cfg)

	a := endpoint.New("node-a:2135", endpoint.WithID(1))
	b := endpoint.New("node-b:2135", endpoint.WithID(2))
	c := endpoint.New("node-c:2135", endpoint.WithID(3))
	pinC := endpoint.WithNodeID(ctx, c.NodeID(), endpoint.WithFallback(false))
	update := func(endpoints ...endpoint.Endpoint) {
		t.Helper()
		require.NoError(t, balancer.applyDiscoveredEndpoints(ctx, endpoints, ""))
		require.Len(t, balancer.connections().All(), len(endpoints))
		selected, err := balancer.nextConn(ctx)
		if len(endpoints) == 0 {
			require.ErrorIs(t, err, ErrNoEndpoints)
			require.Nil(t, selected)

			return
		}
		require.NoError(t, err)
		require.Contains(t, endpoints, selected.Endpoint())
	}

	update(a, b, c)
	original, err := balancer.nextConn(pinC)
	require.NoError(t, err)
	require.Equal(t, c.Key(), original.Endpoint().Key())

	update(a, b, c)
	require.NotEqual(t, state.Destroyed, original.State())

	update(a, b)
	require.Equal(t, state.Destroyed, original.State())
	_, err = balancer.nextConn(pinC)
	require.ErrorIs(t, err, ErrNoEndpoints)

	update(a, b)
	update(a, b, c)
	returned, err := balancer.nextConn(pinC)
	require.NoError(t, err)
	require.Equal(t, c.Key(), returned.Endpoint().Key())
	require.NotEqual(t, state.Destroyed, returned.State())

	update()
	require.Equal(t, state.Destroyed, returned.State())
	update()
}

func TestDiscoveryRetainsActivePinnedStream(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	lis := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer()
	healthServer := health.NewServer()
	healthpb.RegisterHealthServer(server, healthServer)
	go func() { _ = server.Serve(lis) }()
	t.Cleanup(server.Stop)

	p := policy.WithMaxConnections(policy.Policy{}, 2)
	cfg := config.New(
		config.WithBalancer(p),
		config.WithGrpcOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		),
	)
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle

	node1 := endpoint.New("node1:2135", endpoint.WithID(1))
	node2 := endpoint.New("node2:2135", endpoint.WithID(2))
	node3 := endpoint.New("node3:2135", endpoint.WithID(3))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{node1, node3, node2}, ""))

	streamCtx, stopStream := context.WithCancel(endpoint.WithNodeID(ctx, 2, endpoint.WithFallback(false)))
	defer stopStream()
	stream, err := healthpb.NewHealthClient(b).Watch(streamCtx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	status, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_SERVING, status.GetStatus())

	original := b.connections().connByNodeID[2]
	require.EqualValues(t, 1, original.InFlight.Load())
	require.NotContains(t, b.connections().snapshot.Load().active, original)
	require.EqualValues(t, 1, b.inFlight.Load())

	updatedAt := node2.LastUpdated().Add(time.Minute)
	refreshed := []endpoint.Endpoint{
		node1, node3, node2.Copy(endpoint.WithLastUpdated(updatedAt), endpoint.WithLoadFactor(0.5)),
	}
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, refreshed, ""))

	next := b.connections().connByNodeID[2]
	require.NotNil(t, next)
	require.NotSame(t, original.Conn, next.Conn)
	require.Same(t, original.InFlight, next.InFlight)
	require.Equal(t, updatedAt, next.Endpoint().LastUpdated())
	require.Equal(t, float32(0.5), next.Endpoint().LoadFactor())
	require.Zero(t, original.Endpoint().LoadFactor())
	require.EqualValues(t, 1, next.InFlight.Load())
	require.NotContains(t, b.connections().snapshot.Load().active, next)
	require.Contains(t, []uint32{1, 3}, b.connections().Next().Endpoint().NodeID())

	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	status, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_NOT_SERVING, status.GetStatus())

	stopStream()
	require.Eventually(t, func() bool {
		return next.InFlight.Load() == 0 && b.inFlight.Load() == 0
	}, time.Second, time.Millisecond)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, refreshed, ""))
	require.Same(t, original.InFlight, b.connections().connByNodeID[2].InFlight)
}

func TestBalancersShareConnectionLoadAndKeepBansLocal(t *testing.T) {
	ctx := context.WithoutCancel(t.Context())
	cfg := config.New(config.WithSecure(false))
	pool := conn.NewPool(ctx, cfg)
	first := newBalancer(cfg, pool)
	second := newBalancer(cfg, pool)
	t.Cleanup(func() {
		require.NoError(t, first.Close(ctx))
		require.NoError(t, second.Close(ctx))
		require.NoError(t, pool.RemoveRef(ctx))
	})

	busy := endpoint.New("busy:2135", endpoint.WithID(1))
	idle := endpoint.New("idle:2135", endpoint.WithID(2))
	endpoints := []endpoint.Endpoint{busy, idle}
	require.NoError(t, first.applyDiscoveredEndpoints(ctx, endpoints, ""))
	require.NoError(t, second.applyDiscoveredEndpoints(ctx, endpoints, ""))
	second.connections().intN = func(int) int { return 0 }
	other := second.connections().connByNodeID[busy.NodeID()]
	selected, err := second.nextConn(ctx)
	require.NoError(t, err)
	require.Same(t, other, selected)

	pinned := endpoint.WithNodeID(ctx, busy.NodeID(), endpoint.WithFallback(false))
	old, err := first.acquireConn(pinned)
	require.NoError(t, err)
	defer first.releaseConn(old)
	selected, err = second.nextConn(ctx)
	require.NoError(t, err)
	require.Equal(t, idle.Key(), selected.Endpoint().Key())

	first.ban(ctx, old, errors.New("RPC failed"))
	require.True(t, old.banned.Load())
	require.False(t, other.banned.Load())

	require.NoError(t, first.applyDiscoveredEndpoints(ctx, endpoints, ""))
	current := first.connections().connByNodeID[busy.NodeID()]
	require.False(t, current.banned.Load())
	first.ban(ctx, old, errors.New("old RPC failed after discovery"))
	require.True(t, current.banned.Load())
	require.False(t, other.banned.Load())

	require.NoError(t, first.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{idle}, ""))
	require.Nil(t, first.connections().connByNodeID[busy.NodeID()])
	require.NotEqual(t, state.Destroyed, old.State())
	require.NoError(t, first.applyDiscoveredEndpoints(ctx, endpoints, ""))
	rejoined := first.connections().connByNodeID[busy.NodeID()]
	require.EqualValues(t, 1, rejoined.InFlight.Load())
	first.ban(ctx, old, errors.New("old RPC failed after endpoint rejoined"))
	require.False(t, rejoined.banned.Load())
	require.False(t, other.banned.Load())
}

func TestAdaptiveConnectionsUseLocalLoadWithSharedPool(t *testing.T) {
	ctx := t.Context()
	p := policy.Prefer(policy.WithMaxConnections(policy.Policy{}, -1), "Eligible",
		func(_ policy.Info, candidate endpoint.Info) bool { return candidate.NodeID() != 4 },
	)
	cfg := config.New(config.WithBalancer(p))
	pool := conn.NewPool(ctx, cfg)
	first, second := newBalancer(cfg, pool), newBalancer(cfg, pool)
	defer func() {
		require.NoError(t, first.Close(ctx))
		require.NoError(t, second.Close(ctx))
		require.NoError(t, pool.RemoveRef(ctx))
	}()
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	for _, b := range []*Balancer{first, second} {
		b.shuffle = noShuffle
		require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
		require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))
	}

	busy := endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false))
	for range 49 {
		cc, err := first.acquireConn(busy)
		require.NoError(t, err)
		defer first.releaseConn(cc)
	}
	require.EqualValues(t, 49, second.connections().connByNodeID[1].InFlight.Load())
	require.Zero(t, second.inFlight.Load())

	selected, err := second.acquireConn(ctx)
	require.NoError(t, err)
	defer second.releaseConn(selected)
	require.EqualValues(t, 2, selected.NodeID(), "P2C should see load from the other balancer")
	require.Len(t, activeNodeIDs(second), 2)

	pinned := endpoint.WithNodeID(ctx, 4, endpoint.WithFallback(false))
	selected, err = first.acquireConn(pinned)
	require.NoError(t, err)
	defer first.releaseConn(selected)
	require.EqualValues(t, 4, selected.NodeID())
	require.ElementsMatch(t, []uint32{1, 2, 3}, activeNodeIDs(first))
	require.Len(t, activeNodeIDs(second), 2)
}

func TestConnectionsStateSelectsRandomEndpointFromBestPriority(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	s := makeConnectionsState([]*balancerConn{first, second})
	s.intN = func(n int) int { return n - 1 }

	selected := s.Next()
	require.Same(t, second, selected)
}

func TestConnectionsStateUsesBestHealthyPriority(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	second.InFlight.Store(100)
	first.priority.Priority = 2
	second.priority.Priority = 1
	s := makeConnectionsState([]*balancerConn{first, second})

	selected := s.Next()
	require.Same(t, second, selected)
}

func TestConnectionsStatePessimizationPromotesNextPriority(t *testing.T) {
	local := electorConnection(t, "local", 1, false)
	remote := electorConnection(t, "remote", 2, false)
	local.InFlight.Store(100)
	remote.priority.Priority = 1
	s := makeConnectionsState([]*balancerConn{local, remote})
	selected := s.Next()
	require.Same(t, local, selected)

	local.banned.Store(true)
	(&Balancer{shuffle: noShuffle}).refreshActiveSet(s, *s.snapshot.Load())
	selected = s.Next()

	require.Same(t, remote, selected)
}

func TestConnectionsStateNeverSelectsExcludedEndpoint(t *testing.T) {
	preferred := electorConnection(t, "preferred", 1, true)
	excluded := electorConnection(t, "excluded", 2, false)
	preferred.InFlight.Store(100)
	excluded.priority.Excluded = true
	s := makeConnectionsState([]*balancerConn{preferred, excluded})

	selected := s.Next()
	require.Same(t, preferred, selected)
}

func TestConnectionsStateReturnsEmptyWhenEveryEndpointIsExcluded(t *testing.T) {
	excluded := electorConnection(t, "excluded", 1, false)
	excluded.priority.Excluded = true
	s := makeConnectionsState([]*balancerConn{excluded})

	selected := s.Next()
	require.Nil(t, selected)
}

func TestConnectionsStatePessimizeAndLastResort(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	s := makeConnectionsState([]*balancerConn{first, second})

	s.intN = func(int) int { return 0 }

	b := &Balancer{shuffle: noShuffle}
	first.banned.Store(true)
	b.refreshActiveSet(s, *s.snapshot.Load())
	require.Same(t, second, s.Next())
	require.Equal(t, []*balancerConn{second}, s.snapshot.Load().active)

	second.banned.Store(true)
	b.refreshActiveSet(s, *s.snapshot.Load())
	require.Empty(t, s.snapshot.Load().active)
	require.Same(t, first, s.Next())
	first.InFlight.Store(1)
	require.Same(t, second, s.Next())
}

func TestConnectionsStateRefreshRestoresUnbannedConnection(t *testing.T) {
	preferred := electorConnection(t, "preferred", 1, true)
	fallback := electorConnection(t, "fallback", 2, false)
	fallback.priority.Priority = 1
	s := makeConnectionsState([]*balancerConn{preferred, fallback})

	selected := s.Next()
	require.Same(t, fallback, selected)

	preferred.banned.Store(false)
	(&Balancer{shuffle: noShuffle}).refreshActiveSet(s, *s.snapshot.Load())
	selected = s.Next()
	require.Same(t, preferred, selected)
}

func TestConnectionsStateUsesOneWrapperForDuplicateKeys(t *testing.T) {
	first := electorConnection(t, "duplicate", 1, false)
	preferred := electorConnection(t, "duplicate", 1, false)
	last := electorConnection(t, "duplicate", 1, false)
	last.priority.Priority = 2
	fallback := electorConnection(t, "fallback", 2, false)
	fallback.priority.Priority = 1
	s := makeConnectionsState([]*balancerConn{first, preferred, last, fallback})

	require.Len(t, s.snapshot.Load().rpcCandidates, 1)
	require.Same(t, preferred, s.Next())

	b := &Balancer{shuffle: noShuffle}
	preferred.banned.Store(true)
	b.refreshActiveSet(s, *s.snapshot.Load())
	require.Same(t, fallback, s.Next())

	fallback.banned.Store(true)
	b.refreshActiveSet(s, *s.snapshot.Load())
	require.ElementsMatch(t, []*balancerConn{preferred, fallback}, s.snapshot.Load().rpcCandidates)
}

func TestConnectionsStateEmpty(t *testing.T) {
	var zero connectionsState
	selected := zero.Next()
	require.Nil(t, selected)

	empty := makeConnectionsState(nil)
	selected = empty.Next()
	require.Nil(t, selected)
	require.NotNil(t, empty.snapshot.Load())
}

func TestConnectionsStateBannedPriorityDoesNotCollideWithHealthyMaxPriority(t *testing.T) {
	healthy := electorConnection(t, "healthy", 1, false)
	banned := electorConnection(t, "banned", 2, true)
	healthy.priority.Priority = math.MaxUint64
	s := makeConnectionsState([]*balancerConn{healthy, banned})

	selected := s.Next()
	require.Same(t, healthy, selected)

	healthy.banned.Store(true)
	(&Balancer{shuffle: noShuffle}).refreshActiveSet(s, *s.snapshot.Load())
	snapshot := s.snapshot.Load()
	require.Empty(t, snapshot.active)
	require.ElementsMatch(t, []*balancerConn{healthy, banned}, snapshot.rpcCandidates)
}

func TestConnectionsStateChoosesLessBusyConnection(t *testing.T) {
	tests := []struct {
		name   string
		first  int
		second int
		loads  [3]int64
		want   int
	}{
		{"second wins", 0, 0, [3]int64{10, 2, 5}, 1},
		{"first wins", 1, 0, [3]int64{10, 2, 5}, 1},
		{"skip first index", 0, 1, [3]int64{10, 20, 1}, 2},
		{"last first index", 2, 1, [3]int64{10, 1, 5}, 1},
		{"tie keeps first zero", 0, 0, [3]int64{5, 5, 5}, 0},
		{"tie keeps first middle", 1, 0, [3]int64{5, 5, 5}, 1},
		{"tie keeps first last", 2, 0, [3]int64{5, 5, 5}, 2},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			connections := make([]*balancerConn, 3)
			for i := range connections {
				c := electorConnection(t, "node", uint32(i+1), false)
				c.InFlight.Store(test.loads[i])
				connections[i] = c
			}
			rand := &electorDrawsRand{t: t, draws: []int{test.first, test.second}, limits: []int{3, 2}}
			s := makeConnectionsState(connections)
			s.intN = rand.Int
			selected := s.Next()
			require.Same(t, connections[test.want], selected)
			require.Equal(t, 2, rand.calls)
		})
	}
}

func TestConnectionsStateReadsCurrentLoadWithoutRefresh(t *testing.T) {
	first := electorConnection(t, "first", 1, false)
	second := electorConnection(t, "second", 2, false)
	first.InFlight.Store(10)
	s := makeConnectionsState([]*balancerConn{first, second})
	selected := s.Next()
	require.Same(t, second, selected)
	first.InFlight.Store(0)
	second.InFlight.Store(10)
	selected = s.Next()
	require.Same(t, first, selected)
}

func TestConnectionsStateConcurrentSelectionsAvoidBusyConnection(t *testing.T) {
	const workers = 16
	connections := []*balancerConn{
		electorConnection(t, "first", 1, false),
		electorConnection(t, "second", 2, false),
	}
	s := makeConnectionsState(connections)
	for busy := range connections {
		t.Run(strconv.Itoa(busy), func(t *testing.T) {
			idle := 1 - busy
			connections[busy].InFlight.Store(2 * workers)
			connections[idle].InFlight.Store(0)
			results := make(chan *balancerConn, workers)
			release := make(chan struct{})
			var wg sync.WaitGroup
			for range workers {
				wg.Add(1)
				go func() {
					defer wg.Done()
					connection := s.Next()
					c := connection
					if c != nil {
						c.InFlight.Add(1)
					}
					results <- connection
					<-release
					if c != nil {
						c.InFlight.Add(-1)
					}
				}()
			}
			selected := make([]*balancerConn, workers)
			for i := range selected {
				selected[i] = <-results
			}
			heldBusy, heldIdle := connections[busy].InFlight.Load(), connections[idle].InFlight.Load()
			close(release)
			wg.Wait()

			for _, result := range selected {
				require.Same(t, connections[idle], result)
			}
			require.EqualValues(t, 2*workers, heldBusy)
			require.EqualValues(t, workers, heldIdle)
			require.EqualValues(t, 2*workers, connections[busy].InFlight.Load())
			require.Zero(t, connections[idle].InFlight.Load())
		})
	}
}

func TestConnectionsStateSingleCandidateNeedsNoRandomDraw(t *testing.T) {
	connection := electorConnection(t, "single", 1, false)
	rand := &electorDrawsRand{t: t}
	s := makeConnectionsState([]*balancerConn{connection})
	s.intN = rand.Int
	selected := s.Next()
	require.Same(t, connection, selected)
}

// cpu: Apple M3 Pro; go1.27.0 darwin/arm64; GOMAXPROCS=4.
// Measured with P2C on master 6b54e06b2, before rebase onto 800f7098.
// Median of five runs, one second per case.
//
//	GOTOOLCHAIN=go1.27.0 go test -run '^$' -bench '^BenchmarkEndpointElector$' \
//	  -benchmem -benchtime=1s -count=5 -cpu=4 ./internal/balancer
//
// BenchmarkEndpointElector/Equal/1/Serial-4              1.138 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/1/Parallel-4            0.498 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1/Serial-4             1.142 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1/Parallel-4           0.506 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/2/Serial-4             19.150 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/2/Parallel-4          240.300 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/2/Serial-4            19.180 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/2/Parallel-4         245.100 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/9/Serial-4             20.650 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/9/Parallel-4          247.700 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/9/Serial-4            20.690 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/9/Parallel-4         242.900 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/1000/Serial-4          22.120 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Equal/1000/Parallel-4       250.000 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1000/Serial-4         22.060 ns/op     0 B/op   0 allocs/op
// BenchmarkEndpointElector/Skewed/1000/Parallel-4      250.900 ns/op     0 B/op   0 allocs/op
//
// Fixed loads measure selection cost, not RPC latency.
func BenchmarkEndpointElector(b *testing.B) {
	for _, size := range []int{1, 2, 9, 1000} {
		for _, skewed := range []bool{false, true} {
			name := "Equal"
			if skewed {
				name = "Skewed"
			}
			for _, parallel := range []bool{false, true} {
				mode := "Serial"
				if parallel {
					mode = "Parallel"
				}
				b.Run(name+"/"+strconv.Itoa(size)+"/"+mode, func(b *testing.B) {
					connections := make([]*balancerConn, size)
					for i := range connections {
						c := electorConnection(b, "node", uint32(i+1), false)
						if skewed {
							c.InFlight.Store(int64(i % 8))
						}
						connections[i] = c
					}
					s := makeConnectionsState(connections)
					b.ReportAllocs()
					b.ResetTimer()
					if parallel {
						b.RunParallel(func(pb *testing.PB) {
							for pb.Next() {
								if s.Next() == nil {
									b.Error("no candidate")
								}
							}
						})
					} else {
						for range b.N {
							if s.Next() == nil {
								b.Fatal("no candidate")
							}
						}
					}
				})
			}
		}
	}
}

func testBalancerConn(t testing.TB, e endpoint.Endpoint, banned bool) *balancerConn {
	t.Helper()

	ctx := context.WithoutCancel(t.Context())
	pool := conn.NewPool(ctx, config.New(config.WithSecure(false)))
	t.Cleanup(func() { require.NoError(t, pool.RemoveRef(ctx)) })

	cc, err := pool.Get(e)
	require.NoError(t, err)
	c := newBalancerConn(cc, policy.EndpointPriority{Key: e.Key()}, nil)
	c.banned.Store(banned)

	return c
}

func makeConnectionsState(connections []*balancerConn) *connectionsState {
	b := &Balancer{shuffle: noShuffle, now: time.Now}
	var snapshot electionSnapshot
	b.setActiveTarget(&snapshot, len(connections))
	previous := &connectionsState{}
	previous.snapshot.Store(&snapshot)

	return b.makeConnectionsState(previous, connections)
}

func (b *Balancer) newConnectionsStateWithPolicy(
	connections []*balancerConn,
	info policy.Info,
) *connectionsState {
	endpoints := make([]endpoint.Endpoint, 0, len(connections))
	for _, connection := range connections {
		endpoints = append(endpoints, connection.Endpoint())
	}

	priorities := b.policy.Prioritize(info, endpoints)
	for i, connection := range connections {
		connection.priority = priorities[i]
	}

	return b.makeConnectionsState(nil, connections)
}

func connectionPriorities(connections []*balancerConn) []policy.EndpointPriority {
	priorities := make([]policy.EndpointPriority, 0, len(connections))
	for _, connection := range connections {
		priorities = append(priorities, connection.priority)
	}

	return priorities
}

type electorDrawsRand struct {
	t      *testing.T
	draws  []int
	limits []int
	calls  int
}

func (r *electorDrawsRand) Int(maximum int) int {
	require.Less(r.t, r.calls, len(r.draws), "unexpected random draw")
	require.Equal(r.t, r.limits[r.calls], maximum)
	result := r.draws[r.calls]
	r.calls++

	return result
}

func electorConnection(t testing.TB, address string, nodeID uint32, banned bool) *balancerConn {
	return testBalancerConn(t, endpoint.New(address, endpoint.WithID(nodeID)), banned)
}
