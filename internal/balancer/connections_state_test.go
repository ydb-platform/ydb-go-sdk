package balancer

import (
	"context"
	"errors"
	"net"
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
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
)

func TestConnectionsStateAppendPreservesSnapshot(t *testing.T) {
	connections := make([]*balancerConn, 1, 2)
	connections[0] = testBalancerConn(t, endpoint.New("1", endpoint.WithID(1)), false)
	s := newConnectionsState(connections, nil, policy.Info{})

	next := append(s.All(), connections[0])
	require.Len(t, next, 2)
	require.Nil(t, connections[:2][1])

	var nilState *connectionsState
	require.Nil(t, nilState.All())
}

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
	s := newConnectionsStateWithPolicy(connections, p, policy.Info{SelfLocation: "local"})

	require.Equal(t, []policy.EndpointPriority{
		{Key: connections[0].Endpoint().Key()},
		{Key: connections[1].Endpoint().Key(), Excluded: true},
	}, connectionPriorities(s.All()))
}

func TestConnectionsStateLastResort(t *testing.T) {
	connections := []*balancerConn{
		testBalancerConn(t, endpoint.New("1", endpoint.WithID(1)), true),
		testBalancerConn(t, endpoint.New("2", endpoint.WithID(2)), true),
	}
	s := newConnectionsStateWithPolicyAndRand(
		connections, policy.Policy{}, policy.Info{}, deterministicRand{},
	)

	selected := s.Next()
	require.Same(t, connections[0], selected)
}

func TestConnectionsStateEmpty(t *testing.T) {
	s := newConnectionsState(nil, nil, policy.Info{})
	connection := s.Next()
	require.Nil(t, connection)
}

func TestConnectionsStateKeepsActiveDuplicate(t *testing.T) {
	e := endpoint.New("node", endpoint.WithID(1))
	active := testBalancerConn(t, e, false)
	overflow := testBalancerConn(t, e, false)
	overflow.priority.Excluded = true

	s := makeConnectionsState([]*balancerConn{active, overflow}, nil)
	require.Same(t, active, s.byKey(e.Key()))
	require.Same(t, active, s.connByNodeID[1])
	require.Same(t, active, s.Next())
}

func TestConnectionsStateByNodeID(t *testing.T) {
	connections := []*balancerConn{
		testBalancerConn(t, endpoint.New("zero"), false),
		testBalancerConn(t, endpoint.New("ten", endpoint.WithID(10)), false),
	}
	s := makeConnectionsState(connections, nil)
	require.Equal(t, map[uint32]*balancerConn{0: connections[0], 10: connections[1]}, s.connByNodeID)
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

	p := policy.WithMaxConnections(policy.Policy{}, 1)
	cfg := config.New(
		config.WithBalancer(p),
		config.WithGrpcOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return lis.DialContext(ctx)
			}),
		),
	)
	pool := conn.NewPool(ctx, cfg)
	b := &Balancer{driverConfig: cfg, policy: p, pool: pool, random: noShuffleRand{}}
	t.Cleanup(func() {
		require.NoError(t, b.Close(context.Background()))
		require.NoError(t, pool.RemoveRef(context.Background()))
	})

	node1 := endpoint.New("node1:2135", endpoint.WithID(1))
	node2 := endpoint.New("node2:2135", endpoint.WithID(2))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{node1, node2}, ""))

	streamCtx, stopStream := context.WithCancel(endpoint.WithNodeID(ctx, 2, endpoint.WithFallback(false)))
	defer stopStream()
	stream, err := healthpb.NewHealthClient(b).Watch(streamCtx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	status, err := stream.Recv()
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_SERVING, status.GetStatus())

	original := b.connections().connByNodeID[2]
	require.EqualValues(t, 1, original.inFlight.Load())

	updatedAt := node2.LastUpdated().Add(time.Minute)
	refreshed := []endpoint.Endpoint{node1, node2.Copy(endpoint.WithLastUpdated(updatedAt), endpoint.WithLoadFactor(0.5))}
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, refreshed, ""))

	next := b.connections().connByNodeID[2]
	require.NotNil(t, next)
	require.NotSame(t, original.Conn, next.Conn)
	require.Same(t, original.inFlight, next.inFlight)
	require.Equal(t, updatedAt, next.Endpoint().LastUpdated())
	require.Equal(t, float32(0.5), next.Endpoint().LoadFactor())
	require.Zero(t, original.Endpoint().LoadFactor())
	require.EqualValues(t, 1, next.inFlight.Load())
	require.EqualValues(t, 1, b.connections().Next().Endpoint().NodeID())

	healthServer.SetServingStatus("", healthpb.HealthCheckResponse_NOT_SERVING)
	status, err = stream.Recv()
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_NOT_SERVING, status.GetStatus())

	stopStream()
	require.Eventually(t, func() bool {
		return next.inFlight.Load() == 0
	}, time.Second, time.Millisecond)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, refreshed, ""))
	require.Nil(t, b.connections().connByNodeID[2])
}

func TestDiscoveryBansAreLocalAndSharedAcrossSnapshots(t *testing.T) {
	ctx := context.WithoutCancel(t.Context())
	cfg := config.New(config.WithSecure(false))
	pool := conn.NewPool(ctx, cfg)
	first := &Balancer{driverConfig: cfg, pool: pool}
	second := &Balancer{driverConfig: cfg, pool: pool}
	t.Cleanup(func() {
		require.NoError(t, first.Close(ctx))
		require.NoError(t, second.Close(ctx))
		require.NoError(t, pool.RemoveRef(ctx))
	})

	endpoints := []endpoint.Endpoint{endpoint.New("node:2135", endpoint.WithID(1))}
	require.NoError(t, first.applyDiscoveredEndpoints(ctx, endpoints, ""))
	require.NoError(t, second.applyDiscoveredEndpoints(ctx, endpoints, ""))
	old := first.connections().connByNodeID[1]
	other := second.connections().connByNodeID[1]
	first.ban(ctx, old, errors.New("RPC failed"))
	require.True(t, old.banned.Load())
	require.False(t, other.banned.Load())

	require.NoError(t, first.applyDiscoveredEndpoints(ctx, endpoints, ""))
	current := first.connections().connByNodeID[1]
	require.False(t, current.banned.Load())
	first.ban(ctx, old, errors.New("old RPC failed after discovery"))
	require.True(t, current.banned.Load())
	require.False(t, other.banned.Load())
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

type filterFunc func(info policy.Info, candidate endpoint.Info) bool

func newConnectionsState(
	connections []*balancerConn,
	filter filterFunc,
	info policy.Info,
) *connectionsState {
	p := policy.Policy{}
	if filter != nil {
		p = policy.Prefer(p, "Custom", filter)
	}

	return newConnectionsStateWithPolicy(connections, p, info)
}

func newConnectionsStateWithPolicy(
	connections []*balancerConn,
	policy policy.Policy,
	info policy.Info,
) *connectionsState {
	return newConnectionsStateWithPolicyAndRand(connections, policy, info, nil)
}

func newConnectionsStateWithPolicyAndRand(
	connections []*balancerConn,
	policy policy.Policy,
	info policy.Info,
	rand xrand.Rand,
) *connectionsState {
	endpoints := make([]endpoint.Endpoint, 0, len(connections))
	for _, connection := range connections {
		endpoints = append(endpoints, connection.Endpoint())
	}

	priorities := policy.Prioritize(info, endpoints)
	for i, connection := range connections {
		connection.priority = priorities[i]
	}

	return makeConnectionsState(connections, rand)
}

func connectionPriorities(connections []*balancerConn) []policy.EndpointPriority {
	priorities := make([]policy.EndpointPriority, 0, len(connections))
	for _, connection := range connections {
		priorities = append(priorities, connection.priority)
	}

	return priorities
}

type deterministicRand struct{}

func (deterministicRand) Int64(int64) int64 { return 0 }
func (deterministicRand) Int(int) int       { return 0 }
func (deterministicRand) Shuffle(n int, swap func(i, j int)) {
	if n > 1 {
		swap(0, n-1)
	}
}
