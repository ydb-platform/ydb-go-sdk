package balancer

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"net"
	"net/url"
	"path"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/health"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/resolver"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
	"google.golang.org/protobuf/types/known/emptypb"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestBalancer_discoveryConn(t *testing.T) {
	// testTimeout defines the test timeout and is an example of an actual user-defined timeout.
	//
	// I couldn't find any events for synchronization, assuming that there
	// might be retries with different logic and their own timeouts inside `discoveryConn`.
	// If not now, then in the future. One second excludes false test failures in case
	// the test is run on very slow workers. Moreover, one second is only lost if the test fails,
	// and in that case, losing it is not critical. Upon successful completion of the test,
	// the context is canceled via `cancel()`.
	const testTimeout = 1 * time.Second

	ctx, cancel := context.WithTimeout(context.Background(), testTimeout)
	defer cancel()

	fakeListener := bufconn.Listen(1024 * 1024)
	defer fakeListener.Close()

	fakeServer := grpc.NewServer()
	defer fakeServer.Stop()

	go func() {
		_ = fakeServer.Serve(fakeListener)
	}()

	var dialAttempt atomic.Uint32

	balancer := &Balancer{
		address: "ydbmock:///mock",
		driverConfig: config.New(
			config.WithEndpoint("mock"),
			config.WithGrpcOptions(
				grpc.WithResolvers(&mockResolverBuilder{}),

				grpc.WithContextDialer(
					// The first dialing is never ended, while the subsequent ones work fine.
					func(ctx context.Context, s string) (net.Conn, error) {
						if dialAttempt.Add(1) == 1 {
							<-ctx.Done() // dial will never complete successfully

							return nil, fmt.Errorf("fake error for endpoint: %s: %w", s, ctx.Err())
						}

						return fakeListener.DialContext(ctx)
					}),

				// If you want to reproduce the issue, uncomment the line:
				// grpc.WithDefaultServiceConfig(`{"loadBalancingPolicy": "pick_first"}`),
			),
		),
	}

	cc, err := balancer.discoveryConn(ctx)
	require.NoError(t, err)
	t.Cleanup(func() { _ = cc.Close() })
}

func TestDiscoveryConnDropsIdleChannelOnDialFailure(t *testing.T) {
	b := &Balancer{address: "localhost:0", driverConfig: config.New()}
	idle, err := grpc.NewClient(b.address, b.driverConfig.GrpcDialOptions()...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = idle.Close() })
	b.cc = idle

	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	_, err = b.discoveryConn(ctx)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, connectivity.Shutdown, idle.GetState())
	require.Nil(t, b.cc)
}

func TestApplyDiscoveredEndpoints(t *testing.T) {
	ctx := context.Background()

	cfg := config.New()
	pool := conn.NewPool(ctx, cfg)
	defer func() { _ = pool.RemoveRef(ctx) }()

	b := newBalancer(cfg, pool)

	e1 := endpoint.New("e1.example:2135", endpoint.WithIPV6([]string{"2001:db8::1"}), endpoint.WithID(1))
	e2 := endpoint.New("e2.example:2135", endpoint.WithIPV6([]string{"2001:db8::2"}), endpoint.WithID(2))

	// call with two endpoints
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{e1, e2}, ""))

	// connectionsState should be updated and reflect the endpoints
	after := b.connections()
	require.NotNil(t, after)
	all := after.All()
	require.Equal(t, 2, len(all))
	require.Equal(t, e1.Address(), all[0].Endpoint().Address())
	require.Equal(t, e1.NodeID(), all[0].Endpoint().NodeID())
	require.Equal(t, e2.Address(), all[1].Endpoint().Address())
	require.Equal(t, e2.NodeID(), all[1].Endpoint().NodeID())

	pin := endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false))
	old, err := b.acquireConn(pin)
	require.NoError(t, err)
	defer old.InFlight.Add(-1)

	e3 := endpoint.New("e3.example:2135", endpoint.WithIPV6([]string{"2001:db8::3"}), endpoint.WithID(1))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{e2, e3}, ""))
	// connectionsState should be updated and reflect the endpoints
	after = b.connections()
	require.NotNil(t, after)
	all = after.All()
	require.Equal(t, 2, len(all))
	require.Equal(t, e2.Address(), all[0].Endpoint().Address())
	require.Equal(t, e2.NodeID(), all[0].Endpoint().NodeID())
	require.Equal(t, e3.Address(), all[1].Endpoint().Address())
	require.Equal(t, e3.NodeID(), all[1].Endpoint().NodeID())

	b.ban(ctx, old, errors.New("old address failed"))
	current, err := b.nextConn(pin)
	require.NoError(t, err)
	require.Equal(t, e3.Key(), current.Endpoint().Key())
}

func TestApplyDiscoveredEndpointsMaxConnections(t *testing.T) {
	ctx := t.Context()
	balancerPolicy := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	cfg := config.New(config.WithBalancer(balancerPolicy))
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle

	endpoints := []endpoint.Endpoint{
		endpoint.New("node-1", endpoint.WithID(1)),
		endpoint.New("node-2", endpoint.WithID(2)),
		endpoint.New("node-3", endpoint.WithID(3)),
	}
	duplicate := append([]endpoint.Endpoint{endpoints[0]}, endpoints...)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, duplicate, ""))
	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{endpoints[2], endpoints[1], endpoints[0]}, ""))
	require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b), "healthy active set must remain sticky")

	banned := b.connections().byKey(endpoints[0].Key())
	b.ban(ctx, banned, errors.New("overloaded"))
	require.ElementsMatch(t, []uint32{2, 3}, activeNodeIDs(b))

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, duplicate, ""))
	require.Equal(t, []uint32{2, 3}, activeNodeIDs(b), "a banned connection must free its active-set slot")

	b.ban(ctx, b.connections().byKey(endpoints[2].Key()), errors.New("overloaded"))
	b.clearBans(ctx)
	require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b), "a duplicate must not take two slots when bans clear")
}

func TestBanExcludedNodeKeepsElection(t *testing.T) {
	ctx := t.Context()
	p := userBalancers.PreferLocations(userBalancers.RandomChoice(), "local")
	var allowed []uint32
	b := newTestBalancer(t, config.New(config.WithBalancer(p), config.WithTrace(trace.Driver{
		OnConnAllow: func(info trace.DriverConnAllowStartInfo) func(trace.DriverConnAllowDoneInfo) {
			allowed = append(allowed, info.Endpoint.NodeID())

			return nil
		},
	})))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, locationEndpoints("local", "remote"), ""))

	pin := endpoint.WithNodeID(ctx, 2, endpoint.WithFallback(false))
	remote, err := b.nextConn(pin)
	require.NoError(t, err)
	require.EqualValues(t, 2, remote.NodeID())

	before := b.connections().snapshot.Load()
	b.ban(ctx, remote, errors.New("overloaded"))
	require.Same(t, before, b.connections().snapshot.Load())
	_, err = b.nextConn(pin)
	require.ErrorIs(t, err, ErrNoEndpoints)
	local, err := b.nextConn(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, local.NodeID())

	b.clearBans(ctx)
	require.Same(t, before, b.connections().snapshot.Load())
	require.Equal(t, []uint32{2}, allowed)
	selected, err := b.nextConn(pin)
	require.NoError(t, err)
	require.Same(t, remote, selected)
}

func TestBanReplacesActiveNode(t *testing.T) {
	ctx := t.Context()
	nearest := userBalancers.PreferNearestDC(userBalancers.RandomChoice())
	cfg := config.New(config.WithBalancer(userBalancers.WithMaxConnections(nearest, 2)))
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	endpoints[3] = endpoints[3].Copy(endpoint.WithLocation("remote"))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, endpoints[0].Location()))

	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))
	pinned, err := b.acquireConn(endpoint.WithNodeID(ctx, 3, endpoint.WithFallback(false)))
	require.NoError(t, err)
	defer pinned.InFlight.Add(-1)

	first := b.connections().byKey(endpoints[0].Key())
	second := b.connections().byKey(endpoints[1].Key())
	b.ban(ctx, first, errors.New("overloaded"))
	require.Equal(t, []uint32{2, 3}, activeNodeIDs(b))
	b.ban(ctx, second, errors.New("overloaded"))
	require.Same(t, pinned, b.connections().Next())
	_, err = b.nextConn(endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false)))
	require.ErrorIs(t, err, ErrNoEndpoints)

	b.ban(ctx, pinned, errors.New("overloaded"))
	require.ElementsMatch(t, []uint32{2, 3}, activeNodeIDs(b))
	require.Same(t, second, b.connections().Next(), "keep the last candidates when all eligible nodes are banned")
	b.clearBans(ctx)
	require.ElementsMatch(t, []uint32{2, 3}, activeNodeIDs(b))
	b.ban(ctx, pinned, errors.New("overloaded"))
	require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))
}

func TestBannedFallbackSharesLoadAndReplacesOnlyFailedNode(t *testing.T) {
	ctx := t.Context()
	b := newTestBalancer(t, config.New(config.WithBalancer(
		userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2),
	)))
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, activeSetEndpoints(1, 2, 3), ""))
	s := b.connections()
	s.intN = func(int) int { return 0 }
	for _, cc := range s.All() {
		b.ban(ctx, cc, errors.New("unavailable"))
	}

	require.Equal(t, s.snapshot.Load().active, s.snapshot.Load().rpcCandidates)
	require.Len(t, s.snapshot.Load().rpcCandidates, 2)
	first, err := b.acquireConn(ctx)
	require.NoError(t, err)
	defer first.InFlight.Add(-1)
	s.intN = func(n int) int { return n - 1 }
	second := s.Next()
	require.NotSame(t, first, second)
	b.ban(ctx, second, errors.New("unavailable"))
	third := s.Next()
	require.NotSame(t, second, third)
	require.NotSame(t, first, third)

	s.intN = func(int) int { return 0 }
	require.Same(t, first, s.Next(), "a live stream must not prevent recovery")
	b.ban(ctx, second, errors.New("late failure"))
	require.Same(t, first, s.Next())
}

func TestRPCReachesRecoveredNodeWithOpenStream(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New(startDynamicDiscoveryServer(t, []uint32{1}).endpoint(), endpoint.WithID(1)),
		endpoint.New(startDynamicDiscoveryServer(t, []uint32{2}).endpoint(), endpoint.WithID(2)),
	}
	for i, name := range []string{"evicted", "active"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			recovered := endpoints[i]
			var targets []string
			b := newTestBalancer(t, config.New(
				config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1)),
				config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithUnaryInterceptor(func(
						ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
						invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
					) error {
						target := path.Base(cc.Target())
						targets = append(targets, target)
						if len(targets) <= 2 || target != recovered.Address() {
							return status.Error(codes.Unavailable, "unavailable")
						}

						return invoke(ctx, method, req, reply, cc, opts...)
					})),
			))
			b.shuffle = noShuffle
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
			client := healthpb.NewHealthClient(b)
			req := &healthpb.HealthCheckRequest{}
			stream, err := client.Watch(endpoint.WithNodeID(ctx, recovered.NodeID()), req)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.NoError(t, err)

			want := []string{endpoints[0].Address(), endpoints[1].Address()}
			if name == "active" {
				want = append(want, endpoints[0].Address())
			}
			for range want {
				_, err = client.Check(ctx, req)
				require.True(t, xerrors.IsTransportError(err, codes.Unavailable))
			}
			for range 2 {
				_, err = client.Check(ctx, req)
				require.NoError(t, err)
			}

			recovered = endpoints[1-i]
			_, err = client.Check(ctx, req)
			require.True(t, xerrors.IsTransportError(err, codes.Unavailable))
			_, err = client.Check(ctx, req)
			require.NoError(t, err)
			require.Equal(t, append(want,
				endpoints[i].Address(), endpoints[i].Address(), endpoints[i].Address(), recovered.Address(),
			), targets)
		})
	}
}

func TestDiscoveryRestoresPreferredActiveNode(t *testing.T) {
	for _, refresh := range []struct {
		name string
		full bool
	}{
		{name: "long poll deadline"},
		{name: "full discovery", full: true},
	} {
		t.Run(refresh.name, func(t *testing.T) {
			ctx := context.WithoutCancel(t.Context())
			p := userBalancers.WithMaxConnections(
				userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local"), 2,
			)
			cfg := config.New(config.WithBalancer(p))
			b := newTestBalancer(t, cfg)
			b.shuffle = noShuffle
			endpoints := []endpoint.Endpoint{
				endpoint.New("node-1", endpoint.WithID(1), endpoint.WithLocation("local")),
				endpoint.New("node-2", endpoint.WithID(2), endpoint.WithLocation("local")),
				endpoint.New("node-3", endpoint.WithID(3), endpoint.WithLocation("remote")),
				endpoint.New("node-4", endpoint.WithID(4), endpoint.WithLocation("remote")),
			}
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
			require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))
			preferred, err := b.nextConn(ctx)
			require.NoError(t, err)
			require.Contains(t, []uint32{1, 2}, preferred.NodeID())
			for _, candidate := range endpoints[:2] {
				b.ban(ctx, b.connections().byKey(candidate.Key()), errors.New("temporary failure"))
			}
			require.ElementsMatch(t, []uint32{3, 4}, activeNodeIDs(b))

			fallback, err := b.acquireConn(ctx)
			require.NoError(t, err)
			defer fallback.InFlight.Add(-1)
			require.Contains(t, []uint32{3, 4}, fallback.NodeID())

			if refresh.full {
				require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
			} else {
				b.clearBans(ctx)
			}

			selected, err := b.nextConn(ctx)
			require.NoError(t, err)
			require.Contains(t, []uint32{1, 2}, selected.NodeID())
			require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))

			retained := b.connections().byKey(fallback.Endpoint().Key())
			require.NotNil(t, retained)
			require.Same(t, fallback.InFlight, retained.InFlight)
			require.EqualValues(t, 1, retained.InFlight.Load())
			require.NotEqual(t, state.Destroyed, fallback.State())
		})
	}
}

func TestAcquireConnDoesNotWaitForDiscoveryLock(t *testing.T) {
	ctx := t.Context()
	cfg := config.New(config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)))
	b := newTestBalancer(t, cfg)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, activeSetEndpoints(1, 2, 3), ""))

	b.mu.Lock()
	defer b.mu.Unlock()
	done := make(chan error, 1)
	go func() {
		_, err := b.nextConn(ctx)
		done <- err
	}()

	select {
	case err := <-done:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("connection selection blocked by the discovery lock")
	}
}

func TestDiscoveryKeepsConnectionSelectedForRPC(t *testing.T) {
	server := startDynamicDiscoveryServer(t, []uint32{1, 2, 3})
	first := endpoint.New(server.endpoint(), endpoint.WithID(1), endpoint.WithLocation("local"))
	second := endpoint.New(server.endpoint(), endpoint.WithID(2), endpoint.WithLocation("remote"))
	third := endpoint.New(server.endpoint(), endpoint.WithID(3), endpoint.WithLocation("local"))
	capped := userBalancers.WithMaxConnections(
		userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local"), 2,
	)
	strict := userBalancers.PreferLocations(userBalancers.RandomChoice(), "local")
	alternate := first.Copy(endpoint.WithLocation("remote"), endpoint.WithSslTargetNameOverride("alternate"))
	discovered := []endpoint.Endpoint{first, second, third, alternate}
	swapped := []endpoint.Endpoint{
		alternate,
		first.Copy(endpoint.WithLocation("remote")),
		second.Copy(endpoint.WithLocation("local")),
		third,
	}
	for _, tt := range []struct {
		name        string
		policy      policy.Policy
		nodeID      uint32
		afterChoose []endpoint.Endpoint
	}{
		{"capped unary", capped, 1, swapped},
		{"capped pinned stream", capped, 2, discovered},
		{"strict unary", strict, 1, swapped},
		{"strict pinned stream", strict, 2, discovered},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var b *Balancer
			var selected *balancerConn
			cfg := config.New(
				config.WithBalancer(tt.policy),
				config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
				config.WithTrace(trace.Driver{
					OnBalancerChooseEndpoint: func(
						trace.DriverBalancerChooseEndpointStartInfo,
					) func(trace.DriverBalancerChooseEndpointDoneInfo) {
						return func(info trace.DriverBalancerChooseEndpointDoneInfo) {
							chosen, ok := info.Endpoint.(endpoint.Endpoint)
							require.True(t, ok)
							require.EqualValues(t, tt.nodeID, chosen.NodeID())
							key := chosen.Key()
							selected = b.connections().byKey(key)
							require.NotNil(t, selected)
							require.NoError(t, b.applyDiscoveredEndpoints(ctx, tt.afterChoose, ""))
							retained := b.connections().byKey(key)
							require.NotNil(t, retained)
							require.NotContains(t, activeNodeIDs(b), tt.nodeID)
							require.Same(t, selected.InFlight, retained.InFlight)
						}
					},
				}),
			)
			b = newTestBalancer(t, cfg)
			b.shuffle = noShuffle
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, discovered, ""))
			require.Equal(t, []uint32{1, 3}, activeNodeIDs(b))
			b.connections().intN = func(int) int { return 0 }

			client := healthpb.NewHealthClient(b)
			if tt.nodeID == 1 {
				_, err := client.Check(ctx, &healthpb.HealthCheckRequest{})
				require.NoError(t, err)
				require.Zero(t, selected.InFlight.Load())
			} else {
				streamCtx, stopStream := context.WithCancel(userBalancers.WithNodeID(ctx, tt.nodeID))
				defer stopStream()
				stream, err := client.Watch(streamCtx, &healthpb.HealthCheckRequest{})
				require.NoError(t, err)
				_, err = stream.Recv()
				require.NoError(t, err)
				require.EqualValues(t, 1, selected.InFlight.Load())
				stopStream()
				require.Eventually(t, func() bool {
					return selected.InFlight.Load() == 0
				}, time.Second, time.Millisecond)
			}
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, tt.afterChoose, ""))
			require.NotEqual(t, state.Destroyed, selected.State())
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, nil, ""))
			require.Equal(t, state.Destroyed, selected.State())
		})
	}
}

func TestFirstRPCAfterLocationUpdateTracesCurrentEndpoint(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	server := startDynamicDiscoveryServer(t, []uint32{1})
	locations := make(chan string, 1)
	cfg := config.New(
		config.WithBalancer(userBalancers.PreferLocations(userBalancers.RandomChoice(), "local")),
		config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		config.WithTrace(trace.Driver{
			OnConnStateChange: func(info trace.DriverConnStateChangeStartInfo) func(trace.DriverConnStateChangeDoneInfo) {
				if info.State == state.Created {
					select {
					case locations <- info.Endpoint.Location():
					default:
					}
				}

				return nil
			},
		}),
	)
	b := newTestBalancer(t, cfg)

	remote := endpoint.New(server.endpoint(), endpoint.WithID(1), endpoint.WithLocation("remote"))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{remote}, ""))
	require.Empty(t, activeNodeIDs(b))

	local := remote.Copy(endpoint.WithLocation("local"))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{local}, ""))
	require.Equal(t, []uint32{1}, activeNodeIDs(b))

	response, err := healthpb.NewHealthClient(b).Check(ctx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	require.Equal(t, healthpb.HealthCheckResponse_SERVING, response.GetStatus())
	select {
	case location := <-locations:
		require.Equal(t, local.Location(), location)
	case <-ctx.Done():
		t.Fatal("connection state trace was not called")
	}
}

func TestMaxConnectionsWithNodeIDSoftLimit(t *testing.T) {
	ctx := t.Context()
	balancerPolicy := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	var update trace.DriverBalancerUpdateDoneInfo
	cfg := config.New(config.WithBalancer(balancerPolicy), config.WithTrace(trace.Driver{
		OnBalancerUpdate: func(trace.DriverBalancerUpdateStartInfo) func(trace.DriverBalancerUpdateDoneInfo) {
			return func(info trace.DriverBalancerUpdateDoneInfo) { update = info }
		},
	}))
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle

	endpoints := activeSetEndpoints(1, 2, 3)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))

	require.ElementsMatch(t, update.Endpoints, update.Added)
	require.Len(t, b.connections().All(), 3)
	pinned, err := b.nextConn(userBalancers.WithNodeID(ctx, 3))
	require.NoError(t, err)
	require.Equal(t, uint32(3), pinned.Endpoint().NodeID())
	require.Same(t, b.connections().connByNodeID[3], pinned)

	pinnedAgain, err := b.nextConn(userBalancers.WithNodeID(ctx, 3))
	require.NoError(t, err)
	require.Same(t, pinned, pinnedAgain)
	require.Len(t, b.connections().All(), 3, "repeated pinning must not duplicate a connection")

	for range 10 {
		selected, nextErr := b.nextConn(ctx)
		require.NoError(t, nextErr)
		require.NotSame(t, pinned, selected, "soft-limit overflow must not enter normal election")
	}
	require.NotContains(t, b.connections().snapshot.Load().rpcCandidates, pinned)

	before := b.connections().snapshot.Load()
	b.ban(ctx, pinned, errors.New("pinned connection failed"))
	require.Same(t, before, b.connections().snapshot.Load())
	strictPin := endpoint.WithNodeID(ctx, 3, endpoint.WithFallback(false))
	selected, err := b.nextConn(strictPin)
	require.ErrorIs(t, err, ErrNoEndpoints)
	require.Nil(t, selected)
	require.True(t, pinned.banned.Load())

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	selected, err = b.nextConn(strictPin)
	require.NoError(t, err)
	require.Equal(t, uint32(3), selected.Endpoint().NodeID())
	require.Same(t, pinned.InFlight, selected.InFlight)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints[:2], ""))
	require.Len(t, update.Dropped, 1)
	require.EqualValues(t, 3, update.Dropped[0].NodeID())
	require.Equal(t, state.Destroyed, pinned.State())
}

func TestWithNodeIDFallbackAfterChannelError(t *testing.T) {
	ctx := t.Context()
	p := userBalancers.WithMaxConnections(
		userBalancers.PreferLocations(userBalancers.RandomChoice(), "local"), 2,
	)
	cfg := config.New(config.WithBalancer(p))
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New("127.0.0.1:1", endpoint.WithID(1), endpoint.WithLocation("local")),
		endpoint.New("dns:///%", endpoint.WithID(2), endpoint.WithLocation("remote")),
	}, ""))

	pinned := endpoint.WithNodeID(ctx, 2, endpoint.WithFallback(false))
	_, err := b.NewStream(pinned, &grpc.StreamDesc{}, "/test/Stream")
	require.ErrorContains(t, err, "could not create gRPC channel")

	selected, err := b.nextConn(userBalancers.WithNodeID(ctx, 2))
	require.NoError(t, err)
	require.EqualValues(t, 1, selected.NodeID())
}

func TestWithNodeIDCountsRPC(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	entered := make(chan struct{})
	release := make(chan struct{})
	p := userBalancers.WithMaxConnections(
		userBalancers.PreferLocations(userBalancers.RandomChoice(), "local"), 2,
	)
	cfg := config.New(config.WithBalancer(p), config.WithGrpcOptions(
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		grpc.WithUnaryInterceptor(func(ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn,
			_ grpc.UnaryInvoker, _ ...grpc.CallOption,
		) error {
			close(entered)
			select {
			case <-release:
				return nil
			case <-ctx.Done():
				return ctx.Err()
			}
		}),
	))
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New("127.0.0.1:1", endpoint.WithID(1), endpoint.WithLocation("local")),
		endpoint.New("127.0.0.1:2", endpoint.WithID(2), endpoint.WithLocation("local")),
		endpoint.New("127.0.0.1:3", endpoint.WithID(3), endpoint.WithLocation("remote")),
	}, ""))
	b.connections().intN = (&electorDrawsRand{t: t}).Int
	pinnedCtx := userBalancers.WithNodeID(conn.WithoutWrapping(ctx), 3)
	target, err := b.nextConn(pinnedCtx)
	require.NoError(t, err)
	require.EqualValues(t, 3, target.Endpoint().NodeID())
	result := make(chan error, 1)
	go func() { result <- b.Invoke(pinnedCtx, "/test", nil, nil) }()
	select {
	case <-entered:
	case <-ctx.Done():
		t.Fatal("pinned RPC did not enter transport")
	}
	require.EqualValues(t, 1, target.InFlight.Load())
	candidates := b.connections().snapshot.Load().rpcCandidates
	require.Len(t, candidates, 2)
	for _, candidate := range candidates {
		require.NotEqualValues(t, 3, candidate.Endpoint().NodeID())
	}
	require.Len(t, b.connections().All(), 3)
	close(release)
	require.NoError(t, <-result)
	require.Zero(t, target.InFlight.Load())
}

func TestWithNodeIDUnavailable(t *testing.T) {
	cfg := config.New(config.WithBalancer(policy.WithMaxConnections(policy.Policy{}, 2)))
	b := newTestBalancer(t, cfg)

	connection, err := b.nextConn(endpoint.WithNodeID(t.Context(), 1, endpoint.WithFallback(false)))
	require.Nil(t, connection)
	require.ErrorIs(t, err, ErrNoEndpoints)
}

func TestChannelCreationErrorReplacesActiveNode(t *testing.T) {
	ctx := t.Context()
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	cfg := config.New(config.WithBalancer(p), config.WithGrpcOptions(grpc.WithTransportCredentials(
		credentials.NewTLS(&tls.Config{ServerName: "expected", MinVersion: tls.VersionTLS12}),
	)))
	b := newTestBalancer(t, cfg)
	b.shuffle = noShuffle

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New("bad:2135", endpoint.WithID(1), endpoint.WithSslTargetNameOverride("other")),
		endpoint.New("good:2135", endpoint.WithID(2)),
		endpoint.New("spare:2135", endpoint.WithID(3)),
	}, ""))
	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))
	b.connections().intN = func(int) int { return 0 }
	require.ErrorContains(t, b.Invoke(ctx, "/test/Method", nil, nil), "could not create gRPC channel")
	require.Equal(t, []uint32{2, 3}, activeNodeIDs(b))
}

func TestDiscoveryUpdateTracesDuplicateEndpoints(t *testing.T) {
	ctx := t.Context()
	var update trace.DriverBalancerUpdateDoneInfo
	var allowed []trace.EndpointInfo
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	cfg := config.New(config.WithBalancer(p), config.WithTrace(trace.Driver{
		OnBalancerUpdate: func(trace.DriverBalancerUpdateStartInfo) func(trace.DriverBalancerUpdateDoneInfo) {
			return func(info trace.DriverBalancerUpdateDoneInfo) { update = info }
		},
		OnConnAllow: func(info trace.DriverConnAllowStartInfo) func(trace.DriverConnAllowDoneInfo) {
			allowed = append(allowed, info.Endpoint)

			return nil
		},
	}))
	b := newTestBalancer(t, cfg)

	first := endpoint.New("node-1:2135", endpoint.WithID(1))
	second := endpoint.New("node-2:2135", endpoint.WithID(2), endpoint.WithSslTargetNameOverride("a"))
	sameNodeID := second.Copy(endpoint.WithSslTargetNameOverride("b"))
	sameAddress := second.Copy(endpoint.WithID(3))
	otherAddress := endpoint.New("node-3:2135")
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		otherAddress, second, sameAddress, sameNodeID, second, first,
	}, ""))
	require.Equal(t, []trace.EndpointInfo{first, second, sameNodeID, sameAddress, otherAddress}, update.Added)
	b.ban(ctx, b.connections().byKey(first.Key()), errors.New("overloaded"))

	moved := first.Copy(endpoint.WithLocation("local"))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{moved, moved}, ""))
	require.Equal(t, []trace.EndpointInfo{moved}, allowed)
	require.Equal(t, []trace.EndpointInfo{moved, moved}, update.Endpoints)
	require.Empty(t, update.Added)
	require.Equal(t, []trace.EndpointInfo{second, sameNodeID, sameAddress, otherAddress}, update.Dropped)

	endpoints := []endpoint.Endpoint{moved}
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	require.Equal(t, []trace.EndpointInfo{moved}, allowed)
	require.Empty(t, update.Dropped)

	cfg.Trace().OnBalancerUpdate = nil
	b.ban(ctx, b.connections().byKey(moved.Key()), errors.New("overloaded"))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	require.Equal(t, []trace.EndpointInfo{moved, moved}, allowed)
}

func TestDiscoveryUpdateCompletesOneShotTrace(t *testing.T) {
	cfg := config.New()
	tr := cfg.Trace()
	var completed bool
	tr.OnBalancerUpdate = func(trace.DriverBalancerUpdateStartInfo) func(trace.DriverBalancerUpdateDoneInfo) {
		tr.OnBalancerUpdate = nil

		return func(trace.DriverBalancerUpdateDoneInfo) { completed = true }
	}
	b := newTestBalancer(t, cfg)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nil, ""))
	require.True(t, completed)
}

func TestDiscoveryUpdateWithClosedPoolKeepsPreviousSnapshot(t *testing.T) {
	ctx := t.Context()
	updates := 0
	cfg := config.New(config.WithTrace(trace.Driver{
		OnBalancerUpdate: func(trace.DriverBalancerUpdateStartInfo) func(trace.DriverBalancerUpdateDoneInfo) {
			updates++

			return nil
		},
	}))
	pool := conn.NewPool(ctx, cfg)
	b := newBalancer(cfg, pool)
	e := endpoint.New("node:2135")
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{e}, ""))
	previous := b.connections()
	require.NoError(t, pool.RemoveRef(ctx))

	b.discover = func(context.Context, *grpc.ClientConn, discovery.Hash) (discovery.Snapshot, error) {
		return discovery.Snapshot{Endpoints: []endpoint.Endpoint{e}, Hash: []byte("rejected")}, nil
	}
	hash, err := b.clusterDiscoveryAttempt(ctx, nil, nil)
	require.Empty(t, hash)
	require.ErrorIs(t, err, conn.ErrClosedPool)
	require.Same(t, previous, b.connections())
	require.Equal(t, 1, updates, "a rejected snapshot must not emit a balancer update")
}

func TestBalancer_Close(t *testing.T) {
	t.Run("InvokeAfterCloseReturnsBalancerClosed", func(t *testing.T) {
		ctx := context.Background()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { _ = pool.RemoveRef(ctx) }()

		b := newBalancer(cfg, pool)
		require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{endpoint.New("node:2135")}, ""))
		cc := b.connections().All()[0]
		require.NoError(t, b.Close(ctx))

		require.Equal(t, state.Destroyed, cc.State())
		require.False(t, b.markBanned(cc), "ignore a late RPC failure after Close")
		err := b.Invoke(ctx, "/test.Service/Method", nil, nil)
		require.Error(t, err)
		require.True(t, errors.Is(err, errBalancerClosed))
	})

	t.Run("IsIdempotentUnderConcurrency", func(t *testing.T) {
		ctx := context.Background()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { _ = pool.RemoveRef(ctx) }()

		b := newBalancer(cfg, pool)

		var wg sync.WaitGroup
		errs := make(chan error, 8)
		wg.Add(8)

		for range 8 {
			go func() {
				defer wg.Done()
				errs <- b.Close(ctx)
			}()
		}

		wg.Wait()
		close(errs)

		var closedErrs int
		for err := range errs {
			if errors.Is(err, errBalancerClosed) {
				closedErrs++
			} else {
				require.NoError(t, err)
			}
		}

		require.Equal(t, 7, closedErrs)
		require.Nil(t, b.connections())
	})

	t.Run("CloseReleasesMuBeforeStop", func(t *testing.T) {
		ctx := context.Background()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { _ = pool.RemoveRef(ctx) }()

		b := newBalancer(cfg, pool)

		stopped := false
		b.stopDiscovery = func() {
			require.True(t, b.mu.TryLock(), "mu must be released before stopping discovery")
			b.mu.Unlock()
			stopped = true
		}

		require.NoError(t, b.Close(ctx))
		require.True(t, stopped)
	})

	t.Run("CloseClosesDiscoveryConn", func(t *testing.T) {
		ctx := context.Background()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { _ = pool.RemoveRef(ctx) }()

		lis := bufconn.Listen(1024 * 1024)
		t.Cleanup(func() { _ = lis.Close() })

		srv := grpc.NewServer()
		t.Cleanup(srv.Stop)
		go func() { _ = srv.Serve(lis) }()

		cc, err := grpc.NewClient("passthrough:///test",
			grpc.WithContextDialer(func(context.Context, string) (net.Conn, error) {
				return lis.Dial()
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		)
		require.NoError(t, err)
		t.Cleanup(func() { _ = cc.Close() })

		b := newBalancer(cfg, pool)
		b.cc = cc

		require.NoError(t, b.Close(ctx))
		require.Equal(t, connectivity.Shutdown, cc.GetState())
	})

	t.Run("NextConnNoEndpoints", func(t *testing.T) {
		ctx := context.Background()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { _ = pool.RemoveRef(ctx) }()

		b := newBalancer(cfg, pool)

		_, err := b.nextConn(ctx)
		require.ErrorIs(t, err, ErrNoEndpoints)
	})

	t.Run("ApplyDiscoveredEndpointsWhenBalancerClosed", func(t *testing.T) {
		ctx := context.Background()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { _ = pool.RemoveRef(ctx) }()

		e := endpoint.New("closed-balancer:2135", endpoint.WithID(1))
		b := newBalancer(cfg, pool)
		require.NoError(t, b.Close(ctx))
		require.ErrorIs(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{e}, ""), errBalancerClosed)
		require.Nil(t, b.connections())
	})
}

func TestBalancer_CloseWhileDiscoveryDialInFlight(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()

	dialStarted := make(chan struct{})
	dialCanceled := make(chan struct{})
	cfg := config.New(
		config.WithEndpoint("test"),
		config.WithGrpcOptions(
			grpc.WithContextDialer(func(dialCtx context.Context, _ string) (net.Conn, error) {
				close(dialStarted)
				select {
				case <-dialCtx.Done():
					close(dialCanceled)

					return nil, dialCtx.Err()
				case <-ctx.Done():
					return nil, ctx.Err()
				}
			}),
			grpc.WithTransportCredentials(insecure.NewCredentials()),
		),
	)
	pool := conn.NewPool(ctx, cfg)
	defer func() { _ = pool.RemoveRef(ctx) }()

	b := newBalancer(cfg, pool)
	b.address = "passthrough:///test"
	const interval = time.Minute
	clock := clockwork.NewFakeClock()
	b.startDiscovery(clock, &discoverySchedule{interval: interval})
	t.Cleanup(func() { _ = b.Close(context.WithoutCancel(ctx)) })
	require.NoError(t, clock.BlockUntilContext(ctx, 1))
	clock.Advance(interval)

	select {
	case <-dialStarted:
	case <-ctx.Done():
		t.Fatal("discovery dial did not start")
	}

	closed := make(chan error, 1)
	go func() { closed <- b.Close(ctx) }()
	select {
	case err := <-closed:
		require.NoError(t, err)
	case <-ctx.Done():
		t.Fatal("balancer did not close during the discovery dial")
	}

	select {
	case <-dialCanceled:
	case <-ctx.Done():
		t.Fatal("closing the balancer did not cancel the discovery dial")
	}
}

// Mock resolver
//

type mockResolverBuilder struct{}

func (r *mockResolverBuilder) Build(_ resolver.Target, cc resolver.ClientConn, _ resolver.BuildOptions) (
	resolver.Resolver, error,
) {
	state := resolver.State{Addresses: []resolver.Address{
		{Addr: "mockaddress1"},
		{Addr: "mockaddress2"},
	}}
	_ = cc.UpdateState(state)

	return &mockResolver{}, nil
}

func (r *mockResolverBuilder) Scheme() string { return "ydbmock" }

type mockResolver struct{}

func (r *mockResolver) ResolveNow(resolver.ResolveNowOptions) {}
func (r *mockResolver) Close()                                {}

func TestNewClosesConnectionAfterDiscoveryFailure(t *testing.T) {
	var active, calls atomic.Int64

	listener := bufconn.Listen(1024 * 1024)
	server := grpc.NewServer(
		grpc.StatsHandler(&serverConnStats{active: &active}),
		grpc.UnknownServiceHandler(func(any, grpc.ServerStream) error {
			calls.Add(1)

			return status.Error(codes.NotFound, "synthetic discovery failure")
		}),
	)
	t.Cleanup(func() {
		server.Stop()
		_ = listener.Close()
	})

	go func() { _ = server.Serve(listener) }()

	ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
	defer cancel()

	cfg := config.New(
		config.WithEndpoint("127.0.0.1:2135"),
		config.WithDatabase("/missing"),
		config.WithBalancer(userBalancers.RandomChoice()),
		config.WithGrpcOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			grpc.WithContextDialer(func(ctx context.Context, address string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}),
		),
	)

	for attempt := int64(1); attempt <= 3; attempt++ {
		pool := conn.NewPool(ctx, cfg)
		balancer, err := New(ctx, cfg, pool)
		require.NoError(t, pool.RemoveRef(context.WithoutCancel(ctx)))
		require.Error(t, err)
		require.Nil(t, balancer)
		require.Equal(t, attempt, calls.Load())
		require.Eventually(t, func() bool { return active.Load() == 0 }, time.Second, time.Millisecond)
	}
}

func TestNew(t *testing.T) {
	t.Run("context already canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := New(ctx, config.New(), nil)
		require.ErrorIs(t, err, context.Canceled)
		assert.Regexp(t, "^context canceled at", err.Error())
	})
	t.Run("default policy", func(t *testing.T) {
		ctx := t.Context()
		srv := startDynamicDiscoveryServer(t, []uint32{1})
		var attempts atomic.Int32
		cfg := config.New(
			config.WithTrace(trace.Driver{
				OnBalancerClusterDiscoveryAttempt: func(
					trace.DriverBalancerClusterDiscoveryAttemptStartInfo,
				) func(trace.DriverBalancerClusterDiscoveryAttemptDoneInfo) {
					attempts.Add(1)

					return nil
				},
			}),
			config.WithEndpoint(srv.endpoint()),
			config.WithDatabase("/local"),
			config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		)
		pool := conn.NewPool(ctx, cfg)
		defer func() { require.NoError(t, pool.RemoveRef(ctx)) }()

		b, err := New(ctx, cfg, pool)
		require.NoError(t, err)
		require.Equal(t, "Priority", b.policy.String())
		require.NoError(t, b.Close(ctx))
		require.EqualValues(t, 1, attempts.Load())
	})
	t.Run("max connections policy", func(t *testing.T) {
		ctx := t.Context()
		srv := startDynamicDiscoveryServer(t, []uint32{1, 2, 3})
		cfg := config.New(
			config.WithEndpoint(srv.endpoint()),
			config.WithDatabase("/local"),
			config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
			config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)),
		)
		pool := conn.NewPool(ctx, cfg)
		defer func() { require.NoError(t, pool.RemoveRef(ctx)) }()

		b, err := New(ctx, cfg, pool)
		require.NoError(t, err)
		require.Len(t, activeNodeIDs(b), 2)
		require.Len(t, b.connections().All(), 3)
		require.NoError(t, b.Close(ctx))
	})
	t.Run("single connection rejects closed pool", func(t *testing.T) {
		ctx := t.Context()
		cfg := config.New(config.WithBalancer(policy.SingleConn()))
		pool := conn.NewPool(ctx, cfg)
		require.NoError(t, pool.RemoveRef(ctx))
		_, err := New(ctx, cfg, pool)
		require.ErrorIs(t, err, conn.ErrClosedPool)
	})
	t.Run("single connection rejects invalid target on first RPC", func(t *testing.T) {
		ctx := t.Context()
		cfg := config.New(config.WithEndpoint("invalid%target"), config.WithBalancer(policy.SingleConn()))
		pool := conn.NewPool(ctx, cfg)
		defer func() { require.NoError(t, pool.RemoveRef(ctx)) }()

		b, err := New(ctx, cfg, pool)
		require.NoError(t, err)
		defer func() { require.NoError(t, b.Close(ctx)) }()

		require.ErrorContains(t, b.Invoke(ctx, "/test/Method", nil, nil), "invalid%target")
	})
	t.Run("single connection policy skips discovery", func(t *testing.T) {
		ctx := t.Context()
		cfg := config.New(
			config.WithEndpoint("bootstrap:2135"),
			config.WithBalancer(policy.SingleConn()),
		)
		pool := conn.NewPool(ctx, cfg)
		defer func() { require.NoError(t, pool.RemoveRef(ctx)) }()

		b, err := New(ctx, cfg, pool)
		require.NoError(t, err)
		require.Len(t, b.connections().All(), 1)
		require.Equal(t, "bootstrap:2135", b.connections().All()[0].Endpoint().Address())
		require.Nil(t, b.stopDiscovery)
		require.NoError(t, b.Close(ctx))
	})
	t.Run("non-single policy requires periodic discovery", func(t *testing.T) {
		ctx := t.Context()
		cfg := config.New()
		pool := conn.NewPool(ctx, cfg)
		defer func() { require.NoError(t, pool.RemoveRef(ctx)) }()

		b, err := New(ctx, cfg, pool, discoveryConfig.WithInterval(-time.Nanosecond))

		require.ErrorIs(t, err, errPeriodicDiscoveryDisabled)
		require.Nil(t, b)
	})
}

func TestBalancerSelectsHealthyFallbackAfterBans(t *testing.T) {
	ctx := t.Context()
	preferred := userBalancerConn(t, 1, "preferred", false)
	firstFallback := userBalancerConn(t, 2, "fallback", false)
	secondFallback := userBalancerConn(t, 3, "fallback", false)
	p := policy.PreferWithFallback(
		policy.Policy{}, "preferred",
		func(_ policy.Info, candidate endpoint.Info) bool {
			return candidate.Location() == "preferred"
		},
	)
	var bannedNodeIDs []uint32
	cfg := config.New(config.WithTrace(trace.Driver{
		OnConnBan: func(info trace.DriverConnBanStartInfo) func(trace.DriverConnBanDoneInfo) {
			bannedNodeIDs = append(bannedNodeIDs, info.Endpoint.NodeID())

			return nil
		},
	}))
	pool := conn.NewPool(ctx, cfg)
	defer func() { require.NoError(t, pool.RemoveRef(ctx)) }()
	balancer := &Balancer{driverConfig: cfg, pool: pool, policy: p}
	balancer.connectionsState.Store(balancer.newConnectionsStateWithPolicy(
		[]*balancerConn{preferred, firstFallback, secondFallback}, policy.Info{},
	))

	balancer.ban(ctx, preferred, errors.New("preferred unavailable"))
	selected, err := balancer.nextConn(ctx)
	require.NoError(t, err)
	require.True(t, selected == firstFallback || selected == secondFallback)

	balancer.ban(ctx, firstFallback, errors.New("first fallback unavailable"))
	balancer.ban(ctx, firstFallback, errors.New("duplicate ban"))
	require.Equal(t, []uint32{1, 2}, bannedNodeIDs)

	selected, err = balancer.nextConn(ctx)
	require.NoError(t, err)
	require.Same(t, secondFallback, selected)
}

func TestSingleConnectionPolicyDoesNotBanItsOnlyConnection(t *testing.T) {
	connection := userBalancerConn(t, 1, "entrypoint", false)
	balancer := &Balancer{
		driverConfig: config.New(),
		policy:       policy.SingleConn(),
	}
	balancer.connectionsState.Store(balancer.newConnectionsStateWithPolicy([]*balancerConn{connection}, policy.Info{}))

	balancer.ban(t.Context(), connection, errors.New("temporary failure"))
	selected, err := balancer.nextConn(t.Context())

	require.NoError(t, err)
	require.Same(t, connection, selected)
	require.False(t, connection.banned.Load())
}

func newRPCBalancer(t *testing.T, opts ...grpc.DialOption) *Balancer {
	t.Helper()
	cfg := config.New(config.WithGrpcOptions(opts...))
	b := newTestBalancer(t, cfg)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), []endpoint.Endpoint{
		endpoint.New("node1:2135", endpoint.WithID(1)), endpoint.New("node2:2135", endpoint.WithID(2)),
	}, ""))

	return b
}

func TestTransportPenalty(t *testing.T) {
	for _, code := range []codes.Code{codes.Unavailable, codes.ResourceExhausted} {
		t.Run(code.String(), func(t *testing.T) {
			ctx := t.Context()
			failure := status.Error(code, "failed")
			b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
				context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption,
			) error {
				return failure
			}))
			s := b.connections()
			s.intN = drawBothCandidates()
			first, second := s.connByNodeID[1], s.connByNodeID[2]
			second.InFlight.Store(1)
			require.Same(t, first, s.Next())
			pin := endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false))
			for _, want := range []int64{5, 10, 15, 20, 25, 25} {
				start := time.Now()
				err := b.Invoke(pin, "/test", nil, nil)
				require.True(t, xerrors.IsTransportError(err, code))
				require.False(t, first.banned.Load())
				require.Equal(t, want, first.pickLoad())
				require.False(t, first.penalty.Load().until.Before(start.Add(5*time.Second)))
				require.Same(t, second, s.Next())
			}
		})
	}
}

func TestTransportPenaltyExpires(t *testing.T) {
	ctx := t.Context()
	b := newTestBalancer(t, config.New())
	endpoints := activeSetEndpoints(1, 2)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	old := b.connections().connByNodeID[1]
	b.penalize(old)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	current := b.connections().connByNodeID[1]
	require.EqualValues(t, 5, current.pickLoad())
	until := current.penalty.Load().until
	require.EqualValues(t, 5, current.penalty.Load().at(until.Add(-time.Nanosecond)).load)
	require.Zero(t, current.penalty.Load().at(until).load)
	current.penalty.Store(&errorPenalty{load: 25, until: time.Now().Add(-time.Second)})
	require.Zero(t, current.pickLoad())
	b.penalize(old)
	require.EqualValues(t, 5, current.pickLoad())
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints[1:], ""))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	b.penalize(old)
	require.Zero(t, b.connections().connByNodeID[1].pickLoad())
}

func TestTransportPenaltyIgnored(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    codes.Code
		cfg     *config.Config
		message string
	}{
		{
			"excluded", codes.ResourceExhausted,
			config.New(config.ExcludeGRPCCodesForPessimization(codes.ResourceExhausted)), "busy",
		},
		{"unavailable", codes.Unavailable, config.New(config.ExcludeGRPCCodesForPessimization(codes.Unavailable)), "down"},
		{"message size", codes.ResourceExhausted, config.New(), "grpc: received message larger than max (100 vs. 50)"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			b := newTestBalancer(t, tc.cfg)
			require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2), ""))
			cc := b.connections().connByNodeID[1]
			b.pessimizeOnError(t.Context(), cc, status.Error(tc.code, tc.message))
			require.False(t, cc.banned.Load())
			require.Zero(t, cc.pickLoad())
		})
	}
}

func TestResourceExhaustedAdvancesBannedFallback(t *testing.T) {
	ctx := t.Context()
	b := newTestBalancer(t, config.New(config.WithBalancer(
		userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1),
	)))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, activeSetEndpoints(1, 2), ""))
	s := b.connections()
	first := s.Next()
	b.ban(ctx, first, errors.New("down"))
	second := s.Next()
	require.NotSame(t, first, second)
	b.ban(ctx, second, errors.New("down"))
	require.Same(t, second, s.Next())
	b.pessimizeOnError(ctx, second, status.Error(codes.ResourceExhausted, "overloaded"))
	require.Same(t, first, s.Next())
}

func TestPessimizationOnOverloaded(t *testing.T) {
	for _, tt := range []struct {
		name     string
		status   Ydb.StatusIds_StatusCode
		deadline bool
		banned   bool
	}{
		{"success", Ydb.StatusIds_SUCCESS, false, false},
		{"overloaded", Ydb.StatusIds_OVERLOADED, false, true},
		{"not found", Ydb.StatusIds_NOT_FOUND, false, false},
		{"unavailable", Ydb.StatusIds_UNAVAILABLE, false, true},
		{"deadline", 0, true, true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
				_ context.Context, _ string, _, reply any, _ *grpc.ClientConn,
				_ grpc.UnaryInvoker, _ ...grpc.CallOption,
			) error {
				if tt.deadline {
					return context.DeadlineExceeded
				}
				reply.(*Ydb_Discovery.WhoAmIResponse).Operation = &Ydb_Operations.Operation{Ready: true, Status: tt.status}

				return nil
			}))
			for _, id := range []uint32{1, 2} {
				ctx := BanOnSessionCreate(endpoint.WithNodeID(t.Context(), id))
				err := b.Invoke(ctx, "/test.Service/Method", nil, &Ydb_Discovery.WhoAmIResponse{})
				switch {
				case tt.deadline:
					require.ErrorIs(t, err, context.DeadlineExceeded)
				case tt.status == Ydb.StatusIds_SUCCESS:
					require.NoError(t, err)
				default:
					require.True(t, xerrors.IsOperationError(err, tt.status))
				}
				cc := b.connections().connByNodeID[id]
				require.Equal(t, tt.banned, cc.banned.Load())
				require.Zero(t, cc.InFlight.Load())
				selected, err := b.nextConn(t.Context())
				require.NoError(t, err)
				if tt.banned && id == 1 {
					require.EqualValues(t, 2, selected.NodeID())
				}
				if tt.banned && id == 2 {
					require.True(t, selected.banned.Load())
				}
			}
		})
	}
}

func TestAccessErrorIdentifiesSelectedEndpoint(t *testing.T) {
	denied := status.Error(codes.PermissionDenied, "denied")
	b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
		context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption,
	) error {
		return denied
	}))
	ctx := endpoint.WithNodeID(t.Context(), 2)

	err := b.Invoke(ctx, "/test", nil, nil)
	require.True(t, xerrors.IsTransportError(err, codes.PermissionDenied))
	require.ErrorContains(t, err, "node2:2135")
	require.ErrorContains(t, err, "nodeID:2")
	require.ErrorContains(t, err, "credentials:")
	require.Same(t, denied, b.Invoke(conn.WithoutWrapping(ctx), "/test", nil, nil))
}

func TestBanCallbackSurvivesSuccessfulRPC(t *testing.T) {
	b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
		ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn,
		_ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		conn.Ban(ctx, errors.New("node shutdown hint"))

		return nil
	}))
	require.NoError(t, b.Invoke(endpoint.WithNodeID(t.Context(), 1), "/test", nil, nil))
	require.True(t, b.connections().connByNodeID[1].banned.Load())
	selected, err := b.nextConn(t.Context())
	require.NoError(t, err)
	require.EqualValues(t, 2, selected.NodeID())
}

func TestStreamErrorsBanConnection(t *testing.T) {
	for _, method := range []string{"SendMsg", "RecvMsg"} {
		t.Run(method, func(t *testing.T) {
			overloaded := xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))
			inner := mock.NewMockClientStream(gomock.NewController(t))
			b := newRPCBalancer(t, grpc.WithStreamInterceptor(func(
				context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, grpc.Streamer, ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				return inner, nil
			}))
			ctx := BanOnOperationError(endpoint.WithNodeID(conn.WithoutWrapping(t.Context()), 1), Ydb.StatusIds_OVERLOADED)
			stream, err := b.NewStream(ctx, &grpc.StreamDesc{}, "/test")
			require.NoError(t, err)
			if method == "SendMsg" {
				inner.EXPECT().SendMsg(nil).Return(overloaded)
				err = stream.SendMsg(nil)
			} else {
				inner.EXPECT().RecvMsg(nil).Return(overloaded)
				inner.EXPECT().Trailer().Return(nil)
				err = stream.RecvMsg(nil)
			}
			require.ErrorIs(t, err, overloaded)
			require.True(t, b.connections().connByNodeID[1].banned.Load())
			selected, err := b.nextConn(t.Context())
			require.NoError(t, err)
			require.EqualValues(t, 2, selected.NodeID())
		})
	}
}

func TestStreamCreationErrorReleasesLoadOnce(t *testing.T) {
	for _, callback := range []bool{false, true} {
		t.Run(fmt.Sprint(callback), func(t *testing.T) {
			b := newRPCBalancer(t, grpc.WithStreamInterceptor(func(
				_ context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string,
				_ grpc.Streamer, opts ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				if callback {
					for _, opt := range opts {
						if finish, ok := opt.(grpc.OnFinishCallOption); ok {
							finish.OnFinish(context.Canceled)
						}
					}
				}

				return nil, context.Canceled
			}))
			_, err := b.NewStream(endpoint.WithNodeID(t.Context(), 1), &grpc.StreamDesc{}, "/test")
			require.ErrorIs(t, err, context.Canceled)
			require.Zero(t, b.connections().connByNodeID[1].InFlight.Load())
		})
	}
}

func TestNewReturnsDiscoveryStartError(t *testing.T) {
	ctx := t.Context()
	expectedErr := errors.New("credentials failed")
	srv := startDynamicDiscoveryServer(t, []uint32{1})
	cfg := config.New(
		config.WithEndpoint(srv.endpoint()),
		config.WithDatabase("/local"),
		config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		config.WithCredentials(errorCredentials{err: expectedErr}),
	)
	pool := conn.NewPool(ctx, cfg)
	t.Cleanup(func() {
		require.NoError(t, pool.RemoveRef(ctx))
	})

	balancer, err := New(ctx, cfg, pool)

	require.ErrorIs(t, err, expectedErr)
	require.Nil(t, balancer)
}

func TestDiscoveryCredentialsDeadline(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()
	b := &Balancer{driverConfig: config.New(config.WithCredentials(errorCredentials{err: context.DeadlineExceeded}))}

	hash, err := b.clusterDiscoveryAttempt(ctx, nil, []byte("current"))

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, hash)
}

func TestDiscoveryCredentialsReturnTokenAfterDeadline(t *testing.T) {
	canceled, cancel := context.WithCancelCause(t.Context())
	defer cancel(nil)
	ctx := discoveryDeadlineContext{Context: t.Context(), canceled: canceled}
	b := &Balancer{
		driverConfig: config.New(config.WithCredentials(lateCredentials{expire: cancel})),
		discover: func(ctx context.Context, _ *grpc.ClientConn, _ discovery.Hash) (discovery.Snapshot, error) {
			t.Error("discovery RPC started after credential lookup expired")

			return discovery.Snapshot{}, ctx.Err()
		},
	}

	hash, err := b.clusterDiscoveryAttempt(ctx, nil, []byte("current"))

	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Empty(t, hash)
}

func TestLocalDCDetectionFailureKeepsSnapshot(t *testing.T) {
	ctx := t.Context()
	cfg := config.New(config.WithBalancer(userBalancers.PreferNearestDC(userBalancers.RandomChoice())))
	b := newTestBalancer(t, cfg)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, locationEndpoints("a", "b"), "a"))
	previous := b.connections()
	b.discover = func(context.Context, *grpc.ClientConn, discovery.Hash) (discovery.Snapshot, error) {
		return discovery.Snapshot{Endpoints: []endpoint.Endpoint{
			endpoint.New("bad%zz:2135", endpoint.WithLocation("a")),
			endpoint.New("bad%zz:2136", endpoint.WithLocation("b")),
		}}, nil
	}

	_, err := b.clusterDiscoveryAttempt(ctx, nil, nil)

	require.ErrorIs(t, err, url.EscapeError("%zz"))
	require.Same(t, previous, b.connections())
}

func TestPolicyUsesFreshDiscoveryEndpointBeforePoolGet(t *testing.T) {
	ctx := context.Background()
	p := policy.Prefer(
		policy.Policy{}, "PreferredLocation",
		func(_ policy.Info, candidate endpoint.Info) bool {
			return candidate.Location() == "preferred"
		},
	)
	cfg := config.New(config.WithBalancer(p))
	balancer := newTestBalancer(t, cfg)

	first := locationEndpoints("preferred", "fallback")
	require.NoError(t, balancer.applyDiscoveredEndpoints(ctx, first, ""))
	reused, err := balancer.nextConn(endpoint.WithNodeID(ctx, 2, endpoint.WithFallback(false)))
	require.NoError(t, err)

	second := locationEndpoints("fallback", "preferred")
	require.NoError(t, balancer.applyDiscoveredEndpoints(ctx, second, ""))

	selected, err := balancer.nextConn(ctx)
	require.NoError(t, err)
	require.Equal(t, uint32(2), selected.Endpoint().NodeID())
	require.Same(t, reused.InFlight, selected.InFlight)
	require.Equal(t, "preferred", selected.Endpoint().Location())
	require.Equal(t, "fallback", reused.Endpoint().Location())
}

func TestDiscoveryReuseIPAndHostName(t *testing.T) {
	ctx := t.Context()
	cfg := config.New()
	discovered := mock.Endpoint{
		AddrField: "::1:123", NodeIDField: 1, OverrideHostField: "dyn-node-1.svc.cluster.local",
	}
	balancer := newBalancer(cfg, conn.NewPool(ctx, cfg))
	balancer.discover = func(context.Context, *grpc.ClientConn, discovery.Hash) (discovery.Snapshot, error) {
		copy := discovered

		return discovery.Snapshot{Endpoints: []endpoint.Endpoint{&copy}}, nil
	}
	t.Cleanup(func() { require.NoError(t, balancer.pool.RemoveRef(ctx)) })

	check := func() {
		_, err := balancer.clusterDiscoveryAttempt(ctx, nil, nil)
		require.NoError(t, err)
		selected, err := balancer.nextConn(ctx)
		require.NoError(t, err)
		require.Equal(t, discovered.AddrField, selected.Endpoint().Address())
		require.Equal(t, discovered.NodeIDField, selected.Endpoint().NodeID())
		require.Equal(t, discovered.OverrideHostField, selected.Endpoint().OverrideHost())
	}

	check()
	discovered.NodeIDField = 2
	check()
	discovered.OverrideHostField = "dyn-node-2.svc.cluster.local"
	check()
}

func locationEndpoints(first, second string) []endpoint.Endpoint {
	return []endpoint.Endpoint{
		endpoint.New("node-1", endpoint.WithID(1), endpoint.WithLocation(first)),
		endpoint.New("node-2", endpoint.WithID(2), endpoint.WithLocation(second)),
	}
}

type errorCredentials struct {
	err error
}

func (c errorCredentials) Token(context.Context) (string, error) {
	return "", c.err
}

type lateCredentials struct {
	expire context.CancelCauseFunc
}

func (c lateCredentials) Token(context.Context) (string, error) {
	c.expire(context.DeadlineExceeded)

	return "cached-token", nil
}

func TestNextConnReturnsNoEndpointsWhenElectionSnapshotIsEmpty(t *testing.T) {
	connections := makeConnectionsState(nil)
	balancer := &Balancer{driverConfig: config.New()}
	balancer.connectionsState.Store(connections)

	selected, err := balancer.nextConn(t.Context())

	require.Nil(t, selected)
	require.ErrorIs(t, err, ErrNoEndpoints)
}

func TestNextConnReturnsCanceledContext(t *testing.T) {
	connection := userBalancerConn(t, 1, "available", false)
	balancer := &Balancer{driverConfig: config.New()}
	balancer.connectionsState.Store(balancer.newConnectionsStateWithPolicy([]*balancerConn{connection}, policy.Info{}))
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	selected, err := balancer.nextConn(ctx)

	require.Nil(t, selected)
	require.ErrorIs(t, err, context.Canceled)
}

func TestWithNodeIDBypassesSelectionPolicies(t *testing.T) {
	connections := []*balancerConn{
		userBalancerConn(t, 1, "preferred", false),
		userBalancerConn(t, 2, "excluded", false),
	}
	balancer := userConfiguredBalancer(
		config.WithBalancer(userBalancers.PreferLocations(
			userBalancers.RandomChoice(), "preferred",
		)),
		connections,
		"",
	)

	selected, err := balancer.nextConn(userBalancers.WithNodeID(t.Context(), 2))
	require.NoError(t, err)
	require.Same(t, connections[1], selected)
}

func TestStrictPreferenceWithoutMatchesReturnsNoEndpoints(t *testing.T) {
	balancer := userConfiguredBalancer(
		config.WithBalancer(userBalancers.PreferLocations(
			userBalancers.RandomChoice(), "missing",
		)),
		[]*balancerConn{userBalancerConn(t, 1, "available", false)},
		"",
	)

	selected, err := balancer.nextConn(t.Context())
	require.ErrorIs(t, err, ErrNoEndpoints)
	require.Nil(t, selected)
}

func TestPinnedNodeIDDoesNotFallbackToAnotherConnection(t *testing.T) {
	balancer := userConfiguredBalancer(
		config.WithBalancer(userBalancers.RandomChoice()),
		[]*balancerConn{userBalancerConn(t, 1, "available", false)},
		"",
	)

	ctx := endpoint.WithNodeID(t.Context(), 2, endpoint.WithFallback(false))
	selected, err := balancer.nextConn(ctx)
	require.ErrorIs(t, err, ErrNoEndpoints)
	require.Nil(t, selected)
}

func TestBalancerHandlesBanAndUnban(t *testing.T) {
	ctx := t.Context()
	p := userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "preferred")
	cfg := config.New(config.WithBalancer(p))
	b := newBalancer(cfg, conn.NewPool(ctx, cfg))
	defer func() { require.NoError(t, b.pool.RemoveRef(ctx)) }()
	endpoints := locationEndpoints("preferred", "fallback")
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	preferred, err := b.nextConn(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, preferred.NodeID())
	b.ban(ctx, preferred, errors.New("overloaded"))
	selected, err := b.nextConn(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 2, selected.NodeID())
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
	selected, err = b.nextConn(ctx)
	require.NoError(t, err)
	require.EqualValues(t, 1, selected.NodeID())
}

func TestUserBalancerConfigurations(t *testing.T) {
	tests := []struct {
		name         string
		option       config.Option
		selfLocation string
		connections  []*balancerConn
		allowed      []uint32
	}{
		{
			name:   "random choice",
			option: config.WithBalancer(userBalancers.RandomChoice()),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", false),
				userBalancerConn(t, 2, "b", false),
			},
			allowed: []uint32{1, 2},
		},
		{
			name:   "max connections",
			option: config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", false),
				userBalancerConn(t, 2, "b", false),
				userBalancerConn(t, 3, "c", false),
			},
			allowed: []uint32{1, 2},
		},
		{
			name:   "single connection",
			option: config.WithBalancer(userBalancers.SingleConn()),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "configured", false),
			},
			allowed: []uint32{1},
		},
		{
			name: "prefer nearest dc",
			option: config.WithBalancer(userBalancers.PreferNearestDC(
				userBalancers.RandomChoice(),
			)),
			selfLocation: "a",
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", false),
				userBalancerConn(t, 2, "b", false),
			},
			allowed: []uint32{1},
		},
		{
			name: "prefer nearest dc remains strict when preferred endpoint is banned",
			option: config.WithBalancer(userBalancers.PreferNearestDC(
				userBalancers.RandomChoice(),
			)),
			selfLocation: "a",
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", true),
				userBalancerConn(t, 2, "b", false),
			},
			allowed: []uint32{1},
		},
		{
			name: "prefer nearest dc with fallback",
			option: config.WithBalancer(userBalancers.PreferNearestDCWithFallBack(
				userBalancers.RandomChoice(),
			)),
			selfLocation: "a",
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", true),
				userBalancerConn(t, 2, "b", false),
			},
			allowed: []uint32{2},
		},
		{
			name: "prefer locations",
			option: config.WithBalancer(userBalancers.PreferLocations(
				userBalancers.RandomChoice(), "a", "c",
			)),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", false),
				userBalancerConn(t, 2, "b", false),
				userBalancerConn(t, 3, "c", false),
			},
			allowed: []uint32{1, 3},
		},
		{
			name: "prefer locations remains strict when preferred endpoint is banned",
			option: config.WithBalancer(userBalancers.PreferLocations(
				userBalancers.RandomChoice(), "a",
			)),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", true),
				userBalancerConn(t, 2, "b", false),
			},
			allowed: []uint32{1},
		},
		{
			name: "prefer locations with fallback",
			option: config.WithBalancer(userBalancers.PreferLocationsWithFallback(
				userBalancers.RandomChoice(), "a",
			)),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", true),
				userBalancerConn(t, 2, "b", false),
			},
			allowed: []uint32{2},
		},
		{
			name: "custom preference",
			option: config.WithBalancer(userBalancers.Prefer(
				userBalancers.RandomChoice(),
				func(endpoint userBalancers.Endpoint) bool {
					return endpoint.NodeID()%2 == 0
				},
			)),
			connections: []*balancerConn{
				userBalancerConn(t, 1, "a", false),
				userBalancerConn(t, 2, "b", false),
				userBalancerConn(t, 3, "c", false),
			},
			allowed: []uint32{2},
		},
		{
			name: "prefer primary pile",
			option: config.WithBalancer(userBalancers.PreferPrimaryPile(
				userBalancers.RandomChoice(),
			)),
			connections: []*balancerConn{
				userBalancerConnWithPileState(t, 1, endpoint.PileStatePrimary, false),
				userBalancerConnWithPileState(t, 2, endpoint.PileStateSynchronized, false),
				userBalancerConnWithPileState(t, 3, endpoint.PileStateUnknown, false),
			},
			allowed: []uint32{1},
		},
		{
			name: "prefer primary pile with fallback",
			option: config.WithBalancer(userBalancers.PreferPrimaryPileWithFallback(
				userBalancers.RandomChoice(),
			)),
			connections: []*balancerConn{
				userBalancerConnWithPileState(t, 1, endpoint.PileStatePrimary, true),
				userBalancerConnWithPileState(t, 2, endpoint.PileStateSynchronized, false),
				userBalancerConnWithPileState(t, 3, endpoint.PileStateUnknown, false),
			},
			allowed: []uint32{2, 3},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			balancer := userConfiguredBalancer(test.option, test.connections, test.selfLocation)
			candidates := balancer.connections().snapshot.Load().rpcCandidates
			ids := make([]uint32, len(candidates))
			for i, candidate := range candidates {
				ids[i] = candidate.NodeID()
			}
			require.ElementsMatch(t, test.allowed, ids)
		})
	}
}

func userConfiguredBalancer(option config.Option, connections []*balancerConn, selfLocation string) *Balancer {
	balancer := newBalancer(config.New(option), nil)
	balancer.shuffle = noShuffle
	balancer.connectionsState.Store(balancer.newConnectionsStateWithPolicy(
		connections, policy.Info{SelfLocation: selfLocation},
	))

	return balancer
}

func userBalancerConn(t testing.TB, nodeID uint32, location string, banned bool) *balancerConn {
	return testBalancerConn(t, endpoint.New(location, endpoint.WithLocation(location), endpoint.WithID(nodeID)), banned)
}

func userBalancerConnWithPileState(
	t testing.TB, nodeID uint32, pileState endpoint.PileState, banned bool,
) *balancerConn {
	e := endpoint.New(fmt.Sprintf("node-%d", nodeID), endpoint.WithID(nodeID),
		endpoint.WithMetadata(endpoint.Metadata{BridgePileState: pileState}),
	)

	return testBalancerConn(t, e, banned)
}

func BenchmarkNextConn(b *testing.B) {
	tests := []struct {
		name        string
		nodeCount   int
		bannedCount int
		balancer    func() config.Option
	}{
		{
			name:      "RandomChoice",
			nodeCount: 1,
			balancer: func() config.Option {
				return config.WithBalancer(userBalancers.RandomChoice())
			},
		},
		{
			name:      "RandomChoice",
			nodeCount: 10,
			balancer: func() config.Option {
				return config.WithBalancer(userBalancers.RandomChoice())
			},
		},
		{
			name:      "RandomChoice",
			nodeCount: 1000,
			balancer: func() config.Option {
				return config.WithBalancer(userBalancers.RandomChoice())
			},
		},
		{
			name:      "Prefer",
			nodeCount: 1000,
			balancer: func() config.Option {
				return config.WithBalancer(userBalancers.Prefer(
					userBalancers.RandomChoice(),
					func(candidate userBalancers.Endpoint) bool {
						return candidate.NodeID()%2 == 0
					},
				))
			},
		},
		{
			name:      "MaxConnections9",
			nodeCount: 1000,
			balancer: func() config.Option {
				return config.WithBalancer(userBalancers.WithMaxConnections(
					userBalancers.RandomChoice(), 9,
				))
			},
		},
		{
			name:        "RandomChoiceHalfBanned",
			nodeCount:   1000,
			bannedCount: 500,
			balancer: func() config.Option {
				return config.WithBalancer(userBalancers.RandomChoice())
			},
		},
	}

	for _, test := range tests {
		b.Run(test.name+"/"+strconv.Itoa(test.nodeCount), func(b *testing.B) {
			benchmarkNextConn(b, test.nodeCount, test.bannedCount, test.balancer())
		})
	}
}

func benchmarkNextConn(b *testing.B, nodeCount, bannedCount int, balancerOption config.Option) {
	nodeIDs := make([]uint32, nodeCount)
	for i := range nodeIDs {
		nodeIDs[i] = uint32(i + 1)
	}
	discovery := startDynamicDiscoveryServer(b, nodeIDs)
	ctx := context.Background()
	cfg := config.New(
		config.WithEndpoint(discovery.endpoint()),
		config.WithDatabase("/benchmark"),
		config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
		balancerOption,
	)
	pool := conn.NewPool(ctx, cfg)
	balancer, err := New(ctx, cfg, pool)
	if err != nil {
		b.Fatal(err)
	}
	b.Cleanup(func() {
		if err := balancer.Close(ctx); err != nil {
			b.Error(err)
		}
		if err := pool.RemoveRef(ctx); err != nil {
			b.Error(err)
		}
	})
	connections := balancer.connections().All()
	for i := range min(bannedCount, len(connections)) {
		connections[i].banned.Store(true)
	}
	current := balancer.connections()
	balancer.refreshActiveSet(current)
	for range nodeCount {
		if _, err = balancer.nextConn(ctx); err != nil {
			b.Fatal(err)
		}
	}

	b.ReportAllocs()
	b.ResetTimer()
	for range b.N {
		nextConnBenchmarkSink, err = balancer.nextConn(ctx)
		if err != nil {
			b.Fatal(err)
		}
	}
}

var nextConnBenchmarkSink *balancerConn

type dynamicDiscoveryServer struct {
	listener   net.Listener
	grpcServer *grpc.Server

	mu      sync.RWMutex
	nodeIDs []uint32
	host    string
	port    uint32

	activeConns atomic.Int64
}

type dynamicDiscoveryService struct {
	Ydb_Discovery_V1.UnimplementedDiscoveryServiceServer

	srv *dynamicDiscoveryServer
}

func (s *dynamicDiscoveryService) ListEndpoints(
	_ context.Context,
	_ *Ydb_Discovery.ListEndpointsRequest,
) (*Ydb_Discovery.ListEndpointsResponse, error) {
	endpoints := s.srv.currentEndpoints()

	return &Ydb_Discovery.ListEndpointsResponse{
		Operation: discoveryOperationOK(&Ydb_Discovery.ListEndpointsResult{
			Endpoints: endpoints,
		}),
	}, nil
}

func (s *dynamicDiscoveryService) WhoAmI(
	_ context.Context,
	_ *Ydb_Discovery.WhoAmIRequest,
) (*Ydb_Discovery.WhoAmIResponse, error) {
	return &Ydb_Discovery.WhoAmIResponse{
		Operation: discoveryOperationOK(&emptypb.Empty{}),
	}, nil
}

func (s *dynamicDiscoveryServer) currentEndpoints() []*Ydb_Discovery.EndpointInfo {
	s.mu.RLock()
	defer s.mu.RUnlock()

	nodeIDs := append([]uint32(nil), s.nodeIDs...)

	return mockDiscoveryEndpoints(s.host, s.port, nodeIDs)
}

func (s *dynamicDiscoveryServer) setNodeIDs(nodeIDs []uint32) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.nodeIDs = append([]uint32(nil), nodeIDs...)
}

func (s *dynamicDiscoveryServer) endpoint() string {
	return net.JoinHostPort(s.host, strconv.FormatUint(uint64(s.port), 10))
}

func (s *dynamicDiscoveryServer) Close() {
	s.grpcServer.Stop()
	_ = s.listener.Close()
}

func (s *dynamicDiscoveryServer) activeGRPCConns() int64 {
	return s.activeConns.Load()
}

type serverConnStats struct {
	active *atomic.Int64
}

func (h *serverConnStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (h *serverConnStats) HandleRPC(context.Context, stats.RPCStats) {}

func (h *serverConnStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (h *serverConnStats) HandleConn(_ context.Context, connectionStats stats.ConnStats) {
	switch connectionStats.(type) {
	case *stats.ConnBegin:
		h.active.Add(1)
	case *stats.ConnEnd:
		h.active.Add(-1)
	}
}

func startDynamicDiscoveryServer(tb testing.TB, nodeIDs []uint32) *dynamicDiscoveryServer {
	tb.Helper()

	var listenConfig net.ListenConfig
	listener, err := listenConfig.Listen(tb.Context(), "tcp", "127.0.0.1:0")
	require.NoError(tb, err)

	host, portString, err := net.SplitHostPort(listener.Addr().String())
	require.NoError(tb, err)

	parsedPort, err := strconv.ParseUint(portString, 10, 32)
	require.NoError(tb, err)

	server := &dynamicDiscoveryServer{
		listener: listener,
		host:     host,
		port:     uint32(parsedPort),
		nodeIDs:  append([]uint32(nil), nodeIDs...),
	}

	statsHandler := &serverConnStats{active: &server.activeConns}
	server.grpcServer = grpc.NewServer(grpc.StatsHandler(statsHandler))

	healthpb.RegisterHealthServer(server.grpcServer, health.NewServer())
	Ydb_Discovery_V1.RegisterDiscoveryServiceServer(
		server.grpcServer,
		&dynamicDiscoveryService{srv: server},
	)

	go func() {
		_ = server.grpcServer.Serve(listener)
	}()

	tb.Cleanup(server.Close)

	require.Eventually(tb, func() bool {
		var dialer net.Dialer
		connection, dialErr := dialer.DialContext(tb.Context(), "tcp", listener.Addr().String())
		if dialErr != nil {
			return false
		}
		_ = connection.Close()

		return true
	}, time.Second, 10*time.Millisecond)

	return server
}

func mockDiscoveryEndpoints(host string, port uint32, nodeIDs []uint32) []*Ydb_Discovery.EndpointInfo {
	endpoints := make([]*Ydb_Discovery.EndpointInfo, len(nodeIDs))
	for i, nodeID := range nodeIDs {
		endpoints[i] = &Ydb_Discovery.EndpointInfo{
			Address:    host,
			Port:       port,
			LoadFactor: 0,
			Ssl:        false,
			NodeId:     nodeID,
			IpV4:       []string{host},
		}
	}

	return endpoints
}

func discoveryOperationOK(message proto.Message) *Ydb_Operations.Operation {
	result := &anypb.Any{}
	if err := result.MarshalFrom(message); err != nil {
		panic(err)
	}

	return &Ydb_Operations.Operation{
		Ready:  true,
		Status: Ydb.StatusIds_SUCCESS,
		Result: result,
	}
}

type calledChannels map[uint32]*grpc.ClientConn

func (channels calledChannels) dialOption() grpc.DialOption {
	return grpc.WithUnaryInterceptor(func(
		ctx context.Context,
		method string,
		req, reply any,
		cc *grpc.ClientConn,
		invoker grpc.UnaryInvoker,
		opts ...grpc.CallOption,
	) error {
		if nodeID, ok := endpoint.ContextNodeID(ctx); ok {
			channels[nodeID] = cc
		}

		return invoker(ctx, method, req, reply, cc, opts...)
	})
}

func dialWhoAmI(tb testing.TB, balancer *Balancer, nodeID uint32) {
	tb.Helper()

	ctx := endpoint.WithNodeID(tb.Context(), nodeID, endpoint.WithFallback(false))
	reply := &Ydb_Discovery.WhoAmIResponse{}

	err := balancer.Invoke(
		ctx,
		Ydb_Discovery_V1.DiscoveryService_WhoAmI_FullMethodName,
		&Ydb_Discovery.WhoAmIRequest{},
		reply,
	)
	require.NoError(tb, err)
}

func (b *Balancer) nextConn(ctx context.Context) (*balancerConn, error) {
	c, err := b.acquireConn(ctx)
	if err == nil {
		c.InFlight.Add(-1)
	}

	return c, err
}

func newTestBalancer(t *testing.T, cfg *config.Config) *Balancer {
	t.Helper()

	b := newBalancer(cfg, conn.NewPool(t.Context(), cfg))
	t.Cleanup(func() {
		ctx := context.WithoutCancel(t.Context())
		assert.NoError(t, b.Close(ctx))
		assert.NoError(t, b.pool.RemoveRef(ctx))
	})

	return b
}

func activeNodeIDs(balancer *Balancer) []uint32 {
	connections := balancer.connections().snapshot.Load().active
	ids := make([]uint32, 0, len(connections))
	for _, connection := range connections {
		ids = append(ids, connection.Endpoint().NodeID())
	}

	return ids
}

func TestBalancerDiscoveryDropClosesGRPC(t *testing.T) {
	const (
		node1 uint32 = 1
		node2 uint32 = 2
	)

	ctx := t.Context()
	server := startDynamicDiscoveryServer(t, []uint32{node1, node2})
	channels := make(calledChannels)

	cfg := config.New(
		config.WithEndpoint(server.endpoint()),
		config.WithDatabase("/local"),
		config.WithGrpcOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			channels.dialOption(),
		),
		config.WithBalancer(userBalancers.RandomChoice()),
	)

	pool := conn.NewPool(ctx, cfg)
	defer func() {
		require.NoError(t, pool.RemoveRef(ctx))
	}()

	balancer, err := New(ctx, cfg, pool, discoveryConfig.WithClock(clockwork.NewFakeClock()))
	require.NoError(t, err)
	defer func() { _ = balancer.Close(ctx) }()

	require.ElementsMatch(t, []uint32{node1, node2}, activeNodeIDs(balancer))

	dialWhoAmI(t, balancer, node1)
	dialWhoAmI(t, balancer, node2)

	node1Channel, node2Channel := channels[node1], channels[node2]
	require.NotNil(t, node1Channel)
	require.NotNil(t, node2Channel)
	require.NotSame(t, node1Channel, node2Channel)
	require.GreaterOrEqual(t, server.activeGRPCConns(), int64(2))

	node2Conn := balancer.connections().connByNodeID[node2]
	require.NotNil(t, node2Conn)
	require.Equal(t, state.Online, node2Conn.State())

	streamCtx, cancel := context.WithTimeout(endpoint.WithNodeID(ctx, node2, endpoint.WithFallback(false)), 5*time.Second)
	defer cancel()
	stream, err := healthpb.NewHealthClient(balancer).Watch(streamCtx, &healthpb.HealthCheckRequest{})
	require.NoError(t, err)
	_, err = stream.Recv()
	require.NoError(t, err)
	previous := balancer.connections()
	_, err = balancer.clusterDiscoveryAttemptWithDial(ctx, nil)
	require.NoError(t, err)
	require.NotSame(t, previous, balancer.connections())
	require.EqualValues(t, 1, balancer.connections().byKey(node2Conn.Endpoint().Key()).InFlight.Load())
	server.setNodeIDs([]uint32{node1})
	_, err = balancer.clusterDiscoveryAttemptWithDial(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, connectivity.Shutdown, node2Channel.GetState())
	require.Equal(t, []uint32{node1}, activeNodeIDs(balancer))
	_, err = stream.Recv()
	require.Error(t, err)
	require.NoError(t, streamCtx.Err())
	_, err = balancer.nextConn(streamCtx)
	require.ErrorIs(t, err, ErrNoEndpoints)
	require.Equal(t, connectivity.Ready, node1Channel.GetState())
	require.NoError(t, balancer.Close(ctx))
	require.Equal(t, connectivity.Shutdown, node1Channel.GetState())
}

func TestBalancerDiscoveryDropDestroysParkedConnection(t *testing.T) {
	const (
		node1 uint32 = 1
		node2 uint32 = 2
		ttl          = 50 * time.Millisecond
	)

	ctx := t.Context()
	server := startDynamicDiscoveryServer(t, []uint32{node1, node2})
	channels := make(calledChannels)

	cfg := config.New(
		config.WithEndpoint(server.endpoint()),
		config.WithDatabase("/local"),
		config.WithConnectionTTL(ttl),
		config.WithGrpcOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			channels.dialOption(),
		),
		config.WithBalancer(userBalancers.RandomChoice()),
	)

	pool := conn.NewPool(ctx, cfg)
	defer func() {
		require.NoError(t, pool.RemoveRef(ctx))
	}()

	balancer, err := New(ctx, cfg, pool, discoveryConfig.WithClock(clockwork.NewFakeClock()))
	require.NoError(t, err)
	defer func() { _ = balancer.Close(ctx) }()

	dialWhoAmI(t, balancer, node2)
	node2Channel := channels[node2]
	require.NotNil(t, node2Channel)
	node2Conn := balancer.connections().connByNodeID[node2]
	require.NotNil(t, node2Conn)

	isParked := func() bool {
		return node2Conn.State() == state.Offline &&
			node2Channel.GetState() == connectivity.Idle && server.activeGRPCConns() == 1
	}
	require.Eventually(t, isParked, time.Second, 10*time.Millisecond, "connection TTL must park the node transport")
	dialWhoAmI(t, balancer, node2)
	require.Same(t, node2Channel, channels[node2], "the RPC must reuse the idle channel")
	require.Eventually(t, isParked, time.Second, 10*time.Millisecond)

	server.setNodeIDs([]uint32{node1})
	_, err = balancer.clusterDiscoveryAttemptWithDial(ctx, nil)
	require.NoError(t, err)
	require.Equal(t, state.Destroyed, node2Conn.State())
	require.Equal(t, connectivity.Shutdown, node2Channel.GetState())
	require.NoError(t, balancer.Close(ctx))
}

func TestBalancerConnectionTTLParksTransportsAfterNetworkLoss(t *testing.T) {
	const (
		nodeCount = 16
		ttl       = 50 * time.Millisecond
	)

	nodeIDs := make([]uint32, nodeCount)
	for i := range nodeIDs {
		nodeIDs[i] = uint32(i + 1)
	}

	ctx := t.Context()
	server := startDynamicDiscoveryServer(t, nodeIDs)
	channels := make(calledChannels)

	cfg := config.New(
		config.WithEndpoint(server.endpoint()),
		config.WithDatabase("/local"),
		config.WithConnectionTTL(ttl),
		config.WithDialTimeout(ttl),
		config.WithGrpcOptions(
			grpc.WithTransportCredentials(insecure.NewCredentials()),
			channels.dialOption(),
		),
		config.WithBalancer(userBalancers.RandomChoice()),
	)

	pool := conn.NewPool(ctx, cfg)
	defer func() {
		require.NoError(t, pool.RemoveRef(ctx))
	}()

	balancer, err := New(ctx, cfg, pool, discoveryConfig.WithInterval(0))
	require.NoError(t, err)

	dialWhoAmI(t, balancer, nodeIDs[0])
	server.Close()

	for _, nodeID := range nodeIDs[1:] {
		callCtx, cancel := context.WithTimeout(endpoint.WithNodeID(ctx, nodeID, endpoint.WithFallback(false)), ttl)
		reply := &Ydb_Discovery.WhoAmIResponse{}
		err = balancer.Invoke(
			callCtx,
			Ydb_Discovery_V1.DiscoveryService_WhoAmI_FullMethodName,
			&Ydb_Discovery.WhoAmIRequest{},
			reply,
		)
		cancel()
		require.Error(t, err)
	}

	for _, nodeID := range nodeIDs {
		require.NotNil(t, channels[nodeID])
	}

	require.Eventually(t, func() bool {
		for _, nodeID := range nodeIDs {
			if channels[nodeID].GetState() != connectivity.Idle {
				return false
			}
		}

		return true
	}, 5*time.Second, 10*time.Millisecond)

	require.ElementsMatch(t, nodeIDs, activeNodeIDs(balancer),
		"parking must keep Discovery wrappers in the balancer",
	)
	require.NoError(t, balancer.Close(ctx))

	for _, nodeID := range nodeIDs {
		require.Equal(t, connectivity.Shutdown, channels[nodeID].GetState())
	}
}
