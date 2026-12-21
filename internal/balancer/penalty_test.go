package balancer

import (
	"context"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

func TestPenaltyTTL(t *testing.T) {
	cc := electorConnection(t, "node", 1, false)
	now := time.Now()
	cc.penalize(overloadPenalty, now)
	require.Equal(t, overloadPenalty, cc.penaltyAt(now.Add(4*time.Second)))
	require.Equal(t, noPenalty, cc.penaltyAt(now.Add(5*time.Second)))

	now = now.Add(5 * time.Second)
	cc.penalize(failurePenalty, now)
	cc.penalize(failurePenalty, now.Add(time.Second))
	require.Equal(t, failurePenalty, cc.penaltyAt(now.Add(5*time.Second)))
	require.Equal(t, noPenalty, cc.penaltyAt(now.Add(6*time.Second)))

	now = now.Add(6 * time.Second)
	cc.penalize(shutdownPenalty, now)
	cc.penalize(failurePenalty, now.Add(10*time.Second))
	require.Equal(t, shutdownPenalty, cc.penaltyAt(now.Add(59*time.Second)))
	require.Equal(t, noPenalty, cc.penaltyAt(now.Add(time.Minute)))
}

func TestRPCOverloadPreservesNodePin(t *testing.T) {
	ctx := t.Context()
	failure := codes.ResourceExhausted
	b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
		_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
		_ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		if path.Base(cc.Target()) == "node1:2135" {
			return status.Error(failure, "node1 failed")
		}

		return nil
	}))
	b.connections().connByNodeID[2].InFlight.Store(1)
	strict := endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false))
	soft := userBalancers.WithNodeID(ctx, 1)
	rpc := func(ctx context.Context) error { return b.Invoke(ctx, "/test", nil, nil) }

	require.True(t, xerrors.IsTransportError(rpc(strict), codes.ResourceExhausted))
	require.NoError(t, rpc(ctx))
	require.True(t, xerrors.IsTransportError(rpc(strict), codes.ResourceExhausted))
	require.True(t, xerrors.IsTransportError(rpc(soft), codes.ResourceExhausted))
	require.NoError(t, rpc(ctx))

	failure = codes.Unavailable
	require.True(t, xerrors.IsTransportError(rpc(strict), codes.Unavailable))
	require.ErrorIs(t, rpc(strict), ErrNoEndpoints)
	require.NoError(t, rpc(soft))
	require.NoError(t, rpc(ctx))
}

func TestOverloadedNodesShareLoad(t *testing.T) {
	b := newTestBalancer(t, config.New())
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2), ""))
	for _, cc := range b.connections().All() {
		b.pessimizeOnError(t.Context(), cc, status.Error(codes.ResourceExhausted, "overloaded"))
	}
	before := b.connections()
	b.penalize(before.Next(), overloadPenalty)
	require.Same(t, before, b.connections(), "renewing overload does not change the candidate group")

	for range 10 {
		cc, err := b.acquireConn(t.Context())
		require.NoError(t, err)
		defer cc.InFlight.Add(-1)
	}
	for _, cc := range b.connections().All() {
		require.EqualValues(t, 5, cc.InFlight.Load())
	}
}

func TestOverloadedNodeBeforeFailedNode(t *testing.T) {
	for _, limit := range []int{0, 1} {
		p := userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local")
		b := newTestBalancer(t, config.New(config.WithBalancer(userBalancers.WithMaxConnections(p, limit))))
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), locationEndpoints("local", "remote"), ""))
		local, remote := b.connections().All()[0], b.connections().All()[1]
		b.penalize(local, overloadPenalty)
		require.Same(t, remote, b.connections().Next(), "a healthy fallback takes priority over overload")
		b.pessimizeOnError(t.Context(), local, status.Error(codes.Unavailable, "unavailable"))
		b.pessimizeOnError(t.Context(), remote, status.Error(codes.ResourceExhausted, "overloaded"))

		selected, err := b.nextConn(t.Context())
		require.NoError(t, err)
		require.Same(t, remote, selected)
		expirePenalties(b, local)
		selected, err = b.nextConn(t.Context())
		require.NoError(t, err)
		require.Same(t, local, selected)
	}
}

func TestFailedNodesRotateAcrossConnectionLimit(t *testing.T) {
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	b := newTestBalancer(t, config.New(config.WithBalancer(p)))
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2, 3), ""))
	for _, cc := range b.connections().All() {
		b.penalize(cc, failurePenalty)
	}
	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))
	b.penalize(b.connections().connByNodeID[2], failurePenalty)
	require.Equal(t, []uint32{3, 1}, activeNodeIDs(b))
}

func TestRPCRecoversWithOpenStreamAndConnectionLimit(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New(startDynamicDiscoveryServer(t, []uint32{1}).endpoint(), endpoint.WithID(1)),
		endpoint.New(startDynamicDiscoveryServer(t, []uint32{2}).endpoint(), endpoint.WithID(2)),
	}
	for i, name := range []string{"first node", "second node"} {
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var recovered, target string
			b := newTestBalancer(t, config.New(
				config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1)),
				config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithUnaryInterceptor(func(
						_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
						_ grpc.UnaryInvoker, _ ...grpc.CallOption,
					) error {
						target = path.Base(cc.Target())
						if target != recovered {
							return status.Error(codes.Unavailable, "node down")
						}

						return nil
					})),
			))
			b.shuffle = noShuffle
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
			stream, err := healthpb.NewHealthClient(b).Watch(
				userBalancers.WithNodeID(ctx, endpoints[i].NodeID()), &healthpb.HealthCheckRequest{},
			)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.NoError(t, err)

			rpc := func() error { return b.Invoke(ctx, "/test", nil, nil) }
			for _, ep := range endpoints {
				require.True(t, xerrors.IsTransportError(rpc(), codes.Unavailable))
				require.Equal(t, ep.Address(), target)
			}

			recovered = endpoints[i].Address()
			requireRPCRecovery(t, rpc)
			require.NoError(t, rpc())

			recovered = endpoints[1-i].Address()
			require.True(t, xerrors.IsTransportError(rpc(), codes.Unavailable))
			requireRPCRecovery(t, rpc)
			require.NoError(t, rpc())
		})
	}
}

func TestRPCRecoversAfterConcurrentFailuresWithConnectionLimit(t *testing.T) {
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	const burst = 5
	var onA, onB atomic.Int32
	ready := make(chan struct{})
	b := newTestBalancer(t, config.New(
		config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1)),
		config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
			_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
			_ grpc.UnaryInvoker, _ ...grpc.CallOption,
		) error {
			if path.Base(cc.Target()) == "a:2135" {
				onA.Add(1)

				return status.Error(codes.Unavailable, "A is down")
			}
			index := onB.Add(1)
			if index > burst {
				return nil
			}
			if index == burst {
				close(ready)
			}
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-ready:
				return status.Error(codes.Unavailable, "B transient")
			}
		})),
	))
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New("a:2135", endpoint.WithID(1)), endpoint.New("b:2135", endpoint.WithID(2)),
	}, ""))
	rpc := func() error { return b.Invoke(ctx, "/test", nil, nil) }
	require.True(t, xerrors.IsTransportError(rpc(), codes.Unavailable))

	errs := make(chan error, burst)
	for range burst {
		go func() { errs <- rpc() }()
	}
	for range burst {
		err := <-errs
		require.True(t, xerrors.IsTransportError(err, codes.Unavailable), "%v", err)
	}
	require.EqualValues(t, 1, onA.Load())
	require.EqualValues(t, burst, onB.Load())

	requireRPCRecovery(t, rpc)
	require.NoError(t, rpc())
}

func requireRPCRecovery(t *testing.T, rpc func() error) {
	t.Helper()
	var err error
	for range 2 {
		if err = rpc(); err == nil {
			return
		}
		require.True(t, xerrors.IsTransportError(err, codes.Unavailable), "%v", err)
	}
	require.NoError(t, err, "RPC did not reach recovered node within two attempts")
}
