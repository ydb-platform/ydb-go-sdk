package balancer

import (
	"context"
	"fmt"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
	"google.golang.org/grpc/status"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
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
	for range 2 {
		require.True(t, xerrors.IsTransportError(rpc(strict), codes.Unavailable))
	}
	require.NoError(t, rpc(soft))
	require.NoError(t, rpc(ctx))
}

func TestPenalizedNodesShareLoad(t *testing.T) {
	for _, kind := range []penaltyKind{overloadPenalty, failurePenalty, shutdownPenalty} {
		p := userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local")
		b := newTestBalancer(t, config.New(config.WithBalancer(p)))
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), locationEndpoints("local", "remote"), ""))
		nodes := b.connections().All()
		for _, cc := range nodes {
			b.penalize(cc, kind)
		}

		for _, busy := range nodes {
			busy.InFlight.Store(20)
			for range 10 {
				selected, err := b.acquireConn(t.Context())
				require.NoError(t, err)
				require.NotSame(t, busy, selected, "penalty %d", kind)
				selected.InFlight.Add(-1)
			}
			busy.InFlight.Store(0)
		}
		for range 10 {
			_, err := b.acquireConn(t.Context())
			require.NoError(t, err)
		}
		for _, cc := range nodes {
			require.EqualValues(t, 5, cc.InFlight.Swap(0))
		}
	}
}

func TestIndependentRPCsPreferOverloadedNode(t *testing.T) {
	ctx := t.Context()
	var requests []string
	b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
		_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
		_ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		node := path.Base(cc.Target())
		requests = append(requests, node)
		if node == "node1:2135" {
			return status.Error(codes.Unavailable, "down")
		}
		if len(requests) <= 3 {
			return status.Error(codes.ResourceExhausted, "busy")
		}

		return nil
	}))
	rpc := func(ctx context.Context) error { return b.Invoke(ctx, "/test", nil, nil) }
	require.True(t, xerrors.IsTransportError(rpc(userBalancers.WithNodeID(ctx, 1)), codes.Unavailable))
	require.True(t, xerrors.IsTransportError(rpc(ctx), codes.ResourceExhausted))

	require.True(t, xerrors.IsTransportError(rpc(ctx), codes.ResourceExhausted))
	for range 9 {
		require.NoError(t, rpc(ctx))
	}
	require.NotContains(t, requests[2:], "node1:2135")
}

func TestOverloadedNodeBeforeFailedNode(t *testing.T) {
	for _, limit := range []int{0, 1, 2} {
		p := userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local")
		b := newTestBalancer(t, config.New(config.WithBalancer(userBalancers.WithMaxConnections(p, limit))))
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), locationEndpoints("local", "remote"), ""))
		local, remote := b.connections().All()[0], b.connections().All()[1]
		b.penalize(local, overloadPenalty)
		require.Same(t, remote, b.connections().Next(), "a healthy fallback takes priority over overload")
		b.penalize(local, failurePenalty)
		b.penalize(remote, overloadPenalty)

		for range 2 {
			require.Same(t, remote, b.connections().Next())
		}
		b.penalize(remote, overloadPenalty)
		for range 2 {
			require.Same(t, remote, b.connections().Next())
		}
		expirePenalties(b, local)
		selected, err := b.nextConn(t.Context())
		require.NoError(t, err)
		require.Same(t, local, selected)
	}
}

func TestReplacePenalizedNodeWithinSameTier(t *testing.T) {
	for _, kind := range []penaltyKind{overloadPenalty, failurePenalty} {
		p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
		b := newTestBalancer(t, config.New(config.WithBalancer(p)))
		b.shuffle = noShuffle
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2, 3, 4), ""))
		nodes := b.connections().All()
		b.penalize(nodes[2], shutdownPenalty)
		for _, id := range []int{0, 1, 3} {
			b.penalize(nodes[id], kind)
		}
		require.ElementsMatch(t, []uint32{1, 4}, activeNodeIDs(b))
		b.penalize(nodes[3], kind)
		require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))
		b.penalize(nodes[3], shutdownPenalty)
		require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))
	}
}

func TestRetryPrefersOverloadToFailure(t *testing.T) {
	for _, overloads := range []int{1, 8} {
		t.Run(fmt.Sprintf("overloads=%d", overloads), func(t *testing.T) {
			ctx := t.Context()
			var attempts int
			b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
				_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
				_ grpc.UnaryInvoker, _ ...grpc.CallOption,
			) error {
				if path.Base(cc.Target()) == "node1:2135" {
					require.Zero(t, attempts, "a retry returned to the unavailable node")

					return status.Error(codes.Unavailable, "down")
				}
				attempts++
				if attempts <= overloads {
					return status.Error(codes.ResourceExhausted, "busy")
				}

				return nil
			}))
			rpc := func(ctx context.Context) error { return b.Invoke(ctx, "/test", nil, nil) }
			require.True(t, xerrors.IsTransportError(rpc(userBalancers.WithNodeID(ctx, 1)), codes.Unavailable))
			var delays recordingBackoff
			require.NoError(t, retry.Retry(ctx, rpc, retry.WithIdempotent(true),
				retry.WithSlowBackoff(&delays), retry.WithFastBackoff(&delays)))
			require.Equal(t, overloads+1, attempts)
			require.Len(t, delays, overloads)
			for i, step := range delays {
				require.Equal(t, i, step)
			}
		})
	}
}

func TestShutdownNodeStaysOutOfActiveSet(t *testing.T) {
	for _, limit := range []int{0, 1} {
		p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), limit)
		b := newTestBalancer(t, config.New(config.WithBalancer(p)))
		b.shuffle = noShuffle
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2), ""))

		first, second := b.connections().All()[0], b.connections().All()[1]
		b.penalize(first, shutdownPenalty)
		for range 2 {
			b.penalize(second, overloadPenalty)
			require.Same(t, second, b.connections().Next())
		}
		b.penalize(second, failurePenalty)
		require.Same(t, second, b.connections().Next())
	}
}

func TestShutdownAsLastResort(t *testing.T) {
	b := newTestBalancer(t, config.New())
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2, 3), ""))
	for _, cc := range b.connections().All() {
		b.penalize(cc, failurePenalty)
	}
	nodes := b.connections().All()
	b.penalize(nodes[0], shutdownPenalty)
	require.ElementsMatch(t, []uint32{2, 3}, activeNodeIDs(b))
	nodes[1].InFlight.Store(1)
	require.Same(t, nodes[2], b.connections().Next())

	b.penalize(nodes[1], shutdownPenalty)
	require.Equal(t, []uint32{3}, activeNodeIDs(b))

	b.penalize(nodes[2], shutdownPenalty)
	require.ElementsMatch(t, nodes, b.connections().candidates)

	expirePenalties(b, nodes[1])
	selected, err := b.nextConn(t.Context())
	require.NoError(t, err)
	require.Same(t, nodes[1], selected)
	require.Equal(t, []uint32{2}, activeNodeIDs(b))
}

func TestRPCRecoversWithOpenStreamAndConnectionLimit(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New(startDynamicDiscoveryServer(t, []uint32{1}).endpoint(), endpoint.WithID(1)),
		endpoint.New(startDynamicDiscoveryServer(t, []uint32{2}).endpoint(), endpoint.WithID(2)),
	}
	const overloaded = Ydb.StatusIds_OVERLOADED
	for _, test := range []struct {
		name       string
		streamNode int
		failure    Ydb.StatusIds_StatusCode
		preferred  uint32
	}{
		{"unavailable/first node", 0, 0, 0},
		{"unavailable/second node", 1, 0, 0},
		{"unavailable/prefer failed peer", 1, 0, 1},
		{"unavailable/prefer recovered node", 1, 0, 2},
		{"unavailable/prefer missing node", 1, 0, 99},
		{"overloaded/first node", 0, overloaded, 0},
		{"overloaded/second node", 1, overloaded, 0},
		{"overloaded/prefer recovered node", 1, overloaded, 2},
	} {
		t.Run(test.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var recovered, target string
			b := newTestBalancer(t, config.New(
				config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1)),
				config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials()),
					grpc.WithUnaryInterceptor(func(
						_ context.Context, _ string, _, reply any, cc *grpc.ClientConn,
						_ grpc.UnaryInvoker, _ ...grpc.CallOption,
					) error {
						target = path.Base(cc.Target())
						if target == recovered {
							reply.(*Ydb_Query.CreateSessionResponse).Status = Ydb.StatusIds_SUCCESS

							return nil
						}
						if test.failure == 0 {
							return status.Error(codes.Unavailable, "node down")
						}
						reply.(*Ydb_Query.CreateSessionResponse).Status = test.failure

						return nil
					})),
			))
			b.shuffle = noShuffle
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, ""))
			stream, err := healthpb.NewHealthClient(b).Watch(
				userBalancers.WithNodeID(ctx, endpoints[test.streamNode].NodeID()), &healthpb.HealthCheckRequest{},
			)
			require.NoError(t, err)
			_, err = stream.Recv()
			require.NoError(t, err)

			client := Ydb_Query_V1.NewQueryServiceClient(b)
			createSession := func(ctx context.Context) error {
				_, err := client.CreateSession(PenalizeOnSessionCreate(ctx), &Ydb_Query.CreateSessionRequest{})

				return err
			}
			rpc := func() error { return createSession(ctx) }
			isFailure := func(err error) bool {
				if test.failure != 0 {
					return xerrors.IsOperationError(err, test.failure)
				}

				return xerrors.IsTransportError(err, codes.Unavailable)
			}
			for _, ep := range endpoints {
				require.True(t, isFailure(rpc()))
				require.Equal(t, ep.Address(), target)
			}

			recovered = endpoints[test.streamNode].Address()
			if test.streamNode == 0 {
				require.True(t, isFailure(rpc()))
				require.Equal(t, endpoints[1].Address(), target)
			}
			node := b.connections().All()[test.streamNode]
			before := node.penalty.Load()
			createCtx := ctx
			if test.preferred != 0 {
				createCtx = userBalancers.WithNodeID(ctx, test.preferred)
			}
			require.NoError(t, createSession(createCtx))
			require.Equal(t, recovered, target)
			require.Equal(t, before.kind, node.penaltyAt(time.Now()))
			require.Equal(t, before.until, node.penalty.Load().until)

			recovered = ""
			require.True(t, isFailure(rpc()))
			recovered = node.Address()
			require.Equal(t, recovered, target)
			require.NoError(t, rpc())
			require.Equal(t, recovered, target)

			recovered = endpoints[1-test.streamNode].Address()
			require.True(t, isFailure(rpc()))
			requireRPCRecovery(t, rpc, isFailure)
			require.NoError(t, rpc())
		})
	}
}

func TestPenaltyStreakWithConnectionLimit(t *testing.T) {
	ctx := t.Context()
	var duringRPC func()
	b := newTestBalancer(t, config.New(
		config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1)),
		config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
			context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption,
		) error {
			if duringRPC != nil {
				duringRPC()
			}

			return nil
		})),
	))
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, activeSetEndpoints(1, 2), ""))
	first, second := b.connections().All()[0], b.connections().All()[1]
	b.penalize(first, overloadPenalty)
	b.penalize(second, overloadPenalty)
	require.NoError(t, b.Invoke(userBalancers.WithNodeID(ctx, 2), "/session", nil, nil))
	b.penalize(second, overloadPenalty)
	require.Same(t, first, b.connections().Next(), "a pinned success must not hide persistent overload")

	b.penalize(second, failurePenalty)
	b.penalize(first, failurePenalty)
	require.Same(t, second, b.connections().Next())
	require.NoError(t, b.Invoke(userBalancers.WithNodeID(ctx, 1), "/session", nil, nil))
	require.False(t, second.penalty.Load().succeeded, "a session RPC can reach its owner through another node")
	strict := endpoint.WithNodeID(ctx, 2, endpoint.WithFallback(false))
	require.NoError(t, b.Invoke(PenalizeOnSessionCreate(strict), "/create", nil, nil))
	require.False(t, second.penalty.Load().succeeded, "a strict pin bypasses normal selection")

	until := second.penalty.Load().until
	require.NoError(t, b.Invoke(ctx, "/test", nil, nil))
	b.penalize(second, overloadPenalty)
	require.Same(t, second, b.connections().Next())
	require.Equal(t, failurePenalty, second.penaltyAt(time.Now()))
	require.Equal(t, until, second.penalty.Load().until)

	duringRPC = func() { b.penalize(second, overloadPenalty) }
	require.NoError(t, b.Invoke(ctx, "/test", nil, nil))
	require.Same(t, first, b.connections().Next())
	b.penalize(first, failurePenalty)
	require.Same(t, second, b.connections().Next())
	b.penalize(second, failurePenalty)
	require.Same(t, first, b.connections().Next(), "a late success must not interrupt a newer failure streak")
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

	requireRPCRecovery(t, rpc, func(err error) bool {
		return xerrors.IsTransportError(err, codes.Unavailable)
	})
	require.NoError(t, rpc())
}

func requireRPCRecovery(t *testing.T, rpc func() error, isFailure func(error) bool) {
	t.Helper()
	var err error
	for range 2 {
		if err = rpc(); err == nil {
			return
		}
		require.True(t, isFailure(err), "%v", err)
	}
	require.NoError(t, err, "RPC did not reach recovered node within two attempts")
}

type recordingBackoff []int

func (steps *recordingBackoff) Delay(i int) time.Duration {
	*steps = append(*steps, i)

	return 0
}
