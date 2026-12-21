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
	for _, code := range []codes.Code{codes.ResourceExhausted, codes.Unavailable} {
		t.Run(code.String(), func(t *testing.T) {
			p := userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local")
			b := newTestBalancer(t, config.New(config.WithBalancer(p)))
			require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), locationEndpoints("local", "remote"), ""))
			for _, cc := range b.connections().All() {
				require.Error(t, b.pessimizeOnError(t.Context(), cc, status.Error(code, "node failed")))
			}

			first, second := b.connections().All()[0], b.connections().All()[1]
			if code == codes.ResourceExhausted {
				for _, busy := range []*balancerConn{first, second} {
					busy.InFlight.Store(20)
					for range 10 {
						selected, err := b.acquireConn(t.Context())
						require.NoError(t, err)
						require.NotSame(t, busy, selected)
						selected.InFlight.Add(-1)
					}
					busy.InFlight.Store(0)
				}
			}
			for range 10 {
				_, err := b.acquireConn(t.Context())
				require.NoError(t, err)
			}
			require.EqualValues(t, 5, first.InFlight.Swap(0))
			require.EqualValues(t, 5, second.InFlight.Swap(0))
		})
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

func TestMixedPenaltiesRotateAcrossConnectionLimit(t *testing.T) {
	ctx := t.Context()
	var target string
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	b := newTestBalancer(t, config.New(config.WithBalancer(p), config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
		_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
		_ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		target = path.Base(cc.Target())
		switch target {
		case "a:2135":
			return status.Error(codes.ResourceExhausted, "overloaded")
		case "b:2135":
			return status.Error(codes.Unavailable, "unavailable")
		case "d:2135":
			return nil
		default:
			t.Fatalf("unexpected target %s", target)

			return nil
		}
	}))))
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New("a:2135", endpoint.WithID(1)),
		endpoint.New("b:2135", endpoint.WithID(2)),
		endpoint.New("c:2135", endpoint.WithID(3)),
		endpoint.New("d:2135", endpoint.WithID(4)),
	}, ""))
	b.penalize(b.connections().connByNodeID[2], failurePenalty)
	for _, id := range []uint32{1, 3, 4} {
		b.penalize(b.connections().connByNodeID[id], overloadPenalty)
	}
	require.Equal(t, []uint32{1, 3}, activeNodeIDs(b))
	b.penalize(b.connections().connByNodeID[3], shutdownPenalty)
	require.ElementsMatch(t, []uint32{1, 4}, activeNodeIDs(b))
	b.connections().connByNodeID[4].InFlight.Add(1)

	expected := []string{"a:2135", "b:2135", "d:2135"}
	attempt := 0
	require.NoError(t, retry.Retry(ctx, func(attemptCtx context.Context) error {
		cc, err := b.nextConn(ctx)
		require.NoError(t, err)
		require.EqualValues(t, 1, cc.NodeID(), "ordinary traffic still prefers the overloaded node")
		require.ElementsMatch(t, []uint32{1, 4}, activeNodeIDs(b))
		require.Less(t, attempt, len(expected))
		err = b.Invoke(attemptCtx, "/test", nil, nil)
		require.Equal(t, expected[attempt], target)
		attempt++

		return err
	}, retry.WithIdempotent(true), retry.WithFastBackoff(zeroPenaltyBackoff{}),
		retry.WithSlowBackoff(zeroPenaltyBackoff{})))
	require.Equal(t, len(expected), attempt)
}

func TestShutdownNodeStaysOutOfRotation(t *testing.T) {
	for _, limit := range []int{0, 1} {
		p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), limit)
		b := newTestBalancer(t, config.New(config.WithBalancer(p)))
		b.shuffle = noShuffle
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2), ""))

		first, second := b.connections().All()[0], b.connections().All()[1]
		b.penalize(first, shutdownPenalty)
		for range 2 {
			err := b.pessimizeOnError(t.Context(), second, status.Error(codes.ResourceExhausted, "overloaded"))
			require.Error(t, err)
			require.Nil(t, b.connections().retryAfter(err))
			require.Same(t, second, b.connections().Next())
		}
		b.penalize(second, failurePenalty)
		require.Same(t, second, b.connections().Next())
	}
}

func TestRetryAfterDiscovery(t *testing.T) {
	ctx := t.Context()
	b := newTestBalancer(t, config.New())
	nodes := activeSetEndpoints(1, 2)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, nodes, ""))
	first := b.connections().connByNodeID[1]
	err := b.pessimizeOnError(ctx, first, status.Error(codes.ResourceExhausted, "busy"))
	require.Error(t, err)
	require.Nil(t, b.connections().retryAfter(err), "healthy endpoints take priority")

	b.penalize(b.connections().connByNodeID[2], failurePenalty)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, nodes, ""))
	s := b.connections()
	require.Nil(t, s.retryAfter(retry.RetryableError(context.DeadlineExceeded)))
	require.Same(t, s.connByNodeID[2], s.retryAfter(fmt.Errorf("wrapped: %w", err)))

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, nodes[1:], ""))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, nodes, ""))
	b.penalize(b.connections().connByNodeID[1], overloadPenalty)
	require.Nil(t, b.connections().retryAfter(err), "a rejoined endpoint has a new penalty")
}

func TestShutdownDuringRoundRobin(t *testing.T) {
	b := newTestBalancer(t, config.New())
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2, 3), ""))
	for _, cc := range b.connections().All() {
		b.penalize(cc, failurePenalty)
	}
	nodes := b.connections().All()
	b.penalize(nodes[0], shutdownPenalty)
	require.ElementsMatch(t, []uint32{2, 3}, activeNodeIDs(b))
	require.Same(t, nodes[1], b.connections().Next())
	require.Same(t, nodes[2], b.connections().Next())
	b.penalize(nodes[1], failurePenalty)
	require.Same(t, nodes[1], b.connections().Next(), "a late failure must not restart a full rotation")

	b.penalize(nodes[1], shutdownPenalty)
	require.Equal(t, []uint32{3}, activeNodeIDs(b))

	b.penalize(nodes[2], shutdownPenalty)
	for _, id := range []uint32{1, 2, 3, 1} {
		require.Equal(t, id, b.connections().Next().NodeID())
	}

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
	const overloaded, unavailable = Ydb.StatusIds_OVERLOADED, Ydb.StatusIds_UNAVAILABLE
	for _, test := range []struct {
		name       string
		limit      int
		streamNode int
		first      Ydb.StatusIds_StatusCode
		second     Ydb.StatusIds_StatusCode
	}{
		{"unavailable/first node", 0, 0, 0, 0},
		{"unavailable/first node", 1, 0, 0, 0},
		{"unavailable/second node", 0, 1, 0, 0},
		{"unavailable/second node", 1, 1, 0, 0},
		{"overloaded/first node", 0, 0, overloaded, overloaded},
		{"overloaded/first node", 1, 0, overloaded, overloaded},
		{"overloaded/second node", 0, 1, overloaded, overloaded},
		{"overloaded/second node", 1, 1, overloaded, overloaded},
		{"first node overloaded", 0, 1, overloaded, unavailable},
		{"first node overloaded", 1, 1, overloaded, unavailable},
		{"second node overloaded", 0, 0, unavailable, overloaded},
		{"second node overloaded", 1, 0, unavailable, overloaded},
	} {
		t.Run(fmt.Sprintf("%s/limit=%d", test.name, test.limit), func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			var recovered, target string
			b := newTestBalancer(t, config.New(
				config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), test.limit)),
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
						if test.first == 0 {
							return status.Error(codes.Unavailable, "node down")
						}
						res := reply.(*Ydb_Query.CreateSessionResponse)
						res.Status = test.first
						if target == endpoints[1].Address() {
							res.Status = test.second
						}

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
			rpc := func(ctx context.Context) error {
				_, err := client.CreateSession(PenalizeOnSessionCreate(ctx), &Ydb_Query.CreateSessionRequest{})

				return err
			}
			isFailure := func(err error) bool {
				if test.first != 0 {
					return xerrors.IsOperationError(err, test.first, test.second)
				}

				return xerrors.IsTransportError(err, codes.Unavailable)
			}
			order := []int{0, 1}
			if test.limit == 0 && test.streamNode == 0 {
				order = []int{1, 0}
			}
			for _, i := range order {
				require.True(t, isFailure(rpc(ctx)))
				require.Equal(t, endpoints[i].Address(), target)
			}

			for _, node := range []int{test.streamNode, 1 - test.streamNode} {
				recovered = endpoints[node].Address()
				attempts := 0
				require.NoError(t, retry.Retry(ctx, func(attemptCtx context.Context) error {
					attempts++
					require.LessOrEqual(t, attempts, 2)
					err := rpc(attemptCtx)
					if err != nil {
						require.True(t, isFailure(err), "%v", err)
					}

					return err
				}, retry.WithIdempotent(true), retry.WithFastBackoff(zeroPenaltyBackoff{}),
					retry.WithSlowBackoff(zeroPenaltyBackoff{})))
				require.Equal(t, recovered, target)
			}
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

type zeroPenaltyBackoff struct{}

func (zeroPenaltyBackoff) Delay(int) time.Duration { return 0 }
