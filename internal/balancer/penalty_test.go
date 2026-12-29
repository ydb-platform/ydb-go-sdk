package balancer

import (
	"context"
	"fmt"
	"path"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func TestPenaltyTTL(t *testing.T) {
	b, clock := newTestBalancerWithClock(t, config.New())
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1), ""))
	cc := b.connections().All()[0]
	b.penalize(cc, overloadPenalty)
	clock.Advance(4 * time.Second)
	require.Equal(t, overloadPenalty, cc.penaltyAt(clock.Now()))
	clock.Advance(time.Second)
	require.Equal(t, noPenalty, cc.penaltyAt(clock.Now()))

	b.penalize(cc, failurePenalty)
	clock.Advance(time.Second)
	b.penalize(cc, failurePenalty)
	clock.Advance(4 * time.Second)
	require.Equal(t, failurePenalty, cc.penaltyAt(clock.Now()))
	clock.Advance(time.Second)
	require.Equal(t, noPenalty, cc.penaltyAt(clock.Now()))

	b.penalize(cc, shutdownPenalty)
	clock.Advance(59 * time.Second)
	b.penalize(cc, failurePenalty)
	require.Equal(t, shutdownPenalty, cc.penaltyAt(clock.Now()))
	clock.Advance(time.Second)
	require.Equal(t, noPenalty, cc.penaltyAt(clock.Now()))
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
				selected, _, err := b.acquireConn(t.Context())
				require.NoError(t, err)
				require.NotSame(t, busy, selected, "penalty %d", kind)
				selected.InFlight.Add(-1)
			}
			busy.InFlight.Store(0)
		}
		for range 10 {
			_, _, err := b.acquireConn(t.Context())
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
	for _, limited := range []bool{false, true} {
		p := userBalancers.PreferLocationsWithFallback(userBalancers.RandomChoice(), "local")
		if limited {
			p = userBalancers.WithMaxConnections(p, 2)
		}
		b, clock := newTestBalancerWithClock(t, config.New(config.WithBalancer(p)))
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), locationEndpoints("local", "remote"), ""))
		local, remote := b.connections().All()[0], b.connections().All()[1]
		b.penalize(local, overloadPenalty)
		require.Same(t, remote, b.connections().Next(), "a healthy fallback takes priority over overload")
		b.penalize(local, failurePenalty)
		clock.Advance(time.Second)
		b.penalize(remote, overloadPenalty)

		for range 2 {
			require.Same(t, remote, b.connections().Next())
		}
		before := b.connections()
		b.penalize(remote, overloadPenalty)
		require.Same(t, before, b.connections(), "no spare node to rotate in")
		for range 2 {
			require.Same(t, remote, b.connections().Next())
		}
		clock.Advance(4 * time.Second)
		selected, err := b.nextConn(t.Context())
		require.NoError(t, err)
		require.Same(t, local, selected)
	}
}

func TestReplacePenalizedNodeWithinSameTier(t *testing.T) {
	for _, kind := range []penaltyKind{overloadPenalty, failurePenalty} {
		p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
		b, clock := newTestBalancerWithClock(t, config.New(config.WithBalancer(p)))
		b.shuffle = noShuffle
		endpoints := activeSetEndpoints(1, 2, 3, 4, 5)
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))
		nodes := b.connections().All()
		b.penalize(nodes[2], shutdownPenalty)
		b.penalize(nodes[0], kind)
		clock.Advance(time.Second)
		b.penalize(nodes[1], kind)
		b.penalize(nodes[3], kind)
		b.penalize(nodes[4], kind)
		require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))
		firstExpiry := b.connections().expires
		b.penalize(nodes[0], kind)
		require.Equal(t, nodes[3].penalty.Load().until, nodes[0].penalty.Load().until)
		require.ElementsMatch(t, []uint32{2, 4}, activeNodeIDs(b))
		clock.Advance(clock.Until(firstExpiry))
		b.refresh(b.connections(), clock.Now())
		require.ElementsMatch(t, []uint32{2, 4}, activeNodeIDs(b))
		b.shuffle = reverseShuffle
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))
		require.ElementsMatch(t, []uint32{2, 4}, activeNodeIDs(b))
		b.penalize(nodes[3], shutdownPenalty)
		require.ElementsMatch(t, []uint32{2, 5}, activeNodeIDs(b))
		b.penalize(nodes[4], shutdownPenalty)
		require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))
		before := b.connections()
		b.penalize(nodes[0], kind)
		require.Same(t, before, b.connections(), "only worse penalties outside the active set")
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
				attempts++
				if path.Base(cc.Target()) == "node1:2135" {
					require.Equal(t, 1, attempts, "a retry returned to the unavailable node")

					return status.Error(codes.Unavailable, "down")
				}
				if attempts <= overloads+1 {
					return status.Error(codes.ResourceExhausted, "busy")
				}

				return nil
			}))
			rpc := func(ctx context.Context) error { return b.Invoke(ctx, "/test", nil, nil) }
			require.True(t, xerrors.IsTransportError(rpc(userBalancers.WithNodeID(ctx, 1)), codes.Unavailable))
			backoff := retry.Backoff(time.Nanosecond, 1, 0)
			require.NoError(t, retry.Retry(ctx, rpc, retry.WithIdempotent(true),
				retry.WithSlowBackoff(backoff), retry.WithFastBackoff(backoff)))
			require.Equal(t, overloads+2, attempts)
		})
	}
}

func TestShutdownNodeStaysOutOfActiveSet(t *testing.T) {
	for _, limited := range []bool{false, true} {
		p := userBalancers.RandomChoice()
		if limited {
			p = userBalancers.WithMaxConnections(p, 2)
		}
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
	b, clock := newTestBalancerWithClock(t, config.New())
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

	clock.Advance(time.Second)
	b.penalize(nodes[0], shutdownPenalty)
	b.penalize(nodes[2], shutdownPenalty)
	require.ElementsMatch(t, nodes, b.connections().candidates)

	clock.Advance(59 * time.Second)
	selected, err := b.nextConn(t.Context())
	require.NoError(t, err)
	require.Same(t, nodes[1], selected)
	require.Equal(t, []uint32{2}, activeNodeIDs(b))
}

func TestRPCRecoversAfterConcurrentFailuresWithConnectionLimit(t *testing.T) {
	for _, recovered := range []string{"a:2135", "b:2135"} {
		t.Run(recovered, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			const burst = 5
			var onB atomic.Int32
			ready := make(chan struct{})
			b, _ := newTestBalancerWithClock(t, config.New(
				config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)),
				config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
					_ context.Context, _ string, _, _ any, cc *grpc.ClientConn,
					_ grpc.UnaryInvoker, _ ...grpc.CallOption,
				) error {
					node := path.Base(cc.Target())
					if node == "b:2135" && onB.Load() < burst {
						if onB.Add(1) == burst {
							close(ready)
						}
						select {
						case <-ctx.Done():
							return ctx.Err()
						case <-ready:
							return status.Error(codes.Unavailable, "concurrent failures")
						}
					}
					if node == recovered && onB.Load() == burst {
						return nil
					}

					return status.Error(codes.Unavailable, "node down")
				})),
			))
			b.shuffle = noShuffle
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
				endpoint.New("a:2135", endpoint.WithID(1)),
				endpoint.New("b:2135", endpoint.WithID(2)),
				endpoint.New("c:2135", endpoint.WithID(3)),
			}, ""))
			rpc := func(ctx context.Context) error { return b.Invoke(ctx, "/test", nil, nil) }
			for _, id := range []uint32{1, 3} {
				err := rpc(userBalancers.WithNodeID(ctx, id))
				require.True(t, xerrors.IsTransportError(err, codes.Unavailable))
			}
			b.connections().connByNodeID[3].InFlight.Add(1)
			defer b.connections().connByNodeID[3].InFlight.Add(-1)

			errs := make(chan error, burst)
			for range burst {
				go func() { errs <- rpc(ctx) }()
			}
			for range burst {
				err := <-errs
				require.True(t, xerrors.IsTransportError(err, codes.Unavailable), "%v", err)
			}
			require.EqualValues(t, burst, onB.Load())

			if recovered == "b:2135" {
				require.True(t, xerrors.IsTransportError(rpc(ctx), codes.Unavailable))
			}
			require.NoError(t, rpc(ctx))
		})
	}
}

func BenchmarkRepeatedPenalty(b *testing.B) {
	const limit = 2
	ids := make([]uint32, 1000)
	for i := range ids {
		ids[i] = uint32(i + 1)
	}
	for _, tt := range []struct {
		name string
		kind penaltyKind
	}{
		{"AllFailed", failurePenalty},
		{"OnlyTwoOverloaded", overloadPenalty},
	} {
		b.Run(tt.name, func(b *testing.B) {
			p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), limit)
			bal, _ := newTestBalancerWithClock(b, config.New(config.WithBalancer(p)))
			require.NoError(b, bal.applyDiscoveredEndpoints(b.Context(), activeSetEndpoints(ids...), ""))
			for i, cc := range bal.connections().All() {
				if i < limit {
					bal.penalize(cc, tt.kind)
				} else {
					bal.penalize(cc, failurePenalty)
				}
			}
			b.ReportAllocs()
			for b.Loop() {
				bal.penalize(bal.connections().Next(), tt.kind)
			}
		})
	}
}
