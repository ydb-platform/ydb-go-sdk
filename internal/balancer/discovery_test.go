package balancer

import (
	"context"
	"net/url"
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
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

func TestAdaptiveDiscovery(t *testing.T) {
	const interval = 2 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	clock := clockwork.NewFakeClock()

	type reply struct {
		hash string
		node uint32
		err  error
	}
	type call struct {
		hash     string
		started  time.Time
		deadline time.Time
		done     <-chan struct{}
		reply    chan reply
	}
	requests := make(chan call, 1)
	var calls atomic.Uint32
	server := mock.Server(t, mock.WithListEndpoints(func(
		ctx context.Context, req *Ydb_Discovery.ListEndpointsRequest, res *Ydb_Discovery.ListEndpointsResult,
	) error {
		deadline, _ := ctx.Deadline()
		request := call{
			hash:     string(req.GetSnapshotHash()),
			started:  time.Now(),
			deadline: deadline,
			done:     ctx.Done(),
			reply:    make(chan reply, 1),
		}
		bootstrap := calls.Add(1) == 1
		select {
		case requests <- request:
		case <-ctx.Done():
			return ctx.Err()
		}
		if bootstrap {
			res.SnapshotHash = []byte("initial")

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
	cfg := config.New(
		config.WithEndpoint(address.Host),
		config.WithDatabase(address.Path),
		config.WithBalancer(userBalancers.RandomChoice()),
		config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	pool := conn.NewPool(ctx, cfg)
	t.Cleanup(func() { require.NoError(t, pool.RemoveRef(context.Background())) })
	b, err := New(ctx, cfg, pool, discoveryConfig.WithInterval(interval), discoveryConfig.WithClock(clock))
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close(context.Background()) })

	next := func(hash string) call {
		t.Helper()
		select {
		case request := <-requests:
			require.Equal(t, hash, request.hash)
			if hash != "" {
				require.True(t, request.deadline.After(request.started), "poll must have an active deadline")
				require.LessOrEqual(t, request.deadline.Sub(request.started), interval+10*time.Millisecond)
			}

			return request
		case <-ctx.Done():
			t.Fatalf("no discovery request with hash %q: %v", hash, ctx.Err())

			return call{}
		}
	}
	advance := func(delay time.Duration) {
		t.Helper()
		require.NoError(t, clock.BlockUntilContext(ctx, 1))
		clock.Advance(delay - time.Nanosecond)
		require.NoError(t, clock.BlockUntilContext(ctx, 1))
		clock.Advance(time.Nanosecond)
	}
	waitCanceled := func(request call) {
		t.Helper()
		select {
		case <-request.done:
			require.Less(t, time.Now(), request.deadline, "poll must be canceled before its deadline")
		case <-ctx.Done():
			t.Fatalf("discovery request with hash %q was not canceled: %v", request.hash, ctx.Err())
		}
	}

	next("")
	next("initial").reply <- reply{node: 1}
	require.Equal(t, []uint32{1}, activeNodeIDs(b))
	advance(interval)
	next("").reply <- reply{hash: "A", node: 2}
	pollA := next("A")
	require.Equal(t, []uint32{2}, activeNodeIDs(b))
	pollA.reply <- reply{hash: "B", node: 3}
	advance(250 * time.Millisecond)
	pollB := next("B")
	require.LessOrEqual(t, pollB.deadline.Sub(pollB.started), interval-250*time.Millisecond+10*time.Millisecond)
	require.Equal(t, []uint32{3}, activeNodeIDs(b))
	pollB.reply <- reply{node: 4}

	advance(interval)
	periodic := next("")
	require.Equal(t, []uint32{4}, activeNodeIDs(b))
	periodic.reply <- reply{hash: "C", node: 5}
	pollC := next("C")
	require.Equal(t, []uint32{5}, activeNodeIDs(b))
	b.forceDiscovery()
	waitCanceled(pollC)
	next("").reply <- reply{hash: "D", node: 6}
	advance(250 * time.Millisecond)
	pollD := next("D")
	require.Equal(t, []uint32{6}, activeNodeIDs(b))
	pollD.reply <- reply{err: status.Error(codes.Unavailable, "discovery unavailable")}

	advance(time.Second)
	next("").reply <- reply{hash: "E", node: 7}
	advance(time.Second)
	pollE := next("E")
	require.Equal(t, []uint32{7}, activeNodeIDs(b))
	require.NoError(t, b.Close(ctx))
	waitCanceled(pollE)
}

func TestDiscoveryPollDeadlineKeepsSnapshot(t *testing.T) {
	errDeadline := xerrors.TransportError(status.Error(codes.DeadlineExceeded, "discovery deadline"))
	b := &Balancer{
		driverConfig: config.New(),
		discover: func(context.Context, *grpc.ClientConn, []byte) (discovery.Snapshot, error) {
			return discovery.Snapshot{}, errDeadline
		},
	}
	ctx, cancel := context.WithTimeout(t.Context(), 0)
	defer cancel()

	hash := []byte("current")
	nextHash, err := b.clusterDiscoveryAttempt(ctx, nil, hash)
	require.NoError(t, err)
	require.Equal(t, hash, nextHash)

	_, err = b.clusterDiscoveryAttempt(ctx, nil, nil)
	require.ErrorIs(t, err, errDeadline)
	_, err = b.clusterDiscoveryAttempt(t.Context(), nil, hash)
	require.ErrorIs(t, err, errDeadline)
}
