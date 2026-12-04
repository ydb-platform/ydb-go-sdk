package balancer

import (
	"context"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
)

func TestAdaptiveDiscovery(t *testing.T) {
	const interval = 2 * time.Second
	ctx, cancel := context.WithTimeout(t.Context(), 15*time.Second)
	defer cancel()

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
		request := call{string(req.GetSnapshotHash()), time.Now(), deadline, ctx.Done(), make(chan reply)}
		bootstrap := calls.Add(1) == 1
		select {
		case requests <- request:
		case <-ctx.Done():
			return ctx.Err()
		}
		if bootstrap {
			return nil
		}
		select {
		case result := <-request.reply:
			if result.err != nil {
				return result.err
			}
			candidate := proto.CloneOf(res.GetEndpoints()[0])
			candidate.NodeId = result.node
			res.Endpoints = []*Ydb_Discovery.EndpointInfo{candidate}
			res.SnapshotHash = []byte(result.hash)

			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}))
	address, _ := strings.CutPrefix(server.ConnString(), "grpc://")
	address, _, _ = strings.Cut(address, "/")
	cfg := config.New(
		config.WithEndpoint(address),
		config.WithDatabase("/local"),
		config.WithBalancer(userBalancers.RandomChoice()),
		config.WithGrpcOptions(grpc.WithTransportCredentials(insecure.NewCredentials())),
	)
	pool := conn.NewPool(ctx, cfg)
	t.Cleanup(func() { require.NoError(t, pool.RemoveRef(context.Background())) })
	b, err := New(ctx, cfg, pool, discoveryConfig.WithInterval(interval))
	require.NoError(t, err)
	t.Cleanup(func() { _ = b.Close(context.Background()) })

	next := func(hash string) call {
		t.Helper()
		select {
		case request := <-requests:
			require.Equal(t, hash, request.hash)
			if hash != "" {
				require.True(t, request.deadline.After(request.started), "poll must have an active deadline")
				require.LessOrEqual(t, request.deadline.Sub(request.started), interval)
			}

			return request
		case <-ctx.Done():
			t.Fatalf("no discovery request with hash %q: %v", hash, ctx.Err())

			return call{}
		}
	}
	respond := func(request call, result reply) time.Time {
		t.Helper()
		started := time.Now()
		select {
		case request.reply <- result:
		case <-ctx.Done():
			t.Fatalf("could not reply to discovery request with hash %q: %v", request.hash, ctx.Err())
		}

		return started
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
	require.Equal(t, []uint32{1}, activeNodeIDs(b))
	respond(next(""), reply{hash: "A", node: 2})
	pollA := next("A")
	require.Equal(t, []uint32{2}, activeNodeIDs(b))
	failedAt := respond(pollA, reply{err: status.Error(codes.Unavailable, "discovery unavailable")})
	refresh := next("")
	require.GreaterOrEqual(t, refresh.started.Sub(failedAt), 250*time.Millisecond)
	respond(refresh, reply{hash: "A", node: 2})
	retryA := next("A")
	respond(retryA, reply{hash: "B", node: 3})
	pollB := next("B")
	require.Equal(t, []uint32{3}, activeNodeIDs(b))
	respond(pollB, reply{node: 4})

	periodic := next("")
	require.Equal(t, []uint32{4}, activeNodeIDs(b))
	respond(periodic, reply{hash: "C", node: 5})
	pollC := next("C")
	require.Equal(t, []uint32{5}, activeNodeIDs(b))
	b.forceDiscovery()
	waitCanceled(pollC)
	respond(next(""), reply{hash: "D", node: 6})
	pollD := next("D")
	require.Equal(t, []uint32{6}, activeNodeIDs(b))
	require.NoError(t, b.Close(ctx))
	waitCanceled(pollD)
}

func TestDiscoveryWorkerForceCoalesces(t *testing.T) {
	w := &discoveryWorker{force: make(chan struct{}, 1)}

	w.Force()
	w.Force()

	require.Len(t, w.force, 1)
}
