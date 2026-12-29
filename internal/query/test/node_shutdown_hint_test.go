package test

import (
	"context"
	"net/url"
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

func TestNodeShutdownHintPenalizesSessionNode(t *testing.T) {
	healthy := mock.Server(t, mock.WithClusterNodes(2))
	shuttingDown := mock.Server(t,
		mock.WithClusterNodes(1),
		withSecondNode(t, healthy.ConnString()),
	)

	ctx := t.Context()
	driver, err := ydb.Open(ctx, shuttingDown.ConnString(), ydb.WithAnonymousCredentials())
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(ctx) })

	ctxNode1, cancel := context.WithTimeout(endpoint.WithNodeID(ctx, 1), 5*time.Second)
	defer cancel()

	err = driver.Query().Do(ctxNode1, func(ctx context.Context, s query.Session) error {
		require.EqualValues(t, 1, s.NodeID())
		require.NoError(t, s.Exec(ctx, "SELECT 42"))

		shuttingDown.TriggerNodeShutdown()
		require.Eventually(t, func() bool {
			return s.Status() == "Closed"
		}, time.Second, time.Millisecond)

		return nil
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, shuttingDown.ExecuteQueryCalls())
	require.Zero(t, healthy.ExecuteQueryCalls())

	err = driver.Query().Do(ctxNode1, func(ctx context.Context, s query.Session) error {
		require.EqualValues(t, 2, s.NodeID())

		return s.Exec(ctx, "SELECT 42")
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, shuttingDown.ExecuteQueryCalls())
	require.EqualValues(t, 1, healthy.ExecuteQueryCalls())
}

func TestNodeShutdownHintThroughProxy(t *testing.T) {
	proxy := mock.Server(t, mock.WithClusterNodes(2))
	owner := mock.Server(t, mock.WithClusterNodes(1), withSecondNode(t, proxy.ConnString()))
	failBeforeAttach := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if res, ok := reply.(*Ydb_Query.CreateSessionResponse); ok && res.GetNodeId() == 1 {
			conn.Penalize(ctx, status.Error(codes.Unavailable, "owner unavailable"))
		}

		return err
	}

	ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
	defer cancel()
	driver, err := ydb.Open(ctx, owner.ConnString(),
		ydb.WithAnonymousCredentials(),
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(failBeforeAttach))),
	)
	require.NoError(t, err)
	defer func() { _ = driver.Close(ctx) }()

	err = driver.Query().Do(balancers.WithNodeID(ctx, 1), func(_ context.Context, s query.Session) error {
		require.EqualValues(t, 1, s.NodeID())
		proxy.TriggerNodeShutdown()
		require.Eventually(t, func() bool {
			return s.Status() == "Closed"
		}, time.Second, time.Millisecond)

		return nil
	})
	require.NoError(t, err)

	err = driver.Query().Do(ctx, func(_ context.Context, s query.Session) error {
		require.EqualValues(t, 2, s.NodeID())

		return nil
	})
	require.NoError(t, err)
}

func TestQueryCreateSessionRetriesOnHealthyNode(t *testing.T) {
	healthy := mock.Server(t, mock.WithClusterNodes(2))
	first := mock.Server(t, mock.WithClusterNodes(1), withSecondNode(t, healthy.ConnString()))
	intercept := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
		invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
	) error {
		err := invoke(ctx, method, req, reply, cc, opts...)
		if res, ok := reply.(*Ydb_Query.CreateSessionResponse); ok &&
			res.GetNodeId() == 1 && first.CreateQuerySessionCalls() == 1 {
			res.Status = Ydb.StatusIds_OVERLOADED
		}

		return err
	}

	ctx := t.Context()
	driver, err := ydb.Open(ctx, first.ConnString(),
		ydb.WithAnonymousCredentials(),
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(intercept))),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(ctx) })

	ctxNode1, cancel := context.WithTimeout(balancers.WithNodeID(ctx, 1), 5*time.Second)
	defer cancel()
	err = driver.Query().Do(ctxNode1, func(_ context.Context, s query.Session) error {
		require.EqualValues(t, 2, s.NodeID())

		return nil
	})
	require.NoError(t, err)
	require.EqualValues(t, 1, first.CreateQuerySessionCalls())
	require.EqualValues(t, 1, healthy.CreateQuerySessionCalls())
}

func withSecondNode(t *testing.T, connString string) mock.ServerOption {
	t.Helper()
	addr, err := url.Parse(connString)
	require.NoError(t, err)
	port, err := strconv.ParseUint(addr.Port(), 10, 32)
	require.NoError(t, err)

	return mock.WithListEndpoints(func(
		_ context.Context, _ *Ydb_Discovery.ListEndpointsRequest, res *Ydb_Discovery.ListEndpointsResult,
	) error {
		res.Endpoints = append(res.Endpoints, &Ydb_Discovery.EndpointInfo{
			Address: addr.Hostname(),
			Port:    uint32(port),
			NodeId:  2,
		})

		return nil
	})
}
