package test

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestNodeShutdownHintClosesSession(t *testing.T) {
	mockSrv := mock.Server(t, mock.WithClusterNodes(1, 2))

	var shutdown atomic.Bool
	var nextNode atomic.Uint32
	openCtx := t.Context()

	driver, err := ydb.Open(openCtx, mockSrv.ConnString(),
		ydb.WithAnonymousCredentials(),
		ydb.WithTraceDriver(trace.Driver{
			OnBalancerChooseEndpoint: func(
				trace.DriverBalancerChooseEndpointStartInfo,
			) func(trace.DriverBalancerChooseEndpointDoneInfo) {
				return func(info trace.DriverBalancerChooseEndpointDoneInfo) {
					if shutdown.Load() && info.Endpoint != nil {
						nextNode.CompareAndSwap(0, info.Endpoint.NodeID())
					}
				}
			},
		}),
		ydb.WithTraceQuery(trace.Query{
			OnSessionClosed: func(info trace.QuerySessionClosedInfo) {
				if info.Reason == "node_shutdown" {
					shutdown.Store(true)
				}
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() {
		_ = driver.Close(openCtx)
	})

	ctxNode1 := endpoint.WithNodeID(openCtx, 1)

	err = driver.Query().Do(ctxNode1, func(ctx context.Context, s query.Session) error {
		result, err := s.Query(ctx, "SELECT 42")
		if err != nil {
			return err
		}
		defer func() {
			_ = result.Close(ctx)
		}()

		mockSrv.TriggerNodeShutdown()

		require.Eventually(t, shutdown.Load, time.Second, 10*time.Millisecond)

		return nil
	})
	require.NoError(t, err)

	// The default node preference must select node 2 after node 1 shuts down.
	err = driver.Query().Do(ctxNode1, func(ctx context.Context, s query.Session) error {
		require.EqualValues(t, 2, nextNode.Load())
		result, err := s.Query(ctx, "SELECT 42")
		if err != nil {
			return err
		}

		return result.Close(ctx)
	})
	require.NoError(t, err)
}
