package ydb_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestOpen(t *testing.T) {
	t.Run("invalid connection limit", func(t *testing.T) {
		for _, limit := range []int{-2, 0, 1} {
			p := balancers.WithMaxConnections(balancers.RandomChoice(), limit)
			for _, opt := range []ydb.Option{ydb.WithBalancer(p), ydb.With(config.WithBalancer(p))} {
				db, err := ydb.Open(t.Context(), "grpc://localhost:2136/local", opt, ydb.WithTraceDriver(trace.Driver{
					OnInit: func(trace.DriverInitStartInfo) func(trace.DriverInitDoneInfo) {
						t.Fatal("driver initialization started with an invalid connection limit")

						return nil
					},
				}))
				require.Nil(t, db)
				require.ErrorContains(t, err, "WithMaxConnections")
				require.ErrorContains(t, err, "at least 2")
				require.ErrorContains(t, err, "balancers.SingleConn()")
			}
		}
	})

	t.Run("context already canceled", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		cancel()

		_, err := ydb.Open(ctx, "grpc://localhost:2136/local")
		require.ErrorIs(t, err, context.Canceled)
		assert.Regexp(t, "^context canceled at", err.Error())
	})

	t.Run("context canceled at internal connect()", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		_, err := ydb.Open(ctx, "grpc://localhost:2136/local", ydb.WithTraceDriver(trace.Driver{
			OnInit: func(disi trace.DriverInitStartInfo) func(trace.DriverInitDoneInfo) {
				cancel()

				return func(didi trace.DriverInitDoneInfo) {}
			},
		}))
		require.ErrorIs(t, err, context.Canceled)
		assert.Regexp(t, "^context canceled at", err.Error())
	})

	t.Run("connect failure releases pool ref", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())

		_, err := ydb.Open(ctx, "grpc://127.0.0.1:1/local",
			ydb.WithTraceDriver(trace.Driver{
				OnBalancerInit: func(trace.DriverBalancerInitStartInfo) func(trace.DriverBalancerInitDoneInfo) {
					cancel()

					return func(trace.DriverBalancerInitDoneInfo) {}
				},
			}),
		)
		require.Error(t, err)
	})
}
