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

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func TestImplicitExecuteQueryRoutesAroundOperationErrors(t *testing.T) {
	for _, code := range []Ydb.StatusIds_StatusCode{Ydb.StatusIds_OVERLOADED, Ydb.StatusIds_UNAVAILABLE} {
		t.Run(code.String(), func(t *testing.T) {
			const spareNodeID = 3
			healthy := mock.Server(t, mock.WithClusterNodes(spareNodeID))
			addr, err := url.Parse(healthy.ConnString())
			require.NoError(t, err)
			port, err := strconv.ParseUint(addr.Port(), 10, 32)
			require.NoError(t, err)

			unhealthy := mock.Server(t,
				mock.WithClusterNodes(1, 2),
				mock.WithExecuteQueryParts(&Ydb_Query.ExecuteQueryResponsePart{Status: code}),
				mock.WithListEndpoints(func(
					_ context.Context, _ *Ydb_Discovery.ListEndpointsRequest, res *Ydb_Discovery.ListEndpointsResult,
				) error {
					res.Endpoints = append(res.Endpoints, &Ydb_Discovery.EndpointInfo{
						Address: addr.Hostname(),
						Port:    uint32(port),
						NodeId:  spareNodeID,
					})

					return nil
				}),
			)

			ctx := t.Context()
			db, err := ydb.Open(ctx, unhealthy.ConnString(),
				ydb.WithAnonymousCredentials(),
				ydb.WithBalancer(balancers.PreferWithFallback(balancers.RandomChoice(), func(e balancers.Endpoint) bool {
					return e.NodeID() != spareNodeID
				})),
				ydb.WithQueryConfigOption(query.AllowImplicitSessions()),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = db.Close(ctx) })

			err = db.Query().Do(ctx, func(ctx context.Context, session query.Session) error {
				require.NotEmpty(t, session.ID())

				err := session.Exec(ctx, "SELECT 42")
				require.True(t, xerrors.IsOperationError(err, code), "%v", err)

				return nil
			})
			require.NoError(t, err)

			queryCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
			defer cancel()
			backoff := retry.Backoff(time.Millisecond, 1, 0)
			opts := append(query.WithIdempotent(), retry.WithSlowBackoff(backoff), retry.WithFastBackoff(backoff))

			require.NoError(t, db.Query().Exec(queryCtx, "SELECT 42", opts))
			require.EqualValues(t, 3, unhealthy.ExecuteQueryCalls())
			require.EqualValues(t, 1, healthy.ExecuteQueryCalls())
		})
	}
}
