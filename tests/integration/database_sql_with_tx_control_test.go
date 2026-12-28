//go:build integration
// +build integration

package integration

import (
	"context"
	"database/sql"
	"os"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func TestDatabaseSqlWithTxControl(t *testing.T) {
	var (
		ctx   = xtest.Context(t)
		scope = newScope(t)
		db    = scope.SQLDriverWithFolder(
			ydb.WithTablePathPrefix(scope.Folder()),
			ydb.WithAutoDeclare(),
			ydb.WithQueryService(true),
		)
	)
	overQueryService := false

	if v, has := os.LookupEnv("YDB_DATABASE_SQL_OVER_QUERY_SERVICE"); has && v != "" {
		overQueryService = true
	}

	t.Run("default", func(t *testing.T) {
		var hookCalled bool
		require.NoError(t, retry.Do(
			ydb.WithTxControl(
				tx.WithTxControlHook(ctx, func(txControl *tx.Control) {
					hookCalled = true
					require.Equal(t, tx.SerializableReadWriteTxControl(tx.CommitTx()), txControl)
				}),
				tx.SerializableReadWriteTxControl(tx.CommitTx()),
			),
			db, func(ctx context.Context, cc *sql.Conn) error {
				_, err := db.QueryContext(ctx, "SELECT 1")
				return err
			},
		))
		require.True(t, hookCalled || overQueryService)
	})

	t.Run("SerializableReadWriteTxControl", func(t *testing.T) {
		var hookCalled bool
		require.NoError(t, retry.Do(
			ydb.WithTxControl(
				tx.WithTxControlHook(ctx, func(txControl *tx.Control) {
					hookCalled = true
					require.Equal(t, tx.SerializableReadWriteTxControl(tx.CommitTx()), txControl)
				}),
				tx.SerializableReadWriteTxControl(tx.CommitTx()),
			),
			db, func(ctx context.Context, cc *sql.Conn) error {
				_, err := db.QueryContext(ctx, "SELECT 1")
				return err
			},
		))
		require.True(t, hookCalled || overQueryService)
	})

	t.Run("SnapshotReadOnlyTxControl", func(t *testing.T) {
		var hookCalled bool
		require.NoError(t, retry.Do(
			ydb.WithTxControl(
				tx.WithTxControlHook(ctx, func(txControl *tx.Control) {
					hookCalled = true
					require.Equal(t, tx.SnapshotReadOnlyTxControl(), txControl)
				}),
				tx.SnapshotReadOnlyTxControl(),
			),
			db, func(ctx context.Context, cc *sql.Conn) error {
				_, err := db.QueryContext(ctx, "SELECT 1")
				return err
			},
		))
		require.True(t, hookCalled || overQueryService)
	})

	t.Run("StaleReadOnlyTxControl", func(t *testing.T) {
		var hookCalled bool
		require.NoError(t, retry.Do(
			ydb.WithTxControl(
				tx.WithTxControlHook(ctx, func(txControl *tx.Control) {
					hookCalled = true
					require.Equal(t, tx.StaleReadOnlyTxControl(), txControl)
				}),
				tx.StaleReadOnlyTxControl(),
			),
			db, func(ctx context.Context, cc *sql.Conn) error {
				_, err := db.QueryContext(ctx, "SELECT 1")
				return err
			},
		))
		require.True(t, hookCalled || overQueryService)
	})

	t.Run("OnlineReadOnlyTxControl{AllowInconsistentReads:false}", func(t *testing.T) {
		var hookCalled bool
		require.NoError(t, retry.Do(
			ydb.WithTxControl(
				tx.WithTxControlHook(ctx, func(txControl *tx.Control) {
					hookCalled = true
					require.Equal(t, tx.OnlineReadOnlyTxControl(), txControl)
				}),
				tx.OnlineReadOnlyTxControl(),
			),
			db, func(ctx context.Context, cc *sql.Conn) error {
				_, err := db.QueryContext(ctx, "SELECT 1")
				return err
			},
		))
		require.True(t, hookCalled || overQueryService)
	})

	t.Run("OnlineReadOnlyTxControl{AllowInconsistentReads:true})", func(t *testing.T) {
		var hookCalled bool
		require.NoError(t, retry.Do(
			ydb.WithTxControl(
				tx.WithTxControlHook(ctx, func(txControl *tx.Control) {
					hookCalled = true
					require.Equal(t, tx.OnlineReadOnlyTxControl(tx.WithInconsistentReads()), txControl)
				}),
				tx.OnlineReadOnlyTxControl(tx.WithInconsistentReads()),
			),
			db, func(ctx context.Context, cc *sql.Conn) error {
				_, err := db.QueryContext(ctx, "SELECT 1")
				return err
			},
		))
		require.True(t, hookCalled || overQueryService)
	})

	testTxControl := func(t *testing.T, db *sql.DB, allowMatching bool) {
		for _, mode := range []struct {
			name string
			lazy bool
		}{
			{name: "eager", lazy: false},
			{name: "lazy", lazy: true},
		} {
			t.Run(mode.name, func(t *testing.T) {
				require.NoError(t, retry.DoTx(xtest.Context(t), db, func(ctx context.Context, sqlTx *sql.Tx) error {
					mismatching := ydb.WithTxControl(ctx, query.TxControl(query.BeginTx(query.WithSnapshotReadOnly())))
					_, err := sqlTx.ExecContext(mismatching, "SELECT 1")
					require.ErrorIs(t, err, query.ErrOptionNotForTxExecute)

					var value int
					commitCtx := ctx
					matching := ydb.WithTxControl(ctx, tx.SerializableReadWriteTxControl())
					err = sqlTx.QueryRowContext(matching, "SELECT 1").Scan(&value)
					if allowMatching {
						require.NoError(t, err)
						require.Equal(t, 1, value)
						commitCtx = matching
					} else {
						require.ErrorIs(t, err, query.ErrOptionNotForTxExecute)
					}

					if _, err = sqlTx.ExecContext(ydb.WithCommitTxContext(commitCtx), "SELECT 1"); err != nil {
						return err
					}

					_, err = sqlTx.ExecContext(ctx, "SELECT 1")
					require.ErrorContains(t, err, "execute on completed transaction")

					return nil
				}, retry.WithIdempotent(true), retry.WithLazyTx(mode.lazy), retry.WithTxOptions(&sql.TxOptions{
					Isolation: sql.LevelSerializable,
				})))
			})
		}
	}

	t.Run("TxControlInTransaction", func(t *testing.T) {
		testTxControl(t, db, false)
	})

	t.Run("AllowMatchingTxControlInTx", func(t *testing.T) {
		driver := scope.NonCachingDriver(
			ydb.WithQueryConfigOption(query.AllowMatchingTxControlInTx()), //nolint:staticcheck // Test legacy compatibility.
		)
		t.Cleanup(func() { require.NoError(t, driver.Close(scope.Ctx)) })

		connector, err := ydb.Connector(driver, ydb.WithQueryService(true))
		require.NoError(t, err)
		db := sql.OpenDB(connector)
		t.Cleanup(func() { require.NoError(t, db.Close()) })

		testTxControl(t, db, true)
	})
}
