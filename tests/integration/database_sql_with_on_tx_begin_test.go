//go:build integration
// +build integration

package integration

import (
	"context"
	"database/sql"
	"fmt"
	"os"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/version"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
)

func TestDatabaseSQLWithOnTxBegin(t *testing.T) {
	if version.Lt(os.Getenv("YDB_VERSION"), "25.0") {
		t.Skip("requires topic transactions")
	}

	for _, tt := range []struct {
		name      string
		finish    func(*sql.Tx) error
		wantCount int
	}{
		{"Commit", (*sql.Tx).Commit, 1},
		{"Rollback", (*sql.Tx).Rollback, 0},
	} {
		t.Run(tt.name, func(t *testing.T) {
			scope := newScope(t)
			ctx, cancel := context.WithTimeout(scope.Ctx, time.Minute)
			defer cancel()
			db := scope.SQLDriver(ydb.WithQueryService(true))
			tablePath := scope.TablePath()
			writeMessage(t, ctx, scope.TopicWriter(), "message")
			reader := scope.TopicReader()

			var transaction table.TransactionIdentifier
			tx, err := db.BeginTx(ydb.WithOnTxBegin(ctx, func(id table.TransactionIdentifier) {
				transaction = id
			}), nil)
			require.NoError(t, err)
			defer func() { _ = tx.Rollback() }()
			require.NotNil(t, transaction)

			batch, err := reader.PopMessagesBatchTx(ctx, transaction)
			require.NoError(t, err)
			require.Len(t, batch.Messages, 1)
			_, err = tx.ExecContext(ctx, fmt.Sprintf("INSERT INTO `%s` (id) VALUES (1)", tablePath))
			require.NoError(t, err)
			require.NoError(t, tt.finish(tx))

			var rows int
			require.NoError(t, db.QueryRowContext(ctx, fmt.Sprintf("SELECT COUNT(*) FROM `%s`", tablePath)).Scan(&rows))
			require.Equal(t, tt.wantCount, rows)
			desc, err := scope.Driver().Topic().DescribeTopicConsumer(
				ctx, scope.TopicPath(), scope.TopicConsumerName(), topicoptions.IncludeConsumerStats(),
			)
			require.NoError(t, err)
			require.Len(t, desc.Partitions, 1)
			require.EqualValues(t, tt.wantCount, desc.Partitions[0].PartitionConsumerStats.CommittedOffset)
		})
	}
}
