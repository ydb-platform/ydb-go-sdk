package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestDatabaseSQLTxGaugeWithoutTxEvents(t *testing.T) {
	registry := newRecordingRegistry()
	tracer := DatabaseSQL(recordingConfig{
		registry: registry,
		details:  trace.DatabaseSQLConnectorEvents,
	})

	require.Equal(t, "gauge", registry.kinds["database.sql.tx"])

	// tx events are disabled, so begin of transaction is not counted
	require.Nil(t, tracer.OnConnBeginTx(trace.DatabaseSQLConnBeginTxStartInfo{}))

	tracer.OnTxCommit(trace.DatabaseSQLTxCommitStartInfo{})
	require.Zero(t, registry.value("database.sql.tx", nil))

	tracer.OnTxRollback(trace.DatabaseSQLTxRollbackStartInfo{})
	require.Zero(t, registry.value("database.sql.tx", nil))
}
