package query_test

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

func TestIsolation(t *testing.T) {
	for _, tt := range []struct {
		isolation query.Isolation
		mode      query.TransactionOption
	}{
		{query.SerializableRW, query.WithSerializableReadWrite()},
		{query.StrictSerializableRW, query.WithStrictSerializableReadWrite()},
		{query.SnapshotRO, query.WithSnapshotReadOnly()},
		{query.SnapshotRW, query.WithSnapshotReadWrite()},
		{query.OnlineRO, query.WithOnlineReadOnly()},
		{query.OnlineROWithInconsistentReads, query.WithOnlineReadOnly(query.WithInconsistentReads())},
		{query.StaleRO, query.WithStaleReadOnly()},
	} {
		settings := query.TxSettings(tt.mode)
		control := query.TxControl(query.BeginTx(settings...), query.CommitTx())
		execute := options.ExecuteSettings(tt.isolation)
		got := execute.TxControl().ToYdbQueryTransactionControl()
		require.True(t, proto.Equal(control.ToYdbQueryTransactionControl(), got), "isolation %d", tt.isolation)
		gotSettings := options.ParseDoTxOpts(nil, tt.isolation).TxSettings()
		require.True(t, proto.Equal(settings.ToYdbQuerySettings(), gotSettings.ToYdbQuerySettings()))

		first := options.IsolationSettings(tt.isolation)
		first[0] = nil
		require.Equal(t, settings, options.IsolationSettings(tt.isolation))
	}
}

func TestUnknownIsolation(t *testing.T) {
	require.PanicsWithValue(t, "unknown transaction isolation", func() {
		options.ExecuteSettings(query.Isolation(-1))
	})
}
