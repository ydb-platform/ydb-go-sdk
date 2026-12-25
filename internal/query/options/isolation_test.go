package options

import (
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
)

func TestIsolation(t *testing.T) {
	for _, tt := range []struct {
		isolation Isolation
		mode      tx.SettingsOption
	}{
		{SerializableRW, tx.WithSerializableReadWrite()},
		{StrictSerializableRW, tx.WithStrictSerializableReadWrite()},
		{SnapshotRO, tx.WithSnapshotReadOnly()},
		{SnapshotRW, tx.WithSnapshotReadWrite()},
		{OnlineRO, tx.WithOnlineReadOnly()},
		{OnlineROWithInconsistentReads, tx.WithOnlineReadOnly(tx.WithInconsistentReads())},
		{StaleRO, tx.WithStaleReadOnly()},
	} {
		settings := tx.NewSettings(tt.mode)
		control := tx.NewControl(tx.BeginTx(settings...), tx.CommitTx())
		execute := ExecuteSettings(tt.isolation)
		got := execute.TxControl().ToYdbQueryTransactionControl()
		require.True(t, proto.Equal(control.ToYdbQueryTransactionControl(), got), "isolation %T", tt.isolation)
		gotSettings := ParseDoTxOpts(nil, tt.isolation).TxSettings()
		require.True(t, proto.Equal(settings.ToYdbQuerySettings(), gotSettings.ToYdbQuerySettings()))

		first := IsolationSettings(tt.isolation)
		first[0] = nil
		require.Equal(t, settings, IsolationSettings(tt.isolation))
	}
}

func TestApplyTxOptionRejectsWrappedIsolation(t *testing.T) {
	settings := ExecuteSettings()
	opt := struct{ Execute }{SnapshotRO}
	require.False(t, settings.ApplyTxOption(opt, IsolationSettings(SnapshotRO), true))
	require.False(t, settings.txControlSet)
}

func TestExecuteScriptSettings(t *testing.T) {
	control := WithTxControl(tx.SnapshotReadOnlyTxControl())
	_, ok := ExecuteScriptSettings(control)
	require.True(t, ok)

	for _, opt := range []Execute{SnapshotRO, struct{ Execute }{SnapshotRO}, (*isolation[snapshotRO])(nil)} {
		_, ok := ExecuteScriptSettings(control, opt)
		require.False(t, ok)
	}
}
