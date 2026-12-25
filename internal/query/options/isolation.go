package options

import "github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"

type (
	Isolation interface {
		Execute
		DoTxOption
		isolationMode
	}

	isolationMode interface {
		mode() tx.SettingsOption
	}

	isolation[M isolationMode] struct{ level M }

	serializableRW                struct{}
	strictSerializableRW          struct{}
	snapshotRO                    struct{}
	snapshotRW                    struct{}
	onlineRO                      struct{}
	onlineROWithInconsistentReads struct{}
	staleRO                       struct{}
)

var (
	SerializableRW                isolation[serializableRW]
	StrictSerializableRW          isolation[strictSerializableRW]
	SnapshotRO                    isolation[snapshotRO]
	SnapshotRW                    isolation[snapshotRW]
	OnlineRO                      isolation[onlineRO]
	OnlineROWithInconsistentReads isolation[onlineROWithInconsistentReads]
	StaleRO                       isolation[staleRO]
)

func (serializableRW) mode() tx.SettingsOption       { return tx.WithSerializableReadWrite() }
func (strictSerializableRW) mode() tx.SettingsOption { return tx.WithStrictSerializableReadWrite() }
func (snapshotRO) mode() tx.SettingsOption           { return tx.WithSnapshotReadOnly() }
func (snapshotRW) mode() tx.SettingsOption           { return tx.WithSnapshotReadWrite() }
func (onlineRO) mode() tx.SettingsOption             { return tx.WithOnlineReadOnly() }
func (onlineROWithInconsistentReads) mode() tx.SettingsOption {
	return tx.WithOnlineReadOnly(tx.WithInconsistentReads())
}
func (staleRO) mode() tx.SettingsOption { return tx.WithStaleReadOnly() }

func IsolationSettings(iso Isolation) tx.Settings {
	return tx.NewSettings(iso.mode())
}

func (iso isolation[M]) mode() tx.SettingsOption { return iso.level.mode() }

func (iso isolation[M]) applyExecuteOption(s *executeSettings) {
	if s.script {
		s.scriptIsolation = true

		return
	}
	WithTxControl(tx.NewControl(tx.BeginTx(iso.mode()), tx.CommitTx())).applyExecuteOption(s)
}

func (iso isolation[M]) applyDoTxOption(s *doTxSettings) {
	WithTxSettings(IsolationSettings(iso)).applyDoTxOption(s)
}

func (isolation[M]) thisOptionIsNotForExecuteOnTx() {}
