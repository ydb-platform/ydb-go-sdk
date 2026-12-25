package options

import "github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"

type Isolation int

const (
	SerializableRW Isolation = iota
	StrictSerializableRW
	SnapshotRO
	SnapshotRW
	OnlineRO
	OnlineROWithInconsistentReads
	StaleRO
)

func IsolationSettings(iso Isolation) tx.Settings {
	return tx.NewSettings(iso.mode())
}

func (iso Isolation) mode() tx.SettingsOption {
	switch iso {
	case SerializableRW:
		return tx.WithSerializableReadWrite()
	case StrictSerializableRW:
		return tx.WithStrictSerializableReadWrite()
	case SnapshotRO:
		return tx.WithSnapshotReadOnly()
	case SnapshotRW:
		return tx.WithSnapshotReadWrite()
	case OnlineRO:
		return tx.WithOnlineReadOnly()
	case OnlineROWithInconsistentReads:
		return tx.WithOnlineReadOnly(tx.WithInconsistentReads())
	case StaleRO:
		return tx.WithStaleReadOnly()
	default:
		panic("unknown transaction isolation")
	}
}

func (iso Isolation) applyExecuteOption(s *executeSettings) {
	if s.script {
		s.scriptIsolation = true

		return
	}
	WithTxControl(tx.NewControl(tx.BeginTx(iso.mode()), tx.CommitTx())).applyExecuteOption(s)
}

func (iso Isolation) applyDoTxOption(s *doTxSettings) {
	WithTxSettings(IsolationSettings(iso)).applyDoTxOption(s)
}

func (Isolation) thisOptionIsNotForExecuteOnTx() {}
