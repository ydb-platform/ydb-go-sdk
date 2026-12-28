package query

import (
	"context"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
)

type (
	TxActor interface {
		tx.Identifier
		Executor
	}
	TransactionActor = TxActor
	Transaction      interface {
		TxActor

		CommitTx(ctx context.Context) (err error)
		Rollback(ctx context.Context) (err error)
	}
	TransactionControl  = tx.Control
	TransactionSettings = tx.Settings
	TransactionOption   = tx.SettingsOption
)

// Isolation selects a transaction mode for Query Service.
// Pass it to Exec, Query, QueryRow, QueryResultSet or Session.QueryArrow to begin
// and commit in one ExecuteQuery request, or to [Client.DoTx] for the entire transaction.
// Use [Begin] for manual transaction management. Queries in an open
// transaction inherit its isolation level and reject an Isolation option.
//
// [OnlineRO], [OnlineROWithInconsistentReads] and [StaleRO] do not support
// a separate BeginTransaction RPC. Use them for standalone queries.
// By default DoTx begins before the callback. [WithLazyTx] defers the start
// until the first operation that needs the transaction. If a SQL query comes
// first, the SDK starts the transaction as part of that query. A topic
// operation can trigger a separate BeginTransaction request.
//
// Each level has its own type. To switch levels at runtime, declare the
// variable as query.Isolation.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
// The experimental designation will be removed in June 2027.
type Isolation = options.Isolation

// Isolation levels for Query Service.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
// The experimental designation will be removed in June 2027.
var (
	SerializableRW                = options.SerializableRW
	StrictSerializableRW          = options.StrictSerializableRW
	SnapshotRO                    = options.SnapshotRO
	SnapshotRW                    = options.SnapshotRW
	OnlineRO                      = options.OnlineRO
	OnlineROWithInconsistentReads = options.OnlineROWithInconsistentReads
	StaleRO                       = options.StaleRO
)

// Begin starts a transaction on session with the given isolation level.
// Begin treats nil, the zero value of [Isolation], as [SerializableRW].
// The caller must commit or roll back the transaction.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
// The experimental designation will be removed in June 2027.
func Begin(ctx context.Context, session Session, isolation Isolation) (Transaction, error) {
	if isolation == nil {
		isolation = SerializableRW
	}

	return session.Begin(ctx, options.IsolationSettings(isolation))
}

// BeginTx returns selector transaction control option
func BeginTx(opts ...TransactionOption) tx.ControlOption {
	return tx.BeginTx(opts...)
}

func WithTx(t tx.Identifier) tx.ControlOption {
	return tx.WithTx(t)
}

func WithTxID(txID string) tx.ControlOption {
	return tx.WithTxID(txID)
}

// CommitTx returns commit transaction control option
func CommitTx() tx.ControlOption {
	return tx.CommitTx()
}

// TxControl makes transaction control from given options.
// To select an [Isolation] for a standalone query, pass it directly to the query.
func TxControl(opts ...tx.ControlOption) *TransactionControl {
	return tx.NewControl(opts...)
}

// EmptyTxControl defines transaction control inference on server-side by query content
// Deprecated: Use ImplicitTxControl instead.
// Will be removed after May 2026.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func EmptyTxControl() *TransactionControl {
	return ImplicitTxControl()
}

// ImplicitTxControl defines transaction control inference on server-side by query content
// See more about implicit transactions on
// [ydb.tech](https://ydb.tech/docs/en/concepts/transactions?version=v25.2#implicit)
func ImplicitTxControl() *TransactionControl {
	return nil
}

// NoTx defines nil transaction control
// This is wrong name for transaction control inference on server-side by query content
// Deprecated: Use ImplicitTxControl instead.
// Will be removed after Oct 2025.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func NoTx() *TransactionControl {
	return ImplicitTxControl()
}

// DefaultTxControl returns default transaction control for use default tx control on server-side
func DefaultTxControl() *TransactionControl {
	return EmptyTxControl()
}

// SerializableReadWriteTxControl returns transaction control with serializable read-write isolation mode
func SerializableReadWriteTxControl(opts ...tx.ControlOption) *TransactionControl {
	return tx.SerializableReadWriteTxControl(opts...)
}

// StrictSerializableReadWriteTxControl selects strict serializable read-write mode.
func StrictSerializableReadWriteTxControl(opts ...tx.ControlOption) *TransactionControl {
	return tx.StrictSerializableReadWriteTxControl(opts...)
}

// OnlineReadOnlyTxControl returns online read-only transaction control
func OnlineReadOnlyTxControl(opts ...tx.OnlineReadOnlyOption) *TransactionControl {
	return TxControl(
		BeginTx(WithOnlineReadOnly(opts...)),
		CommitTx(), // open transactions not supported for OnlineReadOnly
	)
}

// StaleReadOnlyTxControl returns stale read-only transaction control
func StaleReadOnlyTxControl() *TransactionControl {
	return TxControl(
		BeginTx(WithStaleReadOnly()),
		CommitTx(), // open transactions not supported for StaleReadOnly
	)
}

// SnapshotReadOnlyTxControl returns snapshot read-only transaction control
func SnapshotReadOnlyTxControl() *TransactionControl {
	return TxControl(
		BeginTx(WithSnapshotReadOnly()),
		CommitTx(), // open transactions not supported for StaleReadOnly
	)
}

// SnapshotReadWriteTxControl returns snapshot read-write transaction control
func SnapshotReadWriteTxControl(opts ...tx.ControlOption) *TransactionControl {
	return tx.SnapshotReadWriteTxControl(opts...)
}

// TxSettings returns transaction settings.
// Pass an [Isolation] directly to [Client.DoTx] or use [Begin] for manual transactions.
func TxSettings(opts ...tx.SettingsOption) TransactionSettings {
	return opts
}

func WithDefaultTxMode() TransactionOption {
	return tx.WithDefaultTxMode()
}

func WithSerializableReadWrite() TransactionOption {
	return tx.WithSerializableReadWrite()
}

// WithStrictSerializableReadWrite selects strict serializable read-write mode for Query Service.
// Applying this option to Table API settings panics because Table API has no corresponding mode.
func WithStrictSerializableReadWrite() TransactionOption {
	return tx.WithStrictSerializableReadWrite()
}

func WithSnapshotReadOnly() TransactionOption {
	return tx.WithSnapshotReadOnly()
}

func WithSnapshotReadWrite() TransactionOption {
	return tx.WithSnapshotReadWrite()
}

func WithStaleReadOnly() TransactionOption {
	return tx.WithStaleReadOnly()
}

func WithInconsistentReads() tx.OnlineReadOnlyOption {
	return tx.WithInconsistentReads()
}

func WithOnlineReadOnly(opts ...tx.OnlineReadOnlyOption) TransactionOption {
	return tx.WithOnlineReadOnly(opts...)
}
