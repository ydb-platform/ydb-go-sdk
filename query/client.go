package query

import (
	"context"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/closer"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry/budget"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type (
	// Executor is an interface for execute queries
	Executor interface {
		// Exec execute query without result
		//
		// For a standalone query, pass an [Isolation] such as [SerializableRW].
		// By default, the server chooses the transaction mode.
		Exec(ctx context.Context, sql string, opts ...ExecuteOption) error

		// Query execute query with result
		//
		// For a standalone query, pass an [Isolation] such as [SnapshotRO].
		// By default, the server chooses the transaction mode.
		Query(ctx context.Context, sql string, opts ...ExecuteOption) (Result, error)

		// QueryResultSet execute query and take the exactly single materialized result set from result
		//
		// For a standalone query, pass an [Isolation] such as [SnapshotRO].
		// By default, the server chooses the transaction mode.
		QueryResultSet(ctx context.Context, sql string, opts ...ExecuteOption) (ClosableResultSet, error)

		// QueryRow execute query and take the exactly single row from exactly single result set from result
		//
		// QueryRow returns error if result contains more than one result set or more than one row
		//
		// Expected errors:
		// - ErrNoRows: when query returns no rows
		// - ErrMoreThanOneRow: when query returns more than one row
		//
		// For a standalone query, pass an [Isolation] such as [SnapshotRO].
		// By default, the server chooses the transaction mode.
		QueryRow(ctx context.Context, sql string, opts ...ExecuteOption) (Row, error)
	}
	// Client defines API of query client
	Client interface {
		Executor

		// Do provide the best effort for execute operation.
		//
		// Do implements internal busy loop until one of the following conditions is met:
		// - deadline was canceled or deadlined
		// - retry operation returned nil as error
		//
		// Warning: if context without deadline or cancellation func than Do can run indefinitely.
		Do(ctx context.Context, op Operation, opts ...DoOption) error

		// DoTx provide the best effort for execute transaction.
		//
		// DoTx implements internal busy loop until one of the following conditions is met:
		//  - deadline was canceled or deadlined
		//  - retry operation returned nil as error
		//
		// DoTx uses [SerializableRW] by default. Pass an [Isolation] such as [SnapshotRO]
		// to select the mode for the entire transaction.
		//
		// If op TxOperation returns nil - transaction will be committed
		// If op TxOperation return non nil - transaction will be rollback
		// Warning: if context without deadline or cancellation func than DoTx can run indefinitely
		DoTx(ctx context.Context, op TxOperation, opts ...DoTxOption) error

		// Exec execute query without result
		//
		// For a standalone query, pass an [Isolation] such as [SerializableRW].
		// By default, the server chooses the transaction mode.
		Exec(ctx context.Context, sql string, opts ...ExecuteOption) error

		// Query execute query with materialized result
		//
		// Warning: the large result from query will be materialized and can happened to "OOM killed" problem
		//
		// For a standalone query, pass an [Isolation] such as [SnapshotRO].
		// By default, the server chooses the transaction mode.
		Query(ctx context.Context, sql string, opts ...ExecuteOption) (Result, error)

		// QueryResultSet is a helper which read all rows from first result set in result
		//
		// Warning: the large result set from query will be materialized and can happened to "OOM killed" problem
		//
		// Pass an [Isolation] such as [SnapshotRO] to override the server-selected transaction mode.
		QueryResultSet(ctx context.Context, sql string, opts ...ExecuteOption) (ClosableResultSet, error)

		// QueryRow is a helper which read only one row from first result set in result
		//
		// QueryRow returns error if result contains more than one result set or more than one row
		//
		// Expected errors:
		// - ErrNoRows: when query returns no rows
		// - ErrMoreThanOneRow: when query returns more than one row
		// - ErrMoreThanOneResultSet: when query returns more than one result set
		//
		// Pass an [Isolation] such as [SnapshotRO] to override the server-selected transaction mode.
		QueryRow(ctx context.Context, sql string, opts ...ExecuteOption) (Row, error)

		// ExecuteScript starts long executing script with polling results later.
		// It returns an error if passed an [Isolation] option.
		//
		// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
		ExecuteScript(
			ctx context.Context, sql string, ttl time.Duration, ops ...ExecuteOption,
		) (*options.ExecuteScriptOperation, error)

		// FetchScriptResults fetching the script results
		//
		// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
		FetchScriptResults(
			ctx context.Context, opID string, opts ...options.FetchScriptOption,
		) (*options.FetchScriptResult, error)
	}
)

func WithFetchToken(fetchToken string) options.FetchScriptOption {
	return options.WithFetchToken(fetchToken)
}

func WithResultSetIndex(resultSetIndex int64) options.FetchScriptOption {
	return options.WithResultSetIndex(resultSetIndex)
}

func WithRowsLimit(rowsLimit int64) options.FetchScriptOption {
	return options.WithRowsLimit(rowsLimit)
}

type (
	// Operation is the interface that holds an operation for retry.
	// if Operation returns not nil - operation will retry
	// if Operation returns nil - retry loop will break
	Operation func(ctx context.Context, s Session) error

	// TxOperation is the interface that holds an operation for retry.
	// if TxOperation returns not nil - operation will retry
	// if TxOperation returns nil - retry loop will break
	TxOperation func(ctx context.Context, tx TxActor) error

	ClosableSession interface {
		closer.Closer

		Session
	}
	DoOption   = options.DoOption
	DoTxOption = options.DoTxOption
)

// WithIdempotent overrides the default idempotency flag for a single operation.
// With no argument, it marks the operation as idempotent.
// No more than one bool argument is allowed.
func WithIdempotent(bb ...bool) options.RetryOptionsOption {
	return options.WithIdempotent(bb...)
}

func WithTrace(t *trace.Query) options.TraceOption {
	return options.WithTrace(t)
}

func WithLabel(lbl string) options.LabelOption {
	return options.WithLabel(lbl)
}

// WithRetryBudget creates option with external budget
func WithRetryBudget(b budget.Budget) options.RetryOptionsOption {
	return options.WithRetryBudget(b)
}

// WithLazyTx enables or disables lazy transactions for a specific DoTx call.
// When enabled, Begin captures the transaction settings locally. The first
// operation that needs the transaction starts it on the server.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
func WithLazyTx(lazyTx bool) options.DoTxOption {
	return options.WithLazyTx(lazyTx)
}

// AllowImplicitSessions is an option to execute queries using an implicit session
// which allows the queries to be executed without explicitly creating a session.
// Please note that requests with this option use a separate session pool.
//
// Working with `query.Client.{Exec,Query,QueryResultSet,QueryRow}`.
func AllowImplicitSessions() config.Option {
	return config.AllowImplicitSessions()
}

// AllowMatchingTxControlInTx allows [WithTxControl] inside a transaction only
// for a [BeginTx] with the original settings and no commit flag.
// Pass ydb.WithQueryConfigOption(query.AllowMatchingTxControlInTx()) to ydb.Open.
//
// Deprecated: Set transaction settings at Begin or DoTx and remove [WithTxControl]
// from queries in the transaction. Use [WithCommit] to commit with the last query.
// Will be removed after June 2027.
func AllowMatchingTxControlInTx() config.Option {
	return config.AllowMatchingTxControlInTx()
}
