package query

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/result"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/querytimestamp"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	baseTx "github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

var (
	_ query.Transaction  = (*Transaction)(nil)
	_ baseTx.Transaction = (*Transaction)(nil)
)

type (
	Transaction struct {
		baseTx.LazyID

		s               *Session
		txSettings      query.TransactionSettings
		commitTimestamp atomic.Pointer[query.VirtualTimestamp]

		completed bool

		onBeforeCommit xsync.Set[*baseTx.OnTransactionBeforeCommit]
		onCompleted    xsync.Set[*baseTx.OnTransactionCompletedFunc]
	}
)

func (tx *Transaction) CommitTimestamp() *query.VirtualTimestamp {
	return tx.commitTimestamp.Load()
}

func (tx *Transaction) onCommitTimestamp(timestamp *query.VirtualTimestamp) {
	tx.commitTimestamp.Store(timestamp)
}

func begin(
	ctx context.Context,
	s *Session,
	txSettings query.TransactionSettings,
) (txID string, finalErr error) {
	onDone := gtrace.QueryOnSessionBeginTransaction(s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.begin"),
		s,
	)
	defer func() {
		onDone(finalErr, txID)
	}()

	response, err := s.client.BeginTransaction(ctx,
		&Ydb_Query.BeginTransactionRequest{
			SessionId:  s.ID(),
			TxSettings: txSettings.ToYdbQuerySettings(),
		},
	)
	if err != nil {
		return "", xerrors.WithStackTrace(err)
	}

	return response.GetTxMeta().GetId(), nil
}

func (tx *Transaction) UnLazy(ctx context.Context) error {
	if tx.ID() != baseTx.LazyTxID {
		return nil
	}

	txID, err := begin(ctx, tx.s, tx.txSettings)
	if err != nil {
		tx.s.onSessionErrorWithContext(ctx, err)

		return xerrors.WithStackTrace(err)
	}

	tx.SetTxID(txID)

	return nil
}

func (tx *Transaction) QueryResultSet(
	ctx context.Context, q string, opts ...options.Execute,
) (rs result.ClosableResultSet, finalErr error) {
	txSettings, err := tx.executeSettings(opts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	onDone := gtrace.QueryOnTxQueryResultSet(tx.s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Transaction).QueryResultSet"),
		tx, tx.s, q, txSettings.Label(), txSettings.TxControl().Commit(),
	)
	defer func() {
		onDone(finalErr)
	}()

	if tx.completed {
		return nil, xerrors.WithStackTrace(errExecuteOnCompletedTx)
	}

	resultOpts := []resultOption{
		withStreamResultTrace(tx.s.trace),
		withStreamResultCommitTimestampCallback(tx.onCommitTimestamp),
		withIssuesHandler(txSettings.IssuesOpts()),
		onTxMeta(func(txMeta *Ydb_Query.TransactionMeta) {
			tx.SetTxID(txMeta.GetId())
		}),
	}
	if txSettings.TxControl().Commit() {
		err = tx.waitOnBeforeCommit(ctx)
		if err != nil {
			return nil, err
		}

		// notification about complete transaction must be sended for any error or for successfully read all result if
		// it was execution with commit flag
		resultOpts = append(resultOpts,
			onNextPartErr(func(err error) {
				tx.notifyOnCompleted(xerrors.HideEOF(err))
			}),
		)
	}
	r, err := tx.s.execute(ctx, q, txSettings, options.ResultSetsTypeOrdered, resultOpts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	rs, err = readResultSet(ctx, r)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return rs, nil
}

func (tx *Transaction) QueryRow(
	ctx context.Context, q string, opts ...options.Execute,
) (row query.Row, finalErr error) {
	txSettings, err := tx.executeSettings(opts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	onDone := gtrace.QueryOnTxQueryRow(tx.s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Transaction).QueryRow"),
		tx, tx.s, q, txSettings.Label(), txSettings.TxControl().Commit(),
	)
	defer func() {
		onDone(finalErr)
	}()

	resultOpts := []resultOption{
		withStreamResultTrace(tx.s.trace),
		withStreamResultCommitTimestampCallback(tx.onCommitTimestamp),
		withIssuesHandler(txSettings.IssuesOpts()),
		onTxMeta(func(txMeta *Ydb_Query.TransactionMeta) {
			tx.SetTxID(txMeta.GetId())
		}),
	}
	if txSettings.TxControl().Commit() {
		err := tx.waitOnBeforeCommit(ctx)
		if err != nil {
			return nil, err
		}

		// notification about complete transaction must be sended for any error or for successfully read all result if
		// it was execution with commit flag
		resultOpts = append(resultOpts,
			onNextPartErr(func(err error) {
				tx.notifyOnCompleted(xerrors.HideEOF(err))
			}),
		)
	}
	r, err := tx.s.execute(ctx, q, txSettings, options.ResultSetsTypeOrdered, resultOpts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}
	defer func() {
		_ = r.Close(ctx)
	}()

	row, err = readRow(ctx, r)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return row, nil
}

func (tx *Transaction) SessionID() string {
	return tx.s.ID()
}

func (tx *Transaction) NodeID() uint32 {
	return tx.s.NodeID()
}

func (tx *Transaction) txControl() *baseTx.Control {
	if tx.ID() != baseTx.LazyTxID {
		return baseTx.NewControl(baseTx.WithTxID(tx.ID()))
	}

	return baseTx.NewControl(
		baseTx.BeginTx(tx.txSettings...),
	)
}

func (tx *Transaction) Exec(ctx context.Context, q string, opts ...options.Execute) (finalErr error) {
	txSettings, err := tx.executeSettings(opts...)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	onDone := gtrace.QueryOnTxExec(tx.s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Transaction).Exec"),
		tx.s, tx, q, txSettings.Label(), txSettings.TxControl().Commit(),
	)
	defer func() {
		onDone(finalErr)
	}()

	if tx.completed {
		return xerrors.WithStackTrace(errExecuteOnCompletedTx)
	}

	resultOpts := []resultOption{
		withStreamResultTrace(tx.s.trace),
		withStreamResultCommitTimestampCallback(tx.onCommitTimestamp),
		withIssuesHandler(txSettings.IssuesOpts()),
		onTxMeta(func(txMeta *Ydb_Query.TransactionMeta) {
			tx.SetTxID(txMeta.GetId())
		}),
	}

	if txSettings.TxControl().Commit() {
		err = tx.waitOnBeforeCommit(ctx)
		if err != nil {
			return err
		}

		// notification about complete transaction must be sended for any error or for successfully read all result if
		// it was execution with commit flag
		resultOpts = append(resultOpts,
			onNextPartErr(func(err error) {
				tx.notifyOnCompleted(xerrors.HideEOF(err))
			}),
		)
	}

	r, err := tx.s.execute(ctx, q, txSettings, options.ResultSetsTypeOrdered, resultOpts...)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}
	defer func() {
		_ = r.Close(ctx)
	}()

	err = readAll(ctx, r)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	return nil
}

func (tx *Transaction) executeSettings(opts ...options.Execute) (_ executeSettings, finalErr error) {
	opts = tx.s.withDefaultExecuteOptions(opts...)
	filteredOpts := make([]options.Execute, 1, len(opts)+1)
	filteredOpts[0] = options.WithTxControl(tx.txControl())
	for _, opt := range opts {
		if opt == nil {
			return nil, xerrors.WithStackTrace(errNilOption)
		}
		if _, has := opt.(options.ExecuteNoTx); has {
			// ExecuteNoTx options are normally not allowed on transactions.
			// However, if the option is a TxControl and its value matches the
			// transaction's TxControl settings used to begin the transaction,
			// we allow it but filter it out (since we'll use tx.txControl() instead).
			// TxControlOption is defined as type TxControlOption tx.Control
			if txControlOpt, ok := opt.(*options.TxControlOption); ok {
				providedControl := (*baseTx.Control)(txControlOpt)
				// Compare against the original txSettings used to begin the transaction,
				// not against the current txControl() which may use TxID
				expectedControl := baseTx.NewControl(baseTx.BeginTx(tx.txSettings...))

				if providedControl.Equal(expectedControl) {
					// Matching TxControl - skip it and continue (don't add to filteredOpts)
					continue
				}
			}

			return nil, xerrors.WithStackTrace(
				fmt.Errorf("%T: %w", opt, ErrOptionNotForTxExecute),
			)
		}
		// Add non-ExecuteNoTx options to filtered list
		filteredOpts = append(filteredOpts, opt)
	}

	settings := options.ExecuteSettings(filteredOpts...)
	if settings.HasTxConflict() {
		return nil, xerrors.WithStackTrace(ErrOptionNotForTxExecute)
	}

	return settings, nil
}

func (tx *Transaction) Query(ctx context.Context, q string, opts ...options.Execute) (_ query.Result, finalErr error) {
	txSettings, err := tx.executeSettings(opts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	onDone := gtrace.QueryOnTxQuery(tx.s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Transaction).Query"),
		tx.s, tx, q, txSettings.Label(), txSettings.TxControl().Commit(),
	)
	defer func() {
		onDone(finalErr)
	}()

	if tx.completed {
		return nil, xerrors.WithStackTrace(errExecuteOnCompletedTx)
	}

	resultOpts := []resultOption{
		withStreamResultTrace(tx.s.trace),
		withStreamResultCommitTimestampCallback(tx.onCommitTimestamp),
		withIssuesHandler(txSettings.IssuesOpts()),
		onTxMeta(func(txMeta *Ydb_Query.TransactionMeta) {
			tx.SetTxID(txMeta.GetId())
		}),
	}
	if txSettings.TxControl().Commit() {
		err = tx.waitOnBeforeCommit(ctx)
		if err != nil {
			return nil, err
		}

		// notification about complete transaction must be sended for any error or for successfully read all result if
		// it was execution with commit flag
		resultOpts = append(resultOpts,
			onNextPartErr(func(err error) {
				tx.notifyOnCompleted(xerrors.HideEOF(err))
			}),
		)
	}
	r, err := tx.s.execute(ctx, q, txSettings, options.ResultSetsTypeOrdered, resultOpts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return r, nil
}

func commitTx(
	ctx context.Context, client Ydb_Query_V1.QueryServiceClient, sessionID, txID string,
) (*Ydb_Query.CommitTransactionResponse, error) {
	response, err := client.CommitTransaction(ctx, &Ydb_Query.CommitTransactionRequest{
		SessionId: sessionID,
		TxId:      txID,
	})
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return response, nil
}

func (tx *Transaction) CommitTx(ctx context.Context) (finalErr error) {
	onDone := gtrace.QueryOnTxCommit(tx.s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Transaction).CommitTx"), tx.s, tx)
	defer func() {
		if finalErr != nil {
			tx.s.onSessionErrorWithContext(ctx, finalErr)
		}
		onDone(finalErr)
	}()

	if tx.ID() == baseTx.LazyTxID {
		return nil
	}

	if tx.completed {
		return nil
	}

	defer func() {
		tx.notifyOnCompleted(finalErr)
		tx.completed = true
	}()

	err := tx.waitOnBeforeCommit(ctx)
	if err != nil {
		return err
	}

	response, err := commitTx(ctx, tx.s.client, tx.s.ID(), tx.ID())
	if err != nil {
		return xerrors.WithStackTrace(err)
	}
	if response.GetStatus() == Ydb.StatusIds_SUCCESS {
		tx.onCommitTimestamp(querytimestamp.FromYDB(response.GetCommitTimestamp(), tx.s.databaseIdentity))
	}

	return nil
}

func rollback(ctx context.Context, client Ydb_Query_V1.QueryServiceClient, sessionID, txID string) error {
	_, err := client.RollbackTransaction(ctx, &Ydb_Query.RollbackTransactionRequest{
		SessionId: sessionID,
		TxId:      txID,
	})
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	return nil
}

func (tx *Transaction) Rollback(ctx context.Context) (finalErr error) {
	if tx.ID() == baseTx.LazyTxID {
		// https://github.com/ydb-platform/ydb-go-sdk/issues/1456
		return tx.s.Close(ctx)
	}

	if tx.completed {
		return nil
	}

	onDone := gtrace.QueryOnTxRollback(tx.s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Transaction).Rollback"), tx.s, tx)
	defer func() {
		if finalErr != nil {
			tx.s.onSessionErrorWithContext(ctx, finalErr)
		}
		onDone(finalErr)
	}()

	tx.completed = true

	tx.notifyOnCompleted(ErrTransactionRollingBack)

	err := rollback(ctx, tx.s.client, tx.s.ID(), tx.ID())
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	return nil
}

func (tx *Transaction) OnBeforeCommit(f baseTx.OnTransactionBeforeCommit) {
	tx.onBeforeCommit.Add(&f)
}

func (tx *Transaction) OnCompleted(f baseTx.OnTransactionCompletedFunc) {
	tx.onCompleted.Add(&f)
}

func (tx *Transaction) waitOnBeforeCommit(ctx context.Context) (resErr error) {
	tx.onBeforeCommit.Range(func(f *baseTx.OnTransactionBeforeCommit) bool {
		resErr = (*f)(ctx)

		return resErr == nil
	})

	return resErr
}

func (tx *Transaction) notifyOnCompleted(err error) {
	tx.completed = true

	tx.onCompleted.Range(func(f *baseTx.OnTransactionCompletedFunc) bool {
		(*f)(err)

		return tx.onCompleted.Remove(f)
	})
}
