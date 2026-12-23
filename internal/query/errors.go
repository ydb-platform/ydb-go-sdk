package query

import (
	"errors"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

var (
	ErrMoreThanOneRow         = query.ErrMoreThanOneRow
	ErrNoRows                 = query.ErrNoRows
	ErrMoreThanOneResultSet   = query.ErrMoreThanOneResultSet
	ErrNoResultSets           = query.ErrNoResultSets
	ErrOptionNotForTxExecute  = query.ErrOptionNotForTxExecute
	ErrTransactionRollingBack = xerrors.Wrap(errors.New("the transaction is rolling back"))

	errNilClient               = xerrors.Wrap(errors.New("table client is not initialized"))
	errClosedClient            = xerrors.Wrap(errors.New("query client closed early"))
	errWrongNextResultSetIndex = errors.New("wrong result set index")
	errWrongResultSetIndex     = errors.New("critical violation of the logic - wrong result set index")
	errScriptIsolation         = errors.New("ExecuteScript does not support transaction isolation")
	errNilOption               = errors.New("nil option")
	errExecuteOnCompletedTx    = errors.New("execute on completed transaction")
	errConflictingTxOptions    = errors.New("conflicting transaction options")
	errSessionClosed           = errors.New("session is closed")
	errNodeShutdownHint        = xerrors.Wrap(errors.New("received node shutdown hint"))
	errSessionShutdownHint     = xerrors.Wrap(errors.New("received session shutdown hint"))
)
