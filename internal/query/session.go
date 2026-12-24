package query

import (
	"context"
	"io"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/arrow"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/result"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/querytimestamp"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	baseTx "github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var _ query.Session = (*Session)(nil)

type (
	Session struct {
		Core

		client                   Ydb_Query_V1.QueryServiceClient
		databaseIdentity         *querytimestamp.Identity
		trace                    *trace.Query
		lazyTx                   bool
		allowMatchingTxControl   bool
		defaultArrowDecoder      arrow.Decoder
		streamResultCloseTimeout time.Duration
	}
)

func (s *Session) applyConfig(cfg *config.Config) {
	s.lazyTx = cfg.LazyTx()
	s.allowMatchingTxControl = cfg.AllowMatchingTxControlInTx()
	s.databaseIdentity = cfg.DatabaseIdentity()
	s.defaultArrowDecoder = cfg.DefaultArrowDecoder()
}

func (s *Session) withDefaultExecuteOptions(opts ...options.Execute) []options.Execute {
	if s.defaultArrowDecoder == nil {
		return opts
	}

	return append([]options.Execute{options.WithResultFormatArrow(s.defaultArrowDecoder)}, opts...)
}

func (s *Session) QueryResultSet(
	ctx context.Context, q string, opts ...options.Execute,
) (rs result.ClosableResultSet, finalErr error) {
	settings := options.ExecuteSettings(s.withDefaultExecuteOptions(opts...)...)

	if err := validateTxControl(settings); err != nil {
		return nil, err
	}

	onDone := gtrace.QueryOnSessionQueryResultSet(s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Session).QueryResultSet"), s, q)
	defer func() {
		onDone(finalErr)
	}()

	r, err := s.execute(ctx, q, settings, options.ResultSetsTypeOrdered,
		withStreamResultTrace(s.trace),
		withIssuesHandler(settings.IssuesOpts()),
	)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	rs, err = readResultSet(ctx, r)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return rs, nil
}

func (s *Session) queryRow(
	ctx context.Context, q string, settings executeSettings, resultOpts ...resultOption,
) (row query.Row, finalErr error) {
	r, err := s.execute(ctx, q, settings, options.ResultSetsTypeOrdered, resultOpts...)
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

func (s *Session) QueryRow(ctx context.Context, q string, opts ...options.Execute) (_ query.Row, finalErr error) {
	settings := options.ExecuteSettings(s.withDefaultExecuteOptions(opts...)...)

	if err := validateTxControl(settings); err != nil {
		return nil, err
	}

	onDone := gtrace.QueryOnSessionQueryRow(s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Session).QueryRow"), s, q)
	defer func() {
		onDone(finalErr)
	}()

	row, err := s.queryRow(ctx, q, settings,
		withStreamResultTrace(s.trace),
		withIssuesHandler(settings.IssuesOpts()),
	)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return row, nil
}

func createSession(
	ctx, waitCtx context.Context, client Ydb_Query_V1.QueryServiceClient, opts ...Option,
) (*Session, error) {
	core, err := Open(ctx, waitCtx, client, opts...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return &Session{
		Core:                     core,
		trace:                    core.Trace,
		client:                   core.Client,
		streamResultCloseTimeout: core.deleteTimeout,
	}, nil
}

func (s *Session) Begin(
	ctx context.Context,
	txSettings query.TransactionSettings,
) (
	tx query.Transaction, finalErr error,
) {
	onDone := gtrace.QueryOnSessionBegin(s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Session).Begin"), s)
	defer func() {
		if finalErr != nil {
			s.onSessionErrorWithContext(ctx, finalErr)
			onDone(finalErr, nil)
		} else {
			onDone(nil, tx)
		}
	}()

	lazy := baseTx.LazyTxFromContext(ctx, s.lazyTx)
	if lazy && !s.IsAlive() {
		return nil, xerrors.WithStackTrace(xerrors.Operation(
			xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION),
		))
	}

	tr := &Transaction{
		s:          s,
		txSettings: options.SnapshotTxSettings(txSettings),
	}
	if !lazy {
		txID, err := begin(ctx, s, tr.txSettings)
		if err != nil {
			return nil, xerrors.WithStackTrace(err)
		}
		tr.SetTxID(txID)
	}

	return tr, nil
}

func (s *Session) execute(ctx context.Context,
	q string, settings executeSettings, concurrentResultSets options.ResultSetsType, opts ...resultOption,
) (_ *streamResult, finalErr error) {
	ctx, cancel := context.WithCancel(ctx)
	defer func() {
		if finalErr != nil {
			s.onSessionErrorWithContext(ctx, finalErr)
			cancel()
		}
	}()

	r, err := execute(ctx, s.ID(), s.client, q, settings, concurrentResultSets, append(opts,
		withStreamResultIdentity(s.databaseIdentity),
		withStreamResultCommitTimestampCallback(settings.CommitTimestampCallback()),
		withStreamResultCloseTimeout(s.streamResultCloseTimeout),
		withStreamResultOnClose(cancel),
	)...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}
	r.onNextPartErr = append(r.onNextPartErr, s.onSessionError)

	return r, nil
}

func (s *Session) onSessionErrorWithContext(ctx context.Context, err error) {
	if ctxErr := ctx.Err(); ctxErr != nil && !xerrors.Is(err, io.EOF) {
		err = ctxErr
	}
	s.onSessionError(err)
}

func (s *Session) onSessionError(err error) {
	if err == nil || xerrors.Is(err, io.EOF) {
		return
	}

	status := StatusFromErr(err)
	if status == StatusUnknown {
		if !xerrors.MustDeleteTableOrQuerySession(err) {
			return
		}
		status = StatusError
	}
	s.SetStatus(status)

	var reason string
	switch {
	case xerrors.Is(err, context.DeadlineExceeded):
		reason = "client_timeout"
	case xerrors.Is(err, context.Canceled):
		reason = "client_cancelled"
	case xerrors.IsOperationError(err, Ydb.StatusIds_BAD_SESSION, Ydb.StatusIds_SESSION_EXPIRED):
		reason = "bad_session"
	case xerrors.IsOperationError(err, Ydb.StatusIds_SESSION_BUSY):
		reason = "session_busy"
	case xerrors.IsTransportError(err):
		reason = "transport_error"
	}

	core, ok := s.Core.(*sessionCore)
	if reason == "" || !ok || core.poolName == "" || !core.closedReported.CompareAndSwap(false, true) {
		return
	}
	gtrace.QueryOnSessionClosed(s.trace, core.poolName, reason)
}

func (s *Session) Exec(ctx context.Context, q string, opts ...options.Execute) (finalErr error) {
	settings := options.ExecuteSettings(s.withDefaultExecuteOptions(opts...)...)

	if err := validateTxControl(settings); err != nil {
		return err
	}

	onDone := gtrace.QueryOnSessionExec(s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Session).Exec"),
		s,
		q,
		settings.Label(),
	)
	defer func() {
		onDone(finalErr)
	}()

	r, err := s.execute(ctx, q, settings, options.ResultSetsTypeOrdered,
		withStreamResultTrace(s.trace),
		withIssuesHandler(settings.IssuesOpts()),
	)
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

func (s *Session) Query(ctx context.Context, q string, opts ...options.Execute) (_ query.Result, finalErr error) {
	settings := options.ExecuteSettings(s.withDefaultExecuteOptions(opts...)...)

	if err := validateTxControl(settings); err != nil {
		return nil, err
	}

	onDone := gtrace.QueryOnSessionQuery(s.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/query.(*Session).Query"),
		s,
		q,
		settings.Label(),
	)
	defer func() {
		onDone(finalErr)
	}()

	r, err := s.execute(ctx, q, settings, options.ResultSetsTypeOrdered,
		withStreamResultTrace(s.trace),
		withIssuesHandler(settings.IssuesOpts()),
	)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return r, nil
}

// QueryArrow like [*Session.Query] but returns results in [Apache Arrow] format.
// Each part of the result implements io.Reader and contains the data in Arrow IPC format.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
//
// [Apache Arrow]: https://arrow.apache.org/
func (s *Session) QueryArrow(ctx context.Context, q string, opts ...options.Execute) (_ arrow.Result, finalErr error) {
	settings := options.ExecuteSettings(opts...)
	if settings.HasTxConflict() {
		return nil, xerrors.WithStackTrace(errConflictingTxOptions)
	}

	defer func() {
		if finalErr != nil {
			s.onSessionErrorWithContext(ctx, finalErr)
		}
	}()

	request, callOptions, err := executeQueryRequest(s.ID(), q, settings, options.ResultSetsTypeOrdered)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	request.ResultSetFormat = Ydb.ResultSet_FORMAT_ARROW

	executeCtx, executeCancel := context.WithCancel(xcontext.ValueOnly(ctx))
	stopCancel := context.AfterFunc(ctx, executeCancel)
	defer stopCancel()
	defer func() {
		if finalErr != nil {
			executeCancel()
		}
	}()

	stream, err := s.client.ExecuteQuery(executeCtx, request, callOptions...)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}
	if err = ctx.Err(); err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return &arrowResult{
		stream:  stream,
		close:   executeCancel,
		onError: s.onSessionError,
	}, nil
}
