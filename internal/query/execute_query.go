package query

import (
	"context"
	"io"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/durationpb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/params"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/arrow"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/querytimestamp"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/table/stats"
)

type executeSettings interface {
	ExecMode() options.ExecMode
	StatsMode() options.StatsMode
	StatsCallback() func(stats stats.QueryStats)
	CommitTimestampCallback() func(*querytimestamp.VirtualTimestamp)
	TxControl() options.TxControl
	Syntax() options.Syntax
	Params() params.Parameters
	CallOptions() []grpc.CallOption
	RetryOpts() []retry.Option
	ResourcePool() string
	ResponsePartLimitSizeBytes() int64
	Label() string
	HasTxConflict() bool
	IssuesOpts() func([]*Ydb_Issue.IssueMessage)
	ResponsePartPrefetch() int
	ArrowDecoder() arrow.Decoder
}

type executeScriptConfig interface {
	executeSettings

	ResultsTTL() time.Duration
	OperationParams() *Ydb_Operations.OperationParams
}

func executeQueryScriptRequest(q string, cfg executeScriptConfig) (
	*Ydb_Query.ExecuteScriptRequest,
	[]grpc.CallOption,
	error,
) {
	params, err := cfg.Params().ToYDB()
	if err != nil {
		return nil, nil, xerrors.WithStackTrace(err)
	}

	request := &Ydb_Query.ExecuteScriptRequest{
		OperationParams: cfg.OperationParams(),
		ExecMode:        Ydb_Query.ExecMode(cfg.ExecMode()),
		ScriptContent:   queryQueryContent(Ydb_Query.Syntax(cfg.Syntax()), q),
		Parameters:      params,
		StatsMode:       Ydb_Query.StatsMode(cfg.StatsMode()),
		ResultsTtl:      durationpb.New(cfg.ResultsTTL()),
		PoolId:          cfg.ResourcePool(),
	}

	return request, cfg.CallOptions(), nil
}

func executeQueryRequest(
	sessionID, q string, cfg executeSettings, concurrentResultSets options.ResultSetsType,
) (
	*Ydb_Query.ExecuteQueryRequest, []grpc.CallOption, error,
) {
	params, err := cfg.Params().ToYDB()
	if err != nil {
		return nil, nil, xerrors.WithStackTrace(err)
	}

	request := &Ydb_Query.ExecuteQueryRequest{
		SessionId: sessionID,
		ExecMode:  Ydb_Query.ExecMode(cfg.ExecMode()),
		TxControl: cfg.TxControl().ToYdbQueryTransactionControl(),
		Query: &Ydb_Query.ExecuteQueryRequest_QueryContent{
			QueryContent: &Ydb_Query.QueryContent{
				Syntax: Ydb_Query.Syntax(cfg.Syntax()),
				Text:   q,
			},
		},
		Parameters:             params,
		StatsMode:              Ydb_Query.StatsMode(cfg.StatsMode()),
		ConcurrentResultSets:   concurrentResultSets == options.ResultSetsTypeConcurrent,
		PoolId:                 cfg.ResourcePool(),
		ResponsePartLimitBytes: cfg.ResponsePartLimitSizeBytes(),
	}

	if cfg.ArrowDecoder() != nil {
		request.ResultSetFormat = Ydb.ResultSet_FORMAT_ARROW
	}

	return request, cfg.CallOptions(), nil
}

func queryQueryContent(syntax Ydb_Query.Syntax, q string) *Ydb_Query.QueryContent {
	return &Ydb_Query.QueryContent{
		Syntax: syntax,
		Text:   q,
	}
}

//nolint:funlen
func execute(
	ctx context.Context, sessionID string, c Ydb_Query_V1.QueryServiceClient,
	q string, settings executeSettings, concurrentResultSets options.ResultSetsType, opts ...resultOption,
) (
	_ *streamResult, finalErr error,
) {
	request, callOptions, err := executeQueryRequest(sessionID, q, settings, concurrentResultSets)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	executeCtx, executeCancel := xcontext.WithCancel(xcontext.ValueOnly(ctx))
	// An implicit query creates its session on the chosen node, so a retry can use another node's capacity.
	if sessionID == "" {
		executeCtx = balancer.BanOnOperationError(executeCtx, Ydb.StatusIds_OVERLOADED, Ydb.StatusIds_UNAVAILABLE)
	}

	// AfterFunc propagates parent cancellation to executeCtx during ExecuteQuery,
	// ensuring the gRPC call honors ctx's lifetime (e.g. user cancel, deadline).
	stop := context.AfterFunc(ctx, executeCancel)
	defer stop()

	defer func() {
		if finalErr != nil {
			executeCancel()
		}
	}()

	stream, err := c.ExecuteQuery(executeCtx, request, callOptions...)
	if err != nil {
		// If ctx was already cancelled (e.g. session death closed the
		// session-merged ctx before or during ExecuteQuery), the balancer's
		// nextConn returns context.Canceled without us even reaching the
		// ctx.Done() select below. Apply the same retryable wrapping here so
		// the pool can retry with a fresh session.
		select {
		case <-ctx.Done():
			return nil, xerrors.WithStackTrace(xerrors.Retryable(
				ctx.Err(),
				xerrors.WithName("streamResultContext"),
			))
		default:
			return nil, xerrors.WithStackTrace(err)
		}
	}

	stream = wrapExecuteQueryStreamWithAsyncPrefetch(executeCtx, stream, settings.ResponsePartPrefetch())

	// newResult must use executeCtx, not the parent ctx: parent ctx may already
	// be done (e.g. session death) while the gRPC stream is still readable.
	//
	// withStreamCancel exposes executeCancel to nextPart so a Recv blocked
	// waiting for the server can be unblocked from the caller's ctx via a
	// per-call context.AfterFunc; withStreamResultOnClose ensures the same
	// CancelFunc fires once when the user closes the streamResult.
	r, err := newResult(executeCtx, stream, append(opts,
		withStreamResultStatsCallback(settings.StatsCallback()),
		withArrowDecoder(settings.ArrowDecoder()),
		withStreamResultOnClose(executeCancel),
		withStreamCancel(executeCancel),
	)...)
	if err != nil {
		// If context.Canceled is returned, executeCtx was cancelled before or
		// during newResult's first Recv call. This happens in the race window
		// between the ctx.Done() check above and newResult when the session dies
		// or the parent context is cancelled. Wrap the actual cancellation as
		// retryable so the pool can retry with a fresh session (same semantics
		// as the select check above).
		if xerrors.Is(err, context.Canceled) {
			cancelErr := executeCtx.Err()
			if cancelErr == nil {
				cancelErr = err
			}

			return nil, xerrors.WithStackTrace(xerrors.Retryable(
				cancelErr,
				xerrors.WithName("streamResultContext"),
			))
		}

		return nil, xerrors.WithStackTrace(err)
	}

	return r, nil
}

func readAll(ctx context.Context, r *streamResult) error {
	defer func() {
		_ = r.Close(ctx)
	}()

	for {
		_, err := r.nextResultSet(ctx)
		if err != nil {
			if xerrors.Is(err, io.EOF) {
				return nil
			}

			return xerrors.WithStackTrace(err)
		}
	}
}

func readResultSet(ctx context.Context, r *streamResult) (_ *resultSetWithClose, finalErr error) {
	rs, err := r.nextResultSet(ctx)
	if err != nil {
		_ = r.Close(ctx)

		return nil, xerrors.WithStackTrace(err)
	}
	rs.mustBeLastResultSet = true

	return &resultSetWithClose{
		resultSet: rs,
		close:     r.Close,
	}, nil
}

func readMaterializedResultSet(ctx context.Context, r *streamResult) (
	_ *materializedResultSet, rowsCount int, finalErr error,
) {
	r.retainArrowBatches = true
	defer func() {
		_ = r.Close(ctx)
	}()

	rs, err := r.nextResultSet(ctx)
	if err != nil {
		return nil, 0, xerrors.WithStackTrace(err)
	}

	var rows []query.Row
	for {
		row, err := rs.nextRow(ctx)
		if err != nil {
			if xerrors.Is(err, io.EOF) {
				break
			}

			return nil, 0, xerrors.WithStackTrace(err)
		}

		rows = append(rows, row)
	}

	_, err = r.nextResultSet(ctx)
	if err == nil {
		return nil, 0, xerrors.WithStackTrace(ErrMoreThanOneResultSet)
	}
	if !xerrors.Is(err, io.EOF) {
		return nil, 0, xerrors.WithStackTrace(err)
	}

	materialized := MaterializedResultSet(rs.Index(), rs.Columns(), rs.ColumnTypes(), rows)
	materialized.closeArrow = r.takeArrowBatches()

	return materialized, len(rows), nil
}
