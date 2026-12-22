package xsql

import (
	"context"
	"database/sql"
	"database/sql/driver"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Table"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	queryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	internalTable "github.com/ydb-platform/ydb-go-sdk/v3/internal/table"
	tableConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/table/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsql/xquery"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsql/xtable"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/scripting"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
)

const execReplayQuery = "UPDATE counters SET v = v + 1 WHERE k = 1"

var execReplayEngines = []struct {
	name         string
	queryService bool
}{
	{name: "query service", queryService: true},
	{name: "table service", queryService: false},
}

func TestExecIsSentOnceWhenServerMightHaveExecutedIt(t *testing.T) {
	errs := []error{
		xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, "")),
		xerrors.Transport(grpcStatus.Error(grpcCodes.DeadlineExceeded, "")),
		xerrors.Transport(grpcStatus.Error(grpcCodes.Canceled, "")),
		xerrors.Transport(grpcStatus.Error(grpcCodes.Internal, "")),
		xerrors.Transport(grpcStatus.Error(grpcCodes.Unknown, "")),
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_SESSION_EXPIRED)),
		context.DeadlineExceeded,
		context.Canceled,
	}
	execs := []struct {
		name string
		exec func(ctx context.Context, db *sql.DB) error
	}{
		{
			name: "db",
			exec: func(ctx context.Context, db *sql.DB) error {
				_, err := db.ExecContext(ctx, execReplayQuery)

				return err
			},
		},
		{
			name: "statement",
			exec: func(ctx context.Context, db *sql.DB) error {
				stmt, err := db.PrepareContext(ctx, execReplayQuery)
				if err != nil {
					return err
				}
				defer func() { _ = stmt.Close() }()
				_, err = stmt.ExecContext(ctx)

				return err
			},
		},
		{
			name: "connection",
			exec: func(ctx context.Context, db *sql.DB) error {
				cc, err := db.Conn(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = cc.Close() }()
				_, err = cc.ExecContext(ctx, execReplayQuery)

				return err
			},
		},
		{
			name: "connection statement",
			exec: func(ctx context.Context, db *sql.DB) error {
				cc, err := db.Conn(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = cc.Close() }()
				stmt, err := cc.PrepareContext(ctx, execReplayQuery)
				if err != nil {
					return err
				}
				defer func() { _ = stmt.Close() }()
				_, err = stmt.ExecContext(ctx)

				return err
			},
		},
	}

	for _, engine := range execReplayEngines {
		for _, execErr := range errs {
			for _, tt := range execs {
				t.Run(engine.name+"/"+execErr.Error()+"/"+tt.name, func(t *testing.T) {
					server := &execReplayServer{execErrs: []error{execErr}}
					db := openExecReplayDB(t, server, engine.queryService, WithDisableUnsafeExecRetry())

					err := tt.exec(t.Context(), db)
					require.ErrorIs(t, err, execErr)
					require.NotErrorIs(t, err, driver.ErrBadConn)
					require.Equal(t, []string{"session-1"}, server.execSessions)

					_, err = db.ExecContext(t.Context(), execReplayQuery)
					require.NoError(t, err)
					require.Equal(t, []string{"session-1", "session-2"}, server.execSessions,
						"the connection must not be reused after the error",
					)
				})
			}
		}
	}
}

func TestExecIsRepeatedByDefaultWhenServerMightHaveExecutedIt(t *testing.T) {
	execErr := xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, ""))

	for _, engine := range execReplayEngines {
		t.Run(engine.name, func(t *testing.T) {
			server := &execReplayServer{execErrs: []error{execErr, execErr}}
			db := openExecReplayDB(t, server, engine.queryService)

			_, err := db.ExecContext(t.Context(), execReplayQuery)
			require.NoError(t, err)
			require.Equal(t, []string{"session-1", "session-2", "session-3"}, server.execSessions)
		})
	}
}

func TestTxStatementExecIsSentOnceWhenServerMightHaveExecutedIt(t *testing.T) {
	execErr := xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, ""))

	for _, engine := range execReplayEngines {
		t.Run(engine.name, func(t *testing.T) {
			server := &execReplayServer{execErrs: []error{execErr}}
			db := openExecReplayDB(t, server, engine.queryService, WithDisableUnsafeExecRetry())

			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			stmt, err := tx.PrepareContext(t.Context(), execReplayQuery)
			require.NoError(t, err)
			defer func() { _ = stmt.Close() }()

			_, err = stmt.ExecContext(t.Context())
			require.ErrorIs(t, err, execErr)
			require.Equal(t, []string{"session-1"}, server.execSessions)

			_, err = stmt.ExecContext(t.Context())
			require.ErrorIs(t, err, sql.ErrConnDone)
			next, err := tx.PrepareContext(t.Context(), execReplayQuery)
			if next != nil {
				defer func() { _ = next.Close() }()
			}
			require.ErrorIs(t, err, sql.ErrConnDone)

			_ = tx.Rollback()
			require.Equal(t, []string{"session-1"}, server.rollbackSessions)

			_, err = db.ExecContext(t.Context(), execReplayQuery)
			require.NoError(t, err)
			require.Equal(t, []string{"session-1", "session-2"}, server.execSessions)
		})
	}
}

func TestConnIsDoneAfterExecThatServerMightHaveExecuted(t *testing.T) {
	calls := []struct {
		name string
		call func(ctx context.Context, cc *sql.Conn, stmt *sql.Stmt) error
	}{
		{
			name: "begin",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				tx, err := cc.BeginTx(ctx, nil)
				if err != nil {
					return err
				}

				return tx.Rollback()
			},
		},
		{
			name: "exec",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				_, err := cc.ExecContext(ctx, execReplayQuery)

				return err
			},
		},
		{
			name: "query",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				rows, err := cc.QueryContext(ctx, "SELECT 1")
				if err != nil {
					return err
				}
				defer func() { _ = rows.Close() }()

				return rows.Err()
			},
		},
		{
			name: "prepare",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				stmt, err := cc.PrepareContext(ctx, execReplayQuery)
				if err != nil {
					return err
				}
				defer func() { _ = stmt.Close() }()

				return nil
			},
		},
		{
			name: "ping",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				return cc.PingContext(ctx)
			},
		},
		{
			name: "get columns",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				return cc.Raw(func(driverConn any) error {
					_, err := driverConn.(*Conn).GetColumns(ctx, "counters")

					return err
				})
			},
		},
		{
			name: "get tables",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				return cc.Raw(func(driverConn any) error {
					_, err := driverConn.(*Conn).GetTables(ctx, "counters", false, true)

					return err
				})
			},
		},
		{
			name: "table exists",
			call: func(ctx context.Context, cc *sql.Conn, _ *sql.Stmt) error {
				return cc.Raw(func(driverConn any) error {
					_, err := driverConn.(*Conn).IsTableExists(ctx, "counters")

					return err
				})
			},
		},
		{
			name: "statement exec",
			call: func(ctx context.Context, _ *sql.Conn, stmt *sql.Stmt) error {
				_, err := stmt.ExecContext(ctx)

				return err
			},
		},
		{
			name: "statement query",
			call: func(ctx context.Context, _ *sql.Conn, stmt *sql.Stmt) error {
				rows, err := stmt.QueryContext(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = rows.Close() }()

				return rows.Err()
			},
		},
	}

	for _, engine := range execReplayEngines {
		for _, tt := range calls {
			t.Run(engine.name+"/"+tt.name, func(t *testing.T) {
				server := &execReplayServer{execErrs: []error{context.DeadlineExceeded}}
				db := openExecReplayDB(t, server, engine.queryService, WithDisableUnsafeExecRetry())

				err := retry.Do(t.Context(), db, func(ctx context.Context, cc *sql.Conn) error {
					stmt, err := cc.PrepareContext(ctx, execReplayQuery)
					if err != nil {
						return err
					}
					defer func() { _ = stmt.Close() }()

					_, execErr := cc.ExecContext(ctx, execReplayQuery)

					nextErr := tt.call(ctx, cc, stmt)
					require.Equal(t, 1, db.Stats().InUse)

					return errors.Join(execErr, nextErr)
				}, retry.WithIdempotent(false))
				require.ErrorIs(t, err, context.DeadlineExceeded)
				require.ErrorIs(t, err, sql.ErrConnDone)
				require.Equal(t, []string{"session-1"}, server.execSessions)
				require.Empty(t, server.beginSessions)
				require.Zero(t, db.Stats().InUse)
			})
		}
	}
}

func TestTxRollbackDoesNotReuseSessionAfterUnsafeExecError(t *testing.T) {
	execErr := xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, ""))
	server := &execReplayServer{execErrs: []error{execErr}}
	db := openExecReplayDB(t, server, false, WithDisableUnsafeExecRetry())

	err := retry.Do(t.Context(), db, func(ctx context.Context, cc *sql.Conn) error {
		tx, err := cc.BeginTx(ctx, nil)
		if err != nil {
			return err
		}
		defer func() { _ = tx.Rollback() }()

		_, err = tx.ExecContext(ctx, execReplayQuery)

		return err
	}, retry.WithIdempotent(false))
	require.ErrorIs(t, err, execErr)
	require.NotErrorIs(t, err, driver.ErrBadConn)
	require.Equal(t, []string{"session-1"}, server.beginSessions)
	require.Equal(t, []string{"session-1"}, server.execSessions)
	require.Equal(t, []string{"session-1"}, server.rollbackSessions)

	_, err = db.ExecContext(t.Context(), execReplayQuery)
	require.NoError(t, err)
	require.Equal(t, []string{"session-1", "session-2"}, server.execSessions,
		"the connection must not be reused after the error",
	)
}

func TestFakeTxRollbackDoesNotMakeExecErrorRetryable(t *testing.T) {
	for _, engine := range execReplayEngines {
		for _, execErr := range []error{
			context.DeadlineExceeded,
			xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, "")),
		} {
			t.Run(engine.name+"/"+execErr.Error(), func(t *testing.T) {
				server := &execReplayServer{execErrs: []error{execErr}}
				db := openExecReplayDB(
					t, server, engine.queryService, WithDisableUnsafeExecRetry(),
					WithFakeTx(xtable.DataQueryMode), WithQueryOptions(xquery.WithFakeTx()),
				)

				err := retry.Do(t.Context(), db, func(ctx context.Context, cc *sql.Conn) error {
					tx, err := cc.BeginTx(ctx, nil)
					if err != nil {
						return err
					}
					if _, err = tx.ExecContext(ctx, execReplayQuery); err != nil {
						return errors.Join(tx.Rollback(), err)
					}

					return tx.Commit()
				}, retry.WithIdempotent(false))
				require.ErrorIs(t, err, execErr)
				require.Equal(t, []string{"session-1"}, server.execSessions)
			})
		}
	}
}

func TestExecIsReplayedOnRetryableError(t *testing.T) {
	errs := []error{
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION)),
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_SESSION_BUSY)),
		xerrors.Transport(grpcStatus.Error(grpcCodes.Aborted, "")),
		// internal/conn marks an error as retryable when the request has not been sent
		xerrors.Retryable(xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, ""))),
	}

	for _, engine := range execReplayEngines {
		for _, execErr := range errs {
			t.Run(engine.name+"/"+execErr.Error(), func(t *testing.T) {
				server := &execReplayServer{execErrs: []error{execErr}}
				db := openExecReplayDB(t, server, engine.queryService, WithDisableUnsafeExecRetry())

				_, err := db.ExecContext(t.Context(), execReplayQuery)
				require.NoError(t, err)
				require.Equal(t, []string{"session-1", "session-2"}, server.execSessions)
			})
		}
	}
}

func TestRetryDoReplaysExecOnlyWhenIdempotent(t *testing.T) {
	execErr := xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, ""))
	exec := func(ctx context.Context, cc *sql.Conn) error {
		_, err := cc.ExecContext(ctx, execReplayQuery)

		return err
	}

	for _, engine := range execReplayEngines {
		t.Run(engine.name, func(t *testing.T) {
			t.Run("idempotent", func(t *testing.T) {
				server := &execReplayServer{execErrs: []error{execErr}}
				db := openExecReplayDB(t, server, engine.queryService, WithDisableUnsafeExecRetry())

				require.NoError(t, retry.Do(t.Context(), db, exec, retry.WithIdempotent(true)))
				require.Equal(t, []string{"session-1", "session-2"}, server.execSessions)
			})

			t.Run("non-idempotent", func(t *testing.T) {
				server := &execReplayServer{execErrs: []error{execErr}}
				db := openExecReplayDB(t, server, engine.queryService, WithDisableUnsafeExecRetry())

				require.ErrorIs(t, retry.Do(t.Context(), db, exec, retry.WithIdempotent(false)), execErr)
				require.Equal(t, []string{"session-1"}, server.execSessions)
			})
		})
	}
}

func openExecReplayDB(t *testing.T, server *execReplayServer, queryService bool, opts ...Option) *sql.DB {
	t.Helper()

	tableClient, err := internalTable.New(t.Context(), server, tableConfig.New())
	require.NoError(t, err)
	connector, err := Open(
		execReplayDriver{table: tableClient}, server, queryConfig.New(), append(opts, WithQueryService(queryService))...,
	)
	require.NoError(t, err)

	db := sql.OpenDB(connector)
	db.SetMaxOpenConns(1)
	t.Cleanup(func() {
		require.NoError(t, db.Close())
		require.NoError(t, tableClient.Close(context.WithoutCancel(t.Context())))
	})

	return db
}

type execReplayDriver struct {
	ydbDriver

	table *internalTable.Client
}

func (d execReplayDriver) Name() string                { return "/local" }
func (d execReplayDriver) Table() table.Client         { return d.table }
func (d execReplayDriver) Scripting() scripting.Client { return nil }

// execReplayServer responds to execute requests with execErrs in turn and with success after that.
type execReplayServer struct {
	mu               sync.Mutex
	sessions         int
	execErrs         []error
	execSessions     []string
	beginSessions    []string
	rollbackSessions []string
}

func (s *execReplayServer) newSessionID() string {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.sessions++

	return fmt.Sprintf("session-%d", s.sessions)
}

func (s *execReplayServer) record(sessions *[]string, request any) {
	s.mu.Lock()
	defer s.mu.Unlock()

	*sessions = append(*sessions, request.(interface{ GetSessionId() string }).GetSessionId())
}

func (s *execReplayServer) execute(sessionID string) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	s.execSessions = append(s.execSessions, sessionID)
	if len(s.execErrs) == 0 {
		return nil
	}
	err := s.execErrs[0]
	s.execErrs = s.execErrs[1:]

	return err
}

func (s *execReplayServer) Invoke(_ context.Context, method string, args, reply any, _ ...grpc.CallOption) error {
	switch reply := reply.(type) {
	case *Ydb_Query.CreateSessionResponse:
		reply.SessionId = s.newSessionID()
	case *Ydb_Query.BeginTransactionResponse:
		s.record(&s.beginSessions, args)
		reply.TxMeta = &Ydb_Query.TransactionMeta{Id: "tx"}
	case *Ydb_Query.RollbackTransactionResponse, *Ydb_Table.RollbackTransactionResponse:
		s.record(&s.rollbackSessions, args)
	case *Ydb_Table.CreateSessionResponse:
		reply.Operation = successOperation(&Ydb_Table.CreateSessionResult{SessionId: s.newSessionID()})
	case *Ydb_Table.BeginTransactionResponse:
		s.record(&s.beginSessions, args)
		reply.Operation = successOperation(&Ydb_Table.BeginTransactionResult{
			TxMeta: &Ydb_Table.TransactionMeta{Id: "tx"},
		})
	case *Ydb_Table.ExecuteDataQueryResponse:
		if err := s.execute(args.(*Ydb_Table.ExecuteDataQueryRequest).GetSessionId()); err != nil {
			return err
		}
		reply.Operation = successOperation(&Ydb_Table.ExecuteQueryResult{
			TxMeta: &Ydb_Table.TransactionMeta{},
		})
	case *Ydb_Table.KeepAliveResponse:
		reply.Operation = successOperation(&Ydb_Table.KeepAliveResult{
			SessionStatus: Ydb_Table.KeepAliveResult_SESSION_STATUS_READY,
		})
	case *Ydb_Query.DeleteSessionResponse, *Ydb_Table.DeleteSessionResponse:
	default:
		return fmt.Errorf("unexpected call of %s", method)
	}

	return nil
}

func (s *execReplayServer) NewStream(
	ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption,
) (grpc.ClientStream, error) {
	return &execReplayStream{ctx: ctx, server: s}, nil
}

func successOperation(result proto.Message) *Ydb_Operations.Operation {
	packed, err := anypb.New(result)
	if err != nil {
		panic(err)
	}

	return &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_SUCCESS, Result: packed}
}

type execReplayStream struct {
	grpc.ClientStream

	ctx      context.Context //nolint:containedctx
	server   *execReplayServer
	execErr  error
	received bool
}

func (s *execReplayStream) Context() context.Context { return s.ctx }
func (s *execReplayStream) CloseSend() error         { return nil }

func (s *execReplayStream) SendMsg(m any) error {
	if request, ok := m.(*Ydb_Query.ExecuteQueryRequest); ok {
		s.execErr = s.server.execute(request.GetSessionId())
	}

	return nil
}

func (s *execReplayStream) RecvMsg(m any) error {
	if s.execErr != nil {
		return s.execErr
	}
	if s.received {
		if _, ok := m.(*Ydb_Query.SessionState); ok {
			<-s.ctx.Done()

			return s.ctx.Err()
		}

		return io.EOF
	}
	s.received = true

	return nil
}
