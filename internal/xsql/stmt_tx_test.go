package xsql

import (
	"context"
	"database/sql"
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
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	internalTable "github.com/ydb-platform/ydb-go-sdk/v3/internal/table"
	tableConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/table/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/scripting"
	"github.com/ydb-platform/ydb-go-sdk/v3/table"
)

func TestStmtPreparedBeforeTxIsExecutedInTx(t *testing.T) {
	forEachStmtCall(t, func(t *testing.T, db *sql.DB, server *txRecordingServer, call stmtCall) {
		// the only connection is shared, so sql.Tx.StmtContext reuses the already prepared driver.Stmt
		db.SetMaxOpenConns(1)

		stmt, err := db.PrepareContext(t.Context(), "SELECT 1")
		require.NoError(t, err)
		require.NoError(t, call(t.Context(), stmt))

		tx, err := db.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		require.NoError(t, call(t.Context(), tx.StmtContext(t.Context(), stmt)))
		require.NoError(t, tx.Rollback())

		require.NoError(t, call(t.Context(), stmt))

		require.Equal(t, []string{"", "tx-1", ""}, server.executedIn)
	})
}

func TestStmtPreparedOnConnIsExecutedInConnTx(t *testing.T) {
	forEachStmtCall(t, func(t *testing.T, db *sql.DB, server *txRecordingServer, call stmtCall) {
		conn, err := db.Conn(t.Context())
		require.NoError(t, err)
		defer func() { require.NoError(t, conn.Close()) }()

		stmt, err := conn.PrepareContext(t.Context(), "SELECT 1")
		require.NoError(t, err)
		defer func() { require.NoError(t, stmt.Close()) }()
		require.NoError(t, call(t.Context(), stmt))

		tx, err := conn.BeginTx(t.Context(), nil)
		require.NoError(t, err)
		callErr := call(t.Context(), stmt)
		rollbackErr := tx.Rollback()
		require.NoError(t, callErr)
		require.NoError(t, rollbackErr)

		require.NoError(t, call(t.Context(), stmt))

		require.Equal(t, []string{"", "tx-1", ""}, server.executedIn)
	})
}

func TestStmtPreparedInTxIsNotBoundToFinishedTx(t *testing.T) {
	for _, tt := range []struct {
		name      string
		finish    func(tx *sql.Tx) error
		commitErr error
	}{
		{name: "Commit", finish: (*sql.Tx).Commit},
		{
			name:      "FailedCommit",
			finish:    (*sql.Tx).Commit,
			commitErr: xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_ABORTED)),
		},
		{name: "Rollback", finish: (*sql.Tx).Rollback},
	} {
		t.Run(tt.name, func(t *testing.T) {
			forEachStmtCall(t, func(t *testing.T, db *sql.DB, server *txRecordingServer, call stmtCall) {
				server.commitErr = tt.commitErr

				stmt, err := db.PrepareContext(t.Context(), "SELECT 1")
				require.NoError(t, err)

				// occupy the connection on which stmt is prepared,
				// so sql.Tx.StmtContext prepares stmt on the connection of the transaction
				busy, err := db.Conn(t.Context())
				require.NoError(t, err)
				defer func() { require.NoError(t, busy.Close()) }()
				db.SetMaxOpenConns(2)

				for range 2 {
					tx, err := db.BeginTx(t.Context(), nil)
					require.NoError(t, err)
					require.NoError(t, call(t.Context(), tx.StmtContext(t.Context(), stmt)))
					require.ErrorIs(t, tt.finish(tx), tt.commitErr)

					require.NoError(t, call(t.Context(), stmt))
				}

				require.Equal(t, []string{"tx-1", "", "tx-2", ""}, server.executedIn)
				require.Equal(t, 2, server.sessions)
			})
		})
	}
}

type stmtCall func(ctx context.Context, stmt *sql.Stmt) error

func forEachStmtCall(
	t *testing.T, test func(t *testing.T, db *sql.DB, server *txRecordingServer, call stmtCall),
) {
	t.Helper()

	for _, engine := range []Engine{QUERY, TABLE} {
		for name, call := range map[string]stmtCall{
			"Exec": func(ctx context.Context, stmt *sql.Stmt) error {
				_, err := stmt.ExecContext(ctx)

				return err
			},
			"Query": func(ctx context.Context, stmt *sql.Stmt) error {
				rows, err := stmt.QueryContext(ctx)
				if err != nil {
					return err
				}
				defer func() { _ = rows.Close() }()

				return rows.Err()
			},
		} {
			t.Run(engine.String()+"/"+name, func(t *testing.T) {
				server := &txRecordingServer{}
				tableClient, err := internalTable.New(t.Context(), server, tableConfig.New())
				require.NoError(t, err)

				connector, err := Open(
					tableDriver{table: tableClient}, server, config.New(), WithQueryService(engine == QUERY),
				)
				require.NoError(t, err)

				db := sql.OpenDB(connector)
				defer func() { require.NoError(t, db.Close()) }()

				test(t, db, server, call)
			})
		}
	}
}

type tableDriver struct {
	ydbDriver

	table table.Client
}

func (tableDriver) Name() string { return "/local" }

func (d tableDriver) Table() table.Client { return d.table }

func (tableDriver) Scripting() scripting.Client { return nil }

// txRecordingServer serves both Query Service and Table Service
// and records the transaction identifier of each executed query.
type txRecordingServer struct {
	commitErr error

	mu           sync.Mutex
	sessions     int
	transactions int
	executedIn   []string
}

func (s *txRecordingServer) Invoke(_ context.Context, _ string, req, reply any, _ ...grpc.CallOption) error {
	s.mu.Lock()
	defer s.mu.Unlock()

	switch reply := reply.(type) {
	case *Ydb_Query.CreateSessionResponse:
		s.sessions++
		reply.SessionId = fmt.Sprintf("session-%d", s.sessions)
	case *Ydb_Query.BeginTransactionResponse:
		s.transactions++
		reply.TxMeta = &Ydb_Query.TransactionMeta{Id: fmt.Sprintf("tx-%d", s.transactions)}
	case *Ydb_Query.CommitTransactionResponse:
		return s.commitErr
	case *Ydb_Table.CreateSessionResponse:
		s.sessions++
		reply.Operation = operationWithResult(&Ydb_Table.CreateSessionResult{
			SessionId: fmt.Sprintf("session-%d", s.sessions),
		})
	case *Ydb_Table.BeginTransactionResponse:
		s.transactions++
		reply.Operation = operationWithResult(&Ydb_Table.BeginTransactionResult{
			TxMeta: &Ydb_Table.TransactionMeta{Id: fmt.Sprintf("tx-%d", s.transactions)},
		})
	case *Ydb_Table.ExecuteDataQueryResponse:
		s.executedIn = append(s.executedIn, req.(*Ydb_Table.ExecuteDataQueryRequest).GetTxControl().GetTxId())
		reply.Operation = operationWithResult(&Ydb_Table.ExecuteQueryResult{TxMeta: &Ydb_Table.TransactionMeta{}})
	case *Ydb_Table.CommitTransactionResponse:
		reply.Operation = operationWithResult(&Ydb_Table.CommitTransactionResult{})

		return s.commitErr
	}

	return nil
}

func (s *txRecordingServer) NewStream(
	ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption,
) (grpc.ClientStream, error) {
	return &txRecordingStream{ctx: ctx, server: s}, nil
}

func operationWithResult(result proto.Message) *Ydb_Operations.Operation {
	packed, err := anypb.New(result)
	if err != nil {
		panic(err)
	}

	return &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_SUCCESS, Result: packed}
}

type txRecordingStream struct {
	grpc.ClientStream

	ctx      context.Context //nolint:containedctx
	server   *txRecordingServer
	received bool
}

func (s *txRecordingStream) Context() context.Context { return s.ctx }

func (s *txRecordingStream) CloseSend() error { return nil }

func (s *txRecordingStream) SendMsg(m any) error {
	if req, ok := m.(*Ydb_Query.ExecuteQueryRequest); ok {
		s.server.mu.Lock()
		defer s.server.mu.Unlock()

		s.server.executedIn = append(s.server.executedIn, req.GetTxControl().GetTxId())
	}

	return nil
}

func (s *txRecordingStream) RecvMsg(m any) error {
	switch m := m.(type) {
	case *Ydb_Query.SessionState:
		if s.received {
			<-s.ctx.Done()

			return s.ctx.Err()
		}
		m.Status = Ydb.StatusIds_SUCCESS
	case *Ydb_Query.ExecuteQueryResponsePart:
		if s.received {
			return io.EOF
		}
		m.Status = Ydb.StatusIds_SUCCESS
		m.ResultSet = &Ydb.ResultSet{}
	}
	s.received = true

	return nil
}
