package xsql

import (
	"context"
	"database/sql"
	"io"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
)

func TestQueryServiceRequestsGoToSessionNode(t *testing.T) {
	const nodeID = 42

	for _, tt := range []struct {
		name string
		wire bool
	}{
		{name: "standard decoding"},
		{name: "wire decoding", wire: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			cc := &nodeRecordingConn{nodeID: nodeID, nodes: make(map[string]uint32)}
			connector, err := Open(namedDriver{}, cc, config.New(config.WithProtoWireDecoding(tt.wire)), WithQueryService(true))
			require.NoError(t, err)

			db := sql.OpenDB(connector)
			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			_, err = tx.ExecContext(t.Context(), "SELECT 1")
			require.NoError(t, err)
			require.NoError(t, tx.Commit())
			require.NoError(t, db.Close())

			require.Equal(t, map[string]uint32{
				Ydb_Query_V1.QueryService_CreateSession_FullMethodName:     0,
				Ydb_Query_V1.QueryService_AttachSession_FullMethodName:     nodeID,
				Ydb_Query_V1.QueryService_BeginTransaction_FullMethodName:  nodeID,
				Ydb_Query_V1.QueryService_ExecuteQuery_FullMethodName:      nodeID,
				Ydb_Query_V1.QueryService_CommitTransaction_FullMethodName: nodeID,
				Ydb_Query_V1.QueryService_DeleteSession_FullMethodName:     nodeID,
			}, cc.nodes)
			require.Equal(t, tt.wire, cc.wireDecoding, "binding the session to its node must preserve row decoding")
		})
	}
}

func TestQueryServiceSessionCloseDuringTransaction(t *testing.T) {
	for _, method := range []string{
		Ydb_Query_V1.QueryService_BeginTransaction_FullMethodName,
		Ydb_Query_V1.QueryService_RollbackTransaction_FullMethodName,
	} {
		t.Run(method, func(t *testing.T) {
			cc := &nodeRecordingConn{nodeID: 42, nodes: make(map[string]uint32), closeHint: method}
			connector, err := Open(namedDriver{}, cc, config.New(), WithQueryService(true))
			require.NoError(t, err)
			db := sql.OpenDB(connector)
			defer func() { require.NoError(t, db.Close()) }()

			tx, err := db.BeginTx(t.Context(), nil)
			require.NoError(t, err)
			stmt, err := tx.PrepareContext(t.Context(), "SELECT 1 WHERE FALSE")
			require.NoError(t, err)
			defer func() { require.NoError(t, stmt.Close()) }()

			_, err = stmt.ExecContext(t.Context())
			require.NoError(t, err)
			require.ErrorIs(t, stmt.QueryRowContext(t.Context()).Scan(), sql.ErrNoRows)
			require.NoError(t, tx.Rollback())
			require.Zero(t, db.Stats().OpenConnections)
			require.Contains(t, cc.nodes, Ydb_Query_V1.QueryService_DeleteSession_FullMethodName)
		})
	}
}

type namedDriver struct {
	ydbDriver
}

func (namedDriver) Name() string { return "/local" }

type nodeRecordingConn struct {
	nodeID    int64
	closeHint string

	mu           sync.Mutex
	nodes        map[string]uint32
	wireDecoding bool
}

func (c *nodeRecordingConn) record(ctx context.Context, method string) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.nodes[method], _ = endpoint.ContextNodeID(ctx)
}

func (c *nodeRecordingConn) Invoke(ctx context.Context, method string, _, reply any, _ ...grpc.CallOption) error {
	c.record(ctx, method)

	switch reply := reply.(type) {
	case *Ydb_Query.CreateSessionResponse:
		reply.Status = Ydb.StatusIds_SUCCESS
		reply.SessionId = "test"
		reply.NodeId = c.nodeID
	case *Ydb_Query.BeginTransactionResponse:
		reply.Status = Ydb.StatusIds_SUCCESS
		reply.TxMeta = &Ydb_Query.TransactionMeta{Id: "tx"}
	case *Ydb_Query.CommitTransactionResponse:
		reply.Status = Ydb.StatusIds_SUCCESS
	case *Ydb_Query.RollbackTransactionResponse:
		reply.Status = Ydb.StatusIds_SUCCESS
	case *Ydb_Query.DeleteSessionResponse:
		reply.Status = Ydb.StatusIds_SUCCESS
	}
	if method == c.closeHint {
		meta.CallTrailerCallback(ctx, metadata.Pairs(meta.HeaderServerHints, meta.HintSessionClose))
	}

	return nil
}

func (c *nodeRecordingConn) NewStream(
	ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	c.record(ctx, method)

	return conn.FallbackCodecStreamInterceptor(ctx, desc, nil, method, c.openStream, opts...)
}

func (c *nodeRecordingConn) openStream(
	ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, method string, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	if method == Ydb_Query_V1.QueryService_ExecuteQuery_FullMethodName {
		c.mu.Lock()
		defer c.mu.Unlock()

		c.wireDecoding = conn.HasCodecCallOption(opts...)
	}

	return &singleMessageStream{ctx: ctx}, nil
}

type singleMessageStream struct {
	grpc.ClientStream

	ctx      context.Context //nolint:containedctx
	received bool
}

func (s *singleMessageStream) Context() context.Context { return s.ctx }

func (s *singleMessageStream) SendMsg(any) error { return nil }

func (s *singleMessageStream) CloseSend() error { return nil }

func (s *singleMessageStream) RecvMsg(m any) error {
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
	}
	s.received = true

	return nil
}
