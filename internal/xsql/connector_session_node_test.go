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
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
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

func TestQueryServiceSessionCloseDoesNotReplayWrite(t *testing.T) {
	const update = "UPDATE counters SET v = v + 1 WHERE k = 1"

	cc := &nodeRecordingConn{nodeID: 42, nodes: make(map[string]uint32), closeHint: true}
	connector, err := Open(namedDriver{}, cc, config.New(), WithQueryService(true))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	defer func() { require.NoError(t, db.Close()) }()

	err = retry.Do(t.Context(), db, func(ctx context.Context, c *sql.Conn) error {
		if _, err := c.ExecContext(ctx, update); err != nil {
			return err
		}
		_, err := c.ExecContext(ctx, "SELECT 1")

		return err
	}, retry.WithIdempotent(false))
	require.NoError(t, err)
	require.Equal(t, []string{update, "SELECT 1"}, cc.queries)
}

type namedDriver struct {
	ydbDriver
}

func (namedDriver) Name() string { return "/local" }

type nodeRecordingConn struct {
	nodeID    int64
	closeHint bool

	mu           sync.Mutex
	nodes        map[string]uint32
	queries      []string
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
	case *Ydb_Query.DeleteSessionResponse:
		reply.Status = Ydb.StatusIds_SUCCESS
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

	return &singleMessageStream{ctx: ctx, conn: c}, nil
}

type singleMessageStream struct {
	grpc.ClientStream

	ctx       context.Context //nolint:containedctx
	conn      *nodeRecordingConn
	received  bool
	closeHint bool
}

func (s *singleMessageStream) Context() context.Context { return s.ctx }

func (s *singleMessageStream) SendMsg(m any) error {
	if req, ok := m.(*Ydb_Query.ExecuteQueryRequest); ok {
		s.conn.mu.Lock()
		defer s.conn.mu.Unlock()

		s.conn.queries = append(s.conn.queries, req.GetQueryContent().GetText())
		s.closeHint = s.conn.closeHint && len(s.conn.queries) == 1
	}

	return nil
}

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
			if s.closeHint {
				meta.CallTrailerCallback(s.ctx, metadata.Pairs(meta.HeaderServerHints, meta.HintSessionClose))
			}

			return io.EOF
		}
		m.Status = Ydb.StatusIds_SUCCESS
	}
	s.received = true

	return nil
}
