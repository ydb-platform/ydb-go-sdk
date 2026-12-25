package query

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func stubDoTxExecuteQuery(
	t *testing.T, ctrl *gomock.Controller, client *MockQueryServiceClient, request gomock.Matcher,
) {
	t.Helper()

	stream := newExecuteQueryStreamMock(ctrl)
	stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
		client.EXPECT().CommitTransaction(gomock.Any(), gomock.Cond(func(v any) bool {
			return v.(*Ydb_Query.CommitTransactionRequest).GetTxId() == "tx-1"
		})).Return(&Ydb_Query.CommitTransactionResponse{
			Status: Ydb.StatusIds_SUCCESS,
		}, nil)

		return &Ydb_Query.ExecuteQueryResponsePart{
			Status: Ydb.StatusIds_SUCCESS,
			TxMeta: &Ydb_Query.TransactionMeta{
				Id: "tx-1",
			},
		}, nil
	})
	stream.EXPECT().Recv().Return(nil, io.EOF)
	client.EXPECT().ExecuteQuery(gomock.Any(), request).Return(stream, nil)
}

func stubDoExecuteQuery(t *testing.T, ctrl *gomock.Controller, client *MockQueryServiceClient) {
	t.Helper()

	stream := newExecuteQueryStreamMock(ctrl)
	stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
		Status: Ydb.StatusIds_SUCCESS,
	}, nil)
	stream.EXPECT().Recv().Return(nil, io.EOF)
	client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)
}

func testClientWithDriverTrace(
	t *testing.T, client *MockQueryServiceClient, driverTrace *trace.Query, lazyTx bool,
) *Client {
	t.Helper()

	return &Client{
		config: config.New(config.WithTrace(driverTrace)),
		client: client,
		explicitSessionPool: &mockSessionPool{
			withFunc: func(ctx context.Context, f func(ctx context.Context, s *Session) error) error {
				s := newTestSessionWithClient("s-1", client, lazyTx)
				s.trace = driverTrace

				return f(ctx, s)
			},
		},
		implicitSessionPool: &mockSessionPool{},
		closed: xsync.NewValue(&closeState{
			cancels: make(map[uint64]context.CancelFunc),
		}),
	}
}

func TestClient_DoTx_CallLevelTrace(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)

	client := NewMockQueryServiceClient(ctrl)
	stubDoTxExecuteQuery(t, ctrl, client, gomock.Any())

	var onDoTxCalled, onTxExecCalled int
	callTrace := &trace.Query{
		OnDoTx: func(info trace.QueryDoTxStartInfo) func(trace.QueryDoTxDoneInfo) {
			onDoTxCalled++

			return func(trace.QueryDoTxDoneInfo) {}
		},
		OnTxExec: func(info trace.QueryTxExecStartInfo) func(trace.QueryTxExecDoneInfo) {
			onTxExecCalled++

			return func(trace.QueryTxExecDoneInfo) {}
		},
	}

	c := testClient(t, client)
	c.explicitSessionPool = &mockSessionPool{
		withFunc: func(ctx context.Context, f func(ctx context.Context, s *Session) error) error {
			return f(ctx, newTestSessionWithClient("s-1", client, true))
		},
	}

	err := c.DoTx(ctx, func(ctx context.Context, tx query.TxActor) error {
		return tx.Exec(ctx, "SELECT 1")
	}, options.WithTrace(callTrace))
	require.NoError(t, err)
	require.Equal(t, 1, onDoTxCalled, "call-level OnDoTx must be invoked")
	require.Equal(t, 1, onTxExecCalled, "call-level OnTxExec must be invoked inside DoTx")
}

func TestClient_DoTxSnapshotRO(t *testing.T) {
	t.Run("Eager", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().BeginTransaction(gomock.Any(), gomock.Cond(func(v any) bool {
			return v.(*Ydb_Query.BeginTransactionRequest).GetTxSettings().GetSnapshotReadOnly() != nil
		})).Return(&Ydb_Query.BeginTransactionResponse{
			Status: Ydb.StatusIds_SUCCESS,
			TxMeta: &Ydb_Query.TransactionMeta{Id: "tx-1"},
		}, nil)
		stubDoTxExecuteQuery(t, ctrl, client, gomock.Cond(func(v any) bool {
			control := v.(*Ydb_Query.ExecuteQueryRequest).GetTxControl()

			return control.GetTxId() == "tx-1" && !control.GetCommitTx()
		}))

		c := testClientWithDriverTrace(t, client, &trace.Query{}, true)
		err := c.DoTx(t.Context(), func(ctx context.Context, tx query.TxActor) error {
			require.Equal(t, "tx-1", tx.ID())

			return tx.Exec(ctx, "SELECT 1")
		}, query.WithLazyTx(false), query.SnapshotRO)
		require.NoError(t, err)
	})

	t.Run("Lazy", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		stubDoTxExecuteQuery(t, ctrl, client, gomock.Cond(func(v any) bool {
			control := v.(*Ydb_Query.ExecuteQueryRequest).GetTxControl()

			return control.GetBeginTx().GetSnapshotReadOnly() != nil && !control.GetCommitTx()
		}))

		c := testClientWithDriverTrace(t, client, &trace.Query{}, false)
		err := c.DoTx(t.Context(), func(ctx context.Context, tx query.TxActor) error {
			return tx.Exec(ctx, "SELECT 1")
		}, query.SnapshotRO, query.WithLazyTx(true))
		require.NoError(t, err)
	})
}

func TestClient_DoTx_ComposedTrace(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)

	client := NewMockQueryServiceClient(ctrl)
	stubDoTxExecuteQuery(t, ctrl, client, gomock.Any())

	var driverOnTxExecCalled, callOnTxExecCalled int
	driverTrace := &trace.Query{
		OnTxExec: func(info trace.QueryTxExecStartInfo) func(trace.QueryTxExecDoneInfo) {
			driverOnTxExecCalled++

			return func(trace.QueryTxExecDoneInfo) {}
		},
	}
	callTrace := &trace.Query{
		OnTxExec: func(info trace.QueryTxExecStartInfo) func(trace.QueryTxExecDoneInfo) {
			callOnTxExecCalled++

			return func(trace.QueryTxExecDoneInfo) {}
		},
	}

	c := testClientWithDriverTrace(t, client, driverTrace, true)

	err := c.DoTx(ctx, func(ctx context.Context, tx query.TxActor) error {
		return tx.Exec(ctx, "SELECT 1")
	}, options.WithTrace(callTrace))
	require.NoError(t, err)
	require.Equal(t, 1, driverOnTxExecCalled, "driver-level OnTxExec must not be dropped")
	require.Equal(t, 1, callOnTxExecCalled, "call-level OnTxExec must be invoked inside DoTx")
}

func TestClient_Do_CallLevelTrace(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)

	client := NewMockQueryServiceClient(ctrl)
	stubDoExecuteQuery(t, ctrl, client)

	var onDoCalled, onSessionExecCalled int
	callTrace := &trace.Query{
		OnDo: func(info trace.QueryDoStartInfo) func(trace.QueryDoDoneInfo) {
			onDoCalled++

			return func(trace.QueryDoDoneInfo) {}
		},
		OnSessionExec: func(info trace.QuerySessionExecStartInfo) func(trace.QuerySessionExecDoneInfo) {
			onSessionExecCalled++

			return func(trace.QuerySessionExecDoneInfo) {}
		},
	}

	c := testClient(t, client)
	c.explicitSessionPool = &mockSessionPool{
		withFunc: func(ctx context.Context, f func(ctx context.Context, s *Session) error) error {
			return f(ctx, newTestSessionWithClient("s-1", client, true))
		},
	}

	err := c.Do(ctx, func(ctx context.Context, s query.Session) error {
		return s.Exec(ctx, "SELECT 1")
	}, options.WithTrace(callTrace))
	require.NoError(t, err)
	require.Equal(t, 1, onDoCalled, "call-level OnDo must be invoked")
	require.Equal(t, 1, onSessionExecCalled, "call-level OnSessionExec must be invoked inside Do")
}

func TestClient_Do_ComposedTrace(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)

	client := NewMockQueryServiceClient(ctrl)
	stubDoExecuteQuery(t, ctrl, client)

	var driverOnSessionExecCalled, callOnSessionExecCalled int
	driverTrace := &trace.Query{
		OnSessionExec: func(info trace.QuerySessionExecStartInfo) func(trace.QuerySessionExecDoneInfo) {
			driverOnSessionExecCalled++

			return func(trace.QuerySessionExecDoneInfo) {}
		},
	}
	callTrace := &trace.Query{
		OnSessionExec: func(info trace.QuerySessionExecStartInfo) func(trace.QuerySessionExecDoneInfo) {
			callOnSessionExecCalled++

			return func(trace.QuerySessionExecDoneInfo) {}
		},
	}

	c := testClientWithDriverTrace(t, client, driverTrace, true)

	err := c.Do(ctx, func(ctx context.Context, s query.Session) error {
		return s.Exec(ctx, "SELECT 1")
	}, options.WithTrace(callTrace))
	require.NoError(t, err)
	require.Equal(t, 1, driverOnSessionExecCalled, "driver-level OnSessionExec must not be dropped")
	require.Equal(t, 1, callOnSessionExecCalled, "call-level OnSessionExec must be invoked inside Do")
}
