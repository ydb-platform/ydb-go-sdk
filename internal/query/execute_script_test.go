package query

import (
	"context"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/operation"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

func TestClientExecuteScriptOperationParams(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)

	var request *Ydb_Query.ExecuteScriptRequest
	client.EXPECT().ExecuteScript(gomock.Any(), gomock.Any()).DoAndReturn(
		func(
			_ context.Context, r *Ydb_Query.ExecuteScriptRequest, _ ...grpc.CallOption,
		) (*Ydb_Operations.Operation, error) {
			request = r

			return &Ydb_Operations.Operation{
				Id:       "123",
				Status:   Ydb.StatusIds_SUCCESS,
				Metadata: xtest.Must(anypb.New(&Ydb_Query.ExecuteScriptMetadata{ExecutionId: "123"})),
			}, nil
		},
	)

	c := &Client{
		config: config.New(),
		client: client,
		closed: xsync.NewValue(&closeState{
			cancels: make(map[uint64]context.CancelFunc),
		}),
	}

	ctx := operation.WithCancelAfter(operation.WithTimeout(t.Context(), 5*time.Second), 3*time.Second)

	op, err := c.ExecuteScript(ctx, "SELECT 1", time.Hour,
		query.WithResourcePool("first"),
		query.WithTxControl(query.SnapshotReadOnlyTxControl()),
		query.WithResourcePool("last"),
	)
	require.NoError(t, err)
	require.Equal(t, "123", op.ID)
	require.Equal(t, "last", request.GetPoolId())

	params := request.GetOperationParams()
	require.Equal(t, 5*time.Second, params.GetOperationTimeout().AsDuration())
	require.Equal(t, 3*time.Second, params.GetCancelAfter().AsDuration())
	// the server rejects a script execution request with the sync operation mode
	require.Equal(t, Ydb_Operations.OperationParams_ASYNC, params.GetOperationMode())
}

func TestExecuteScriptRejectsIsolation(t *testing.T) {
	c := testClient(t, NewMockQueryServiceClient(gomock.NewController(t)))
	defer func() { _ = c.Close(t.Context()) }()

	type wrapped struct{ query.ExecuteOption }

	for _, opt := range []query.ExecuteOption{query.SnapshotRO, wrapped{query.SnapshotRO}} {
		_, err := c.ExecuteScript(t.Context(), "SELECT 1", time.Hour, opt)
		require.ErrorIs(t, err, errScriptIsolation)
	}

	mode := &testTxMode{
		TransactionOption: query.WithSnapshotReadOnly(),
		after:             func() { t.Fatal("unexpected evaluation of transaction settings") },
	}
	control := query.WithTxControl(query.TxControl(query.BeginTx(mode)))
	_, err := c.ExecuteScript(t.Context(), "SELECT 1", time.Hour, control, wrapped{query.SnapshotRO})
	require.ErrorIs(t, err, errScriptIsolation)
}
