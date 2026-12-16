package operation_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Table"
	"go.uber.org/mock/gomock"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/operation"
)

func TestClientGet(t *testing.T) {
	for _, tt := range []struct {
		name     string
		metadata proto.Message
	}{
		{
			name:     "ExecuteScriptMetadata",
			metadata: &Ydb_Query.ExecuteScriptMetadata{},
		},
		{
			name:     "IndexBuildMetadata",
			metadata: &Ydb_Table.IndexBuildMetadata{},
		},
		{
			name:     "WithoutMetadata",
			metadata: nil,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			op := &Ydb_Operations.Operation{
				Id:       "operation-id",
				Ready:    true,
				Status:   Ydb.StatusIds_SUCCESS,
				CostInfo: &Ydb.CostInfo{ConsumedUnits: 1.5},
			}
			if tt.metadata != nil {
				md, err := anypb.New(tt.metadata)
				require.NoError(t, err)
				op.Metadata = md
			}

			cc := mock.NewMockClientConnInterface(gomock.NewController(t))
			cc.EXPECT().Invoke(gomock.Any(), gomock.Any(), gomock.Any(), gomock.Any()).
				SetArg(3, Ydb_Operations.GetOperationResponse{Operation: op})

			ctx := context.Background()
			got, err := operation.New(ctx, cc).Get(ctx, "operation-id")
			require.NoError(t, err)
			require.Equal(t, "operation-id", got.ID)
			require.True(t, got.Ready)
			require.Equal(t, "SUCCESS", got.Status)
			require.Equal(t, 1.5, got.ConsumedUnits)
		})
	}
}
