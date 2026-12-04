package operation

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Operation_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Table"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/types/known/anypb"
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

			c := &Client{operationServiceClient: &getOperationStub{operation: op}}

			got, err := c.Get(context.Background(), "operation-id")
			require.NoError(t, err)
			require.Equal(t, &operation{
				ID:            "operation-id",
				Ready:         true,
				Status:        "SUCCESS",
				ConsumedUnits: 1.5,
			}, got)
		})
	}
}

type getOperationStub struct {
	Ydb_Operation_V1.OperationServiceClient

	operation *Ydb_Operations.Operation
}

func (s *getOperationStub) GetOperation(
	context.Context, *Ydb_Operations.GetOperationRequest, ...grpc.CallOption,
) (*Ydb_Operations.GetOperationResponse, error) {
	return &Ydb_Operations.GetOperationResponse{Operation: s.operation}, nil
}
