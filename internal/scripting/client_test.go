package scripting

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Scripting_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Scripting"
	"google.golang.org/grpc"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/scripting/config"
)

func TestStreamExecuteCancelsStreamOnFirstResponseError(t *testing.T) {
	recvErr := errors.New("first response failed")
	service := &scriptingStreamClient{recvErr: recvErr}
	client := &Client{
		config:  config.New(),
		service: service,
	}
	ctx := t.Context()

	result, err := client.StreamExecute(ctx, "SELECT 1", nil)

	require.ErrorIs(t, err, recvErr)
	require.Nil(t, result)
	require.ErrorIs(t, service.ctx.Err(), context.Canceled)
	require.NoError(t, ctx.Err())
}

type scriptingStreamClient struct {
	Ydb_Scripting_V1.ScriptingServiceClient

	ctx     context.Context //nolint:containedctx
	recvErr error
}

func (c *scriptingStreamClient) StreamExecuteYql(
	ctx context.Context, _ *Ydb_Scripting.ExecuteYqlRequest, _ ...grpc.CallOption,
) (Ydb_Scripting_V1.ScriptingService_StreamExecuteYqlClient, error) {
	c.ctx = ctx

	return &scriptingStream{recvErr: c.recvErr}, nil
}

type scriptingStream struct {
	Ydb_Scripting_V1.ScriptingService_StreamExecuteYqlClient

	recvErr error
}

func (s *scriptingStream) Recv() (*Ydb_Scripting.ExecuteYqlPartialResponse, error) {
	return nil, s.recvErr
}
