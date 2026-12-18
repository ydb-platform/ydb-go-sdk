package conn

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
)

func TestRPCErrorObservation_ReportsEndAfterAResponse(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/StreamWrite"
	ctx, _ := observeRPCCompletion(t.Context(), method, []grpc.CallOption{observation}, true)
	handler := rpcCompletionStats{}
	ctx = handler.TagRPC(ctx, &stats.RPCTagInfo{FullMethodName: method})

	handler.HandleRPC(ctx, &stats.End{Error: status.Error(codes.Unavailable, "gRPC can retry this attempt")})
	require.NoError(t, observation.Snapshot().Err)

	handler.HandleRPC(ctx, &stats.InPayload{
		Payload: &Ydb_Topic.StreamWriteMessage_FromServer{Status: Ydb.StatusIds_SUCCESS},
	})
	require.NoError(t, observation.Snapshot().Err)

	err := status.Error(codes.PermissionDenied, "established stream failed")
	handler.HandleRPC(ctx, &stats.End{Error: err})
	require.ErrorIs(t, observation.Snapshot().Err, err)
}

func TestRPCErrorObservation_MatchesUnaryEndAfterNestedCall(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pending, opts := observeRPCCompletion(ctx, method, []grpc.CallOption{observation}, false)
	handler := rpcCompletionStats{}
	tag := &stats.RPCTagInfo{FullMethodName: method}

	parentErr := status.Error(codes.Canceled, "server canceled original request")
	handler.HandleRPC(handler.TagRPC(pending, tag), &stats.End{Error: parentErr})
	handler.HandleRPC(handler.TagRPC(pending, tag), &stats.End{
		Error: status.Error(codes.Canceled, "server canceled nested request"),
	})
	cancel()
	opts[0].(grpc.OnFinishCallOption).OnFinish(parentErr)

	require.ErrorIs(t, observation.Snapshot().Err, parentErr)
}

func TestRPCErrorObservation_FindsMethodDeadlineAfterNestedCall(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	pending, opts := observeRPCCompletion(t.Context(), method, []grpc.CallOption{observation}, false)
	handler := rpcCompletionStats{}
	tag := &stats.RPCTagInfo{FullMethodName: method}

	expired, cancel := context.WithTimeout(pending, 0)
	defer cancel()
	handler.HandleRPC(handler.TagRPC(expired, tag), &stats.End{
		Error: status.Error(codes.Unavailable, "original call will retry"),
	})
	handler.HandleRPC(handler.TagRPC(pending, tag), &stats.End{
		Error: status.Error(codes.Canceled, "server canceled nested request"),
	})
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))

	require.ErrorIs(t, observation.Snapshot().Err, context.DeadlineExceeded)
}
