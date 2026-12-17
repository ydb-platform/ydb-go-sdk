//go:build integration

package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritetest"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
)

func TestTopicMultiWriter_CloseAfterPartitionFailure(t *testing.T) {
	const healthyPartition, rejectedPartition = 0, 1
	scope := newScope(t)
	ctx := scope.Ctx
	writer, streams := startMultiWriterWithRejectedPartition(scope, rejectedPartition)

	require.NoError(t, writeToPartition(ctx, writer, healthyPartition))
	healthyStream := streams.LastSession()
	requirePartitionInitRejected(t, writeToPartition(ctx, writer, rejectedPartition))
	requireStreamOpen(t, healthyStream)

	requirePartitionInitRejected(t, writer.Close(ctx))
	requireStreamClosed(t, healthyStream)
}

func startMultiWriterWithRejectedPartition(
	scope *scopeT, partitionID int64,
) (*topicwriter.Writer, *topicwritetest.StreamWriteRecorder) {
	t := scope.T()
	t.Helper()

	recorder := topicwritetest.NewStreamWriteRecorder()
	stopper := NewGrpcStopper(nil)
	stopper.onRecvMsg = func(_ context.Context, message any) error {
		if reply, ok := message.(*Ydb_Topic.StreamWriteMessage_FromServer); ok {
			if init := reply.GetInitResponse(); init != nil && init.GetPartitionId() == partitionID {
				reply.Status = Ydb.StatusIds_UNAUTHORIZED
			}
		}

		return nil
	}

	db := scope.Driver(ydb.With(config.WithGrpcOptions(
		grpc.WithChainStreamInterceptor(recorder.Interceptor(), stopper.StreamClientInterceptor),
	)))
	writer, err := db.Topic().StartWriter(scope.TopicPath(topicoptions.CreateWithMinActivePartitions(2)),
		topicoptions.WithWriteToManyPartitions(
			topicoptions.WithWriterPartitionByPartitionID(),
			topicoptions.WithWriterIdleTimeout(value.InfiniteDuration),
		),
		topicoptions.WithWriterSetAutoSeqNo(false),
		topicoptions.WithWriterWaitServerAck(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(scope.Ctx) })

	return writer, recorder
}

func writeToPartition(ctx context.Context, writer *topicwriter.Writer, partitionID int64) error {
	return writer.Write(ctx, topicwriter.Message{PartitionID: partitionID, SeqNo: 1, Data: strings.NewReader("order")})
}

func requirePartitionInitRejected(t *testing.T, err error) {
	t.Helper()
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "expected UNAUTHORIZED, got %v", err)
}

func requireStreamOpen(t *testing.T, stream topicwritetest.StreamWriteSession) {
	t.Helper()

	select {
	case <-stream.Done:
		t.Fatal("healthy partition stream closed before Close")
	default:
	}
}

func requireStreamClosed(t *testing.T, stream topicwritetest.StreamWriteSession) {
	t.Helper()

	select {
	case <-stream.Done:
	default:
		t.Fatal("Close left the healthy partition stream open")
	}
}
