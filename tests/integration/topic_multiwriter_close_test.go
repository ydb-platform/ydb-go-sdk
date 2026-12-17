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
	scope := newScope(t)
	recorder := topicwritetest.NewStreamWriteRecorder()
	stopper := NewGrpcStopper(nil)
	stopper.onRecvMsg = func(_ context.Context, message any) error {
		if reply, ok := message.(*Ydb_Topic.StreamWriteMessage_FromServer); ok {
			if init := reply.GetInitResponse(); init != nil && init.GetPartitionId() == 1 {
				reply.Status = Ydb.StatusIds_UNAUTHORIZED
			}
		}

		return nil
	}

	db := scope.Driver(ydb.With(config.WithGrpcOptions(
		grpc.WithChainStreamInterceptor(recorder.Interceptor(), stopper.StreamClientInterceptor),
	)))
	ctx := scope.Ctx
	w, err := db.Topic().StartWriter(scope.TopicPath(topicoptions.CreateWithMinActivePartitions(2)),
		topicoptions.WithWriteToManyPartitions(
			topicoptions.WithWriterPartitionByPartitionID(),
			topicoptions.WithWriterIdleTimeout(value.InfiniteDuration),
		),
		topicoptions.WithWriterSetAutoSeqNo(false),
		topicoptions.WithWriterWaitServerAck(true),
	)
	require.NoError(t, err)
	defer func() { _ = w.Close(ctx) }()

	write := func(id int64) error {
		return w.Write(ctx, topicwriter.Message{PartitionID: id, SeqNo: 1, Data: strings.NewReader("order")})
	}

	require.NoError(t, write(0))
	idle := recorder.LastSession()
	err = write(1)
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "Write: expected UNAUTHORIZED, got %v", err)
	select {
	case <-idle.Done:
		t.Fatal("partition 0 stream closed before Close")
	default:
	}

	err = w.Close(ctx)
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "Close: expected UNAUTHORIZED, got %v", err)
	select {
	case <-idle.Done:
	default:
		t.Fatal("Close left the idle stream for partition 0 open")
	}
}
