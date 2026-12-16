//go:build integration

package integration

import (
	"context"
	"strings"
	"testing"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritetest"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicMultiWriter_CloseAfterPartitionFailure(t *testing.T) {
	ctx := t.Context()
	w, recorder := startMultiWriterForCloseTest(t)

	write := func(id int64) error {
		return w.Write(ctx, topicwriter.Message{PartitionID: id, SeqNo: 1, Data: strings.NewReader("order")})
	}

	// The first acknowledgement leaves an open stream in the idle pool.
	require.NoError(t, write(0))
	idle := recorder.LastSession()
	require.NotNil(t, idle.InitRequest)
	require.Equal(t, int64(0), idle.InitRequest.GetPartitionId())
	require.NotNil(t, idle.Done)

	// With explicit sequence numbers the second message is queued before session initialization fails.
	err := write(1)
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "write returned %v", err)
	select {
	case <-idle.Done:
		t.Fatal("partition 0 closed before Close")
	default:
	}

	err = w.Close(ctx)
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED), "Close returned %v", err)
	select {
	case <-idle.Done:
	default:
		t.Fatal("Close left the idle stream for partition 0 open")
	}
}

func TestTopicMultiWriter_CloseReturnsCancellationDuringSessionShutdown(t *testing.T) {
	ctx := t.Context()
	// Keep the partition worker busy while Close waits for it to exit.
	callbackStarted := make(chan struct{})
	releaseCallback := make(chan struct{})
	w, recorder := startMultiWriterForCloseTest(t, ydb.WithTraceTopic(trace.Topic{
		OnWriterReconnect: func(trace.TopicWriterReconnectStartInfo) func(
			trace.TopicWriterReconnectConnectedInfo,
		) func(trace.TopicWriterReconnectDoneInfo) {
			return func(info trace.TopicWriterReconnectConnectedInfo) func(trace.TopicWriterReconnectDoneInfo) {
				if info.ConnectionResult == nil {
					close(callbackStarted)
					<-releaseCallback
				}

				return nil
			}
		},
	}))
	defer close(releaseCallback)

	require.NoError(t, w.Write(ctx, topicwriter.Message{
		PartitionID: 0, SeqNo: 1, Data: strings.NewReader("order"),
	}))
	<-callbackStarted

	idle := recorder.LastSession()
	require.NotNil(t, idle.Done)
	closeCtx, cancelClose := context.WithCancel(ctx)
	defer cancelClose()

	closeResult := make(chan error, 1)
	go func() { closeResult <- w.Close(closeCtx) }()
	select {
	case <-idle.Done:
		cancelClose()
	case err := <-closeResult:
		t.Fatalf("Close returned before shutting down the idle session: %v", err)
	}

	require.ErrorIs(t, <-closeResult, context.Canceled)
}

func startMultiWriterForCloseTest(
	t *testing.T,
	opts ...ydb.Option,
) (*topicwriter.Writer, *topicwritetest.StreamWriteRecorder) {
	t.Helper()

	ctx := t.Context()
	recorder := topicwritetest.NewStreamWriteRecorder()
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), &partitionFailureServer{})
	opts = append(opts, ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(recorder.Interceptor()))))
	db, err := ydb.Open(ctx, dsn, opts...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.WithoutCancel(ctx)) })

	w, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriteToManyPartitions(
			topicoptions.WithWriterPartitionByPartitionID(),
			topicoptions.WithWriterIdleTimeout(value.InfiniteDuration),
		),
		topicoptions.WithWriterSetAutoSeqNo(false),
		topicoptions.WithWriterWaitServerAck(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = w.Close(context.WithoutCancel(ctx)) })

	return w, recorder
}

type partitionFailureServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*partitionFailureServer) DescribeTopic(
	_ context.Context,
	req *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	return topicwritetest.DescribeTopicResponse(req.GetPath(), []*Ydb_Topic.DescribeTopicResult_PartitionInfo{
		{PartitionId: 0, Active: true}, {PartitionId: 1, Active: true},
	})
}

func (*partitionFailureServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	init, err := stream.Recv()
	if err != nil {
		return err
	}
	id := init.GetInitRequest().GetPartitionId()
	if id == 1 {
		return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{Status: Ydb.StatusIds_UNAUTHORIZED})
	}
	if err := topicwritetest.InitAndAckWrite(stream, id); err != nil {
		return err
	}
	<-stream.Context().Done()

	return stream.Context().Err()
}
