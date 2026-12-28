package topicmock_test

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritetest"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry/budget"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestDescribeTopicUsesDriverNoAutoRetry(t *testing.T) {
	e := fixenv.New(t)
	ctx := sf.Context(e)
	server := &topicServerWithTransientDescribeFailure{}
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(e, server),
		ydb.With(config.WithNoAutoRetry()),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	_, err = db.Topic().Describe(ctx, "test-topic")

	require.EqualValues(t, 1, server.calls.Load(), "auto-retry is disabled")
	require.True(t, ydb.IsOperationError(err, Ydb.StatusIds_ABORTED), "got %v, want ABORTED", err)
}

func TestDescribeTopicUsesDriverRetryBudget(t *testing.T) {
	e := fixenv.New(t)
	ctx := sf.Context(e)
	server := &topicServerWithTransientDescribeFailure{}
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(e, server),
		ydb.WithRetryBudget(budget.Percent(0)),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	_, err = db.Topic().Describe(ctx, "test-topic")

	require.ErrorIs(t, err, budget.ErrNoQuota)
	require.EqualValues(t, 1, server.calls.Load())
}

func TestDescribeTopicUsesDriverRetryTrace(t *testing.T) {
	type describeContextKey struct{}
	e := fixenv.New(t)
	ctx := sf.Context(e)
	server := &topicServerWithTransientDescribeFailure{}
	var attempts int
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(e, server),
		ydb.WithTraceRetry(trace.Retry{
			OnRetry: func(info trace.RetryLoopStartInfo) func(trace.RetryLoopDoneInfo) {
				if (*info.Context).Value(describeContextKey{}) == nil {
					return nil
				}

				return func(info trace.RetryLoopDoneInfo) { attempts = info.Attempts }
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	description, err := db.Topic().Describe(context.WithValue(ctx, describeContextKey{}, true), "test-topic")

	require.NoError(t, err)
	require.Equal(t, "test-topic", description.Path)
	require.Equal(t, 2, attempts)
}

func TestTopicReaderTraceUsesDriverPanicCallback(t *testing.T) {
	e := fixenv.New(t)
	ctx := sf.Context(e)
	const panicValue = "reader start hook panicked"
	var recovered any
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(e, &topicServerWithReadSession{}),
		ydb.WithPanicCallback(func(value any) { recovered = value }),
		ydb.WithTraceTopic(trace.Topic{OnReaderStart: func(trace.TopicReaderStartInfo) { panic(panicValue) }}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	require.NotPanics(t, func() {
		reader, startErr := db.Topic().StartReader("test-consumer", topicoptions.ReadTopic("test-topic"))
		require.NoError(t, startErr)
		t.Cleanup(func() { _ = reader.Close(context.Background()) })
		require.NoError(t, reader.WaitInit(ctx))
	})
	require.Equal(t, panicValue, recovered)
}

type topicServerWithTransientDescribeFailure struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls atomic.Int32
}

func (s *topicServerWithTransientDescribeFailure) DescribeTopic(
	_ context.Context,
	req *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	if s.calls.Add(1) == 1 {
		return &Ydb_Topic.DescribeTopicResponse{
			Operation: &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_ABORTED},
		}, nil
	}

	return topicwritetest.DescribeTopicResponse(req.GetPath(), nil)
}

type topicServerWithReadSession struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	onInit   func(Ydb_Topic_V1.TopicService_StreamReadServer, int32) error
	failures []error
	attempts atomic.Int32
}

func (s *topicServerWithReadSession) attemptCount() int {
	return int(s.attempts.Load())
}

func (s *topicServerWithReadSession) StreamRead(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	attempt := s.attempts.Add(1)
	if int(attempt) <= len(s.failures) {
		return s.failures[attempt-1]
	}
	if s.onInit != nil {
		return s.onInit(stream, attempt)
	}
	if err := sendReaderInit(stream); err != nil {
		return err
	}
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			return nil
		}
		if err != nil {
			return err
		}
	}
}

func sendReaderInit(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	return stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "test-session"},
		},
	})
}
