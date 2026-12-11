package topicmock_test

import (
	"context"
	"testing"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderTracesEachReconnectAttemptOnce(t *testing.T) {
	ctx := t.Context()
	server := topicmock.NewReaderRetryServer(status.Error(codes.Unavailable, "first attempt failed"))
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	type attemptResult struct {
		reason          codes.Code
		result          codes.Code
		attemptsAtStart int
		attemptsAtDone  int
	}
	var attempts []attemptResult
	db, err := ydb.Open(ctx, dsn, ydb.WithTraceTopic(trace.Topic{
		OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			attemptsAtStart := server.Attempts()

			return func(done trace.TopicReaderReconnectDoneInfo) {
				attempts = append(attempts, attemptResult{
					reason:          status.Code(start.Reason),
					result:          status.Code(done.Error),
					attemptsAtStart: attemptsAtStart,
					attemptsAtDone:  server.Attempts(),
				})
			}
		},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })
	require.NoError(t, reader.WaitInit(ctx))
	require.NoError(t, reader.Close(ctx))

	require.Equal(t, 2, server.Attempts())
	require.Equal(t, []attemptResult{
		{reason: codes.OK, result: codes.Unavailable, attemptsAtStart: 0, attemptsAtDone: 1},
		{reason: codes.Unavailable, result: codes.OK, attemptsAtStart: 1, attemptsAtDone: 2},
	}, attempts)
}
