package topicmock_test

import (
	"context"
	"io"
	"strings"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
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
	starts := 0
	var attempts []attemptResult
	db, err := ydb.Open(ctx, dsn, ydb.WithTraceTopic(trace.Topic{
		OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			starts++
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
	require.Equal(t, server.Attempts(), starts)
	require.Equal(t, []attemptResult{
		{reason: codes.OK, result: codes.Unavailable, attemptsAtStart: 0, attemptsAtDone: 1},
		{reason: codes.Unavailable, result: codes.OK, attemptsAtStart: 1, attemptsAtDone: 2},
	}, attempts)
}

func TestTopicReaderReadReturnsReconnectTimeoutAfterEOF(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	readCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	// The server ends the first RPC before sending an initialization response.
	server := topicmock.NewReaderRetryServer(nil)
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	checkRetry := func(args topicoptions.CheckErrorRetryArgs) topicoptions.CheckErrorRetryResult {
		if strings.Contains(args.Error.Error(), "reconnection timeout") {
			cancel()
		}

		return topicoptions.CheckErrorRetryDecisionDefault
	}

	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"),
		topicoptions.WithReaderStartTimeout(0),
		topicoptions.WithReaderCheckRetryErrorFunction(checkRetry),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })

	initErr := reader.WaitInit(ctx)
	require.ErrorIs(t, initErr, io.EOF)
	require.ErrorContains(t, initErr, "reconnection timeout")
	_, err = reader.ReadMessage(readCtx)
	require.ErrorIs(t, err, initErr)
	require.Equal(t, 1, server.Attempts())
}

func TestTopicReaderCloseDuringTerminalInit(t *testing.T) {
	ctx := t.Context()
	server := topicmock.NewReaderRetryServer(status.Error(codes.PermissionDenied, "reader init rejected"))
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	initResult := make(chan error, 1)
	releaseInit := make(chan struct{})
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"),
		topicoptions.WithReaderTrace(trace.Topic{
			OnReaderInit: func(trace.TopicReaderInitStartInfo) func(trace.TopicReaderInitDoneInfo) {
				return func(done trace.TopicReaderInitDoneInfo) {
					initResult <- done.Error
					select {
					case <-releaseInit:
					case <-ctx.Done():
					}
				}
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })
	require.Equal(t, codes.PermissionDenied, status.Code(xtest.Receive(t, initResult, "terminal init response")))

	closeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	closeWaiting := make(chan struct{}, 1)
	closed := make(chan error, 1)
	go func() {
		closed <- reader.Close(&readerCloseContext{Context: closeCtx, waiting: closeWaiting})
	}()
	xtest.Receive(t, closeWaiting, "reader close waiting for init")
	close(releaseInit)

	require.NoError(t, <-closed)
	require.ErrorContains(t, reader.WaitInit(ctx), "reader closed")
	require.Equal(t, 1, server.Attempts())
}

type readerCloseContext struct {
	context.Context //nolint:containedctx // Observe the wait without changing cancellation.

	waiting chan struct{}
}

func (ctx *readerCloseContext) Done() <-chan struct{} {
	select {
	case ctx.waiting <- struct{}{}:
	default:
	}

	return ctx.Context.Done()
}
