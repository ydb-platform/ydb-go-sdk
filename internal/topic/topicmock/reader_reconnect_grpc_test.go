package topicmock_test

import (
	"context"
	"errors"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderTracesEachReconnectAttemptOnce(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	server := &topicServerWithReadSession{failures: []error{status.Error(codes.Unavailable, "first attempt failed")}}
	dsn := topicmock.GrpcMockTopicConnString(fixenv.New(t), server)
	type attemptResult struct {
		reason          codes.Code
		result          codes.Code
		attemptsAtStart int
		attemptsAtDone  int
	}
	starts := 0
	var attempts []attemptResult
	var requests []trace.TopicReaderReconnectRequestInfo
	db, err := ydb.Open(ctx, dsn, ydb.WithTraceTopic(trace.Topic{
		OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			starts++
			attemptsAtStart := server.attemptCount()

			return func(done trace.TopicReaderReconnectDoneInfo) {
				attempts = append(attempts, attemptResult{
					reason:          status.Code(start.Reason),
					result:          status.Code(done.Error),
					attemptsAtStart: attemptsAtStart,
					attemptsAtDone:  server.attemptCount(),
				})
			}
		},
		OnReaderReconnectRequest: func(info trace.TopicReaderReconnectRequestInfo) {
			requests = append(requests, info)
		},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"))
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })
	require.NoError(t, reader.WaitInit(ctx))
	require.NoError(t, reader.Close(ctx))

	require.Equal(t, 2, server.attemptCount())
	require.Equal(t, server.attemptCount(), starts)
	require.Len(t, requests, 1)
	require.True(t, requests[0].WasSent)
	require.Equal(t, codes.Unavailable, status.Code(requests[0].Reason))
	require.Equal(t, []attemptResult{
		{reason: codes.OK, result: codes.Unavailable, attemptsAtStart: 0, attemptsAtDone: 1},
		{reason: codes.Unavailable, result: codes.OK, attemptsAtStart: 1, attemptsAtDone: 2},
	}, attempts)
}

func TestTopicReaderReadReturnsReconnectTimeoutAfterEOF(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	// The server ends the first RPC before sending an initialization response.
	server := &topicServerWithReadSession{failures: []error{nil}}
	var reconnectResults []error
	sessionErrors := make(chan trace.TopicReaderSessionErrorInfo, 1)
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server), ydb.WithTraceTopic(trace.Topic{
		OnReaderReconnect: func(trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			return func(info trace.TopicReaderReconnectDoneInfo) {
				reconnectResults = append(reconnectResults, info.Error)
			}
		},
		OnReaderSessionError: func(info trace.TopicReaderSessionErrorInfo) {
			sessionErrors <- info
		},
	}))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"),
		topicoptions.WithReaderStartTimeout(0),
		topicoptions.WithReaderName("orders-reader"),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })

	initErr := reader.WaitInit(ctx)
	require.ErrorIs(t, initErr, io.EOF)
	require.ErrorContains(t, initErr, "reconnection timeout")
	_, err = reader.ReadMessage(ctx)
	require.ErrorIs(t, err, initErr)
	require.NoError(t, reader.Close(ctx))
	require.Equal(t, trace.TopicReaderSessionErrorInfo{
		Reader: trace.TopicReaderInfo{Consumer: "workers", ReaderName: "orders-reader"},
		Error:  initErr,
	}, xtest.Receive(t, sessionErrors, "terminal session error"))
	require.Equal(t, 1, server.attemptCount())
	require.Len(t, reconnectResults, 1)
	require.ErrorIs(t, reconnectResults[0], io.EOF)
}

func TestTopicReaderCloseDuringTerminalInit(t *testing.T) {
	ctx := t.Context()
	server := &topicServerWithReadSession{failures: []error{status.Error(codes.PermissionDenied, "reader init rejected")}}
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
	require.Equal(t, 1, server.attemptCount())
}

func TestTopicReaderReplacesStreamWithoutWaitingForServerEOF(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	release := make(chan struct{})
	server := &topicServerWithReadSession{}
	server.onInit = func(stream Ydb_Topic_V1.TopicService_StreamReadServer, attempt int32) error {
		if attempt > 1 {
			return status.Error(codes.PermissionDenied, "replacement reached")
		}
		if err := sendReaderInit(stream); err != nil {
			return err
		}
		if err := sendOrderingPartitionStart(stream, 1, "orders", 0, 0); err != nil {
			return err
		}
		if err := receiveOrderingPartitionStart(stream, 1); !errors.Is(err, io.EOF) {
			return err
		}
		// The client half-closed the failed stream. Leave the response side open.
		select {
		case <-release:
		case <-stream.Context().Done():
		}

		return nil
	}
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"),
		topicoptions.WithReaderGetPartitionStartOffset(func(
			context.Context, topicoptions.GetPartitionStartOffsetRequest,
		) (topicoptions.GetPartitionStartOffsetResponse, error) {
			err := retry.RetryableError(errors.New("offset unavailable"), retry.WithBackoff(retry.TypeFastBackoff))

			return topicoptions.GetPartitionStartOffsetResponse{}, err
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(context.Background()) })
	defer close(release)
	require.NoError(t, reader.WaitInit(ctx))
	_, err = reader.ReadMessage(ctx)
	require.Equal(t, 2, server.attemptCount(), "read returned %v", err)
	require.Equal(t, codes.PermissionDenied, status.Code(err))
}

func TestTopicReaderRepeatedCloseWaitsForLateStreamCleanup(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	server := &topicServerWithReadSession{}
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server))
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	initResponse := make(chan error, 1)
	releaseInit := make(chan struct{})
	release := sync.OnceFunc(func() { close(releaseInit) })
	defer release()
	reader, err := db.Topic().StartReader("workers", topicoptions.ReadTopic("orders"),
		topicoptions.WithReaderTrace(trace.Topic{
			OnReaderInit: func(trace.TopicReaderInitStartInfo) func(trace.TopicReaderInitDoneInfo) {
				return func(done trace.TopicReaderInitDoneInfo) {
					initResponse <- done.Error
					<-releaseInit
				}
			},
		}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = reader.Close(ctx) })
	require.NoError(t, xtest.Receive(t, initResponse, "successful init response"))

	closeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	closeWaiting := make(chan struct{}, 1)
	closed := make(chan error, 1)
	go func() {
		closed <- reader.Close(&readerCloseContext{Context: closeCtx, waiting: closeWaiting})
	}()
	xtest.Receive(t, closeWaiting, "first close waiting for init")
	cancel()
	require.ErrorIs(t, xtest.Receive(t, closed, "first close result"), context.Canceled)

	waitCtx, stopWaiting := context.WithTimeout(ctx, 50*time.Millisecond)
	defer stopWaiting()
	require.ErrorIs(t, reader.Close(waitCtx), context.DeadlineExceeded)
	release()
	require.NoError(t, reader.Close(ctx))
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
