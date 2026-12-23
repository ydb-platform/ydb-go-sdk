//go:build go1.25

package topicreaderinternal

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderReconnectorCloseBoundsWaitForTerminalCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		terminalErr := errors.New("reader stopped")
		cleanupStarted := make(chan struct{})
		finishCleanup := make(chan struct{})
		stream := NewMockbatchedStreamReader(gomock.NewController(t))
		stream.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, error) error {
			close(cleanupStarted)
			<-finishCleanup

			return nil
		})
		reader := &readerReconnector{streamVal: stream, tracer: &trace.Topic{}}
		reader.initChannelsAndClock()
		reader.background.Start("terminal reader error", func(ctx context.Context) {
			reader.startClose(ctx, terminalErr)
		})
		xtest.Receive(t, cleanupStarted, "reader cleanup started by worker")

		waitCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- reader.CloseWithError(waitCtx, errReaderClosed) }()
		synctest.Wait()
		returnedEarly := len(closed)
		<-waitCtx.Done()
		synctest.Wait()
		returnedAtDeadline := len(closed)
		close(finishCleanup)

		require.Zero(t, returnedEarly, "Close waits for the worker's cleanup")
		require.Equal(t, 1, returnedAtDeadline, "Close returns at the deadline while cleanup continues")
		require.ErrorIs(t, xtest.Receive(t, closed, "close deadline"), context.DeadlineExceeded)
		require.NoError(t, reader.CloseWithError(ctx, errReaderClosed))
		require.NoError(t, reader.CloseWithError(waitCtx, errReaderClosed))
		require.ErrorIs(t, reader.WaitInit(ctx), terminalErr)
	})
}

func TestTopicReaderReconnectorReportsTerminalInitWhileReconnectTraceFinishes(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		terminalErr := errors.New("reader init failed")
		traceStarted := make(chan struct{})
		finishTrace := make(chan struct{})
		reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{},
			func(context.Context) (batchedStreamReader, error) { return nil, terminalErr }, time.Minute,
			topic.RetrySettings{StartTimeout: time.Minute}, &trace.Topic{
				OnReaderReconnect: func(trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
					return func(trace.TopicReaderReconnectDoneInfo) {
						close(traceStarted)
						<-finishTrace
					}
				},
			})
		<-traceStarted

		initResult := make(chan error, 1)
		go func() { initResult <- reader.WaitInit(ctx) }()
		synctest.Wait()
		initReturned := len(initResult)
		close(finishTrace)

		require.ErrorIs(t, xtest.Receive(t, initResult, "reader init result"), terminalErr)
		require.Equal(t, 1, initReturned, "WaitInit reports the failure while the trace callback is running")
		require.NoError(t, reader.CloseWithError(ctx, errReaderClosed))
	})
}

func TestTopicReaderReconnectorReplacesStreamWithoutPeerEOF(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
		defer cancel()
		peerClosed := make(chan struct{})
		replacementErr := errors.New("replacement reached")
		connect := readerConnectFuncMock(readerConnectFuncAnswer{
			callback: func(ctx context.Context) (batchedStreamReader, error) {
				transport, cancelTransport := context.WithCancelCause(ctx)
				wire := NewMockRawTopicReaderStream(gomock.NewController(t))
				wire.EXPECT().Send(gomock.Any()).AnyTimes().Return(nil)
				wire.EXPECT().CloseSend().Return(nil)
				gomock.InOrder(
					wire.EXPECT().Recv().Return(&rawtopicreader.InitResponse{SessionID: "ok"}, nil),
					wire.EXPECT().Recv().Return(&rawtopicreader.EndPartitionSession{PartitionSessionID: 1}, nil),
					wire.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
						select {
						case <-peerClosed:
							return nil, io.EOF
						case <-transport.Done():
							return nil, transport.Err()
						}
					}),
				)

				return newTopicStreamReader(nil, 1, wire, newTopicStreamReaderConfig(), cancelTransport)
			},
		}, readerConnectFuncAnswer{err: replacementErr})
		reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Second,
			topic.RetrySettings{StartTimeout: time.Minute}, &trace.Topic{})
		require.NoError(t, reader.WaitInit(ctx))

		_, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
		close(peerClosed)
		_ = reader.CloseWithError(context.Background(), errReaderClosed)
		require.ErrorIs(t, err, replacementErr)
	})
}
