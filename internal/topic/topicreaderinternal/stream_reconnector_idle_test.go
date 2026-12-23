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
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderReconnectorReadReturnsTimeoutAfterSlowFailedInit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
		defer cancel()
		connect := readerConnectFuncMock(
			readerConnectFuncAnswer{callback: func(context.Context) (batchedStreamReader, error) {
				time.Sleep(2 * time.Second)

				return nil, io.EOF
			}},
			readerConnectFuncAnswer{err: errors.New("unexpected retry after the budget expired")},
		)
		reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Minute,
			topic.RetrySettings{StartTimeout: time.Second}, &trace.Topic{})
		t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })

		initErr := reader.WaitInit(ctx)
		require.ErrorIs(t, initErr, io.EOF)
		require.ErrorContains(t, initErr, "reconnection timeout")
		batch, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
		require.ErrorIs(t, err, initErr)
		require.Nil(t, batch)
	})
}

func TestTopicReaderReconnectorCountsOnlyEstablishedStreamTimeAsIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		controller := gomock.NewController(t)
		first := NewMockbatchedStreamReader(controller)
		replacement := NewMockbatchedStreamReader(controller)
		failure := xerrors.Transport(status.Error(codes.Unavailable, "stream lost shortly after connecting"))
		first.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(nil, failure).AnyTimes()
		first.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)
		replacement.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).
			Return(&topicreadercommon.PublicBatch{}, nil).AnyTimes()
		replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		connect := readerConnectFuncMock(
			readerConnectFuncAnswer{callback: func(context.Context) (batchedStreamReader, error) {
				time.Sleep(59 * time.Second)

				return first, nil
			}},
			readerConnectFuncAnswer{stream: replacement},
		)
		reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, value.InfiniteDuration,
			topic.RetrySettings{StartTimeout: time.Minute}, &trace.Topic{})
		t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
		require.NoError(t, reader.WaitInit(ctx))

		reader.reconnectFromBadStream <- newReconnectRequest(&streamWithSessionID{}, failure)
		synctest.Wait()
		time.Sleep(2 * time.Second)
		batch, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
		require.ErrorIs(t, err, failure)
		require.ErrorContains(t, err, "reconnection timeout")
		require.Nil(t, batch)
	})
}

func TestTopicReaderReconnectorUsesHealthyTimeBeforeStreamCloses(t *testing.T) {
	failure := xerrors.Transport(status.Error(codes.Unavailable, "stream lost in the background"))
	replacementErr := status.Error(codes.PermissionDenied, "replacement rejected")
	for _, scenario := range []struct {
		name         string
		connectedFor time.Duration
		wantError    error
		wantMessage  string
	}{
		{"short-lived stream", 2 * time.Second, failure, "reconnection timeout"},
		{"long-lived stream", 12 * time.Second, replacementErr, "replacement rejected"},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
				defer cancel()
				fail := make(chan struct{})
				closed := make(chan struct{})
				stream := NewMockRawTopicReaderStream(gomock.NewController(t))
				stream.EXPECT().Send(gomock.Any()).Return(nil).AnyTimes()
				gomock.InOrder(
					stream.EXPECT().Recv().Return(&rawtopicreader.InitResponse{SessionID: "test"}, nil),
					stream.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
						select {
						case <-fail:
							return nil, failure
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}),
				)
				stream.EXPECT().CloseSend().DoAndReturn(func() error {
					close(closed)

					return nil
				})

				connect := readerConnectFuncMock(
					readerConnectFuncAnswer{callback: func(context.Context) (batchedStreamReader, error) {
						return newTopicStreamReader(nil, 1, stream, newTopicStreamReaderConfig(), nil)
					}},
					readerConnectFuncAnswer{err: replacementErr},
				)
				reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Second,
					topic.RetrySettings{StartTimeout: time.Second}, &trace.Topic{})
				t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
				require.NoError(t, reader.WaitInit(ctx))

				time.Sleep(scenario.connectedFor)
				close(fail)
				select {
				case <-closed:
				case <-ctx.Done():
					t.Fatal("the stream did not close")
				}
				time.Sleep(10 * time.Second)

				batch, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
				require.ErrorIs(t, err, scenario.wantError)
				require.ErrorContains(t, err, scenario.wantMessage)
				require.Nil(t, batch)
			})
		})
	}
}

func TestTopicReaderReconnectorStartsNewRetryBudgetAfterIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		controller := gomock.NewController(t)
		first := NewMockbatchedStreamReader(controller)
		replacement := NewMockbatchedStreamReader(controller)
		want := &topicreadercommon.PublicBatch{Messages: []*topicreadercommon.PublicMessage{{}}}
		failure := xerrors.Transport(status.Error(codes.Unavailable, "stream lost after idle period"))
		first.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(nil, failure).AnyTimes()
		first.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)
		replacement.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(want, nil).AnyTimes()
		replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		connect := readerConnectFuncMock(
			readerConnectFuncAnswer{stream: first},
			readerConnectFuncAnswer{stream: replacement},
		)
		reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Second,
			topic.RetrySettings{StartTimeout: time.Second}, &trace.Topic{})
		t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
		require.NoError(t, reader.WaitInit(ctx))
		synctest.Wait()

		// A delayed request halfway through the idle period cannot reset the idle clock.
		time.Sleep(6 * time.Second)
		retired := &streamWithSessionID{}
		reader.reconnectFromBadStream <- newReconnectRequest(retired, failure)
		synctest.Wait()
		time.Sleep(6 * time.Second)

		got, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
		require.NoError(t, reader.CloseWithError(ctx, errReaderClosed))
		require.NoError(t, err, "a failure after idle gets a fresh retry budget")
		require.Same(t, want, got)
	})
}
