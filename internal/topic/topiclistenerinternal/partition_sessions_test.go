package topiclistenerinternal

import (
	"context"
	"errors"
	"sync"
	"testing"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestListenerReportsEachPartitionSessionOnce(t *testing.T) {
	for _, graceful := range []bool{true, false} {
		t.Run(map[bool]string{true: "graceful", false: "forced"}[graceful], func(t *testing.T) {
			e := fixenv.New(t)
			ctx := sf.Context(e)
			stream := StreamListener(e)
			t.Cleanup(func() { require.NoError(t, stream.Close(xtest.Context(t), ErrUserCloseTopic)) })
			var (
				m      sync.Mutex
				active = map[string]int{}
			)
			sessions := topicreadercommon.NewPartitionSessionStorage(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					m.Lock()
					defer m.Unlock()
					active[info.Topic] += info.Delta
				},
			}, stream.cfg.TopicReaderInfo)
			stream.sessions = &sessions
			activeSessions := func() int {
				m.Lock()
				defer m.Unlock()
				require.Len(t, active, 1)

				return active["topic"]
			}

			handler := EventHandlerMock(e)
			starts := make(chan *PublicEventStartPartitionSession, 2)
			handler.EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, event *PublicEventStartPartitionSession) error {
					starts <- event

					return nil
				}).Times(2)
			stops := make(chan *PublicEventStopPartitionSession, 1)
			lateForced := make(chan error, 1)
			handler.EXPECT().OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
				DoAndReturn(func(_ context.Context, event *PublicEventStopPartitionSession) error {
					stops <- event

					return nil
				})
			handler.EXPECT().OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
				DoAndReturn(func(ctx context.Context, _ *PublicEventStopPartitionSession) error {
					lateForced <- ctx.Err()

					return nil
				})

			first := createTestStartPartitionRequest()
			first.PartitionSession.PartitionSessionID = 100
			first.PartitionSession.Path = "topic"
			require.NoError(t, stream.routeMessage(ctx, first))
			start := xtest.Receive(t, starts, "start request")
			require.Equal(t, 1, activeSessions(), "a session counts from its assignment")
			start.Confirm()
			xtest.Receive(t, stream.hasNewMessagesToSend, "start acknowledgement")

			require.NoError(t, stream.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{
				PartitionSessionID: first.PartitionSession.PartitionSessionID, Graceful: graceful,
			}))
			stop := xtest.Receive(t, stops, "stop notification")
			if graceful {
				require.Equal(t, 1, activeSessions(), "a graceful stop ends the session on local close")
				stop.Confirm()
				xtest.Receive(t, stream.hasNewMessagesToSend, "graceful stop acknowledgement")
			} else {
				require.Equal(t, 0, activeSessions(), "a forced stop ends the session on receipt")
				stop.Confirm()
			}
			require.Equal(t, 0, activeSessions())

			replacement := createTestStartPartitionRequest()
			replacement.PartitionSession = first.PartitionSession
			replacement.PartitionSession.PartitionSessionID++
			require.NoError(t, stream.routeMessage(ctx, replacement))
			xtest.Receive(t, starts, "replacement start").Confirm()
			xtest.Receive(t, stream.hasNewMessagesToSend, "replacement acknowledgement")
			require.Equal(t, 1, activeSessions())

			require.NoError(t, stream.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{
				PartitionSessionID: first.PartitionSession.PartitionSessionID,
			}))
			require.ErrorIs(t, xtest.Receive(t, lateForced, "late forced stop"), context.Canceled)
			require.Equal(t, 1, activeSessions(), "a late forced stop of the old session keeps its successor")

			require.NoError(t, stream.Close(ctx, ErrUserCloseTopic))
			require.Equal(t, 0, activeSessions(), "closing the listener ends the remaining session")
		})
	}
}

func TestListenerWorkerErrorReportsSessionsTogetherAfterCancellation(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	ctx := listener.background.Context()
	type update struct {
		topic    string
		delta    int
		canceled bool
	}
	updates := make(chan update, 4)
	sessions := topicreadercommon.NewPartitionSessionStorage(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			updates <- update{info.Topic, info.Delta, ctx.Err() != nil}
		},
	}, listener.cfg.TopicReaderInfo)
	listener.sessions = &sessions

	handler := EventHandlerMock(e)
	gomock.InOrder(
		handler.EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
			DoAndReturn(func(_ context.Context, event *PublicEventStartPartitionSession) error {
				event.Confirm()

				return nil
			}),
		handler.EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
			Return(errors.New("application rejected the second partition")),
	)

	start := createTestStartPartitionRequest()
	require.NoError(t, listener.routeMessage(ctx, start))
	xtest.Receive(t, listener.hasNewMessagesToSend, "first start acknowledgement")

	rejected := createTestStartPartitionRequest()
	rejected.PartitionSession.PartitionID++
	rejected.PartitionSession.PartitionSessionID++
	require.NoError(t, listener.routeMessage(ctx, rejected))
	xtest.WaitChannelClosed(t, ctx.Done())

	require.NoError(t, listener.Close(sf.Context(e), ErrUserCloseTopic))
	require.Len(t, updates, 3, "Close must publish one update for both ended sessions")
	require.Equal(t, update{topic: "test-topic", delta: 1}, <-updates)
	require.Equal(t, update{topic: "test-topic", delta: 1}, <-updates)
	require.Equal(t, update{topic: "test-topic", delta: -2, canceled: true}, <-updates)
}

func listenerWithPendingWorkerSessionEnd(t *testing.T) (*streamListener, <-chan int, func()) {
	t.Helper()
	e := fixenv.New(t)
	listener := StreamListener(e)
	var cancelWorker context.CancelFunc
	listener.tracer.OnPartitionWorkerStart = func(info trace.TopicPartitionWorkerStartInfo) {
		*info.Context, cancelWorker = context.WithCancel(*info.Context)
	}

	started, allowHandlerReturn := make(chan struct{}), make(chan struct{})
	reporting, allowReportReturn := make(chan struct{}), make(chan struct{})
	deltas := make(chan int, 2)
	releaseHandler := sync.OnceFunc(func() { close(allowHandlerReturn) })
	releaseReport := sync.OnceFunc(func() { close(allowReportReturn) })
	t.Cleanup(releaseHandler)
	t.Cleanup(releaseReport)
	sessions := topicreadercommon.NewPartitionSessionStorage(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			if info.Delta < 0 {
				close(reporting)
				<-allowReportReturn
			}
			deltas <- info.Delta
		},
	}, listener.cfg.TopicReaderInfo)
	listener.sessions = &sessions
	EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, _ *PublicEventStartPartitionSession) error {
			close(started)
			<-allowHandlerReturn

			return ctx.Err()
		})

	require.NoError(t, listener.routeMessage(listener.background.Context(), createTestStartPartitionRequest()))
	xtest.WaitChannelClosed(t, started)
	cancelWorker()
	xtest.WaitChannelClosed(t, reporting)
	releaseHandler()

	return listener, deltas, releaseReport
}
