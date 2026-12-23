package topiclistenerinternal

import (
	"context"
	"sync"
	"testing"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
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
			stream.sessions.TrackActive(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					m.Lock()
					defer m.Unlock()
					active[info.Topic] += info.Delta
				},
			}, stream.cfg.TopicReaderInfo)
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

func TestListenerCloseReportsSessionsTogetherAfterCancellation(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	ctx := listener.background.Context()
	type update struct {
		topic    string
		delta    int
		canceled bool
	}
	var updates []update
	listener.sessions.TrackActive(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			updates = append(updates, update{info.Topic, info.Delta, ctx.Err() != nil})
		},
	}, listener.cfg.TopicReaderInfo)
	EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicEventStartPartitionSession) error {
			event.Confirm()

			return nil
		}).Times(2)

	for _, id := range []int64{100, 101} {
		start := createTestStartPartitionRequest()
		start.PartitionSession.PartitionSessionID = rawtopicreader.PartitionSessionID(id)
		start.PartitionSession.PartitionID = id
		require.NoError(t, listener.routeMessage(ctx, start))
		xtest.Receive(t, listener.hasNewMessagesToSend, "start acknowledgement")
	}

	require.NoError(t, listener.Close(sf.Context(e), ErrUserCloseTopic))
	require.Equal(t, []update{
		{topic: "test-topic", delta: 1},
		{topic: "test-topic", delta: 1},
		{topic: "test-topic", delta: -2, canceled: true},
	}, updates)
}
