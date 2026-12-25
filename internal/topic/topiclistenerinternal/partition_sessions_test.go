package topiclistenerinternal

import (
	"context"
	"errors"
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
			deltas := make(chan trace.TopicReaderPartitionSessionsInfo, 6)
			sessions := topicreadercommon.NewPartitionSessionStorage(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					deltas <- info
				},
			}, stream.cfg.TopicReaderInfo)
			stream.sessions = &sessions
			expectDelta := func(delta int) {
				t.Helper()
				require.Equal(t, trace.TopicReaderPartitionSessionsInfo{
					Reader: stream.cfg.TopicReaderInfo, Topic: "topic", Delta: delta,
				}, xtest.Receive(t, deltas, "partition session delta"))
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
			require.Len(t, deltas, 1, "a session counts from its assignment")
			expectDelta(1)
			firstSession, err := stream.sessions.Get(first.PartitionSession.PartitionSessionID)
			require.NoError(t, err)
			xtest.Receive(t, starts, "start request").Confirm()
			xtest.Receive(t, stream.hasNewMessagesToSend, "start acknowledgement")

			require.NoError(t, stream.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{
				PartitionSessionID: first.PartitionSession.PartitionSessionID, Graceful: graceful,
			}))
			stop := xtest.Receive(t, stops, "stop notification")
			if graceful {
				require.NoError(t, firstSession.Context().Err(), "a graceful stop waits for confirmation")
				require.Empty(t, deltas)
				stop.Confirm()
				xtest.Receive(t, stream.hasNewMessagesToSend, "graceful stop acknowledgement")
			} else {
				require.ErrorIs(t, firstSession.Context().Err(), context.Canceled, "a forced stop cancels on receipt")
				stop.Confirm()
			}
			expectDelta(-1)

			replacement := createTestStartPartitionRequest()
			replacement.PartitionSession = first.PartitionSession
			replacement.PartitionSession.PartitionSessionID++
			require.NoError(t, stream.routeMessage(ctx, replacement))
			xtest.Receive(t, starts, "replacement start").Confirm()
			xtest.Receive(t, stream.hasNewMessagesToSend, "replacement acknowledgement")
			expectDelta(1)
			replacementSession, err := stream.sessions.Get(replacement.PartitionSession.PartitionSessionID)
			require.NoError(t, err)

			require.NoError(t, stream.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{
				PartitionSessionID: first.PartitionSession.PartitionSessionID,
			}))
			require.ErrorIs(t, xtest.Receive(t, lateForced, "late forced stop"), context.Canceled)
			require.NoError(t, replacementSession.Context().Err(), "a late forced stop of the old session keeps its successor")

			require.NoError(t, stream.Close(ctx, ErrUserCloseTopic))
			require.ErrorIs(t, replacementSession.Context().Err(), context.Canceled)
			expectDelta(-1)
			require.Empty(t, deltas)
		})
	}
}

func TestListenerWorkerErrorEndsBothPartitionSessions(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	ctx := listener.background.Context()
	type update struct {
		topic    string
		delta    int
		canceled bool
	}
	updates := make(chan update, 6)
	sessions := topicreadercommon.NewPartitionSessionStorage(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			// A rejected partition can be canceled before the listener stops.
			for _, session := range listener.sessions.GetAll() {
				if session.Topic == info.Topic {
					updates <- update{info.Topic, info.Delta, session.Context().Err() != nil}

					return
				}
			}
			t.Errorf("missing partition session for %q", info.Topic)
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
	start.PartitionSession.Path = "accepted"
	require.NoError(t, listener.routeMessage(ctx, start))
	xtest.Receive(t, listener.hasNewMessagesToSend, "first start acknowledgement")

	rejected := createTestStartPartitionRequest()
	rejected.PartitionSession.Path = "rejected"
	rejected.PartitionSession.PartitionSessionID++
	require.NoError(t, listener.routeMessage(ctx, rejected))
	xtest.WaitChannelClosed(t, ctx.Done())

	require.NoError(t, listener.Close(sf.Context(e), ErrUserCloseTopic))
	require.Equal(t, update{topic: "accepted", delta: 1}, xtest.Receive(t, updates, "accepted session start"))
	require.Equal(t, update{topic: "rejected", delta: 1}, xtest.Receive(t, updates, "rejected session start"))
	require.ElementsMatch(t, []update{
		{topic: "accepted", delta: -1, canceled: true},
		{topic: "rejected", delta: -1, canceled: true},
	}, []update{
		xtest.Receive(t, updates, "first session end"),
		xtest.Receive(t, updates, "second session end"),
	})
	require.Empty(t, updates)
}
