package topiclistenerinternal

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestClosedListenerDoesNotRetainPendingCommits(t *testing.T) {
	control := retainedListenerCommitHeap(t, 0)
	pending := retainedListenerCommitHeap(t, 100_000)
	t.Logf("retained bytes: control=%d pending=%d difference=%d", control, pending, pending-control)
	require.Less(t, pending-control, int64(256<<10))
}

func TestForcedListenerStopDoesNotRetainPendingCommits(t *testing.T) {
	e := fixenv.New(t)
	ctx := xtest.Context(t)
	listener := StreamListener(e)
	listener.cfg.ReaderInfo.Listener = true
	listener.tracer = &trace.Topic{OnListenerCommitQueued: func(trace.TopicReaderCommitQueuedInfo) {}}
	require.NoError(t, listener.syncCommitter.Close(ctx, errors.New("use explicit flushes")))
	listener.syncCommitter = topicreadercommon.NewCommitterStopped(
		listener.tracer, ctx, topicreadercommon.CommitModeSync, listener.stream.Send,
	)
	t.Cleanup(func() { require.NoError(t, listener.Close(ctx, errors.New("test finished"))) })
	StreamMock(e).EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).Times(5)
	EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicEventStartPartitionSession) error {
			event.Confirm()

			return nil
		}).Times(5)
	stopped := make(chan struct{}, 1)
	EventHandlerMock(e).EXPECT().OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *PublicEventStopPartitionSession) error {
			stopped <- struct{}{}

			return nil
		}).Times(5)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	for id := rawtopicreader.PartitionSessionID(42); id < 47; id++ {
		require.NoError(t, listener.routeMessage(ctx, &rawtopicreader.StartPartitionSessionRequest{
			PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/orders", PartitionID: 1},
		}))
		session, err := listener.sessions.Get(id)
		require.NoError(t, err)
		for offset := rawtopiccommon.Offset(1); offset <= 100_000; offset++ {
			listener.syncCommitter.NewCommitRequest(topicreadercommon.CommitRange{
				PartitionSession: session, CommitOffsetStart: offset, CommitOffsetEnd: offset + 1,
			}).Confirm()
		}
		require.NoError(t, listener.flushCommits())
		// An empty flush also releases the committer's reserved queue capacity.
		require.NoError(t, listener.flushCommits())
		require.NoError(t, listener.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: id}))
		xtest.Receive(t, stopped, "forced stop callback")
	}
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(listener)

	retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("retained bytes after five forced stops: %d", retained)
	require.Less(t, retained, int64(256<<10))
}

func TestGracefulListenerStopCountsFinalCommitAcknowledgement(t *testing.T) {
	e := fixenv.New(t)
	ctx := xtest.Context(t)
	listener := StreamListener(e)
	t.Cleanup(func() { require.NoError(t, listener.Close(ctx, errors.New("test finished"))) })
	listener.cfg.ReaderInfo.Listener = true
	acknowledged := make(chan int64, 1)
	listener.tracer = &trace.Topic{
		OnListenerCommitQueued: func(trace.TopicReaderCommitQueuedInfo) {},
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			acknowledged <- info.MessagesCount
		},
	}
	EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicEventStartPartitionSession) error {
			event.Confirm()

			return nil
		})
	stopped := make(chan *PublicEventStopPartitionSession, 1)
	EventHandlerMock(e).EXPECT().OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicEventStopPartitionSession) error {
			stopped <- event

			return nil
		})
	partition := rawtopicreader.PartitionSession{PartitionSessionID: 42, Path: "/orders", PartitionID: 1}
	require.NoError(t, listener.routeMessage(ctx, &rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: partition,
	}))
	session, err := listener.sessions.Get(partition.PartitionSessionID)
	require.NoError(t, err)
	StreamMock(e).EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).Return(nil)
	listener.syncCommitter.NewCommitRequest(topicreadercommon.CommitRange{
		PartitionSession: session, CommitOffsetStart: 0, CommitOffsetEnd: 1,
	}).Confirm()
	require.NoError(t, listener.flushCommits())

	require.NoError(t, listener.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{
		PartitionSessionID: partition.PartitionSessionID, Graceful: true,
	}))
	event := xtest.Receive(t, stopped, "graceful stop callback")
	require.NoError(t, listener.routeMessage(ctx, &rawtopicreader.CommitOffsetResponse{
		PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
			PartitionSessionID: partition.PartitionSessionID, CommittedOffset: 1,
		}},
	}))
	require.Equal(t, int64(1), xtest.Receive(t, acknowledged, "final commit acknowledgement"))
	event.Confirm()
}

func retainedListenerCommitHeap(t *testing.T, count rawtopiccommon.Offset) int64 {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var message *topicreadercommon.PublicMessage
	t.Run("close stream", func(t *testing.T) {
		e := fixenv.New(t)
		listener := StreamListener(e)
		listener.cfg.ReaderInfo.Listener = true
		listener.tracer = &trace.Topic{OnListenerCommitQueued: func(trace.TopicReaderCommitQueuedInfo) {}}
		started := make(chan struct{})
		EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
			DoAndReturn(func(context.Context, *PublicEventStartPartitionSession) error {
				close(started)

				return nil
			})
		partition := rawtopicreader.PartitionSession{PartitionSessionID: 42, Path: "/orders", PartitionID: 1}
		request := &rawtopicreader.StartPartitionSessionRequest{PartitionSession: partition}
		require.NoError(t, listener.handleStartPartition(listener.background.Context(), request))
		xtest.WaitChannelClosed(t, started)
		session, err := listener.sessions.Get(partition.PartitionSessionID)
		require.NoError(t, err)
		message = topicreadercommon.NewPublicMessageBuilder().PartitionSession(session).Offset(0).Build()
		for i := range count {
			topicreadercommon.RegisterCommitQueued(topicreadercommon.CommitRange{
				PartitionSession: session, CommitOffsetStart: i, CommitOffsetEnd: i + 1,
			})
		}
		require.NoError(t, listener.Close(xtest.Context(t), errors.New("connection lost before ACK")))
		require.ErrorIs(t, session.Context().Err(), context.Canceled)
	})
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(message)

	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}
