package topicreaderinternal

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestClosedReaderDoesNotRetainPendingCommits(t *testing.T) {
	control := retainedReaderCommitHeap(t, 0)
	pending := retainedReaderCommitHeap(t, 100_000)
	t.Logf("retained bytes: control=%d pending=%d difference=%d", control, pending, pending-control)
	require.Less(t, pending-control, int64(256<<10))
}

func TestForcedReaderStopDoesNotRetainPendingCommits(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	e.reader.cfg.Trace = &trace.Topic{OnReaderCommitQueued: func(trace.TopicReaderCommitQueuedInfo) {}}
	e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).Times(5)

	var before, after runtime.MemStats
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&before)
	for id := rawtopicreader.PartitionSessionID(42); id < 47; id++ {
		require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
			PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/orders", PartitionID: 1},
		}))
		session, err := e.reader.sessionController.Get(id)
		require.NoError(t, err)
		for offset := rawtopiccommon.Offset(1); offset <= 100_000; offset++ {
			require.NoError(t, e.reader.committer.Commit(e.ctx, topicreadercommon.CommitRange{
				PartitionSession: session, CommitOffsetStart: offset, CommitOffsetEnd: offset + 1,
			}))
		}
		require.NoError(t, e.reader.committer.Flush())
		// An empty flush also releases the committer's reserved queue capacity.
		require.NoError(t, e.reader.committer.Flush())
		stop := &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: id}
		require.NoError(t, e.reader.onStopPartitionSessionRequest(stop))
		require.NoError(t, e.reader.onStopPartitionSessionRequestFromBuffer(stop))
	}
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(e.reader)

	retained := int64(after.HeapAlloc) - int64(before.HeapAlloc)
	t.Logf("retained bytes after five forced stops: %d", retained)
	require.Less(t, retained, int64(256<<10))
}

func TestForcedReaderStopCountsOnlyCoveredCommits(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	var acknowledged int64
	e.reader.cfg.Trace = &trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderCommitQueuedInfo) {},
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			acknowledged += info.MessagesCount
		},
	}
	partition := rawtopicreader.PartitionSession{PartitionSessionID: 42, Path: "/orders", PartitionID: 1}
	require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: partition,
	}))
	session, err := e.reader.sessionController.Get(partition.PartitionSessionID)
	require.NoError(t, err)
	// A covered and an uncovered end in each of the ordered and out-of-order stores.
	for _, end := range []rawtopiccommon.Offset{2, 6, 3, 5} {
		require.NoError(t, e.reader.committer.Commit(e.ctx, topicreadercommon.CommitRange{
			PartitionSession: session, CommitOffsetStart: end - 1, CommitOffsetEnd: end,
		}))
	}
	e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).Return(nil)
	require.NoError(t, e.reader.committer.Flush())

	require.NoError(t, e.reader.onStopPartitionSessionRequest(&rawtopicreader.StopPartitionSessionRequest{
		PartitionSessionID: partition.PartitionSessionID, CommittedOffset: 4,
	}))
	require.Equal(t, rawtopiccommon.Offset(4), session.CommittedOffset())
	require.Equal(t, int64(2), acknowledged)
}

func retainedReaderCommitHeap(t *testing.T, count rawtopiccommon.Offset) int64 {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var message *topicreadercommon.PublicMessage
	t.Run("close stream", func(t *testing.T) {
		e := newTopicReaderTestEnv(t)
		e.reader.cfg.Trace = &trace.Topic{OnReaderCommitQueued: func(trace.TopicReaderCommitQueuedInfo) {}}
		startTestStreamTrace(e.reader)
		partition := rawtopicreader.PartitionSession{PartitionSessionID: 42, Path: "/orders", PartitionID: 1}
		require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
			PartitionSession: partition,
		}))
		session, err := e.reader.sessionController.Get(partition.PartitionSessionID)
		require.NoError(t, err)
		message = topicreadercommon.NewPublicMessageBuilder().PartitionSession(session).Offset(0).Build()
		for i := range count {
			topicreadercommon.RegisterCommitQueued(topicreadercommon.CommitRange{
				PartitionSession: session, CommitOffsetStart: i, CommitOffsetEnd: i + 1,
			})
		}
		e.reader.backgroundWorkers.Start("readMessagesLoop", e.reader.readMessagesLoop)
		require.NoError(t, e.reader.CloseWithError(e.ctx, errors.New("connection lost before ACK")))
		require.ErrorIs(t, session.Context().Err(), context.Canceled)
	})
	runtime.GC()
	runtime.GC()
	runtime.ReadMemStats(&after)
	runtime.KeepAlive(message)

	return int64(after.HeapAlloc) - int64(before.HeapAlloc)
}
