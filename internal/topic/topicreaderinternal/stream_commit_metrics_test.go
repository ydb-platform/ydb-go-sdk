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
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderCommitMetrics(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	readerInfo := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "orders"}
	e.reader.cfg.TopicReaderInfo = readerInfo
	var queued []trace.TopicReaderMessagesInfo
	var acknowledged []int64
	e.reader.cfg.Trace = &trace.Topic{
		OnReaderCommitQueued: func(info trace.TopicReaderMessagesInfo) {
			queued = append(queued, info)
		},
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			require.Equal(t, readerInfo, info.Reader)
			acknowledged = append(acknowledged, info.MessagesCount)
		},
	}
	session := startCommitMetricsSession(t, &e, 20)
	reader := newMetricsReader(&e)
	batch, err := topicreadercommon.NewBatchFromStream(e.reader.cfg.Decoders, session, rawtopicreader.Batch{
		Codec:       rawtopiccommon.CodecRaw,
		MessageData: []rawtopicreader.MessageData{{Offset: 20}, {Offset: 24}},
	})
	require.NoError(t, err)

	// The range [20, 25) counts its whole span, including the gap between the messages.
	require.NoError(t, reader.Commit(e.ctx, batch))
	require.Equal(t, []trace.TopicReaderMessagesInfo{{Reader: readerInfo, Topic: "/orders", MessagesCount: 5}}, queued)
	for _, offset := range []int64{25, 25, 24} {
		require.NoError(t, e.reader.onCommitResponse(readerMetricCommitResponse(&e, offset)))
	}
	require.Equal(t, []int64{5, 0, 0}, acknowledged)
}

func TestForcedReaderStopCountsOnlyCoveredCommits(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	var acknowledged int64
	e.reader.cfg.Trace = &trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {},
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			acknowledged += info.MessagesCount
		},
	}
	session := startCommitMetricsSession(t, &e, 0)
	// A covered and an uncovered end in each of the ordered and out-of-order stores.
	for _, end := range []rawtopiccommon.Offset{2, 6, 3, 5} {
		require.NoError(t, e.reader.committer.Commit(e.ctx, topicreadercommon.CommitRange{
			PartitionSession: session, CommitOffsetStart: end - 1, CommitOffsetEnd: end,
		}))
	}
	e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).Return(nil)
	require.NoError(t, e.reader.committer.Flush())

	require.NoError(t, e.reader.onStopPartitionSessionRequest(&rawtopicreader.StopPartitionSessionRequest{
		PartitionSessionID: e.partitionSessionID, CommittedOffset: 4,
	}))
	require.Equal(t, rawtopiccommon.Offset(4), session.CommittedOffset())
	require.Equal(t, int64(2), acknowledged)
}

func TestAsyncCommitAfterTransactionCompletion(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	var queued int
	e.partitionSession.SetupCommitMetrics(&trace.Topic{OnReaderCommitQueued: func(info trace.TopicReaderMessagesInfo) {
		queued += info.MessagesCount
	}}, e.reader.cfg.TopicReaderInfo)
	message := topicreadercommon.NewPublicMessageBuilder().PartitionSession(e.partitionSession).Offset(20).Build()
	batch, err := topicreadercommon.NewBatch(e.partitionSession, []*topicreadercommon.PublicMessage{message})
	require.NoError(t, err)
	transaction := newMockTransactionWrapper("session", "tx")
	require.NoError(t, e.reader.commitWithTransaction(e.ctx, transaction, batch))
	transaction.onCompleted[0](nil)
	require.Equal(t, int64(21), e.partitionSession.CommittedOffset().ToInt64())

	require.NoError(t, e.reader.Commit(e.ctx, topicreadercommon.GetCommitRange(message)))
	require.Zero(t, queued)
}

func TestClosedReaderDoesNotRetainPendingCommits(t *testing.T) {
	control := retainedReaderCommitHeap(t, 0)
	pending := retainedReaderCommitHeap(t, 100_000)
	t.Logf("retained bytes: control=%d pending=%d difference=%d", control, pending, pending-control)
	require.Less(t, pending-control, int64(256<<10))
}

func retainedReaderCommitHeap(t *testing.T, count rawtopiccommon.Offset) int64 {
	t.Helper()
	runtime.GC()
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	var message *topicreadercommon.PublicMessage
	t.Run("close stream", func(t *testing.T) {
		e := newTopicReaderTestEnv(t)
		e.reader.cfg.Trace = &trace.Topic{OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {}}
		session := startCommitMetricsSession(t, &e, 0)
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

func startCommitMetricsSession(
	t *testing.T, e *streamEnv, committed rawtopiccommon.Offset,
) *topicreadercommon.PartitionSession {
	t.Helper()

	const sessionID = rawtopicreader.PartitionSessionID(42)
	require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: sessionID, Path: "/orders", PartitionID: 1},
		CommittedOffset:  committed,
	}))
	session, err := e.reader.sessionController.Get(sessionID)
	require.NoError(t, err)
	e.partitionSessionID = sessionID
	e.partitionSession = session

	return session
}

func readerMetricCommitResponse(e *streamEnv, offset int64) *rawtopicreader.CommitOffsetResponse {
	return &rawtopicreader.CommitOffsetResponse{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
			PartitionSessionID: e.partitionSessionID,
			CommittedOffset:    rawtopiccommon.NewOffset(offset),
		}},
	}
}

func newMetricsReader(e *streamEnv) *Reader {
	reconnector := &readerReconnector{
		streamVal:           e.reader,
		streamContextCancel: func(error) {},
		tracer:              e.reader.cfg.Trace,
	}
	reconnector.initChannelsAndClock()

	reader := &Reader{
		reader:             reconnector,
		defaultBatchConfig: newReadMessageBatchOptions(),
		tracer:             e.reader.cfg.Trace,
		readerID:           e.reader.readerID,
		readerInfo:         e.reader.cfg.TopicReaderInfo,
	}
	e.t.Cleanup(func() {
		_ = reader.Close(context.Background())
	})

	return reader
}
