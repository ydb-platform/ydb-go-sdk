package topicreaderinternal

import (
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamReaderCommitMetrics(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	const id rawtopicreader.PartitionSessionID = 42
	var queued, acknowledged []int64
	e.reader.cfg.Trace.OnReaderCommitMetrics = func(
		info trace.TopicReaderCommitMetricsStartInfo,
	) func(trace.TopicReaderCommitMetricsUpdateInfo) {
		require.Equal(t, "/orders", info.Topic)
		*info.TrackAcknowledged = true

		return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
			if update.TrackAcknowledged != nil {
				*update.TrackAcknowledged = true

				return
			}
			if update.Queued > 0 {
				queued = append(queued, update.Queued)
			}
			if update.Acknowledged > 0 {
				acknowledged = append(acknowledged, update.Acknowledged)
			}
		}
	}
	e.reader.committer.SetCommitMetrics(&e.reader.sessionController)
	require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/orders"}, CommittedOffset: 20,
	}))
	session, err := e.reader.sessionController.Get(id)
	require.NoError(t, err)
	commit := func(start, end rawtopiccommon.Offset) {
		require.NoError(t, e.reader.Commit(e.ctx, topicreadercommon.CommitRange{
			PartitionSession: session, CommitOffsetStart: start, CommitOffsetEnd: end,
		}))
	}
	ack := func(offset rawtopiccommon.Offset) {
		require.NoError(t, e.reader.onCommitResponse(&rawtopicreader.CommitOffsetResponse{
			PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
				PartitionSessionID: id, CommittedOffset: offset,
			}},
		}))
	}

	commit(24, 26)
	commit(20, 22)
	commit(21, 22)
	commit(20, 22)
	commit(27, 28)
	commit(30, 31)
	commit(31, 31)
	commit(19, 20)
	ack(21)
	require.Empty(t, acknowledged)

	tx := newMockTransactionWrapper("session", "transaction")
	batch := topicreadercommon.BatchSetCommitRangeForTest(&topicreadercommon.PublicBatch{}, topicreadercommon.CommitRange{
		PartitionSession: session, CommitOffsetStart: 20, CommitOffsetEnd: 27,
	})
	e.TopicClient.EXPECT().UpdateOffsetsInTransaction(gomock.Any(), gomock.Any()).Return(nil)
	require.NoError(t, e.reader.commitWithTransaction(e.ctx, tx, batch))
	require.NoError(t, tx.onBeforeCommit[0](e.ctx))
	tx.onCompleted[0](nil)
	commit(24, 26) // already covered by the transaction
	require.Equal(t, []int64{2, 2, 1, 2, 1, 1}, queued)
	require.Empty(t, acknowledged)
	ack(22)
	ack(22)
	ack(21)
	require.Equal(t, []int64{5}, acknowledged)

	e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{}))
	e.stream.EXPECT().Send(&rawtopicreader.StopPartitionSessionResponse{PartitionSessionID: id})
	stop := &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: id, Graceful: true}
	require.NoError(t, e.reader.onStopPartitionSessionRequest(stop))
	require.NoError(t, e.reader.onStopPartitionSessionRequestFromBuffer(stop))
	ack(26)
	require.Equal(t, []int64{5, 2}, acknowledged)

	require.NoError(t, e.reader.onStopPartitionSessionRequest(&rawtopicreader.StopPartitionSessionRequest{
		PartitionSessionID: id, CommittedOffset: 28,
	}))
	require.EqualValues(t, 27, session.CommittedOffset())
	ack(31)
	require.Equal(t, []int64{5, 2, 1}, acknowledged)
}

func TestStreamReaderCommitMetricsDuringClose(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	e.reader.committer.BufferTimeLagTrigger = time.Hour // the shutdown flush sends both ranges
	var acknowledged int64
	e.reader.cfg.Trace.OnReaderCommitMetrics = func(
		info trace.TopicReaderCommitMetricsStartInfo,
	) func(trace.TopicReaderCommitMetricsUpdateInfo) {
		*info.TrackAcknowledged = true

		return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
			if update.TrackAcknowledged != nil {
				*update.TrackAcknowledged = true

				return
			}
			acknowledged += update.Acknowledged
		}
	}
	e.reader.committer.SetCommitMetrics(&e.reader.sessionController)
	e.partitionSession.BindCommitMetrics(e.reader.cfg.Trace, e.reader.cfg.TopicReaderInfo)
	ack := &rawtopicreader.CommitOffsetResponse{PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
		PartitionSessionID: e.partitionSessionID, CommittedOffset: 23,
	}}}
	e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).
		DoAndReturn(func(rawtopicreader.ClientMessage) error {
			e.SendFromServer(ack)
			e.WaitMessageReceived()

			return nil
		})
	e.Start()
	for _, end := range []rawtopiccommon.Offset{23, 25} {
		require.NoError(t, e.reader.Commit(e.ctx, topicreadercommon.CommitRange{
			PartitionSession: e.partitionSession, CommitOffsetStart: 20, CommitOffsetEnd: end,
		}))
	}
	require.NoError(t, e.reader.CloseWithError(e.ctx, errors.New("test finished")))
	require.EqualValues(t, 3, acknowledged)
	ack.PartitionsCommittedOffsets[0].CommittedOffset = 25
	require.NoError(t, e.reader.onCommitResponse(ack))
	require.EqualValues(t, 3, acknowledged)
}
