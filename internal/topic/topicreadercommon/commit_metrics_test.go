package topicreadercommon

import (
	"context"
	"errors"
	"io"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/log"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestCommitRangeBoundariesSurviveBatchOperationsAndPublicMutation(t *testing.T) {
	session := newCommitMetricsTestSession(t, &trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {},
	})
	batch, err := NewBatchFromStream(
		NewMultiDecoder(),
		session,
		rawtopicreader.Batch{
			Codec: rawtopiccommon.CodecRaw,
			MessageData: []rawtopicreader.MessageData{
				{Offset: 10},
				{Offset: 14},
			},
		},
	)
	require.NoError(t, err)
	require.Equal(t, rawtopiccommon.Offset(0), GetCommitRange(batch).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(15), GetCommitRange(batch).CommitOffsetEnd)
	require.Equal(t, int64(15), RegisterCommitQueued(GetCommitRange(batch)))

	batch.Messages[0].Offset = 100
	batch.Messages[1].Offset = 101
	require.Equal(t, rawtopiccommon.Offset(0), GetCommitRange(batch).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(15), GetCommitRange(batch).CommitOffsetEnd)
	originalMessages := batch.Messages
	batch.Messages = []*PublicMessage{originalMessages[1]}
	require.Equal(t, rawtopiccommon.Offset(0), GetCommitRange(batch).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(15), GetCommitRange(batch).CommitOffsetEnd)
	batch.Messages = originalMessages

	head, rest := BatchCutMessages(batch, 1)
	require.Equal(t, rawtopiccommon.Offset(0), GetCommitRange(head).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(11), GetCommitRange(head).CommitOffsetEnd)
	require.Equal(t, rawtopiccommon.Offset(11), GetCommitRange(rest).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(15), GetCommitRange(rest).CommitOffsetEnd)

	ranges := CommitRanges{}
	ranges.AppendCommitRange(GetCommitRange(head))
	ranges.AppendCommitRange(GetCommitRange(rest))
	ranges.Optimize()
	require.Len(t, ranges.Ranges, 1)
	require.Equal(t, rawtopiccommon.Offset(0), ranges.Ranges[0].CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(15), ranges.Ranges[0].CommitOffsetEnd)

	merged, err := BatchAppend(head, rest)
	require.NoError(t, err)
	require.Equal(t, rawtopiccommon.Offset(0), GetCommitRange(merged).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(15), GetCommitRange(merged).CommitOffsetEnd)
}

func TestSetupCommitMetricsRequiresQueuedTrace(t *testing.T) {
	logOnlyTrace := log.Topic(log.Default(io.Discard), trace.DetailsAll)
	tests := []struct {
		name   string
		tracer *trace.Topic
	}{
		{name: "empty", tracer: &trace.Topic{}},
		{name: "log only old notify", tracer: &logOnlyTrace},
		{name: "composed empty", tracer: gtrace.Compose(&trace.Topic{}, &trace.Topic{})},
		{
			name:   "composed log only old notify",
			tracer: gtrace.Compose(&logOnlyTrace, &trace.Topic{}),
		},
	}
	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			session := NewPartitionSession(context.Background(), "topic", 1, 1, "", 2, 3, 0)
			defer session.Close()
			session.SetupCommitMetrics(test.tracer, trace.TopicReaderInfo{})
			require.Nil(t, session.commitMetrics)
		})
	}

	// Queued tracing is the explicit opt-in that also enables ACK range tracking.
	queuedOnlySession := NewPartitionSession(context.Background(), "topic", 1, 1, "", 2, 3, 0)
	defer queuedOnlySession.Close()
	queuedOnlySession.SetupCommitMetrics(&trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {},
	}, trace.TopicReaderInfo{})
	require.NotNil(t, queuedOnlySession.commitMetrics)
	require.NotNil(t, queuedOnlySession.commitMetrics.tracker)

	closedSession := NewPartitionSession(context.Background(), "topic", 1, 1, "", 2, 3, 0)
	closedSession.Close()
	closedSession.SetupCommitMetrics(&trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {
			t.Fatal("closed session must not emit queued trace")
		},
	}, trace.TopicReaderInfo{})
	traceQueuedCommitForTest(CommitRange{PartitionSession: closedSession, CommitOffsetEnd: 1})
}

func TestSetupCommitMetricsTracksBothReaderKinds(t *testing.T) {
	queued := func(trace.TopicReaderMessagesInfo) {}
	for _, listener := range []bool{false, true} {
		session := NewPartitionSession(context.Background(), "topic", 1, 1, "", 2, 3, 0)
		defer session.Close()
		session.SetupCommitMetrics(&trace.Topic{OnReaderCommitQueued: queued}, trace.TopicReaderInfo{Listener: listener})
		require.NotNil(t, session.commitMetrics, "listener=%v", listener)
	}
}

func TestPublicMessageBuilderPreservesCommitRangeBoundaries(t *testing.T) {
	session := newCommitMetricsTestSession(t, &trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {},
	})

	message := NewPublicMessageBuilder().
		CommitRange(CommitRange{
			CommitOffsetStart: 21,
			CommitOffsetEnd:   27,
			PartitionSession:  session,
		}).
		Build()
	require.Equal(t, rawtopiccommon.Offset(21), GetCommitRange(message).CommitOffsetStart)
	require.Equal(t, rawtopiccommon.Offset(27), GetCommitRange(message).CommitOffsetEnd)
	require.Equal(t, int64(6), RegisterCommitQueued(GetCommitRange(message)))
}

func TestCommitTraceUsesRangeCountsAndCoveredRangesAcknowledgements(t *testing.T) {
	var queued []trace.TopicReaderMessagesInfo
	tracer := &trace.Topic{
		OnReaderCommitQueued: func(info trace.TopicReaderMessagesInfo) {
			queued = append(queued, info)
		},
	}
	session := newCommitMetricsTestSession(t, tracer)
	first := CommitRange{CommitOffsetStart: 10, CommitOffsetEnd: 16, PartitionSession: session}
	second := CommitRange{CommitOffsetStart: 10, CommitOffsetEnd: 16, PartitionSession: session}
	overlapping := CommitRange{CommitOffsetStart: 14, CommitOffsetEnd: 20, PartitionSession: session}

	traceQueuedCommitForTest(first)
	traceQueuedCommitForTest(second)
	traceQueuedCommitForTest(overlapping)
	require.Len(t, queued, 3)
	require.Equal(t, trace.TopicReaderMessagesInfo{
		Reader: trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "reader"}, Topic: "topic", MessagesCount: 6,
	}, queued[0])
	require.Equal(t, 6, queued[1].MessagesCount)
	require.Equal(t, 6, queued[2].MessagesCount)

	require.Zero(t, RegisterCommitAcknowledged(session, 14))
	require.Equal(t, int64(12), RegisterCommitAcknowledged(session, 16))
	require.Zero(t, RegisterCommitAcknowledged(session, 16))
	require.Zero(t, RegisterCommitAcknowledged(session, 19))
	require.Equal(t, int64(6), RegisterCommitAcknowledged(session, 20))
	session.Close()
	traceQueuedCommitForTest(first)
	require.Len(t, queued, 3)
	require.Zero(t, RegisterCommitAcknowledged(session, 20))
}

func TestCommitTraceCallbacksCanCloseSession(t *testing.T) {
	var session *PartitionSession
	queued := 0
	tracer := &trace.Topic{
		OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {
			queued++
			session.Close()
		},
	}
	session = newCommitMetricsTestSession(t, tracer)
	message := NewPublicMessageBuilder().PartitionSession(session).Offset(10).Build()

	traceQueuedCommitForTest(GetCommitRange(message))
	require.Equal(t, 1, queued)
	traceQueuedCommitForTest(GetCommitRange(message))
	require.Equal(t, 1, queued)
}

func TestCommitterTracesOnlyAcceptedCommits(t *testing.T) {
	t.Run("accepted", func(t *testing.T) {
		var queued int
		session := newCommitMetricsTestSession(t, &trace.Topic{
			OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {
				queued++
			},
		})
		message := NewPublicMessageBuilder().PartitionSession(session).Offset(10).Build()
		committer := NewCommitterStopped(
			&trace.Topic{}, context.Background(), CommitModeAsync, func(rawtopicreader.ClientMessage) error {
				return nil
			})
		committer.Start()
		t.Cleanup(func() {
			require.NoError(t, committer.Close(context.Background(), errors.New("test committer closed")))
		})

		_, err := committer.pushCommit(GetCommitRange(message))
		require.NoError(t, err)
		require.Equal(t, 1, queued)
	})

	t.Run("closed", func(t *testing.T) {
		var queued int
		session := newCommitMetricsTestSession(t, &trace.Topic{
			OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {
				queued++
			},
		})
		message := NewPublicMessageBuilder().PartitionSession(session).Offset(10).Build()
		committer := NewCommitterStopped(
			&trace.Topic{}, context.Background(), CommitModeAsync, func(rawtopicreader.ClientMessage) error {
				return nil
			})
		committer.Start()
		require.NoError(t, committer.Close(context.Background(), errors.New("test committer closed")))

		_, err := committer.pushCommit(GetCommitRange(message))
		require.Error(t, err)
		require.Zero(t, queued)
	})

	t.Run("cancelled", func(t *testing.T) {
		var lifeContext context.Context
		lifeContext, cancel := context.WithCancel(context.Background())
		cancel()
		var queued int
		session := newCommitMetricsTestSession(t, &trace.Topic{
			OnReaderCommitQueued: func(trace.TopicReaderMessagesInfo) {
				queued++
			},
		})
		message := NewPublicMessageBuilder().PartitionSession(session).Offset(10).Build()
		committer := NewCommitterStopped(
			&trace.Topic{}, lifeContext, CommitModeAsync, func(rawtopicreader.ClientMessage) error {
				return nil
			})

		_, err := committer.pushCommit(GetCommitRange(message))
		require.Error(t, err)
		require.Zero(t, queued)
		require.NoError(t, committer.Close(context.Background(), errors.New("test committer cancelled")))
	})
}

func TestCommitterQueueTraceCanReenterLazyRequest(t *testing.T) {
	ctx := context.Background()
	queued := make(chan trace.TopicReaderMessagesInfo, 4)
	reentrantWait := make(chan error, 1)
	var request *commitRequest
	var committer *Committer
	var sends atomic.Int32
	session := newCommitMetricsTestSession(t, &trace.Topic{
		OnReaderCommitQueued: func(info trace.TopicReaderMessagesInfo) {
			queued <- info
			request.Confirm()
			reentrantWait <- request.Wait(ctx)
		},
	})
	committer = NewCommitterStopped(&trace.Topic{}, ctx, CommitModeSync,
		func(rawtopicreader.ClientMessage) error {
			sends.Add(1)
			committer.OnCommitNotify(session, 1)
			session.SetCommittedOffsetForward(1)

			return nil
		})
	committer.Start()
	t.Cleanup(func() {
		require.NoError(t, committer.Close(ctx, errors.New("test committer closed")))
	})
	request = committer.NewCommitRequest(CommitRange{
		PartitionSession: session, CommitOffsetStart: 0, CommitOffsetEnd: 1,
	})
	confirmDone := make(chan struct{})
	go func() {
		request.Confirm()
		close(confirmDone)
	}()

	require.NoError(t, xtest.Receive(t, reentrantWait, "reentrant commit wait"))
	_ = xtest.Receive(t, confirmDone, "commit confirm")
	for range 2 {
		request.Confirm()
		require.NoError(t, request.Wait(ctx))
	}
	require.Equal(t, int32(1), sends.Load())
	queuedInfo := xtest.Receive(t, queued, "queued commit metric")
	require.Empty(t, queued)
	require.Equal(t, 1, queuedInfo.MessagesCount)
}

func TestCommitMessageTrackerCountsRangeLengths(t *testing.T) {
	tracker := newCommitMessageTracker(10)

	// A range below the watermark cannot receive a fresh acknowledgement.
	require.Zero(t, tracker.Queue(0, 9))
	require.Zero(t, tracker.Acknowledge(10))

	require.Equal(t, int64(4), tracker.Queue(10, 14))
	require.Equal(t, int64(4), tracker.Queue(10, 14))
	require.Zero(t, tracker.Acknowledge(12))
	require.Equal(t, int64(8), tracker.Acknowledge(14))
	require.Zero(t, tracker.Acknowledge(14))
	require.Zero(t, tracker.Acknowledge(13))
	require.Zero(t, tracker.Queue(10, 13))
	require.Zero(t, tracker.Acknowledge(14))
	require.Zero(t, tracker.Queue(10, 14))
	require.Zero(t, tracker.Acknowledge(14))
}

func TestCommitMessageTrackerHandlesCoveredRangesAndEqualWatermark(t *testing.T) {
	tracker := newCommitMessageTracker(10)

	require.Equal(t, int64(4), tracker.Queue(10, 14))
	require.Equal(t, int64(4), tracker.Acknowledge(14))
	// A submission already covered by the watermark needs no second ACK.
	require.Zero(t, tracker.Queue(10, 14))
	require.Zero(t, tracker.Acknowledge(14))
	require.Equal(t, int64(4), tracker.Queue(14, 18))
	require.Zero(t, tracker.Acknowledge(14))
	require.Equal(t, int64(4), tracker.Acknowledge(18))

	// A higher pending range must not hide a fully covered lower range.
	tracker = newCommitMessageTracker(0)
	require.Equal(t, int64(10), tracker.Queue(10, 20))
	require.Equal(t, int64(10), tracker.Queue(0, 10))
	require.Equal(t, int64(10), tracker.Acknowledge(10))
	require.Equal(t, int64(10), tracker.Acknowledge(20))
}

func TestCommitMessageTrackerRejectsInvalidRanges(t *testing.T) {
	tracker := newCommitMessageTracker(0)

	require.Zero(t, tracker.Queue(0, 0))
	require.Zero(t, tracker.Queue(2, 1))
	require.Zero(t, tracker.Acknowledge(0))
	require.Zero(t, tracker.Acknowledge(1))
	require.Equal(t, int64(1), tracker.Queue(10, 11))
	require.Equal(t, int64(1), tracker.Acknowledge(11))
}

func TestCommitMessageTrackerConcurrentQueueAcknowledge(t *testing.T) {
	const (
		workers           = 8
		messagesPerWorker = 64
	)

	tracker := newCommitMessageTracker(0)
	start := make(chan struct{})
	var queueWG sync.WaitGroup
	var queued atomic.Int64
	queueWG.Add(workers)
	for worker := range workers {
		go func() {
			defer queueWG.Done()
			<-start

			for i := range messagesPerWorker {
				startOffset := rawtopiccommon.Offset(worker*messagesPerWorker + i + 1)
				queued.Add(tracker.Queue(startOffset, startOffset+1))
			}
		}()
	}
	close(start)
	xtest.WaitGroup(t, &queueWG)
	require.Equal(t, int64(workers*messagesPerWorker), queued.Load())

	var acknowledgeWG sync.WaitGroup
	var acknowledged atomic.Int64
	acknowledgeWG.Add(workers)
	for range workers {
		go func() {
			defer acknowledgeWG.Done()
			acknowledged.Add(tracker.Acknowledge(workers*messagesPerWorker + 1))
		}()
	}
	xtest.WaitGroup(t, &acknowledgeWG)

	require.Equal(t, int64(workers*messagesPerWorker), acknowledged.Load())
	// Everything up to the watermark is complete: a late duplicate adds nothing.
	require.Zero(t, tracker.Queue(1, 2))
	require.Zero(t, tracker.Acknowledge(workers*messagesPerWorker+2))
}

func traceQueuedCommitForTest(commitRange CommitRange) {
	traceCommitQueued(commitRange, RegisterCommitQueued(commitRange))
}

func newCommitMetricsTestSession(t testing.TB, tracer *trace.Topic) *PartitionSession {
	t.Helper()

	session := NewPartitionSession(
		context.Background(),
		"topic",
		1,
		2,
		"connection",
		2,
		3,
		0,
	)
	session.SetupCommitMetrics(tracer, trace.TopicReaderInfo{
		Consumer:   "consumer",
		ReaderName: "reader",
	})
	t.Cleanup(session.Close)

	return session
}
