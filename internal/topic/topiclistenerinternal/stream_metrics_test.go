package topiclistenerinternal

import (
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamListener_CreditBalanceTracksSendAndClose(t *testing.T) {
	t.Run("successful send", func(t *testing.T) {
		e := fixenv.New(t)
		ctx := sf.Context(e)
		listener := StreamListener(e)
		listener.cfg.ReaderInfo = topicreadercommon.ReaderInfo{
			Endpoint:   "node:2135",
			Database:   "/db",
			Consumer:   "consumer",
			ReaderName: "reader",
		}
		creditDeltas := make(chan int, 4)
		listener.tracer = &trace.Topic{
			OnListenerCreditBalanceChanged: func(info trace.TopicReaderCreditBalanceChangedInfo) {
				creditDeltas <- info.BytesDelta
			},
		}

		StreamMock(e).EXPECT().Send(&rawtopicreader.ReadRequest{BytesSize: 17}).Return(nil)
		listener.background.Start("metrics send loop", listener.sendMessagesLoop)
		listener.sendMessage(&rawtopicreader.ReadRequest{BytesSize: 17})

		require.Equal(t, 17, listenerMetricDelta(t, creditDeltas))
		require.NoError(t, listener.Close(ctx, errors.New("test close")))
		require.Equal(t, -17, listenerMetricDelta(t, creditDeltas))

		listener.finalizeCreditBalance()
		listenerMetricNoDelta(t, creditDeltas)

		listener.changeCreditBalance(1)
		listenerMetricNoDelta(t, creditDeltas)
	})
}

func TestStreamListener_ReceivedBytesUsesProtocolSizeForDroppedBatch(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	ctx, cancel := context.WithCancel(sf.Context(e))
	listener.cfg.ReaderInfo = topicreadercommon.ReaderInfo{
		Endpoint:   "node:2135",
		Database:   "/db",
		Consumer:   "consumer",
		ReaderName: "reader",
	}
	listener.tracer = &trace.Topic{}

	receivedBytes := make(chan int, 1)
	creditDeltas := make(chan int, 4)
	listener.tracer.OnListenerReceiveMessage = func(info trace.TopicListenerReceiveMessageInfo) {
		if info.Error == nil && info.BytesSize > 0 {
			require.Equal(t, "node:2135", info.ReaderInfo.Endpoint)
			require.Equal(t, "/db", info.ReaderInfo.Database)
			require.Equal(t, "consumer", info.ReaderInfo.Consumer)
			require.Equal(t, "reader", info.ReaderInfo.ReaderName)
			receivedBytes <- info.BytesSize
			cancel()
		}
	}
	listener.tracer.OnListenerCreditBalanceChanged = func(info trace.TopicReaderCreditBalanceChangedInfo) {
		creditDeltas <- info.BytesDelta
	}

	// No worker is registered for this valid session, so the message is dropped after
	// the receive-side byte and credit traces have already been emitted.
	session := PartitionSession(e)
	session.Topic = "/topic"
	response := listenerMetricResponse(session, 50)
	StreamMock(e).EXPECT().Recv().Return(response, nil)

	done := make(chan struct{})
	go func() {
		listener.receiveMessagesLoop(ctx)
		close(done)
	}()
	select {
	case <-done:
	case <-time.After(time.Second):
		t.Fatal("listener receive loop did not stop")
	}

	require.Equal(t, 50, listenerMetricDelta(t, receivedBytes))
	require.Equal(t, -50, listenerMetricDelta(t, creditDeltas))
	require.NoError(t, listener.Close(context.Background(), errors.New("test close")))
	require.Equal(t, 50, listenerMetricDelta(t, creditDeltas))
	listener.changeCreditBalance(1)
	listenerMetricNoDelta(t, creditDeltas)
}

func TestStreamListener_LocalBufferTracksQueueAndHandler(t *testing.T) {
	e := fixenv.New(t)
	ctx := sf.Context(e)
	listener := StreamListener(e)
	t.Cleanup(func() {
		_ = listener.Close(context.Background(), errors.New("test cleanup"))
	})
	listener.cfg = &StreamListenerConfig{
		Decoders: topicreadercommon.NewMultiDecoder(),
		ReaderInfo: topicreadercommon.ReaderInfo{
			Endpoint:   "node:2135",
			Database:   "/db",
			Consumer:   "consumer",
			ReaderName: "reader",
			Listener:   true,
		},
	}
	var (
		mu          sync.Mutex
		localDeltas []int
	)
	listener.tracer = &trace.Topic{
		OnListenerLocalBufferChanged: func(info trace.TopicReaderLocalBufferChangedInfo) {
			mu.Lock()
			localDeltas = append(localDeltas, info.MessagesDelta)
			mu.Unlock()
		},
	}

	handlerDeltas := make(chan []int, 1)
	EventHandlerMock(e).EXPECT().OnReadMessages(
		gomock.Any(), gomock.Any(),
	).DoAndReturn(func(context.Context, *PublicReadMessages) error {
		mu.Lock()
		deltas := append([]int(nil), localDeltas...)
		mu.Unlock()
		handlerDeltas <- deltas

		return nil
	})

	session := PartitionSession(e)
	session.Topic = "/topic"
	listener.createWorkerForPartition(session)
	require.NoError(t, listener.splitAndRouteReadResponse(listenerMetricResponse(session, 50)))
	select {
	case deltas := <-handlerDeltas:
		require.Equal(t, []int{1, -1}, deltas)
	case <-time.After(time.Second):
		t.Fatal("listener handler did not receive the batch")
	}

	mu.Lock()
	require.Equal(t, []int{1, -1}, localDeltas)
	mu.Unlock()
	require.NoError(t, listener.Close(ctx, errors.New("test close")))
}

func TestStreamListener_LocalBufferRollbackAfterFinalization(t *testing.T) {
	e := fixenv.New(t)
	ctx := sf.Context(e)
	listener := StreamListener(e)
	var worker *PartitionWorker
	t.Cleanup(func() {
		_ = listener.Close(context.Background(), errors.New("test cleanup"))
	})
	session := PartitionSession(e)
	session.Topic = "/topic"
	listener.cfg = &StreamListenerConfig{
		Decoders: topicreadercommon.NewMultiDecoder(),
		ReaderInfo: topicreadercommon.ReaderInfo{
			Endpoint:   "node:2135",
			Database:   "/db",
			Consumer:   "consumer",
			ReaderName: "reader",
		},
	}
	var localDeltas []int
	listener.tracer = &trace.Topic{
		OnListenerLocalBufferChanged: func(info trace.TopicReaderLocalBufferChangedInfo) {
			localDeltas = append(localDeltas, info.MessagesDelta)
			if info.MessagesDelta > 0 {
				worker.messageQueue.Close()
				listener.finalizeLocalBuffer()
			}
		},
	}

	worker = NewPartitionWorker(
		session.StreamPartitionSessionID,
		session,
		listener,
		listener.handler,
		func(rawtopicreader.PartitionSessionID, error) {},
		listener.tracer,
		listener.listenerID,
	)
	worker.onLocalBufferDelta = listener.changeLocalBuffer
	worker.readerInfo = listener.cfg.ReaderInfo
	listener.m.WithLock(func() {
		listener.workers[partitionKey{topic: session.Topic, id: session.PartitionID}] = worker
	})

	require.NoError(t, listener.splitAndRouteReadResponse(listenerMetricResponse(session, 50)))
	require.Equal(t, []int{1, -1}, localDeltas)
	require.NoError(t, listener.Close(ctx, errors.New("test close")))
}

func TestStreamListener_CommitMetricsRegisterBeforeSend(t *testing.T) {
	t.Run("Confirm", func(t *testing.T) {
		e := fixenv.New(t)
		ctx := sf.Context(e)
		listener := StreamListener(e)
		queued, acknowledged, notifications := setupListenerCommitMetrics(t, listener)
		session := listenerMetricStartPartition(t, e, listener)
		batch := listenerMetricCommitBatch(t, listener.cfg.Decoders, session, 0)

		commitSent := make(chan *rawtopicreader.CommitOffsetRequest, 1)
		StreamMock(e).EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).
			DoAndReturn(func(msg rawtopicreader.ClientMessage) error {
				request := msg.(*rawtopicreader.CommitOffsetRequest)
				commitSent <- request

				return listener.onCommitResponse(listenerMetricCommitResponse(session, rawydb.StatusSuccess, 5))
			})

		event := NewPublicReadMessages(session.ToPublic(), batch, listener)
		event.Confirm()
		request := xtest.Receive(t, commitSent, "listener commit request")
		require.Equal(t, session.StreamPartitionSessionID, request.CommitOffsets[0].PartitionSessionID)
		require.Equal(t, rawtopiccommon.NewOffset(0), request.CommitOffsets[0].Offsets[0].Start)
		require.Equal(t, rawtopiccommon.NewOffset(5), request.CommitOffsets[0].Offsets[0].End)
		// The wire range is checked above as [0, 5), so its span is five.
		require.Equal(t, int64(5), listenerMetricDelta(t, queued))
		require.Equal(t, int64(5), listenerMetricDelta(t, acknowledged))
		require.Equal(t, int64(5), listenerMetricDelta(t, notifications))
		require.NoError(t, listener.onCommitResponse(listenerMetricCommitResponse(session, rawydb.StatusSuccess, 5)))
		require.Zero(t, listenerMetricDelta(t, notifications))
		require.NoError(t, listener.onCommitResponse(listenerMetricCommitResponse(session, rawydb.StatusSuccess, 4)))
		require.Zero(t, listenerMetricDelta(t, notifications))
		listenerMetricNoDelta(t, acknowledged)
		event.Confirm()
		listenerMetricNoDelta(t, queued)
		require.NoError(t, listener.Close(ctx, errors.New("test close")))
		lateBatch := listenerMetricCommitBatch(t, listener.cfg.Decoders, session, 5)
		NewPublicReadMessages(session.ToPublic(), lateBatch, listener).Confirm()
		listenerMetricNoDelta(t, queued)
		listenerMetricNoDelta(t, acknowledged)
	})

	t.Run("ConfirmWithAck", func(t *testing.T) {
		e := fixenv.New(t)
		ctx, cancel := context.WithTimeout(sf.Context(e), time.Second)
		defer cancel()
		listener := StreamListener(e)
		queued, acknowledged, notifications := setupListenerCommitMetrics(t, listener)
		session := listenerMetricStartPartition(t, e, listener)
		batch := listenerMetricCommitBatch(t, listener.cfg.Decoders, session, 0)

		StreamMock(e).EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).
			DoAndReturn(func(msg rawtopicreader.ClientMessage) error {
				return listener.onCommitResponse(listenerMetricCommitResponse(session, rawydb.StatusSuccess, 5))
			})

		event := NewPublicReadMessages(session.ToPublic(), batch, listener)
		require.NoError(t, event.ConfirmWithAck(ctx))
		require.Equal(t, int64(5), listenerMetricDelta(t, queued))
		require.Equal(t, int64(5), listenerMetricDelta(t, acknowledged))
		require.Equal(t, int64(5), listenerMetricDelta(t, notifications))
		require.NoError(t, listener.Close(ctx, errors.New("test close")))
		lateBatch := listenerMetricCommitBatch(t, listener.cfg.Decoders, session, 5)
		lateEvent := NewPublicReadMessages(session.ToPublic(), lateBatch, listener)
		require.ErrorIs(t, lateEvent.ConfirmWithAck(ctx), topicreadercommon.ErrPublicCommitSessionToExpiredSession)
		listenerMetricNoDelta(t, queued)
		listenerMetricNoDelta(t, acknowledged)
	})
}

func TestStreamListenerCloseFromACKObserver(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	session := PartitionSession(e)
	listener.cfg.ReaderInfo.Listener = true
	closed := make(chan error, 1)
	listener.tracer, listener.traceQueue = topicreadercommon.StreamTrace(&trace.Topic{
		OnReaderCommittedNotify: func(trace.TopicReaderCommittedNotifyInfo) {
			closed <- listener.Close(sf.Context(e), errors.New("close from ACK observer"))
		},
	}, listener.cfg.ReaderInfo, nil)
	StreamMock(e).EXPECT().Recv().Return(listenerMetricCommitResponse(session, rawydb.StatusSuccess, 5), nil)
	listener.background.Start("receive", listener.receiveMessagesLoop)
	require.NoError(t, xtest.Receive(t, closed, "listener.Close from ACK observer"))
}

func TestStreamListener_CommitNotifyWithoutQueuedTracing(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	t.Cleanup(func() {
		_ = listener.Close(context.Background(), errors.New("test cleanup"))
	})
	listener.cfg = &StreamListenerConfig{
		Decoders: topicreadercommon.NewMultiDecoder(),
		ReaderInfo: topicreadercommon.ReaderInfo{
			Endpoint:   "node:2135",
			Database:   "/db",
			Consumer:   "consumer",
			ReaderName: "reader",
			Listener:   true,
		},
	}
	notifications := make(chan int64, 1)
	listener.tracer = &trace.Topic{
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			notifications <- info.MessagesCount
		},
	}
	session := listenerMetricStartPartition(t, e, listener)

	require.NoError(t, listener.onCommitResponse(listenerMetricCommitResponse(session, rawydb.StatusSuccess, 5)))
	require.Zero(t, listenerMetricDelta(t, notifications))
	listenerMetricNoDelta(t, notifications)
	require.NoError(t, listener.Close(context.Background(), errors.New("test close")))
}

func TestStreamListener_MetricBalancesArePerStreamForSameReaderName(t *testing.T) {
	e := fixenv.New(t)
	listener1 := StreamListener(e)
	t.Cleanup(func() {
		_ = listener1.Close(context.Background(), errors.New("test cleanup"))
	})

	listener1.cfg.ReaderInfo = streamMetricsReaderInfo()
	listener1.tracer = &trace.Topic{}
	listener1Credits := make(chan int, 4)
	listener1Locals := make(chan int, 4)
	listener1.tracer.OnListenerCreditBalanceChanged = func(info trace.TopicReaderCreditBalanceChangedInfo) {
		listener1Credits <- info.BytesDelta
	}
	listener1.tracer.OnListenerLocalBufferChanged = func(info trace.TopicReaderLocalBufferChangedInfo) {
		listener1Locals <- info.MessagesDelta
	}

	t.Run("independent stream", func(t *testing.T) {
		e2 := fixenv.New(t)
		listener2 := StreamListener(e2)
		listener2.listenerID = "second-listener"
		t.Cleanup(func() {
			_ = listener2.Close(context.Background(), errors.New("test cleanup"))
		})

		listener2.cfg.ReaderInfo = streamMetricsReaderInfo()
		listener2.tracer = &trace.Topic{}
		listener2Credits := make(chan int, 4)
		listener2Locals := make(chan int, 4)
		listener2.tracer.OnListenerCreditBalanceChanged = func(info trace.TopicReaderCreditBalanceChangedInfo) {
			listener2Credits <- info.BytesDelta
		}
		listener2.tracer.OnListenerLocalBufferChanged = func(info trace.TopicReaderLocalBufferChangedInfo) {
			listener2Locals <- info.MessagesDelta
		}

		listener1.changeCreditBalance(10)
		require.True(t, listener1.changeLocalBuffer(2))
		listener2.changeCreditBalance(10)
		require.True(t, listener2.changeLocalBuffer(2))
		require.Equal(t, 10, listenerMetricDelta(t, listener1Credits))
		require.Equal(t, 2, listenerMetricDelta(t, listener1Locals))
		require.Equal(t, 10, listenerMetricDelta(t, listener2Credits))
		require.Equal(t, 2, listenerMetricDelta(t, listener2Locals))

		require.NoError(t, listener1.Close(context.Background(), errors.New("close first listener")))
		require.Equal(t, -10, listenerMetricDelta(t, listener1Credits))
		require.Equal(t, -2, listenerMetricDelta(t, listener1Locals))
		listenerMetricNoDelta(t, listener2Credits)
		listenerMetricNoDelta(t, listener2Locals)

		listener1.changeCreditBalance(1)
		require.NoError(t, listener2.Close(context.Background(), errors.New("close second listener")))
		require.Equal(t, -10, listenerMetricDelta(t, listener2Credits))
		require.Equal(t, -2, listenerMetricDelta(t, listener2Locals))
	})
}

func TestStreamListenerStartCommitOverridePreservesSessionOffsets(t *testing.T) {
	e := fixenv.New(t)
	listener := StreamListener(e)
	ctx := sf.Context(e)
	t.Cleanup(func() {
		_ = listener.Close(context.Background(), errors.New("test cleanup"))
	})
	listener.cfg = &StreamListenerConfig{
		Decoders: topicreadercommon.NewMultiDecoder(),
		ReaderInfo: topicreadercommon.ReaderInfo{
			Endpoint:   "node:2135",
			Database:   "/db",
			Consumer:   "consumer",
			ReaderName: "reader",
		},
	}
	listener.background.Start("metrics start test listener send loop", listener.sendMessagesLoop)
	startPartition := func(
		testT *testing.T,
		sessionID rawtopicreader.PartitionSessionID,
		committedOffset int64,
		confirm PublicStartPartitionSessionConfirm,
	) (*topicreadercommon.PartitionSession, *rawtopicreader.StartPartitionSessionResponse) {
		testT.Helper()
		EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, event *PublicEventStartPartitionSession) error {
				event.ConfirmWithParams(confirm)

				return nil
			},
		)
		startResponses := make(chan *rawtopicreader.StartPartitionSessionResponse, 1)
		StreamMock(e).EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.StartPartitionSessionResponse{})).DoAndReturn(
			func(msg rawtopicreader.ClientMessage) error {
				startResponses <- msg.(*rawtopicreader.StartPartitionSessionResponse)

				return nil
			},
		)
		require.NoError(testT, listener.handleStartPartition(ctx, &rawtopicreader.StartPartitionSessionRequest{
			PartitionSession: rawtopicreader.PartitionSession{
				PartitionSessionID: sessionID,
				Path:               "/topic",
				PartitionID:        1,
			},
			CommittedOffset: rawtopiccommon.NewOffset(committedOffset),
			PartitionOffsets: rawtopiccommon.OffsetRange{
				Start: rawtopiccommon.NewOffset(committedOffset),
				End:   rawtopiccommon.NewOffset(120),
			},
		}))
		var response *rawtopicreader.StartPartitionSessionResponse
		select {
		case response = <-startResponses:
		case <-time.After(time.Second):
			testT.Fatal("timed out waiting for listener partition start response")
		}

		session, err := listener.sessions.Get(sessionID)
		require.NoError(testT, err)

		return session, response
	}

	session, response := startPartition(
		t,
		100,
		50,
		(PublicStartPartitionSessionConfirm{}).WithReadOffet(120).WithCommitOffset(100),
	)
	require.True(t, response.ReadOffset.HasValue)
	require.Equal(t, rawtopiccommon.NewOffset(120), response.ReadOffset.Offset)
	require.True(t, response.CommitOffset.HasValue)
	require.Equal(t, rawtopiccommon.NewOffset(100), response.CommitOffset.Offset)
	require.Equal(t, rawtopiccommon.NewOffset(50), session.CommittedOffset())
	require.Equal(t, rawtopiccommon.NewOffset(49), session.LastReceivedMessageOffset())
	for i, test := range []struct {
		name    string
		confirm PublicStartPartitionSessionConfirm
	}{
		{name: "read only", confirm: (PublicStartPartitionSessionConfirm{}).WithReadOffet(100)},
		{name: "lower commit", confirm: (PublicStartPartitionSessionConfirm{}).WithCommitOffset(40)},
		{name: "equal commit", confirm: (PublicStartPartitionSessionConfirm{}).WithCommitOffset(50)},
	} {
		t.Run(test.name, func(t *testing.T) {
			session, _ := startPartition(t, rawtopicreader.PartitionSessionID(101+i), 50, test.confirm)
			require.Equal(t, rawtopiccommon.NewOffset(50), session.CommittedOffset())
			require.Equal(t, rawtopiccommon.NewOffset(49), session.LastReceivedMessageOffset())
		})
	}
}

func setupListenerCommitMetrics(
	t *testing.T,
	listener *streamListener,
) (queued, acknowledged, notifications chan int64) {
	t.Helper()

	t.Cleanup(func() {
		_ = listener.Close(context.Background(), errors.New("test cleanup"))
	})
	listener.cfg = &StreamListenerConfig{
		Decoders: topicreadercommon.NewMultiDecoder(),
		ReaderInfo: topicreadercommon.ReaderInfo{
			Endpoint:   "node:2135",
			Database:   "/db",
			Consumer:   "consumer",
			ReaderName: "reader",
			Listener:   true,
		},
	}
	queued = make(chan int64, 4)
	acknowledged = make(chan int64, 4)
	notifications = make(chan int64, 8)
	listener.tracer = &trace.Topic{
		OnListenerCommitQueued: func(info trace.TopicReaderCommitQueuedInfo) {
			queued <- info.MessagesCount
		},
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			notifications <- info.MessagesCount
			if info.MessagesCount > 0 {
				acknowledged <- info.MessagesCount
			}
		},
	}

	return queued, acknowledged, notifications
}

func listenerMetricResponse(session *topicreadercommon.PartitionSession, bytesSize int) *rawtopicreader.ReadResponse {
	return &rawtopicreader.ReadResponse{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		BytesSize:             bytesSize,
		PartitionData: []rawtopicreader.PartitionData{
			{
				PartitionSessionID: session.StreamPartitionSessionID,
				Batches: []rawtopicreader.Batch{
					{
						Codec: rawtopiccommon.CodecRaw,
						MessageData: []rawtopicreader.MessageData{
							{
								Offset:           session.LastReceivedMessageOffset() + 1,
								Data:             []byte("message"),
								UncompressedSize: 7,
							},
						},
					},
				},
			},
		},
	}
}

func listenerMetricCommitBatch(
	t *testing.T,
	decoders *topicreadercommon.MultiDecoder,
	session *topicreadercommon.PartitionSession,
	start rawtopiccommon.Offset,
) *topicreadercommon.PublicBatch {
	t.Helper()

	batch, err := topicreadercommon.NewBatchFromStream(
		decoders,
		session,
		rawtopicreader.Batch{
			Codec: rawtopiccommon.CodecRaw,
			MessageData: []rawtopicreader.MessageData{
				{Offset: start, Data: []byte("message"), UncompressedSize: 7},
				{Offset: start + 4, Data: []byte("message"), UncompressedSize: 7},
			},
		},
	)
	require.NoError(t, err)

	return batch
}

func listenerMetricStartPartition(
	t *testing.T,
	e fixenv.Env,
	listener *streamListener,
) *topicreadercommon.PartitionSession {
	t.Helper()

	const sessionID = rawtopicreader.PartitionSessionID(100)
	startSent := make(chan struct{})
	EventHandlerMock(e).EXPECT().OnStartPartitionSessionRequest(
		gomock.Any(), gomock.Any(),
	).DoAndReturn(func(_ context.Context, event *PublicEventStartPartitionSession) error {
		event.Confirm()

		return nil
	})
	StreamMock(e).EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.StartPartitionSessionResponse{})).
		DoAndReturn(func(rawtopicreader.ClientMessage) error {
			close(startSent)

			return nil
		})
	listener.background.Start("metrics test listener send loop", listener.sendMessagesLoop)
	require.NoError(t, listener.handleStartPartition(sf.Context(e), &rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{
			PartitionSessionID: sessionID,
			Path:               "/topic",
			PartitionID:        1,
		},
		CommittedOffset: rawtopiccommon.NewOffset(0),
	}))
	select {
	case <-startSent:
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for listener partition start response")
	}

	session, err := listener.sessions.Get(sessionID)
	require.NoError(t, err)

	return session
}

func listenerMetricCommitResponse(
	session *topicreadercommon.PartitionSession,
	status rawydb.StatusCode,
	offset int64,
) *rawtopicreader.CommitOffsetResponse {
	return &rawtopicreader.CommitOffsetResponse{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: status},
		PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
			PartitionSessionID: session.StreamPartitionSessionID,
			CommittedOffset:    rawtopiccommon.NewOffset(offset),
		}},
	}
}

func listenerMetricDelta[T int | int64](t *testing.T, deltas <-chan T) T {
	t.Helper()

	select {
	case delta := <-deltas:
		return delta
	case <-time.After(time.Second):
		t.Fatal("timed out waiting for listener metric delta")

		return 0
	}
}

func listenerMetricNoDelta[T int | int64](t *testing.T, deltas <-chan T) {
	t.Helper()

	select {
	case delta := <-deltas:
		t.Fatalf("unexpected listener metric delta %d", delta)
	default:
	}
}

func streamMetricsReaderInfo() topicreadercommon.ReaderInfo {
	return topicreadercommon.ReaderInfo{
		Endpoint:   "node:2135",
		Database:   "/db",
		Consumer:   "consumer",
		ReaderName: "same-reader",
	}
}
