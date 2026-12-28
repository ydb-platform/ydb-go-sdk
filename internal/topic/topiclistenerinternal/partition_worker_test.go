package topiclistenerinternal

import (
	"context"
	"errors"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

//go:generate mockgen -source partition_worker.go -destination partition_worker_mock_test.go --typed -package topiclistenerinternal -write_package_comment=false

func TestListenerMessageCounters(t *testing.T) {
	session := createTestPartitionSession()
	handler := NewMockEventHandler(gomock.NewController(t))
	reader := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "billing", Listener: true}
	var counts []string
	tracer := &trace.Topic{
		OnReaderReceivedMessages: func(info trace.TopicReaderMessagesInfo) {
			require.Equal(t, reader, info.Reader)
			require.Equal(t, session.Topic, info.Topic)
			require.Equal(t, 1, info.MessagesCount)
			counts = append(counts, "received")
		},
		OnReaderDeliveredMessages: func(info trace.TopicReaderMessagesInfo) {
			require.Equal(t, reader, info.Reader)
			require.Equal(t, session.Topic, info.Topic)
			require.Equal(t, 1, info.MessagesCount)
			counts = append(counts, "delivered")
		},
	}
	worker := NewPartitionWorker(session.StreamPartitionSessionID, session, newMockMessageSender(), handler,
		nil, tracer, "listener", reader)
	handlerErr := errors.New("handler failed")
	handler.EXPECT().OnReadMessages(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *PublicReadMessages) error {
			counts = append(counts, "handler")

			return handlerErr
		},
	)
	batch := createTestBatch(t, session)
	for _, status := range []rawydb.StatusCode{rawydb.StatusInternalError, rawydb.StatusSuccess} {
		worker.AddMessagesBatch(rawtopiccommon.ServerMessageMetadata{Status: status}, batch)
		msg, ok, err := worker.messageQueue.Receive(t.Context())
		require.NoError(t, err)
		require.True(t, ok)
		require.Error(t, worker.processUnifiedMessage(t.Context(), msg))
	}
	worker.messageQueue.Close()
	worker.AddMessagesBatch(rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess}, batch)
	require.Equal(t, []string{"received", "received", "delivered", "handler"}, counts)
}

// Test Synchronization Helpers - These replace time.Sleep with simple channel coordination

// syncMessageSender extends mockMessageSender with synchronization capabilities
type syncMessageSender struct {
	*mockMessageSender

	messageReceived empty.Chan
}

func newSyncMessageSender() *syncMessageSender {
	return &syncMessageSender{
		mockMessageSender: newMockMessageSender(),
		messageReceived:   make(empty.Chan, 100), // buffered to prevent blocking
	}
}

func (s *syncMessageSender) SendRaw(msg rawtopicreader.ClientMessage) {
	s.mockMessageSender.SendRaw(msg)
	// Signal that a message was received
	select {
	case s.messageReceived <- empty.Struct{}:
	default:
	}
}

func (s *syncMessageSender) ReadBufferRelease(size int) {
	s.mockMessageSender.ReadBufferRelease(size)
	select {
	case s.messageReceived <- empty.Struct{}:
	default:
	}
}

// waitForMessage waits for at least one message to be sent
func (s *syncMessageSender) waitForMessage(ctx context.Context) error {
	select {
	case <-s.messageReceived:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// waitForMessages waits for at least n messages to be sent
func (s *syncMessageSender) waitForMessages(ctx context.Context, n int) error {
	for range n {
		if err := s.waitForMessage(ctx); err != nil {
			return err
		}
	}

	return nil
}

// Test Helpers and Mocks

type mockMessageSender struct {
	mu          sync.Mutex
	messages    []rawtopicreader.ClientMessage
	freedBuffer []int
}

func newMockMessageSender() *mockMessageSender {
	return &mockMessageSender{
		messages: make([]rawtopicreader.ClientMessage, 0),
	}
}

func (m *mockMessageSender) SendRaw(msg rawtopicreader.ClientMessage) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.messages = append(m.messages, msg)
}

func (m *mockMessageSender) ReadBufferRelease(size int) {
	m.mu.Lock()
	defer m.mu.Unlock()
	m.freedBuffer = append(m.freedBuffer, size)
}

func (m *mockMessageSender) GetFreedBuffer() []int {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]int, len(m.freedBuffer))
	copy(result, m.freedBuffer)

	return result
}

func (m *mockMessageSender) newCommitRequest(*topicreadercommon.PublicBatch) batchCommit {
	return &mockCommitRequest{sender: m}
}

func (*mockMessageSender) flushCommits() error {
	return nil
}

func (m *mockMessageSender) GetMessages() []rawtopicreader.ClientMessage {
	m.mu.Lock()
	defer m.mu.Unlock()

	result := make([]rawtopicreader.ClientMessage, len(m.messages))
	copy(result, m.messages)

	return result
}

func (m *mockMessageSender) GetMessageCount() int {
	m.mu.Lock()
	defer m.mu.Unlock()

	return len(m.messages)
}

type mockCommitRequest struct {
	sender *mockMessageSender
	once   sync.Once
}

func (r *mockCommitRequest) Confirm() {
	r.once.Do(func() {
		r.sender.SendRaw(&rawtopicreader.ReadRequest{BytesSize: -1})
	})
}

func (r *mockCommitRequest) Wait(context.Context) error {
	r.Confirm()

	return nil
}

type orderedCommitSender struct {
	pendingCommit    bool
	order            []string
	session          *topicreadercommon.PartitionSession
	commitContextErr error
	stopContextErr   error
}

func (s *orderedCommitSender) SendRaw(rawtopicreader.ClientMessage) {
	s.stopContextErr = s.session.Context().Err()
	s.order = append(s.order, "stop")
}

func (*orderedCommitSender) ReadBufferRelease(int) {}

func (s *orderedCommitSender) newCommitRequest(*topicreadercommon.PublicBatch) batchCommit {
	return &orderedCommitRequest{sender: s}
}

func (s *orderedCommitSender) flushCommits() error {
	if s.pendingCommit {
		s.commitContextErr = s.session.Context().Err()
		s.order = append(s.order, "commit")
		s.pendingCommit = false
	}

	return nil
}

type orderedCommitRequest struct {
	sender *orderedCommitSender
}

func (r *orderedCommitRequest) Confirm() {
	r.sender.pendingCommit = true
}

func (r *orderedCommitRequest) Wait(context.Context) error {
	r.Confirm()

	return nil
}

func createTestPartitionSession() *topicreadercommon.PartitionSession {
	ctx := context.Background()

	return topicreadercommon.NewPartitionSession(
		ctx,
		"test-topic",
		1,
		123,
		"test-session",
		456,
		789,
		rawtopiccommon.NewOffset(100),
	)
}

func createTestStartPartitionRequest() *rawtopicreader.StartPartitionSessionRequest {
	req := &rawtopicreader.StartPartitionSessionRequest{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{
			Status: rawydb.StatusSuccess,
		},
		PartitionSession: rawtopicreader.PartitionSession{
			PartitionSessionID: rawtopicreader.PartitionSessionID(456),
			Path:               "test-topic",
			PartitionID:        1,
		},
		CommittedOffset: rawtopiccommon.NewOffset(100),
		PartitionOffsets: rawtopiccommon.OffsetRange{
			Start: rawtopiccommon.NewOffset(0),
			End:   rawtopiccommon.NewOffset(1000),
		},
	}

	return req
}

func createTestStopPartitionRequest(graceful bool) *rawtopicreader.StopPartitionSessionRequest {
	return &rawtopicreader.StopPartitionSessionRequest{
		PartitionSessionID: rawtopicreader.PartitionSessionID(456),
		Graceful:           graceful,
		CommittedOffset:    rawtopiccommon.NewOffset(200),
	}
}

func createTestBatch(t *testing.T, session *topicreadercommon.PartitionSession) *topicreadercommon.PublicBatch {
	t.Helper()

	batch, err := topicreadercommon.NewBatch(session, []*topicreadercommon.PublicMessage{
		{UncompressedSize: 12, Offset: 100},
	})
	require.NoError(t, err)

	return batch
}

// createTestBatchWithBufferBytes returns a batch whose single message occupies size bytes in the read buffer.
func createTestBatchWithBufferBytes(t *testing.T, size int) *topicreadercommon.PublicBatch {
	sessions := &topicreadercommon.PartitionSessionStorage{}
	require.NoError(t, sessions.Add(createTestPartitionSession()))

	batches, err := topicreadercommon.ReadRawBatchesToPublicBatches(
		createTestReadResponse(456, size), sessions, topicreadercommon.NewMultiDecoder(),
	)
	require.NoError(t, err)
	require.Len(t, batches, 1)

	return batches[0]
}

func createTestReadResponse(sessionID rawtopicreader.PartitionSessionID, size int) *rawtopicreader.ReadResponse {
	return &rawtopicreader.ReadResponse{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		BytesSize:             size,
		PartitionData: []rawtopicreader.PartitionData{
			{
				PartitionSessionID: sessionID,
				Batches: []rawtopicreader.Batch{
					{
						Codec:       rawtopiccommon.CodecRaw,
						MessageData: []rawtopicreader.MessageData{{Offset: 101}},
					},
				},
			},
		},
	}
}

// =============================================================================
// INTERFACE TESTS - Test external behavior through public API only
// =============================================================================

func TestPartitionWorkerBatchMergeFailureKeepsBatchesSeparate(t *testing.T) {
	session := createTestPartitionSession()
	first, err := topicreadercommon.NewBatch(session, nil)
	require.NoError(t, err)
	second, err := topicreadercommon.NewBatch(session, nil)
	require.NoError(t, err)
	topicreadercommon.BatchSetCommitRangeForTest(first, topicreadercommon.CommitRange{
		PartitionSession: session, CommitOffsetStart: 1, CommitOffsetEnd: 2,
	})
	topicreadercommon.BatchSetCommitRangeForTest(second, topicreadercommon.CommitRange{
		PartitionSession: session, CommitOffsetStart: 4, CommitOffsetEnd: 5,
	})
	stopped := make(chan error, 1)
	worker := NewPartitionWorker(456, session, newMockMessageSender(),
		NewMockEventHandler(gomock.NewController(t)),
		func(_ rawtopicreader.PartitionSessionID, reason error) { stopped <- reason },
		&trace.Topic{}, "test-listener",
		trace.TopicReaderInfo{Listener: true},
	)
	metadata := rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess}
	worker.AddMessagesBatch(metadata, first)
	worker.AddMessagesBatch(metadata, second)

	select {
	case err := <-stopped:
		t.Fatalf("a failed optimization stopped the worker: %v", err)
	default:
	}
	firstMessage, ok, err := worker.messageQueue.Receive(xtest.Context(t))
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, first, firstMessage.BatchMessage.Batch)
	secondMessage, ok, err := worker.messageQueue.Receive(xtest.Context(t))
	require.NoError(t, err)
	require.True(t, ok)
	require.Same(t, second, secondMessage.BatchMessage.Batch)
}

func TestPartitionWorkerInterface_StartPartitionSessionFlow(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)
	confirmReady := make(empty.Chan)

	var stoppedErr error
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedErr = err
	}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	// Set up mock expectations with deterministic coordination
	mockHandler.EXPECT().
		OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, event *PublicEventStartPartitionSession) error {
			// Verify event data
			require.Equal(t, session.ToPublic(), event.PartitionSession)
			require.Equal(t, int64(100), event.CommittedOffset)

			// Use channel coordination instead of time.Sleep
			go func() {
				// Wait for test signal instead of sleeping
				xtest.WaitChannelClosed(t, confirmReady)
				event.Confirm()
			}()

			return nil
		})

	worker.Start(ctx)
	defer func() {
		err := worker.Close(ctx, nil)
		require.NoError(t, err)
	}()

	// Send start partition request
	startReq := createTestStartPartitionRequest()
	worker.AddRawServerMessage(worker.partitionSession, startReq)

	// Signal that confirmation can proceed
	close(confirmReady)

	// Wait for response using synchronous message sender
	err := messageSender.waitForMessage(ctx)
	require.NoError(t, err)

	// Verify response was sent
	messages := messageSender.GetMessages()
	require.Len(t, messages, 1)

	response, ok := messages[0].(*rawtopicreader.StartPartitionSessionResponse)
	require.True(t, ok)
	require.Equal(t, startReq.PartitionSession.PartitionSessionID, response.PartitionSessionID)
	require.Nil(t, stoppedErr)
}

func TestPartitionWorkerInterface_StopPartitionSessionFlow(t *testing.T) {
	t.Run("GracefulStop", func(t *testing.T) {
		ctx := xtest.Context(t)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		session := createTestPartitionSession()
		messageSender := newSyncMessageSender()
		mockHandler := NewMockEventHandler(ctrl)
		confirmReady := make(empty.Chan)

		var stoppedErr error
		onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
			stoppedErr = err
		}

		worker := NewPartitionWorker(
			123,
			session,
			messageSender,
			mockHandler,
			onStopped,
			&trace.Topic{},
			"test-listener",
			trace.TopicReaderInfo{Listener: true},
		)

		// Set up mock expectations with deterministic coordination
		mockHandler.EXPECT().
			OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, event *PublicEventStopPartitionSession) error {
				// Verify event data
				require.Equal(t, session.ToPublic(), event.PartitionSession)
				require.True(t, event.Graceful)
				require.Equal(t, int64(200), event.CommittedOffset)

				// Use channel coordination instead of time.Sleep
				go func() {
					xtest.WaitChannelClosed(t, confirmReady)
					event.Confirm()
				}()

				return nil
			})

		worker.Start(ctx)
		defer func() {
			err := worker.Close(ctx, nil)
			require.NoError(t, err)
		}()

		// Send graceful stop request
		stopReq := createTestStopPartitionRequest(true)
		worker.AddRawServerMessage(worker.partitionSession, stopReq)

		// Signal that confirmation can proceed
		close(confirmReady)

		// Wait for response using synchronous message sender
		err := messageSender.waitForMessage(ctx)
		require.NoError(t, err)

		messages := messageSender.GetMessages()
		require.Len(t, messages, 1)

		response, ok := messages[0].(*rawtopicreader.StopPartitionSessionResponse)
		require.True(t, ok)
		require.Equal(t, session.StreamPartitionSessionID, response.PartitionSessionID)
		require.Nil(t, stoppedErr)
	})

	t.Run("NonGracefulStop", func(t *testing.T) {
		ctx := xtest.Context(t)
		ctrl := gomock.NewController(t)
		defer ctrl.Finish()

		session := createTestPartitionSession()
		messageSender := newSyncMessageSender()
		mockHandler := NewMockEventHandler(ctrl)
		confirmReady := make(empty.Chan)
		processingDone := make(empty.Chan)

		var stoppedErr error
		onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
			stoppedErr = err
		}

		worker := NewPartitionWorker(
			123,
			session,
			messageSender,
			mockHandler,
			onStopped,
			&trace.Topic{},
			"test-listener",
			trace.TopicReaderInfo{Listener: true},
		)

		// Set up mock expectations with deterministic coordination
		mockHandler.EXPECT().
			OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
			DoAndReturn(func(ctx context.Context, event *PublicEventStopPartitionSession) error {
				// Verify event data
				require.Equal(t, session.ToPublic(), event.PartitionSession)
				require.False(t, event.Graceful)

				// Use channel coordination instead of time.Sleep
				go func() {
					xtest.WaitChannelClosed(t, confirmReady)
					event.Confirm()
					// Signal that processing is complete
					close(processingDone)
				}()

				return nil
			})

		worker.Start(ctx)
		defer func() {
			err := worker.Close(ctx, nil)
			require.NoError(t, err)
		}()

		// Send non-graceful stop request
		stopReq := createTestStopPartitionRequest(false)
		worker.AddRawServerMessage(worker.partitionSession, stopReq)

		// Signal that confirmation can proceed
		close(confirmReady)

		// Wait for processing to complete instead of sleeping
		xtest.WaitChannelClosed(t, processingDone)

		// Verify no response was sent for non-graceful stop
		messages := messageSender.GetMessages()
		require.Len(t, messages, 0)
		require.Nil(t, stoppedErr)
	})
}

func TestPartitionWorkerFlushesConfirmedBatchBeforeGracefulStop(t *testing.T) {
	ctx := xtest.Context(t)
	session := createTestPartitionSession()
	sender := &orderedCommitSender{session: session}
	handler := NewMockEventHandler(gomock.NewController(t))
	handler.EXPECT().OnReadMessages(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicReadMessages) error {
			event.Confirm()

			return nil
		})
	handler.EXPECT().OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicEventStopPartitionSession) error {
			event.Confirm()

			return nil
		})
	worker := NewPartitionWorker(
		session.StreamPartitionSessionID,
		session,
		sender,
		handler,
		func(rawtopicreader.PartitionSessionID, error) {},
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	require.NoError(t, worker.processUnifiedMessage(ctx, unifiedMessage{BatchMessage: &batchMessage{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		Batch:                 createTestBatch(t, worker.partitionSession),
	}}))
	require.Empty(t, sender.order, "Confirm must remain asynchronous until a flush boundary")
	stopRequest := rawtopicreader.ServerMessage(createTestStopPartitionRequest(true))
	require.NoError(t, worker.processUnifiedMessage(ctx, unifiedMessage{
		PartitionSession: worker.partitionSession, RawServerMessage: &stopRequest,
	}))
	require.Equal(t, []string{"commit", "stop"}, sender.order)
	require.NoError(t, sender.commitContextErr, "flush the commits while the session is active")
	require.ErrorIs(t, sender.stopContextErr, context.Canceled, "cancel the session before acknowledging the stop")
}

func TestPartitionWorkerInterface_BatchMessageFlow(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)
	processingDone := make(empty.Chan)

	var stoppedErr error
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedErr = err
	}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	// Set up mock expectations with deterministic coordination
	mockHandler.EXPECT().
		OnReadMessages(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, event *PublicReadMessages) error {
			// Verify the event is properly constructed
			require.NotNil(t, event.Batch)
			require.Equal(t, session.ToPublic(), event.PartitionSession)
			// Signal that processing is complete
			close(processingDone)

			return nil
		})

	worker.Start(ctx)
	defer func() {
		err := worker.Close(ctx, nil)
		require.NoError(t, err)
	}()

	// Create a test batch and send it via BatchMessage
	testBatch, err := topicreadercommon.NewBatch(session, nil)
	require.NoError(t, err)

	metadata := rawtopiccommon.ServerMessageMetadata{
		Status: rawydb.StatusSuccess,
	}

	worker.AddMessagesBatch(metadata, testBatch)

	// Wait for processing to complete
	xtest.WaitChannelClosed(t, processingDone)

	// Wait for buffer release after batch processing
	err = messageSender.waitForMessage(ctx)
	require.NoError(t, err)

	require.Nil(t, stoppedErr)

	require.Equal(t, []int{0}, messageSender.GetFreedBuffer())
	require.Empty(t, messageSender.GetMessages())
}

func TestPartitionWorkerInterface_UserHandlerError(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	var stoppedSessionID atomic.Int64
	var stoppedErr atomic.Pointer[error]
	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedSessionID.Store(sessionID.ToInt64())
		stoppedErr.Store(&err)
		// Signal that error was received
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	worker := NewPartitionWorker(
		session.StreamPartitionSessionID,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	// Set up mock to return error
	mockHandler.EXPECT().
		OnReadMessages(gomock.Any(), gomock.Any()).
		Return(errors.New("user handler error"))

	worker.Start(ctx)
	defer func() {
		err := worker.Close(ctx, nil)
		require.NoError(t, err)
	}()

	// Create a test batch
	batch := createTestBatch(t, worker.partitionSession)
	metadata := rawtopiccommon.ServerMessageMetadata{
		Status: rawydb.StatusSuccess,
	}

	// Send batch message that will cause error
	worker.AddMessagesBatch(metadata, batch)

	// Wait for error handling using channel instead of Eventually
	xtest.WaitChannelClosed(t, errorReceived)

	// Verify error contains user handler error using atomic access
	require.Equal(t, session.StreamPartitionSessionID.ToInt64(), stoppedSessionID.Load())
	errPtr := stoppedErr.Load()
	require.NotNil(t, errPtr)
	require.Contains(t, (*errPtr).Error(), "user handler error")
	require.Equal(t, []int{0}, messageSender.GetFreedBuffer())
}

func TestPartitionWorkerInterface_HandlerMutationDoesNotChangeFreedBuffer(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)
	mockHandler.EXPECT().
		OnReadMessages(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, event *PublicReadMessages) error {
			*event.Batch = topicreadercommon.PublicBatch{}

			return nil
		})

	worker := NewPartitionWorker(
		123,
		createTestPartitionSession(),
		messageSender,
		mockHandler,
		func(rawtopicreader.PartitionSessionID, error) {},
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)
	worker.Start(ctx)
	defer func() {
		require.NoError(t, worker.Close(ctx, nil))
	}()

	const bufferSize = 17
	worker.AddMessagesBatch(
		rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		createTestBatchWithBufferBytes(t, bufferSize),
	)

	require.NoError(t, messageSender.waitForMessage(ctx))
	require.Equal(t, []int{bufferSize}, messageSender.GetFreedBuffer())
}

func TestPartitionWorkerInterface_CloseFreesQueuedBatchCredits(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)
	mockHandler.EXPECT().
		OnReadMessages(gomock.Any(), gomock.Any()).
		AnyTimes().
		Return(nil)

	onStopped := func(rawtopicreader.PartitionSessionID, error) {}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	worker.Start(ctx)

	metadata1 := rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess}
	// Different metadata keeps the batches as separate queue items,
	// producing two buffer-release calls.
	metadata2 := rawtopiccommon.ServerMessageMetadata{
		Status: rawydb.StatusSuccess,
		Issues: rawydb.Issues{{Message: "different metadata to prevent queue merge"}},
	}

	worker.AddMessagesBatch(metadata1, createTestBatch(t, worker.partitionSession))
	worker.AddMessagesBatch(metadata2, createTestBatch(t, worker.partitionSession))

	require.NoError(t, worker.Close(ctx, nil))
	require.Len(t, messageSender.GetFreedBuffer(), 2)
}

func TestPartitionWorkerInterface_UserHandlerErrorFreesQueuedBatches(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	handlerStarted := make(empty.Chan)
	returnHandlerError := make(empty.Chan)
	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	mockHandler.EXPECT().
		OnReadMessages(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *PublicReadMessages) error {
			close(handlerStarted)
			<-returnHandlerError

			return errors.New("user handler error")
		})

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	worker.Start(ctx)

	metadata1 := rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess}
	metadata2 := rawtopiccommon.ServerMessageMetadata{
		Status: rawydb.StatusSuccess,
		Issues: rawydb.Issues{{Message: "different metadata to prevent queue merge"}},
	}

	const firstBatchSize = 17
	const queuedBatchSize = 23
	worker.AddMessagesBatch(metadata1, createTestBatchWithBufferBytes(t, firstBatchSize))
	xtest.WaitChannelClosed(t, handlerStarted)
	worker.AddMessagesBatch(metadata2, createTestBatchWithBufferBytes(t, queuedBatchSize))
	close(returnHandlerError)

	xtest.WaitChannelClosed(t, errorReceived)

	require.NoError(t, worker.Close(ctx, nil))
	require.ElementsMatch(t, []int{firstBatchSize, queuedBatchSize}, messageSender.GetFreedBuffer())
}

func TestPartitionWorkerInterface_BatchAfterHandlerErrorFreesBuffer(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	mockHandler.EXPECT().
		OnReadMessages(gomock.Any(), gomock.Any()).
		Return(errors.New("user handler error"))

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	worker.Start(ctx)

	const firstBatchSize = 17
	worker.AddMessagesBatch(
		rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		createTestBatchWithBufferBytes(t, firstBatchSize),
	)

	xtest.WaitChannelClosed(t, errorReceived)
	require.NoError(t, worker.bgWorker.Close(ctx, nil))

	const lateBatchSize = 23
	worker.AddMessagesBatch(
		rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		createTestBatchWithBufferBytes(t, lateBatchSize),
	)

	require.ElementsMatch(t, []int{firstBatchSize, lateBatchSize}, messageSender.GetFreedBuffer())
}

func TestPartitionWorkerInterface_RawMessageAfterCloseDoesNotReleaseBuffer(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	messageSender := newSyncMessageSender()
	worker := NewPartitionWorker(
		123,
		createTestPartitionSession(),
		messageSender,
		NewMockEventHandler(ctrl),
		func(rawtopicreader.PartitionSessionID, error) {},
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	require.NoError(t, worker.Close(ctx, nil))
	worker.AddRawServerMessage(worker.partitionSession, &rawtopicreader.StartPartitionSessionRequest{})

	require.Empty(t, messageSender.GetFreedBuffer())
}

func TestPartitionWorkerInterface_BadBatchMetadataFreesBuffer(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	worker.Start(ctx)
	defer func() {
		require.NoError(t, worker.Close(ctx, nil))
	}()

	batch := createTestBatch(t, worker.partitionSession)
	worker.AddMessagesBatch(rawtopiccommon.ServerMessageMetadata{
		Status: rawydb.StatusInternalError,
	}, batch)

	xtest.WaitChannelClosed(t, errorReceived)
	require.Equal(t, []int{0}, messageSender.GetFreedBuffer())
}

// Note: CommitMessage processing has been moved to streamListener
// and is no longer handled by PartitionWorker

// =============================================================================
// IMPLEMENTATION TESTS - Test internal behavior and edge cases
// =============================================================================

func TestPartitionWorkerImpl_QueueClosureHandling(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	var stoppedSessionID atomic.Int64
	var stoppedErr atomic.Pointer[error]
	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedSessionID.Store(sessionID.ToInt64())
		stoppedErr.Store(&err)
		// Signal that error was received
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	worker.Start(ctx)

	// Close the worker immediately to trigger queue closure
	err := worker.Close(ctx, nil)
	require.NoError(t, err)

	// Wait for error handling using channel instead of Eventually
	xtest.WaitChannelClosed(t, errorReceived)

	// Verify error propagation through public callback
	require.Equal(t, int64(123), stoppedSessionID.Load())
	errPtr := stoppedErr.Load()
	require.NotNil(t, errPtr)
	if *errPtr != nil {
		// When Close() is called, there's a race between queue closure and context cancellation.
		// Both are valid shutdown reasons, so accept either one.
		isQueueClosed := xerrors.Is(*errPtr, errPartitionQueueClosed)
		isContextCanceled := strings.Contains((*errPtr).Error(), "partition worker message queue context error") &&
			strings.Contains((*errPtr).Error(), "context canceled")
		require.True(t, isQueueClosed || isContextCanceled,
			"Expected either queue closure or context cancellation error, got: %v", *errPtr)
	}
}

func TestPartitionWorkerImpl_ContextCancellation(t *testing.T) {
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	var stoppedSessionID atomic.Int64
	var stoppedErr atomic.Pointer[error]
	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedSessionID.Store(sessionID.ToInt64())
		stoppedErr.Store(&err)
		// Signal that error was received
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	// Create a context that we can cancel
	ctx, cancel := context.WithCancel(context.Background())
	worker.Start(ctx)

	// Cancel the context to trigger graceful shutdown
	cancel()

	// Wait for error handling using channel instead of Eventually
	xtest.WaitChannelClosed(t, errorReceived)

	// Verify graceful shutdown (proper reason provided)
	require.Equal(t, int64(123), stoppedSessionID.Load())
	errPtr := stoppedErr.Load()
	require.NotNil(t, errPtr)
	require.NotNil(t, *errPtr) // Graceful shutdown should have meaningful reason
	require.Contains(t, (*errPtr).Error(), "graceful shutdown PartitionWorker")
}

// Requirement 3: queued messages must not reach the handler after session cancellation.
func TestPartitionWorkerImpl_ContextCancellationWithQueuedBatch(t *testing.T) {
	ctx, cancel := context.WithCancel(xtest.Context(t))
	defer cancel()

	handler := NewMockEventHandler(gomock.NewController(t))
	handler.EXPECT().OnReadMessages(gomock.Any(), gomock.Any()).Times(0)

	worker := NewPartitionWorker(
		123,
		createTestPartitionSession(),
		newMockMessageSender(),
		handler,
		func(rawtopicreader.PartitionSessionID, error) {},
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)
	worker.AddMessagesBatch(
		rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		createTestBatch(t, worker.partitionSession),
	)

	cancel()
	worker.receiveMessagesLoop(ctx)
}

func TestPartitionWorkerImpl_PanicRecovery(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	var stoppedSessionID atomic.Int64
	var stoppedErr atomic.Pointer[error]
	errorReceived := make(empty.Chan, 1)
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedSessionID.Store(sessionID.ToInt64())
		stoppedErr.Store(&err)
		// Signal that error was received
		select {
		case errorReceived <- empty.Struct{}:
		default:
		}
	}

	worker := NewPartitionWorker(
		session.StreamPartitionSessionID,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	// Set up mock to panic
	mockHandler.EXPECT().
		OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(ctx context.Context, event *PublicEventStartPartitionSession) error {
			panic("test panic")
		})

	worker.Start(ctx)
	defer func() {
		err := worker.Close(ctx, nil)
		require.NoError(t, err)
	}()

	// Send start partition request that will cause panic
	startReq := createTestStartPartitionRequest()
	worker.AddRawServerMessage(worker.partitionSession, startReq)

	// Wait for error handling using channel instead of Eventually
	xtest.WaitChannelClosed(t, errorReceived)

	// Verify panic recovery
	require.Equal(t, session.StreamPartitionSessionID.ToInt64(), stoppedSessionID.Load())
	errPtr := stoppedErr.Load()
	require.NotNil(t, errPtr)
	require.Contains(t, (*errPtr).Error(), "partition worker panic")
}

func TestPartitionWorkerImpl_MessageTypeHandling(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	defer ctrl.Finish()

	session := createTestPartitionSession()
	messageSender := newSyncMessageSender()
	mockHandler := NewMockEventHandler(ctrl)

	var stoppedErr error
	onStopped := func(sessionID rawtopicreader.PartitionSessionID, err error) {
		stoppedErr = err
	}

	worker := NewPartitionWorker(
		123,
		session,
		messageSender,
		mockHandler,
		onStopped,
		&trace.Topic{},
		"test-listener",
		trace.TopicReaderInfo{Listener: true},
	)

	worker.Start(ctx)
	defer func() {
		err := worker.Close(ctx, nil)
		require.NoError(t, err)
	}()

	// Send empty unified message (should be ignored)
	worker.AddUnifiedMessage(unifiedMessage{})

	// Give some time for processing
	time.Sleep(10 * time.Millisecond)

	// Verify no error occurred
	require.Nil(t, stoppedErr)
}
