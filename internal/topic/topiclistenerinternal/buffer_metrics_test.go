package topiclistenerinternal

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestListenerBufferMergedDeliveredRevokedAndDrained(t *testing.T) {
	session := createTestPartitionSession()
	handler := NewMockEventHandler(gomock.NewController(t))
	worker := NewPartitionWorker(session.StreamPartitionSessionID, session, newMockMessageSender(), handler,
		nil, &trace.Topic{}, "listener", trace.TopicReaderInfo{Listener: true})
	var buffered int64
	worker.bufferMessages = topicreadercommon.NewStreamGauge(func(value int64) {
		buffered = value
		require.GreaterOrEqual(t, buffered, int64(0))
	})
	add := func(status rawydb.StatusCode) {
		worker.AddMessagesBatch(rawtopiccommon.ServerMessageMetadata{Status: status}, createTestBatch(t, session))
	}
	process := func() error {
		t.Helper()
		msg, ok, err := worker.messageQueue.Receive(t.Context())
		require.NoError(t, err)
		require.True(t, ok)

		return worker.processUnifiedMessage(t.Context(), msg)
	}
	handler.EXPECT().OnReadMessages(gomock.Any(), gomock.Any()).DoAndReturn(
		func(_ context.Context, event *PublicReadMessages) error {
			require.EqualValues(t, 1, buffered)
			require.Len(t, event.Batch.Messages, 2)
			event.Batch.Messages = nil

			return nil
		},
	)
	add(rawydb.StatusSuccess)
	add(rawydb.StatusSuccess)
	add(rawydb.StatusInternalError)
	require.EqualValues(t, 3, buffered)
	require.NoError(t, process())
	require.Error(t, process())
	require.Zero(t, buffered)

	session.Close()
	add(rawydb.StatusSuccess)
	require.EqualValues(t, 1, buffered)
	require.NoError(t, process())
	require.Zero(t, buffered)

	add(rawydb.StatusSuccess)
	add(rawydb.StatusSuccess)
	worker.closeQueueAndFreeBufferedBatchCredits()
	require.Zero(t, buffered)
	add(rawydb.StatusSuccess)
	require.Zero(t, buffered)
}
