package topiclistenerinternal

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamListenerCommitMetrics(t *testing.T) {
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
				commitSent <- msg.(*rawtopicreader.CommitOffsetRequest)

				return listener.onCommitResponse(listenerMetricCommitResponse(session, 5))
			})

		event := NewPublicReadMessages(session.ToPublic(), batch, listener)
		event.Confirm()
		request := xtest.Receive(t, commitSent, "listener commit request")
		require.Equal(t, rawtopiccommon.NewOffset(0), request.CommitOffsets[0].Offsets[0].Start)
		require.Equal(t, rawtopiccommon.NewOffset(5), request.CommitOffsets[0].Offsets[0].End)
		require.Equal(t, int64(5), xtest.Receive(t, queued, "queued commit"))
		require.Equal(t, int64(5), xtest.Receive(t, acknowledged, "acknowledged commit"))
		require.Equal(t, int64(5), xtest.Receive(t, notifications, "commit notification"))
		require.NoError(t, listener.onCommitResponse(listenerMetricCommitResponse(session, 5)))
		require.Zero(t, xtest.Receive(t, notifications, "duplicate notification"))
		require.NoError(t, listener.onCommitResponse(listenerMetricCommitResponse(session, 4)))
		require.Zero(t, xtest.Receive(t, notifications, "stale notification"))
		event.Confirm()
		require.NoError(t, listener.Close(ctx, errors.New("test close")))
		lateBatch := listenerMetricCommitBatch(t, listener.cfg.Decoders, session, 5)
		NewPublicReadMessages(session.ToPublic(), lateBatch, listener).Confirm()
		require.Empty(t, queued)
		require.Empty(t, acknowledged)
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
			DoAndReturn(func(rawtopicreader.ClientMessage) error {
				return listener.onCommitResponse(listenerMetricCommitResponse(session, 5))
			})

		require.NoError(t, NewPublicReadMessages(session.ToPublic(), batch, listener).ConfirmWithAck(ctx))
		require.Equal(t, int64(5), xtest.Receive(t, queued, "queued commit"))
		require.Equal(t, int64(5), xtest.Receive(t, acknowledged, "acknowledged commit"))
		require.Equal(t, int64(5), xtest.Receive(t, notifications, "commit notification"))
		require.NoError(t, listener.Close(ctx, errors.New("test close")))
		lateBatch := listenerMetricCommitBatch(t, listener.cfg.Decoders, session, 5)
		lateEvent := NewPublicReadMessages(session.ToPublic(), lateBatch, listener)
		require.ErrorIs(t, lateEvent.ConfirmWithAck(ctx), topicreadercommon.ErrPublicCommitSessionToExpiredSession)
		require.Empty(t, queued)
		require.Empty(t, acknowledged)
	})
}

func setupListenerCommitMetrics(
	t *testing.T,
	listener *streamListener,
) (queued, acknowledged, notifications chan int64) {
	t.Helper()

	t.Cleanup(func() {
		_ = listener.Close(context.Background(), errors.New("test cleanup"))
	})
	reader := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "reader", Listener: true}
	listener.cfg = &StreamListenerConfig{Decoders: topicreadercommon.NewMultiDecoder(), TopicReaderInfo: reader}
	queued = make(chan int64, 4)
	acknowledged = make(chan int64, 4)
	notifications = make(chan int64, 8)
	listener.tracer = &trace.Topic{
		OnReaderCommitQueued: func(info trace.TopicReaderMessagesInfo) {
			assert.Equal(t, reader, info.Reader)
			queued <- int64(info.MessagesCount)
		},
		OnReaderCommittedNotify: func(info trace.TopicReaderCommittedNotifyInfo) {
			assert.Equal(t, reader, info.Reader)
			notifications <- info.MessagesCount
			if info.MessagesCount > 0 {
				acknowledged <- info.MessagesCount
			}
		},
	}

	return queued, acknowledged, notifications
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
	xtest.WaitChannelClosed(t, startSent)

	session, err := listener.sessions.Get(sessionID)
	require.NoError(t, err)

	return session
}

func listenerMetricCommitResponse(
	session *topicreadercommon.PartitionSession,
	offset int64,
) *rawtopicreader.CommitOffsetResponse {
	return &rawtopicreader.CommitOffsetResponse{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
			PartitionSessionID: session.StreamPartitionSessionID,
			CommittedOffset:    rawtopiccommon.NewOffset(offset),
		}},
	}
}
