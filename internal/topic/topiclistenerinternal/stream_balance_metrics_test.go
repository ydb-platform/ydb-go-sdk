package topiclistenerinternal

import (
	"errors"
	"testing"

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

func TestStreamListenerBalance(t *testing.T) {
	e := fixenv.New(t)
	ctx := sf.Context(e)
	listener := StreamListener(e)
	reader := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "reader", Listener: true}
	listener.cfg = &StreamListenerConfig{Decoders: topicreadercommon.NewMultiDecoder(), TopicReaderInfo: reader}
	changes := make(chan trace.TopicReaderBalanceInfo, 8)
	listener.tracer = &trace.Topic{
		OnReaderBalanceChanged: func(info trace.TopicReaderBalanceInfo) {
			changes <- info
		},
	}
	change := func(messages, bytes int64) trace.TopicReaderBalanceInfo {
		return trace.TopicReaderBalanceInfo{Reader: reader, BufferedMessages: messages, CreditBytes: bytes}
	}
	session := PartitionSession(e)
	listener.createWorkerForPartition(session)
	EventHandlerMock(e).EXPECT().OnReadMessages(gomock.Any(), gomock.Any()).Return(nil)
	StreamMock(e).EXPECT().Send(&rawtopicreader.ReadRequest{BytesSize: 17}).Return(nil)
	StreamMock(e).EXPECT().Send(&rawtopicreader.ReadRequest{BytesSize: 50}).Return(nil)
	received := StreamMock(e).EXPECT().Recv().Return(listenerMetricResponse(session, 50), nil)
	StreamMock(e).EXPECT().Recv().After(received.Call).DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
		<-listener.background.Context().Done()

		return nil, errors.New("stream closed")
	})

	listener.background.Start("balance test send loop", listener.sendMessagesLoop)
	listener.sendMessage(&rawtopicreader.ReadRequest{BytesSize: 17})
	require.Equal(t, change(0, 17), xtest.Receive(t, changes, "requested credit"))
	listener.background.Start("balance test receive loop", listener.receiveMessagesLoop)
	require.Equal(t, change(0, -50), xtest.Receive(t, changes, "received bytes"))
	require.Equal(t, change(1, 0), xtest.Receive(t, changes, "buffered message"))
	require.Equal(t, change(-1, 0), xtest.Receive(t, changes, "handled message"))
	require.Equal(t, change(0, 50), xtest.Receive(t, changes, "released credit"))

	require.NoError(t, listener.Close(ctx, errors.New("test close")))
	require.Equal(t, change(0, -17), xtest.Receive(t, changes, "close"))
	listener.changeCreditBytes(1)
	require.Empty(t, changes)
}

func listenerMetricResponse(session *topicreadercommon.PartitionSession, bytesSize int) *rawtopicreader.ReadResponse {
	return &rawtopicreader.ReadResponse{
		ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
		BytesSize:             bytesSize,
		PartitionData: []rawtopicreader.PartitionData{{
			PartitionSessionID: session.StreamPartitionSessionID,
			Batches: []rawtopicreader.Batch{{
				Codec: rawtopiccommon.CodecRaw,
				MessageData: []rawtopicreader.MessageData{{
					Offset:           session.LastReceivedMessageOffset() + 1,
					Data:             []byte("message"),
					UncompressedSize: 7,
				}},
			}},
		}},
	}
}
