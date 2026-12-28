package topicreaderinternal

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicStreamReaderBalance(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	readerInfo := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "orders"}
	e.reader.cfg.TopicReaderInfo = readerInfo
	changes := make(chan trace.TopicReaderBalanceInfo, 8)
	e.reader.cfg.Trace = &trace.Topic{
		OnReaderBalanceChanged: func(info trace.TopicReaderBalanceInfo) {
			if info.BufferedMessages > 0 {
				e.reader.batcher.m.WithLock(func() {
					assert.Empty(t, e.reader.batcher.messages, "reserved after the batch became readable")
				})
			}
			changes <- info
		},
	}
	change := func(messages, bytes int64) trace.TopicReaderBalanceInfo {
		return trace.TopicReaderBalanceInfo{Reader: readerInfo, BufferedMessages: messages, CreditBytes: bytes}
	}
	e.stream.EXPECT().Send(&rawtopicreader.ReadRequest{BytesSize: 50}).Return(nil)
	e.Start()
	require.Equal(t, change(0, e.initialBufferSizeBytes), xtest.Receive(t, changes, "initial credit"))

	reader := newMetricsReader(&e)
	read := make(chan error, 1)
	go func() {
		_, err := reader.ReadMessageBatch(e.ctx)
		read <- err
	}()
	e.SendFromServer(readerMetricResponse(&e, 50))
	require.Equal(t, change(0, -50), xtest.Receive(t, changes, "received bytes"))
	require.Equal(t, change(1, 0), xtest.Receive(t, changes, "buffered message"))
	require.NoError(t, xtest.Receive(t, read, "read batch"))
	require.Equal(t, change(-1, 0), xtest.Receive(t, changes, "delivered message"))
	require.Equal(t, change(0, 50), xtest.Receive(t, changes, "released credit"))

	require.NoError(t, e.reader.onReadResponse(readerMetricResponse(&e, 30)))
	require.Equal(t, change(0, -30), xtest.Receive(t, changes, "unread bytes"))
	require.Equal(t, change(1, 0), xtest.Receive(t, changes, "unread message"))
	require.NoError(t, e.reader.CloseWithError(e.ctx, errors.New("close with unread data")))
	require.Equal(t, change(-1, 30-e.initialBufferSizeBytes), xtest.Receive(t, changes, "close"))

	e.reader.changeBalance(1, 0)
	require.Empty(t, changes)
}

func TestTopicStreamReaderBalanceReleasesRejectedBatch(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	var buffered []int64
	e.reader.cfg.Trace = &trace.Topic{
		OnReaderBalanceChanged: func(info trace.TopicReaderBalanceInfo) {
			if info.BufferedMessages == 0 {
				return
			}
			buffered = append(buffered, info.BufferedMessages)
			if info.BufferedMessages > 0 {
				require.NoError(t, e.reader.batcher.Close(errors.New("closed during reserve")))
			}
		},
	}

	require.Error(t, e.reader.onReadResponse(readerMetricResponse(&e, 50)))
	require.Equal(t, []int64{1, -1}, buffered)
}

func readerMetricResponse(e *streamEnv, bytesSize int) *rawtopicreader.ReadResponse {
	return &rawtopicreader.ReadResponse{
		BytesSize: bytesSize,
		PartitionData: []rawtopicreader.PartitionData{{
			PartitionSessionID: e.partitionSessionID,
			Batches: []rawtopicreader.Batch{{
				Codec: rawtopiccommon.CodecRaw,
				MessageData: []rawtopicreader.MessageData{{
					Offset:           e.partitionSession.LastReceivedMessageOffset() + 1,
					Data:             []byte("message"),
					UncompressedSize: 7,
				}},
			}},
		}},
	}
}
