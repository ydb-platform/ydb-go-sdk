package topicwriterinternal

import (
	"context"
	"errors"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/iotest"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestWriterCounterEventsAdmissionAndAck(t *testing.T) {
	identity := trace.TopicWriterInfo{Topic: "orders", WriterName: "billing"}
	var (
		w        *WriterReconnector
		accepted []trace.TopicWriterAcceptedMessagesInfo
		written  []trace.TopicWriterWrittenMessagesInfo
	)
	w = newTestWriterStopped(
		WithTopic(identity.Topic),
		WithCodec(rawtopiccommon.CodecGzip),
		WithMaxQueueLen(4),
		WithErrOnQueueFull(true),
		func(cfg *WriterReconnectorConfig) {
			cfg.WriterName = identity.WriterName
			cfg.Tracer = &trace.Topic{
				OnWriterAcceptedMessages: func(info trace.TopicWriterAcceptedMessagesInfo) {
					require.True(t, w.m.TryLock())
					w.m.Unlock()
					accepted = append(accepted, info)
				},
				OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) {
					require.True(t, w.queue.m.TryLock())
					w.queue.m.Unlock()
					written = append(written, info)
				},
			}
		},
	)
	w.firstConnectionHandled.Store(true)
	ctx := xtest.Context(t)
	const payload = "aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa"
	require.NoError(t, w.Write(ctx, []PublicMessage{
		{SeqNo: 1, Data: strings.NewReader(payload), Metadata: map[string][]byte{"key": []byte("value")}},
		{SeqNo: 2, Data: strings.NewReader("ab")},
		{SeqNo: 3},
	}))
	require.NoError(t, w.Write(ctx, nil))
	readErr := errors.New("cannot read payload")
	require.ErrorIs(t, w.Write(ctx, []PublicMessage{{SeqNo: 4, Data: iotest.ErrReader(readErr)}}), readErr)
	require.ErrorIs(t, w.Write(ctx, newTestMessages(3)), errAddUnorderedMessages)
	require.NoError(t, w.Write(ctx, newTestMessages(4)))
	require.ErrorIs(t, w.Write(ctx, newTestMessages(5)), ErrPublicQueueIsFull)

	for range 2 {
		messages, err := w.queue.GetMessagesForSend(ctx)
		require.NoError(t, err)
		require.Len(t, messages, 4)
		w.queue.ResetSentProgress()
	}
	require.Equal(t, []trace.TopicWriterAcceptedMessagesInfo{
		{Writer: identity, MessagesCount: 3, BytesSize: int64(len(payload) + 2)},
		{Writer: identity, MessagesCount: 1},
	}, accepted)
	require.ErrorIs(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{
		{SeqNo: 1, MessageWriteStatus: rawtopicwriter.MessageWriteStatus{Type: rawtopicwriter.WriteStatusTypeWritten}},
		{SeqNo: 2, MessageWriteStatus: rawtopicwriter.MessageWriteStatus{Type: rawtopicwriter.WriteStatusTypeSkipped}},
		{SeqNo: 3, MessageWriteStatus: rawtopicwriter.MessageWriteStatus{Type: rawtopicwriter.WriteStatusTypeWrittenInTx}},
		{SeqNo: 99},
	}), errAckUnexpectedMessage)
	require.ErrorIs(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}), errAckUnexpectedMessage)
	require.NoError(t, w.close(ctx, io.EOF))
	require.Equal(t, []trace.TopicWriterWrittenMessagesInfo{{Writer: identity, MessagesCount: 3}}, written)
}

func TestWriterAcceptedBytesExceedMaxInt32(t *testing.T) {
	const (
		messageSize  = 50 << 20
		messageCount = 42
	)
	var acceptedBytes int64
	w := newTestWriterStopped(WithTrace(&trace.Topic{
		OnWriterAcceptedMessages: func(info trace.TopicWriterAcceptedMessagesInfo) {
			acceptedBytes += info.BytesSize
		},
	}))
	w.firstConnectionHandled.Store(true)

	// A compressed batch can occupy little queue space while its uncompressed payload exceeds 2 GiB.
	messages := make([]messageWithDataContent, messageCount)
	for i := range messages {
		messages[i].SeqNo = int64(i + 1)
		messages[i].BufUncompressedSize = messageSize
	}
	require.NoError(t, w.WriteInternal(xtest.Context(t), messages))
	require.Equal(t, int64(messageCount)*messageSize, acceptedBytes)
}

func TestWriterCounterEventsAdmissionBeforeSyncAck(t *testing.T) {
	ctx, cancel := context.WithCancel(xtest.Context(t))
	defer cancel()
	var accepted, written int
	w := newTestWriterStopped(WithWaitAckOnWrite(true), func(cfg *WriterReconnectorConfig) {
		cfg.Tracer = &trace.Topic{
			OnWriterAcceptedMessages: func(info trace.TopicWriterAcceptedMessagesInfo) {
				accepted += info.MessagesCount
				cancel()
			},
			OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) { written += info.MessagesCount },
		}
	})
	w.firstConnectionHandled.Store(true)
	err := w.Write(ctx, newTestMessages(1))
	require.ErrorIs(t, err, context.Canceled)
	require.ErrorIs(t, err, ErrPublicMessagesPutToInternalQueueBeforeError)
	require.ErrorIs(t, w.Write(ctx, newTestMessages(2)), context.Canceled)
	require.Equal(t, 1, accepted)
	require.Zero(t, written)
	require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))
	require.Equal(t, 1, written)
}

func TestWriterCounterEventsSkipDirectAndMultiWriters(t *testing.T) {
	for _, tc := range []struct {
		name string
		mode PublicWriterOption
	}{
		{"direct writer", WithDirectWrite(true)},
		{"multiwriter", func(cfg *WriterReconnectorConfig) { cfg.MultiMode = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			w := newTestWriterStopped(tc.mode, WithTrace(&trace.Topic{
				OnWriterAcceptedMessages: func(trace.TopicWriterAcceptedMessagesInfo) { t.Error("unexpected admission event") },
				OnWriterWrittenMessages:  func(trace.TopicWriterWrittenMessagesInfo) { t.Error("unexpected ack event") },
			}))
			w.firstConnectionHandled.Store(true)
			require.NoError(t, w.WriteInternal(xtest.Context(t), newTestMessagesWithContent(1)))
			require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))
		})
	}
}

func TestWriterCloseReturnsWhileAcknowledgementMetricIsRecording(t *testing.T) {
	recording, release := make(empty.Chan), make(empty.Chan)
	var written atomic.Int64
	ctx, cancel := context.WithCancel(xtest.Context(t))
	defer cancel()
	finishMetric := sync.OnceFunc(func() { close(release) })
	t.Cleanup(finishMetric)
	w := newTestWriterStopped(WithTrace(&trace.Topic{
		OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) {
			close(recording)
			<-release
			written.Add(int64(info.MessagesCount))
		},
	}))
	w.firstConnectionHandled.Store(true)
	require.NoError(t, w.Write(ctx, newTestMessages(1)))
	acked := make(chan error, 1)
	go func() { acked <- w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}) }()
	xtest.WaitChannelClosed(t, recording)

	go func() {
		<-w.queue.closedChan
		cancel()
	}()
	require.NoError(t, w.Close(ctx))
	finishMetric()
	require.NoError(t, waitQueueResult(t, acked))
	require.Equal(t, int64(1), written.Load())
}
