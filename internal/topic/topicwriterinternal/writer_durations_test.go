package topicwriterinternal

import (
	"errors"
	"testing"
	"testing/iotest"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestWriterDurationEventsSendAndAck(t *testing.T) {
	var (
		w          *WriterReconnector
		processing []trace.TopicWriterMessageProcessedInfo
		acks       []time.Duration
	)
	clock := clockwork.NewFakeClock()
	w = newTestWriterStopped(WithAutoCodec(), WithClock(clock), func(cfg *WriterReconnectorConfig) {
		cfg.Tracer = &trace.Topic{
			OnWriterMessageProcessed: func(info trace.TopicWriterMessageProcessedInfo) {
				processing = append(processing, info)
			},
			OnWriterMessageAcknowledged: func(info trace.TopicWriterMessageAcknowledgedInfo) {
				require.True(t, w.queue.m.TryLock())
				w.queue.m.Unlock()
				acks = append(acks, info.Duration)
			},
		}
	})
	w.firstConnectionHandled.Store(true)
	w.cfg.maxBytesPerMessage = 1
	ctx := xtest.Context(t)
	require.NoError(t, w.Write(ctx, newTestMessages(1, 2, 3)))
	require.Empty(t, processing)
	clock.Advance(2 * time.Second)
	messages, err := w.queue.GetMessagesForSend(ctx)
	require.NoError(t, err)
	stream := NewMockRawTopicWriterStream(gomock.NewController(t))
	streamCfg := SingleStreamWriterConfig{
		WritersCommonConfig: w.cfg.WritersCommonConfig, stream: stream, queue: &w.queue,
	}
	sendErr := errors.New("second chunk failed")
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(rawtopicwriter.ClientMessage) error {
		clock.Advance(3 * time.Second)

		return nil
	})
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(rawtopicwriter.ClientMessage) error {
		clock.Advance(4 * time.Second)

		return sendErr
	})
	err = sendMessagesToStream(&streamCfg, rawtopiccommon.CodecGzip, messages)
	require.ErrorIs(t, err, sendErr)
	processed := trace.TopicWriterMessageProcessedInfo{
		Writer: w.queue.writer, Codec: rawtopiccommon.CodecGzip.ToInt32(), Duration: 2 * time.Second,
	}
	require.Equal(t, []trace.TopicWriterMessageProcessedInfo{processed, processed, processed}, processing)

	clock.Advance(time.Second)
	w.queue.ResetSentProgress()
	messages, err = w.queue.GetMessagesForSend(ctx)
	require.NoError(t, err)
	stream.EXPECT().Send(gomock.Any()).Return(nil).Times(3)
	require.NoError(t, sendMessagesToStream(&streamCfg, rawtopiccommon.CodecGzip, messages))
	clock.Advance(2 * time.Second)
	require.ErrorIs(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}, {SeqNo: 2}, {SeqNo: 99}}),
		errAckUnexpectedMessage)
	require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 3}}))
	require.Equal(t, []time.Duration{10 * time.Second, 7 * time.Second, 2 * time.Second}, acks)
	require.Len(t, processing, 3)
}

func TestWriterDurationEventsProcessingAtAdmission(t *testing.T) {
	for _, tc := range []struct {
		name     string
		codec    rawtopiccommon.Codec
		recorded bool
	}{
		{name: "gzip", codec: rawtopiccommon.CodecGzip, recorded: true},
		{name: "raw", codec: rawtopiccommon.CodecRaw},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var processing []trace.TopicWriterMessageProcessedInfo
			w := newTestWriterStopped(WithCodec(tc.codec), func(cfg *WriterReconnectorConfig) {
				cfg.Tracer = &trace.Topic{OnWriterMessageProcessed: func(info trace.TopicWriterMessageProcessedInfo) {
					require.Equal(t, tc.codec.ToInt32(), info.Codec)
					processing = append(processing, info)
				}}
			})
			w.firstConnectionHandled.Store(true)
			ctx := xtest.Context(t)
			readErr := errors.New("read error")
			require.ErrorIs(t, w.Write(ctx, []PublicMessage{{SeqNo: 1, Data: iotest.ErrReader(readErr)}}), readErr)
			require.NoError(t, w.Write(ctx, newTestMessages(2)))
			require.ErrorIs(t, w.Write(ctx, newTestMessages(2)), errAddUnorderedMessages)
			if !tc.recorded {
				require.Empty(t, processing)

				return
			}
			require.Len(t, processing, 3)
			require.ErrorIs(t, processing[0].Error, readErr)
			require.NoError(t, processing[1].Error)
			require.ErrorIs(t, processing[2].Error, errAddUnorderedMessages)
		})
	}
}

func TestWriterDurationEventsSkipDirectAndMultiWriters(t *testing.T) {
	identity := trace.TopicWriterInfo{Topic: "orders", WriterName: "billing"}
	for _, tc := range []struct {
		name   string
		mode   PublicWriterOption
		writer trace.TopicWriterInfo
		events int
	}{
		{"single writer", func(*WriterReconnectorConfig) {}, identity, 1},
		{"direct writer", WithDirectWrite(true), trace.TopicWriterInfo{}, 0},
		{"multiwriter", func(cfg *WriterReconnectorConfig) { cfg.MultiMode = true }, trace.TopicWriterInfo{}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var processed, acked int
			var compressed []trace.TopicWriterInfo
			w := newTestWriterStopped(WithTopic(identity.Topic), WithCodec(rawtopiccommon.CodecGzip), tc.mode,
				func(cfg *WriterReconnectorConfig) {
					cfg.WriterName = identity.WriterName
					cfg.Tracer = &trace.Topic{
						OnWriterMessageProcessed:    func(trace.TopicWriterMessageProcessedInfo) { processed++ },
						OnWriterMessageAcknowledged: func(trace.TopicWriterMessageAcknowledgedInfo) { acked++ },
						OnWriterCompressMessages: func(
							info trace.TopicWriterCompressMessagesStartInfo,
						) func(trace.TopicWriterCompressMessagesDoneInfo) {
							compressed = append(compressed, info.Writer)

							return nil
						},
					}
				})
			w.firstConnectionHandled.Store(true)
			ctx := xtest.Context(t)
			require.NoError(t, w.Write(ctx, newTestMessages(1)))
			messages, err := w.queue.GetMessagesForSend(ctx)
			require.NoError(t, err)
			stream := NewMockRawTopicWriterStream(gomock.NewController(t))
			stream.EXPECT().Send(gomock.Any()).Return(nil)
			streamCfg := SingleStreamWriterConfig{
				WritersCommonConfig: w.cfg.WritersCommonConfig, stream: stream, queue: &w.queue,
			}
			require.NoError(t, sendMessagesToStream(&streamCfg, rawtopiccommon.CodecGzip, messages))
			require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))

			require.Equal(t, []trace.TopicWriterInfo{tc.writer}, compressed)
			require.Equal(t, tc.events, processed)
			require.Equal(t, tc.events, acked)
		})
	}
}
