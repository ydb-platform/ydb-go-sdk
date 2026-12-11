package topicwriterinternal

import (
	"context"
	"errors"
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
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
		{Writer: identity, MessagesCount: 3, BytesSize: len(payload) + 2},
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

func TestWriterCounterEventsSkipPartitionWriters(t *testing.T) {
	w := newTestWriterStopped(func(cfg *WriterReconnectorConfig) {
		cfg.MultiMode = true
		cfg.Tracer = &trace.Topic{
			OnWriterAcceptedMessages: func(trace.TopicWriterAcceptedMessagesInfo) { t.Error("partition writer admission") },
			OnWriterWrittenMessages:  func(trace.TopicWriterWrittenMessagesInfo) { t.Error("partition writer ack") },
		}
	})
	w.firstConnectionHandled.Store(true)
	require.NoError(t, w.WriteInternal(xtest.Context(t), newTestMessagesWithContent(1)))
	require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))
}

func TestWriterSessionErrorEvents(t *testing.T) {
	sessionErr := xerrors.Transport(status.Error(codes.Canceled, "canceled by server"))
	for _, tt := range []struct {
		name    string
		fail    func(*testing.T, *testEnv)
		wantErr error
	}{
		{
			name:    "send",
			wantErr: sessionErr,
			fail: func(t *testing.T, e *testEnv) {
				e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicwriter.WriteRequest{})).Return(sessionErr)
				require.NoError(t, e.writer.Write(e.ctx, newTestMessages(1)))
			},
		},
		{
			name:    "receive",
			wantErr: sessionErr,
			fail: func(_ *testing.T, e *testEnv) {
				e.sendFromServerChannel <- sendFromServerResponse{err: sessionErr}
			},
		},
		{
			name:    "unexpected ack",
			wantErr: errAckUnexpectedMessage,
			fail: func(_ *testing.T, e *testEnv) {
				e.sendFromServer(&rawtopicwriter.WriteResult{Acks: []rawtopicwriter.WriteAck{{SeqNo: 99}}})
			},
		},
		{
			name:    "local request preparation",
			wantErr: errDiffetentTransactions,
			fail: func(t *testing.T, e *testEnv) {
				messages := newTestMessages(1, 2)
				messages[1].Tx = &struct{ tx.Transaction }{}
				require.NoError(t, e.writer.Write(e.ctx, messages))
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			var events []trace.TopicWriterSessionErrorInfo
			var policyErr error
			cfg := func(cfg *WriterReconnectorConfig) {
				cfg.Tracer = &trace.Topic{OnWriterSessionError: func(info trace.TopicWriterSessionErrorInfo) {
					events = append(events, info)
				}}
				cfg.RetrySettings.CheckError = func(args topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
					policyErr = args.Error

					return topic.PublicRetryDecisionStop
				}
			}
			e := newTestEnv(t, &testEnvOptions{writerOptions: []PublicWriterOption{cfg}})
			tt.fail(t, e)
			xtest.WaitChannelClosed(t, e.writer.background.Done())
			require.ErrorIs(t, policyErr, tt.wantErr)
			require.Equal(t, []trace.TopicWriterSessionErrorInfo{
				{Writer: e.writer.cfg.TopicWriterInfo, Error: policyErr},
			}, events)
		})
	}
}

func TestWriterSessionErrorEventsOnConnectionFailure(t *testing.T) {
	connectErr := xerrors.Retryable(errors.New("connect failed"))
	initErr := errors.New("init failed")
	for _, tc := range []struct {
		name       string
		connectErr error
		retry      bool
		close      bool
		want       []trace.TopicWriterSessionErrorInfo
	}{
		{
			name: "retry then stop", connectErr: connectErr, retry: true,
			want: []trace.TopicWriterSessionErrorInfo{{Retry: true, Error: connectErr}, {Error: initErr}},
		},
		{name: "close during backoff", connectErr: connectErr, close: true},
		{name: "local cancellation stop", connectErr: xerrors.WithStackTrace(context.Canceled)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			stream := NewMockRawTopicWriterStream(gomock.NewController(t))
			if tc.retry {
				stream.EXPECT().Endpoint().Return(nil)
				stream.EXPECT().Send(gomock.Any()).Return(nil)
				stream.EXPECT().Recv().Return(nil, initErr)
				stream.EXPECT().CloseSend().Return(nil)
			}
			var events []trace.TopicWriterSessionErrorInfo
			attempts := 0
			connect := func(context.Context, *trace.Topic) (RawTopicWriterStream, error) {
				attempts++
				if attempts == 1 {
					return nil, tc.connectErr
				}

				return stream, nil
			}
			w := newTestWriterStopped(WithClock(clock), WithConnectFunc(connect), func(cfg *WriterReconnectorConfig) {
				cfg.Tracer = &trace.Topic{OnWriterSessionError: func(info trace.TopicWriterSessionErrorInfo) {
					info.Writer = trace.TopicWriterInfo{}
					events = append(events, info)
				}}
			})
			ctx := xtest.Context(t)
			w.start()
			switch {
			case tc.retry:
				require.NoError(t, clock.BlockUntilContext(ctx, 1))
				clock.Advance(time.Minute)
				require.ErrorIs(t, w.WaitInit(ctx), initErr)
				require.Equal(t, 2, attempts)
			case tc.close:
				require.NoError(t, clock.BlockUntilContext(ctx, 1))
				require.NoError(t, w.Close(ctx))
				require.Equal(t, 1, attempts)
			default:
				require.ErrorIs(t, w.WaitInit(ctx), context.Canceled)
				require.Equal(t, 1, attempts)
			}
			require.Equal(t, tc.want, events)
		})
	}
}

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
	sendErr := errors.New("second chunk failed")
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(rawtopicwriter.ClientMessage) error {
		clock.Advance(3 * time.Second)

		return nil
	})
	stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(rawtopicwriter.ClientMessage) error {
		clock.Advance(4 * time.Second)

		return sendErr
	})
	err = sendMessagesToStream(&w.cfg.WritersCommonConfig, stream, rawtopiccommon.CodecGzip, messages)
	require.ErrorIs(t, err, sendErr)
	processed := trace.TopicWriterMessageProcessedInfo{
		Writer: w.cfg.TopicWriterInfo, Codec: rawtopiccommon.CodecGzip.ToInt32(), Duration: 2 * time.Second,
	}
	require.Equal(t, []trace.TopicWriterMessageProcessedInfo{processed, processed, processed}, processing)

	clock.Advance(time.Second)
	w.queue.ResetSentProgress()
	messages, err = w.queue.GetMessagesForSend(ctx)
	require.NoError(t, err)
	stream.EXPECT().Send(gomock.Any()).Return(nil).Times(3)
	require.NoError(t, sendMessagesToStream(&w.cfg.WritersCommonConfig, stream, rawtopiccommon.CodecGzip, messages))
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
