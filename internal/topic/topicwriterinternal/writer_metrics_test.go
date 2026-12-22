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
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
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

func TestWriterCounterEventsSkipPartitionWriters(t *testing.T) {
	w := newTestWriterStopped(func(cfg *WriterReconnectorConfig) {
		cfg.MultiMode = true
		cfg.Tracer = &trace.Topic{
			OnWriterAcceptedMessages: func(trace.TopicWriterAcceptedMessagesInfo) { t.Error("partition writer admission") },
			OnWriterWrittenMessages:  func(trace.TopicWriterWrittenMessagesInfo) { t.Error("partition writer ack") },
			OnWriterSessionError:     func(trace.TopicWriterSessionErrorInfo) { t.Error("partition writer session error") },
		}
	})
	w.firstConnectionHandled.Store(true)
	ctx := xtest.Context(t)
	require.NoError(t, w.WriteInternal(ctx, newTestMessagesWithContent(1)))
	require.NoError(t, w.queue.AcksReceived([]rawtopicwriter.WriteAck{{SeqNo: 1}}))
	failure := status.Error(codes.Unavailable, "partition session unavailable")
	w.reportReconnectDecision(ctx, true, failure, streamFailure{})
	w.reportReconnectDecision(ctx, false, failure, streamFailure{})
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

func TestWriterSessionErrorEvents(t *testing.T) {
	checkStop := func(name string, wantErr error, fail func(*testing.T, *testEnv)) {
		t.Run(name, func(t *testing.T) {
			var events []trace.TopicWriterSessionErrorInfo
			var policyErr error
			stop := func(cfg *WriterReconnectorConfig) {
				cfg.RetrySettings.CheckError = func(args topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
					policyErr = args.Error

					return topic.PublicRetryDecisionStop
				}
			}
			e := newTestEnv(t, &testEnvOptions{
				writerOptions: []PublicWriterOption{recordWriterSessionErrors(&events), stop},
			})
			fail(t, e)
			xtest.WaitChannelClosed(t, e.writer.background.Done())
			require.ErrorIs(t, e.writer.Write(e.ctx, newTestMessages(3)), wantErr)
			require.ErrorIs(t, policyErr, wantErr)
			require.Equal(t, []trace.TopicWriterSessionErrorInfo{
				{Writer: e.writer.cfg.writerInfo(), Error: policyErr},
			}, events)
		})
	}

	serverErr := xerrors.Transport(status.Error(codes.Canceled, "canceled by server"))
	checkStop("send", serverErr, func(t *testing.T, e *testEnv) {
		e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicwriter.WriteRequest{})).Return(serverErr)
		require.NoError(t, e.writer.Write(e.ctx, newTestMessages(1)))
	})
	checkStop("receive", serverErr, func(_ *testing.T, e *testEnv) {
		e.sendFromServerChannel <- sendFromServerResponse{err: serverErr}
	})
	checkStop("unexpected ack", errAckUnexpectedMessage, func(_ *testing.T, e *testEnv) {
		e.sendFromServer(&rawtopicwriter.WriteResult{Acks: []rawtopicwriter.WriteAck{{SeqNo: 99}}})
	})
	checkStop("local request preparation", errDiffetentTransactions, func(t *testing.T, e *testEnv) {
		messages := newTestMessages(1, 2)
		messages[1].Tx = &struct{ tx.Transaction }{}
		require.NoError(t, e.writer.Write(e.ctx, messages))
	})
}

func TestWriterSessionErrorsStopAtDriverShutdown(t *testing.T) {
	var events []trace.TopicWriterSessionErrorInfo
	closed := false
	w := newTestWriterStopped(recordWriterSessionErrors(&events), func(cfg *WriterReconnectorConfig) {
		cfg.DriverClosed = func() bool { return closed }
	})
	err := status.Error(codes.Unavailable, "session failed")
	w.reportReconnectDecision(t.Context(), true, err, streamFailure{})

	closed = true
	w.reportReconnectDecision(t.Context(), true, err, streamFailure{})
	w.reportReconnectDecision(t.Context(), false, err, streamFailure{})

	require.Equal(t, []trace.TopicWriterSessionErrorInfo{{Writer: w.cfg.writerInfo(), Retry: true, Error: err}}, events)
}

func TestWriterShutdownSkipsSessionError(t *testing.T) {
	for _, tc := range []struct {
		name         string
		err          error
		closeBackoff bool
	}{
		{"close during backoff", xerrors.Retryable(errors.New("connect failed")), true},
		{"local cancellation", xerrors.WithStackTrace(context.Canceled), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			clock := clockwork.NewFakeClock()
			var attempts int
			var events []trace.TopicWriterSessionErrorInfo
			w := newTestWriterStopped(WithClock(clock), recordWriterSessionErrors(&events),
				WithConnectFunc(func(context.Context, *trace.Topic) (RawTopicWriterStream, error) {
					attempts++

					return nil, tc.err
				}))
			ctx := xtest.Context(t)
			w.start()
			if tc.closeBackoff {
				require.NoError(t, clock.BlockUntilContext(ctx, 1))
				require.NoError(t, w.Close(ctx))
			} else {
				require.ErrorIs(t, w.WaitInit(ctx), context.Canceled)
			}
			require.Equal(t, 1, attempts)
			require.Empty(t, events)
		})
	}
}

func TestWriterCloseReportsSessionErrorsWhileDraining(t *testing.T) {
	ctx := xtest.Context(t)
	clock := clockwork.NewFakeClock()
	retryErr := xerrors.Retryable(errors.New("temporarily unavailable"))
	stopErr := errors.New("terminal session error")
	attempts := 0
	var events []trace.TopicWriterSessionErrorInfo
	w := newTestWriterStopped(
		WithClock(clock),
		WithConnectFunc(func(context.Context, *trace.Topic) (RawTopicWriterStream, error) {
			attempts++
			if attempts == 1 {
				return nil, retryErr
			}

			return nil, stopErr
		}),
		recordWriterSessionErrors(&events),
	)
	w.firstConnectionHandled.Store(true)
	require.NoError(t, w.Write(ctx, newTestMessages(1)))
	w.start()
	require.NoError(t, clock.BlockUntilContext(ctx, 1))

	closeCtx := &queueWaitContext{Context: ctx, waiting: make(empty.Chan, 1)}
	closed := make(chan error, 1)
	go func() { closed <- w.Close(closeCtx) }()
	requireQueueWaitStarted(t, closeCtx)
	clock.Advance(time.Minute)

	require.ErrorIs(t, waitQueueResult(t, closed), stopErr)
	require.Equal(t, []trace.TopicWriterSessionErrorInfo{
		{Writer: w.cfg.writerInfo(), Retry: true, Error: retryErr},
		{Writer: w.cfg.writerInfo(), Error: stopErr},
	}, events)
}

func TestWriterStoppedAfterConnectTimeoutSkipsSessionError(t *testing.T) {
	var policyErr error
	var events []trace.TopicWriterSessionErrorInfo
	w := newTestWriterStopped(
		WithConnectFunc(func(context.Context, *trace.Topic) (RawTopicWriterStream, error) {
			return nil, errConnTimeout
		}),
		recordWriterSessionErrors(&events),
		func(cfg *WriterReconnectorConfig) {
			cfg.RetrySettings.CheckError = func(args topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
				policyErr = args.Error

				return topic.PublicRetryDecisionStop
			}
		},
	)
	w.start()

	require.ErrorIs(t, w.WaitInit(xtest.Context(t)), errConnTimeout)
	require.Equal(t, errConnTimeout, policyErr)
	require.Empty(t, events)
}

func TestWriterReportsInitEOFWhenConnectTimeoutFollowsSend(t *testing.T) {
	var events []trace.TopicWriterSessionErrorInfo
	w := newTestWriterStopped(recordWriterSessionErrors(&events))
	w.reportReconnectDecision(t.Context(), false, xerrors.Transport(io.EOF), streamFailure{
		connectTimedOut: true,
	})

	require.Len(t, events, 1)
	require.ErrorIs(t, events[0].Error, io.EOF)
}

func TestWriterReportsRPCCancellationWhenConnectTimeoutFollows(t *testing.T) {
	var events []trace.TopicWriterSessionErrorInfo
	w := newTestWriterStopped(recordWriterSessionErrors(&events))
	w.reportReconnectDecision(t.Context(), true, context.Canceled, streamFailure{
		connectTimedOut: true,
		observedError:   conn.RPCError{Err: context.Canceled, ContextCause: context.Canceled},
	})

	require.Len(t, events, 1)
	require.True(t, events[0].Retry)
	require.ErrorIs(t, events[0].Error, context.Canceled)
}

func TestWriterReportsServerFailureWhenInitSendTimesOut(t *testing.T) {
	var events []trace.TopicWriterSessionErrorInfo
	w := newTestWriterStopped(recordWriterSessionErrors(&events))
	serverErr := status.Error(codes.PermissionDenied, "server denied StreamWrite")
	sendErr := xerrors.Transport(status.Error(codes.Canceled, "local init send cancellation"))
	w.reportReconnectDecision(t.Context(), false, sendErr, streamFailure{
		connectTimedOut:  true,
		initSendTimedOut: true,
		observedError:    conn.RPCError{Err: serverErr},
	})

	require.Len(t, events, 1)
	require.ErrorIs(t, events[0].Error, serverErr)
}

func TestWriterWithoutSessionErrorHookSkipsTimeoutClassification(t *testing.T) {
	w := newTestWriterStopped()
	ctx := xtest.Context(t)
	err := errors.Join(context.Canceled, xerrors.Transport(status.Error(codes.Canceled, "init canceled")))
	allocs := testing.AllocsPerRun(100, func() {
		w.reportReconnectDecision(ctx, true, err, streamFailure{connectTimedOut: true, initSendTimedOut: true})
	})
	require.Zero(t, allocs, "timeout classification allocated without a subscriber")
}
