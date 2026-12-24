package topicreaderinternal

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamReaderReportsEachPartitionSessionOnce(t *testing.T) {
	for _, graceful := range []bool{true, false} {
		t.Run(map[bool]string{true: "graceful", false: "forced"}[graceful], func(t *testing.T) {
			var deltas []int
			reader, stream := newSessionMetricTestStream(t, &trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					deltas = append(deltas, info.Delta)
				},
			})

			const stopped, kept partitionSessionID = 1, 2
			for _, id := range []partitionSessionID{stopped, kept} {
				require.NoError(t, reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
					PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/test"},
				}))
			}
			require.Equal(t, []int{1, 1}, deltas)

			stop := &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: stopped, Graceful: graceful}
			require.NoError(t, reader.onStopPartitionSessionRequest(stop))
			if graceful {
				require.Equal(t, []int{1, 1}, deltas, "a graceful stop ends the session on local close")
				stream.EXPECT().Send(&rawtopicreader.StopPartitionSessionResponse{PartitionSessionID: stopped}).
					DoAndReturn(func(rawtopicreader.ClientMessage) error {
						require.Equal(t, []int{1, 1, -1}, deltas, "the session ends before acknowledgement")

						return nil
					})
			} else {
				require.Equal(t, []int{1, 1, -1}, deltas, "a forced stop ends the session on receipt")
			}
			require.NoError(t, reader.onStopPartitionSessionRequestFromBuffer(stop))
			require.Equal(t, []int{1, 1, -1}, deltas)

			require.NoError(t, reader.CloseWithError(t.Context(), errReaderClosed))
			require.Equal(t, []int{1, 1, -1, -1}, deltas, "closing the stream ends the kept session")
		})
	}
}

func TestReaderCloseWaitsForPartitionSessionUpdate(t *testing.T) {
	tracer := &trace.Topic{}
	stream, report := newStreamWithPausedSessionEnd(t, tracer)
	defer report.resume()
	r := &readerReconnector{streamVal: stream, initDone: true, tracer: tracer}
	r.initChannelsAndClock()
	reader := &Reader{reader: r}

	canceled, cancel := context.WithCancel(t.Context())
	defer cancel()
	firstClose := make(chan error, 1)
	go func() { firstClose <- reader.Close(canceled) }()
	xtest.WaitChannelClosed(t, report.started)
	cancel()
	require.ErrorIs(t, xtest.Receive(t, firstClose, "first Close with a pending session update"), context.Canceled)
	require.ErrorIs(t, reader.Close(canceled), context.Canceled)

	report.resume()
	require.NoError(t, reader.Close(t.Context()))
	select {
	case <-report.finished:
	default:
		t.Fatal("Close returned before reporting the end of the session")
	}
}

func TestReaderRepeatedCloseWithoutSessionMetrics(t *testing.T) {
	r := &readerReconnector{tracer: &trace.Topic{}, initDone: true}
	r.initChannelsAndClock()
	connecting := make(chan struct{})
	defer close(connecting)
	r.streamConnectionInProgress = connecting
	require.NoError(t, r.CloseWithError(t.Context(), errReaderClosed))

	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.NoError(t, (&Reader{reader: r}).Close(canceled))
}

func TestReaderCloseWaitsForLateReplacementStream(t *testing.T) {
	tracer := &trace.Topic{}
	oldStream, _ := newSessionMetricTestStream(t, &trace.Topic{})
	replacement, report := newStreamWithPausedSessionEnd(t, tracer)
	defer report.resume()
	connecting, connectionCanceled, returnStream := make(chan struct{}), make(chan struct{}), make(chan struct{})
	deliver := sync.OnceFunc(func() { close(returnStream) })
	defer deliver()
	r := &readerReconnector{
		streamVal: oldStream,
		initDone:  true,
		tracer:    tracer,
		readerConnect: func(ctx context.Context) (batchedStreamReader, error) {
			close(connecting)
			select {
			case <-ctx.Done():
				close(connectionCanceled)
			case <-t.Context().Done():
				return nil, t.Context().Err()
			}
			<-returnStream

			return replacement, nil
		},
		connectTimeout: value.InfiniteDuration,
	}
	r.initChannelsAndClock()
	r.background.Start("reconnector", r.reconnectionLoop)
	r.reconnectFromBadStream <- newReconnectRequest(oldStream, nil)
	xtest.WaitChannelClosed(t, connecting)

	reader := &Reader{reader: r}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, reader.Close(canceled), context.Canceled)
	xtest.WaitChannelClosed(t, connectionCanceled)

	deliver()
	xtest.WaitChannelClosed(t, report.started)
	require.ErrorIs(t, replacement.ctx.Err(), context.Canceled)

	// A successful Close waits for the late replacement's session end.
	ctx, cancelWait := context.WithCancel(t.Context())
	defer cancelWait()
	require.ErrorIs(t, reader.Close(waitContext{Context: ctx, beforeDone: cancelWait}), context.Canceled)
	report.resume()
	require.NoError(t, reader.Close(t.Context()))
}

func TestReaderReconnectWaitsForOldStreamSessionUpdate(t *testing.T) {
	tracer := &trace.Topic{}
	var oldStreamClosedForReconnect bool
	tracer.OnReaderClose = func(info trace.TopicReaderCloseStartInfo) func(trace.TopicReaderCloseDoneInfo) {
		return func(trace.TopicReaderCloseDoneInfo) {
			if errors.Is(info.CloseReason, errReconnect) {
				oldStreamClosedForReconnect = true
			}
		}
	}
	oldStream, report := newStreamWithPausedSessionEnd(t, tracer)
	defer report.resume()
	replacement, _ := newSessionMetricTestStream(t, &trace.Topic{})

	oldStreamClosed := make(chan error, 1)
	go func() { oldStreamClosed <- oldStream.CloseWithError(t.Context(), errors.New("stream lost")) }()
	xtest.WaitChannelClosed(t, report.started)

	var connections atomic.Int32
	r := &readerReconnector{
		streamVal: oldStream,
		initDone:  true,
		tracer:    tracer,
		readerConnect: func(context.Context) (batchedStreamReader, error) {
			connections.Add(1)

			return replacement, nil
		},
		connectTimeout: value.InfiniteDuration,
	}
	r.initChannelsAndClock()
	t.Cleanup(func() { require.NoError(t, r.CloseWithError(context.Background(), errReaderClosed)) })

	ctx, cancelWait := context.WithCancel(t.Context())
	defer cancelWait()
	wait := waitContext{Context: ctx, beforeDone: func() {
		// The initial lookup also reads Done before reconnect closes the old stream.
		if oldStreamClosedForReconnect {
			cancelWait()
		}
	}}
	require.ErrorIs(t, r.reconnect(wait, errReconnect, oldStream), context.Canceled)
	require.Zero(t, connections.Load(), "the old stream still has a pending session update")
	report.resume()
	require.NoError(t, r.reconnect(t.Context(), errReconnect, oldStream))
	require.EqualValues(t, 1, connections.Load())
	require.NoError(t, xtest.Receive(t, oldStreamClosed, "old stream shutdown"))
}

type waitContext struct {
	context.Context //nolint:containedctx // Observe a caller beginning a context-aware wait.

	beforeDone func()
}

func (c waitContext) Done() <-chan struct{} {
	c.beforeDone()

	return c.Context.Done()
}

type pausedSessionEnd struct {
	started, finished <-chan struct{}
	resume            func()
}

func newStreamWithPausedSessionEnd(t *testing.T, tracer *trace.Topic) (*topicStreamReaderImpl, pausedSessionEnd) {
	t.Helper()
	started, release, finished := make(chan struct{}), make(chan struct{}), make(chan struct{})
	tracer.OnReaderPartitionSessionsChanged = func(info trace.TopicReaderPartitionSessionsInfo) {
		if info.Delta < 0 {
			close(started)
			<-release
			close(finished)
		}
	}
	stream, _ := newSessionMetricTestStream(t, tracer)
	resume := sync.OnceFunc(func() { close(release) })
	t.Cleanup(resume)
	require.NoError(t, stream.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: 1, Path: "/test"},
	}))

	return stream, pausedSessionEnd{started, finished, resume}
}

func newSessionMetricTestStream(t *testing.T, tracer *trace.Topic) (*topicStreamReaderImpl, *MockRawTopicReaderStream) {
	t.Helper()
	rawStream := NewMockRawTopicReaderStream(gomock.NewController(t))
	rawStream.EXPECT().CloseSend()
	cfg := newTopicStreamReaderConfig()
	cfg.BaseContext = t.Context()
	cfg.Trace = tracer
	stream := newTopicStreamReaderStopped(nil, 1, rawStream, cfg)
	t.Cleanup(func() { _ = stream.CloseWithError(context.Background(), errReaderClosed) })

	return stream, rawStream
}
