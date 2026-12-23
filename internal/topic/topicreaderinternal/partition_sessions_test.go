package topicreaderinternal

import (
	"context"
	"errors"
	"slices"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamReaderReportsEachPartitionSessionOnce(t *testing.T) {
	for _, graceful := range []bool{true, false} {
		t.Run(map[bool]string{true: "graceful", false: "forced"}[graceful], func(t *testing.T) {
			e := newTopicReaderTestEnv(t)
			var (
				m      sync.Mutex
				deltas []int
			)
			e.reader.sessionController.TrackActive(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					m.Lock()
					defer m.Unlock()
					deltas = append(deltas, info.Delta)
				},
			}, e.reader.cfg.TopicReaderInfo)
			reported := func() []int {
				m.Lock()
				defer m.Unlock()

				return slices.Clone(deltas)
			}

			stopped, kept := e.partitionSessionID+1, e.partitionSessionID+2
			for _, id := range []partitionSessionID{stopped, kept} {
				require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
					PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/test"},
				}))
			}
			require.Equal(t, []int{1, 1}, reported())

			stop := &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: stopped, Graceful: graceful}
			require.NoError(t, e.reader.onStopPartitionSessionRequest(stop))
			if graceful {
				require.Equal(t, []int{1, 1}, reported(), "a graceful stop ends the session on local close")
				e.stream.EXPECT().Send(&rawtopicreader.StopPartitionSessionResponse{PartitionSessionID: stopped}).
					DoAndReturn(func(rawtopicreader.ClientMessage) error {
						require.Equal(t, []int{1, 1, -1}, reported(), "the session ends before acknowledgement")

						return nil
					})
			} else {
				require.Equal(t, []int{1, 1, -1}, reported(), "a forced stop ends the session on receipt")
			}
			require.NoError(t, e.reader.onStopPartitionSessionRequestFromBuffer(stop))
			require.Equal(t, []int{1, 1, -1}, reported())

			require.NoError(t, e.reader.CloseWithError(e.ctx, errReaderClosed))
			require.Equal(t, []int{1, 1, -1, -1}, reported(), "closing the stream ends the kept session")
		})
	}
}

func TestReaderCloseWaitsForPartitionSessionUpdate(t *testing.T) {
	e := newTopicReaderTestEnv(t)
	reconnector := &readerReconnector{streamVal: e.reader, initDone: true}
	reconnector.initChannelsAndClock()
	reader := &Reader{reader: reconnector}
	resume, reportedEnd, streamClosed := pauseStreamSessionEnd(t, &e)
	require.NoError(t, reconnector.CloseWithError(e.ctx, errReaderClosed))

	canceled, cancel := context.WithCancel(e.ctx)
	cancel()
	require.ErrorIs(t, reader.Close(canceled), context.Canceled)

	waiting, closed := make(chan struct{}), make(chan error, 1)
	waitCtx := closeWaitContext{
		Context: xtest.ContextWithCommonTimeout(t.Context(), t),
		onWait:  sync.OnceFunc(func() { close(waiting) }),
	}
	go func() { closed <- reader.Close(waitCtx) }()
	select {
	case <-waiting:
	case err := <-closed:
		t.Fatalf("Close returned before the session update: %v", err)
	case <-waitCtx.Context.Done():
		t.Fatal("Close did not reach the pending session update")
	}
	resume()
	require.NoError(t, xtest.Receive(t, closed, "reader shutdown"))
	select {
	case <-reportedEnd:
	default:
		t.Fatal("Close returned before reporting the end of the session")
	}
	require.NoError(t, xtest.Receive(t, streamClosed, "stream shutdown"))
}

func TestReaderCloseWaitsForLateReplacementStream(t *testing.T) {
	oldStream, replacement := newTopicReaderTestEnv(t), newTopicReaderTestEnv(t)
	var gauge atomic.Int64
	tracer := &trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			gauge.Add(int64(info.Delta))
		},
	}
	replacement.reader.sessionController.TrackActive(tracer, replacement.reader.cfg.TopicReaderInfo)
	connecting, resumeConnect := make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(resumeConnect) })
	defer resume()
	r := &readerReconnector{
		streamVal: oldStream.reader,
		initDone:  true,
		tracer:    tracer,
		readerConnect: func(context.Context) (batchedStreamReader, error) {
			close(connecting)
			<-resumeConnect

			return replacement.reader, nil
		},
		connectTimeout: value.InfiniteDuration,
	}
	r.initChannelsAndClock()
	r.background.Start("reconnector", r.reconnectionLoop)
	r.reconnectFromBadStream <- newReconnectRequest(oldStream.reader, nil)
	xtest.WaitChannelClosed(t, connecting)

	reader := &Reader{reader: r}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, reader.Close(canceled), context.Canceled)
	require.NoError(t, replacement.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{
			PartitionSessionID: replacement.partitionSessionID + 1,
			Path:               "/test",
		},
	}))
	require.EqualValues(t, 1, gauge.Load())
	require.ErrorIs(t, reader.Close(canceled), context.Canceled, "the replacement stream is still connecting")

	resume()
	require.NoError(t, reader.Close(xtest.ContextWithCommonTimeout(t.Context(), t)))
	require.Zero(t, gauge.Load(), "successful Close drains a replacement that arrived after shutdown")
	require.ErrorIs(t, replacement.reader.ctx.Err(), context.Canceled)
}

func TestReaderReconnectWaitsForOldStreamSessionUpdate(t *testing.T) {
	oldStream, replacement := newTopicReaderTestEnv(t), newTopicReaderTestEnv(t)
	var oldStreamClosing atomic.Bool
	tracer := oldStream.reader.cfg.Trace
	tracer.OnReaderClose = func(info trace.TopicReaderCloseStartInfo) func(trace.TopicReaderCloseDoneInfo) {
		return func(trace.TopicReaderCloseDoneInfo) {
			if errors.Is(info.CloseReason, errReconnect) {
				oldStreamClosing.Store(true)
			}
		}
	}
	resume, _, oldStreamClosed := pauseStreamSessionEnd(t, &oldStream)

	connecting, waiting := make(chan struct{}), make(chan struct{})
	r := &readerReconnector{
		streamVal: oldStream.reader,
		initDone:  true,
		tracer:    &trace.Topic{},
		readerConnect: func(context.Context) (batchedStreamReader, error) {
			close(connecting)

			return replacement.reader, nil
		},
		connectTimeout: value.InfiniteDuration,
	}
	r.initChannelsAndClock()
	t.Cleanup(func() { require.NoError(t, r.CloseWithError(oldStream.ctx, errReaderClosed)) })
	signalWait := sync.OnceFunc(func() { close(waiting) })
	waitCtx := closeWaitContext{
		Context: xtest.ContextWithCommonTimeout(t.Context(), t),
		onWait: func() {
			if oldStreamClosing.Load() {
				signalWait()
			}
		},
	}
	reconnected := make(chan error, 1)
	go func() { reconnected <- r.reconnect(waitCtx, errReconnect, oldStream.reader) }()
	select {
	case <-waiting:
	case <-connecting:
		t.Fatal("replacement started before the old stream reported its session update")
	case <-waitCtx.Context.Done():
		t.Fatal("reconnect did not reach the pending session update")
	}

	resume()
	require.NoError(t, xtest.Receive(t, reconnected, "stream replacement"))
	require.NoError(t, xtest.Receive(t, oldStreamClosed, "old stream shutdown"))
}

func pauseStreamSessionEnd(t *testing.T, e *streamEnv) (func(), <-chan struct{}, <-chan error) {
	t.Helper()
	reportingEnd, resumeEnd, reportedEnd := make(chan struct{}), make(chan struct{}), make(chan struct{})
	resume := sync.OnceFunc(func() { close(resumeEnd) })
	t.Cleanup(resume)
	e.reader.sessionController.TrackActive(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			if info.Delta < 0 {
				close(reportingEnd)
				<-resumeEnd
				close(reportedEnd)
			}
		},
	}, e.reader.cfg.TopicReaderInfo)
	require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: e.partitionSessionID + 1, Path: "/test"},
	}))

	streamClosed := make(chan error, 1)
	go func() { streamClosed <- e.reader.CloseWithError(e.ctx, errors.New("stream lost")) }()
	xtest.WaitChannelClosed(t, reportingEnd)

	return resume, reportedEnd, streamClosed
}

type closeWaitContext struct {
	context.Context //nolint:containedctx

	onWait func()
}

func (c closeWaitContext) Done() <-chan struct{} {
	c.onWait()

	return c.Context.Done()
}
