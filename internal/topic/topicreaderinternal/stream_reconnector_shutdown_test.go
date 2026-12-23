//go:build go1.25

package topicreaderinternal

import (
	"context"
	"errors"
	"io"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderReconnectorFlushSurvivesFirstCloseDeadline(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		transport, cancelTransport := context.WithCancelCause(ctx)
		defer cancelTransport(nil)
		wire := NewMockRawTopicReaderStream(gomock.NewController(t))
		var events []string
		halfClosed := make(chan struct{})
		peerClosed := make(chan struct{})
		wire.EXPECT().CloseSend().DoAndReturn(func() error {
			events = append(events, "CloseSend")
			close(halfClosed)

			return nil
		})
		wire.EXPECT().Send(gomock.Any()).DoAndReturn(func(msg rawtopicreader.ClientMessage) error {
			if _, ok := msg.(*rawtopicreader.CommitOffsetRequest); ok {
				events = append(events, "Send")
			}

			return nil
		}).AnyTimes()
		gomock.InOrder(
			wire.EXPECT().Recv().Return(&rawtopicreader.InitResponse{SessionID: "ok"}, nil),
			wire.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
				<-halfClosed

				return &rawtopicreader.StartPartitionSessionRequest{
					PartitionSession: rawtopicreader.PartitionSession{Path: "orders", PartitionSessionID: 2},
				}, nil
			}),
			wire.EXPECT().Recv().Return(&rawtopicreader.CommitOffsetResponse{
				PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{
					PartitionSessionID: 1,
					CommittedOffset:    1,
				}},
			}, nil),
			wire.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
				select {
				case <-peerClosed:
					return nil, io.EOF
				case <-transport.Done():
					return nil, transport.Err()
				}
			}),
		)
		cfg := newTopicStreamReaderConfig()
		cfg.CommitterBatchTimeLag = time.Hour
		started := make(chan struct{})
		allow := make(chan struct{})
		cfg.Trace.OnReaderSendCommitMessage = func(
			trace.TopicReaderSendCommitMessageStartInfo,
		) func(trace.TopicReaderSendCommitMessageDoneInfo) {
			close(started)
			<-allow

			return nil
		}
		s, initErr := newTopicStreamReader(nil, 1, wire, cfg, cancelTransport)
		require.NoError(t, initErr)
		session := topicreadercommon.NewPartitionSession(s.ctx, "topic", 0, 1, s.readConnectionID, 1, 1, 0)
		require.NoError(t, s.sessionController.Add(session))
		connect := func(context.Context) (batchedStreamReader, error) { return s, nil }
		r := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Hour,
			topic.RetrySettings{StartTimeout: time.Hour}, cfg.Trace)
		require.NoError(t, r.WaitInit(ctx))
		require.NoError(t, r.Commit(ctx, topicreadercommon.CommitRange{PartitionSession: session, CommitOffsetEnd: 1}))
		closeCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		first := make(chan error, 1)
		go func() { first <- r.CloseWithError(closeCtx, errReaderClosed) }()
		<-started
		<-closeCtx.Done()
		firstErr := <-first
		second := make(chan error, 1)
		go func() { second <- r.CloseWithError(ctx, errReaderClosed) }()
		synctest.Wait()
		early := len(second)
		close(allow)
		synctest.Wait()
		transportErr := transport.Err()
		returnedBeforePeerClosed := len(second)
		close(peerClosed)
		secondErr := <-second
		require.ErrorIs(t, firstErr, context.DeadlineExceeded)
		require.Zero(t, early, "the second Close waits for the buffered commit")
		require.NoError(t, transportErr, "the peer can still receive the commit")
		require.Zero(t, returnedBeforePeerClosed, "the second Close waits for the peer")
		require.NoError(t, secondErr)
		require.Equal(t, []string{"Send", "CloseSend"}, events)
		require.EqualValues(t, 1, session.CommittedOffset())
		_, err := s.sessionController.Get(2)
		require.Error(t, err, "shutdown must discard new partition requests")
	})
}

func TestTopicReaderReconnectorAbortsTransportAfterCloseSendError(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		wire := NewMockRawTopicReaderStream(gomock.NewController(t))
		closeErr := errors.New("CloseSend failed")
		wire.EXPECT().Send(gomock.Any()).AnyTimes().Return(nil)
		wire.EXPECT().CloseSend().Return(closeErr)
		transport, cancelTransport := context.WithCancelCause(ctx)
		defer cancelTransport(nil)
		gomock.InOrder(
			wire.EXPECT().Recv().Return(&rawtopicreader.InitResponse{SessionID: "ok"}, nil),
			wire.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
				<-transport.Done()

				return nil, transport.Err()
			}),
		)
		cfg := newTopicStreamReaderConfig()
		stream, err := newTopicStreamReader(nil, 1, wire, cfg, cancelTransport)
		require.NoError(t, err)
		reader := &readerReconnector{streamVal: stream, tracer: cfg.Trace}
		reader.initChannelsAndClock()
		closeCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()

		result := reader.CloseWithError(closeCtx, errReaderClosed)
		transportCause := context.Cause(transport)
		cancelTransport(nil)
		require.ErrorIs(t, result, closeErr)
		require.ErrorIs(t, transportCause, closeErr)
		require.ErrorIs(t, reader.CloseWithError(ctx, errReaderClosed), closeErr)
	})
}

func TestTopicReaderReconnectorWaitsForLateStreamSelfClose(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		closeStarted := make(chan struct{})
		releaseClose := make(chan struct{})
		initStarted := make(chan struct{})
		closeErr := errors.New("CloseSend failed")
		wire := NewMockRawTopicReaderStream(gomock.NewController(t))
		wire.EXPECT().Send(gomock.Any()).Return(nil).AnyTimes()
		gomock.InOrder(
			wire.EXPECT().Recv().Return(&rawtopicreader.InitResponse{SessionID: "ok"}, nil),
			wire.EXPECT().Recv().Return(nil, context.Canceled),
		)
		wire.EXPECT().CloseSend().DoAndReturn(func() error {
			close(closeStarted)
			<-releaseClose

			return closeErr
		})
		connect := func(connCtx context.Context) (batchedStreamReader, error) {
			cfg := newTopicStreamReaderConfig()
			cfg.Trace.OnReaderInit = func(trace.TopicReaderInitStartInfo) func(trace.TopicReaderInitDoneInfo) {
				return func(trace.TopicReaderInitDoneInfo) {
					close(initStarted)
					<-connCtx.Done()
				}
			}
			stream, err := newTopicStreamReader(nil, 1, wire, cfg, nil)
			<-closeStarted

			return stream, err
		}
		r := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Hour,
			topic.RetrySettings{StartTimeout: time.Hour}, &trace.Topic{})
		<-initStarted
		firstCtx, cancel := context.WithCancel(ctx)
		first := make(chan error, 1)
		go func() { first <- r.CloseWithError(firstCtx, errReaderClosed) }()
		<-r.background.Done()
		cancel()
		firstErr := <-first
		<-closeStarted
		second := make(chan error, 1)
		go func() { second <- r.CloseWithError(ctx, errReaderClosed) }()
		synctest.Wait()
		early := len(second)
		close(releaseClose)
		synctest.Wait()
		err := <-second
		require.ErrorIs(t, firstErr, context.Canceled)
		require.Zero(t, early, "the second Close waits for cleanup already started by the stream")
		require.ErrorIs(t, err, closeErr)
	})
}
