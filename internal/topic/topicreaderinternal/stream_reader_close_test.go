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

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestReaderCloseInterruptsRecv(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := newReaderWithBlockedStream(t, false)
		require.NoError(t, reader.Close(t.Context()))
	})
}

func TestReaderCloseInterruptsStalledReadRequest(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := newReaderWithBlockedStream(t, true)
		require.NoError(t, reader.Close(t.Context()))
	})
}

func TestReaderCanceledCloseInterruptsSend(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		reader := newReaderWithBlockedStream(t, true)
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, reader.Close(ctx), context.Canceled)
	})
}

func TestReaderCloseDuringRetryStop(t *testing.T) {
	t.Run("stop", func(t *testing.T) {
		testReaderCloseDuringRetryStop(t, func() {})
	})
	t.Run("panic", func(t *testing.T) {
		testReaderCloseDuringRetryStop(t, func() { panic("retry callback failed") })
	})
}

func TestCloseWaitsForBufferedCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTopicReaderTestEnv(t)
		e.reader.committer.BufferTimeLagTrigger = time.Hour
		e.Start()

		offset := e.partitionSession.CommittedOffset()
		expectCommit := func(ranges ...rawtopiccommon.OffsetRange) {
			e.stream.EXPECT().Send(&rawtopicreader.CommitOffsetRequest{
				CommitOffsets: []rawtopicreader.PartitionCommitOffset{
					{PartitionSessionID: e.partitionSessionID, Offsets: ranges},
				},
			})
		}
		expectCommit(rawtopiccommon.OffsetRange{Start: offset, End: offset + 1})
		e.commitRange(offset, offset+1)
		require.NoError(t, e.reader.committer.Flush())

		expectCommit(
			rawtopiccommon.OffsetRange{Start: offset + 1, End: offset + 2},
			rawtopiccommon.OffsetRange{Start: offset + 3, End: offset + 4},
		)
		e.commitRange(offset+1, offset+2)
		e.commitRange(offset+3, offset+4)

		closed := make(chan error, 1)
		go func() { closed <- e.reader.CloseWithError(e.ctx, errReaderClosed) }()
		requireCloseWaiting(t, closed)
		e.acknowledge(offset + 1)
		requireCloseWaiting(t, closed)
		e.acknowledge(offset + 2)
		require.NoError(t, <-closed)
		require.Equal(t, offset+2, e.partitionSession.CommittedOffset())
	})
}

func TestCloseCanceledWhileWaitingForAck(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTopicReaderTestEnv(t)
		e.reader.committer.BufferTimeLagTrigger = time.Hour
		e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{}))
		e.Start()
		offset := e.partitionSession.CommittedOffset()
		e.commitRange(offset, offset+1)

		ctx, cancel := context.WithCancel(e.ctx)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- e.reader.CloseWithError(ctx, errReaderClosed) }()
		requireCloseWaiting(t, closed)
		cancel()
		synctest.Wait()
		select {
		case err := <-closed:
			require.ErrorIs(t, err, context.Canceled)
		default:
			t.Fatal("Close kept waiting for an acknowledgement after cancellation")
		}
	})
}

func TestCloseAfterStreamFailure(t *testing.T) {
	failure := errors.New("stream failed")
	for _, tt := range []struct {
		name    string
		sendErr error
		ack     bool
		wantErr error
	}{
		{name: "send failed", sendErr: failure, wantErr: failure},
		{name: "receive failed before ack", wantErr: failure},
		{name: "receive failed after ack", ack: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newTopicReaderTestEnv(t)
				e.partitionSession.SetContext(e.reader.ctx)
				e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).Return(tt.sendErr)
				e.Start()
				offset := e.partitionSession.CommittedOffset()
				e.commitRange(offset, offset+1)
				synctest.Wait()
				if tt.ack {
					e.acknowledge(offset + 1)
				}
				if tt.sendErr == nil {
					e.messagesFromServerToClient <- testStreamResult{err: failure}
				}
				<-e.reader.ctx.Done()
				require.ErrorIs(t, e.reader.CloseWithError(e.ctx, errReaderClosed), tt.wantErr)
			})
		})
	}
}

func TestClosePreservesRecvErrorWhileTracing(t *testing.T) {
	for _, tc := range []struct {
		name string
		lag  time.Duration
	}{
		{name: "background flush"},
		{name: "flush on close", lag: time.Hour},
	} {
		t.Run(tc.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				e := newTopicReaderTestEnv(t)
				e.reader.committer.BufferTimeLagTrigger = tc.lag
				failure := errors.New("server rejected the commit")
				tracing := make(chan struct{})
				e.reader.cfg.Trace.OnReaderError = func(info trace.TopicReaderErrorInfo) {
					if errors.Is(info.Error, failure) {
						close(tracing)
						<-e.reader.ctx.Done()
					}
				}
				e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).
					DoAndReturn(func(rawtopicreader.ClientMessage) error {
						e.messagesFromServerToClient <- testStreamResult{err: failure}
						<-tracing

						return io.EOF
					})
				e.Start()
				offset := e.partitionSession.CommittedOffset()
				e.commitRange(offset, offset+1)
				if tc.lag == 0 {
					<-e.reader.ctx.Done()
				}
				require.ErrorIs(t, e.reader.CloseWithError(e.ctx, errReaderClosed), failure)
			})
		})
	}
}

func TestReaderCloseWithCommitStreamFailure(t *testing.T) {
	recvErr := errors.New("read stream failed")
	sendErr := errors.New("commit send failed")
	for _, tt := range []struct {
		name              string
		acknowledged      bool
		waitForDisconnect bool
		sendErr           error
		cancelOnClose     bool
		wantOffset        rawtopiccommon.Offset
		wantErr           error
	}{
		{name: "send failed before cancellation", sendErr: sendErr, cancelOnClose: true, wantErr: sendErr},
		{name: "acknowledged during send", acknowledged: true, waitForDisconnect: true, wantOffset: 1},
		{name: "unacknowledged during send", waitForDisconnect: true, wantErr: recvErr},
		{name: "send returns EOF after disconnect", waitForDisconnect: true, sendErr: io.EOF, wantErr: recvErr},
		{name: "send canceled by disconnect", waitForDisconnect: true, sendErr: context.Canceled, wantErr: recvErr},
		{name: "acknowledged after send", acknowledged: true, wantOffset: 1},
		{name: "unacknowledged after send", wantErr: recvErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				closeCtx, cancel := context.WithCancel(t.Context())
				defer cancel()
				sent := make(chan struct{})
				readRequested := make(chan struct{})
				responses := make(chan testStreamResult, 2)
				connect := func(
					ctx context.Context, _ int64, _ *trace.Topic,
				) (topicreadercommon.RawTopicReaderStream, error) {
					stream := NewMockRawTopicReaderStream(gomock.NewController(t))
					stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.InitRequest{}))
					stream.EXPECT().Recv().Return(&rawtopicreader.InitResponse{}, nil)
					stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.ReadRequest{})).
						DoAndReturn(func(rawtopicreader.ClientMessage) error {
							close(readRequested)

							return nil
						})
					stream.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
						select {
						case res := <-responses:
							return res.msg, res.err
						case <-ctx.Done():
							return nil, ctx.Err()
						}
					}).MinTimes(1)
					stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).
						DoAndReturn(func(rawtopicreader.ClientMessage) error {
							close(sent)
							if tt.waitForDisconnect {
								<-ctx.Done()
							}

							return tt.sendErr
						})
					closeSend := stream.EXPECT().CloseSend()
					if tt.cancelOnClose {
						closeSend.DoAndReturn(func() error {
							cancel()

							return nil
						})
					}

					return stream, nil
				}
				reader, err := NewReader(nil, connect, "consumer", []topicreadercommon.PublicReadSelector{{Path: "orders"}},
					func(cfg *ReaderConfig) { cfg.CommitterBatchTimeLag = time.Hour },
				)
				require.NoError(t, err)
				require.NoError(t, reader.WaitInit(t.Context()))
				<-readRequested
				stream := reader.reader.(*readerReconnector).streamVal.(*topicStreamReaderImpl)
				session := newTestPartitionSessionReaderID(reader.ID(), 1)
				session.SetContext(stream.ctx)
				require.NoError(t, stream.sessionController.Add(session))
				require.NoError(t, reader.Commit(t.Context(), &topicreadercommon.CommitRange{
					PartitionSession: session, CommitOffsetEnd: 1,
				}))

				closed := make(chan error, 1)
				go func() { closed <- reader.Close(closeCtx) }()
				<-sent
				if !tt.waitForDisconnect {
					synctest.Wait()
				}
				if tt.acknowledged {
					responses <- testStreamResult{msg: &rawtopicreader.CommitOffsetResponse{
						PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{
							{PartitionSessionID: session.StreamPartitionSessionID, CommittedOffset: 1},
						},
					}}
				}
				if !tt.cancelOnClose {
					responses <- testStreamResult{err: recvErr}
				}

				require.ErrorIs(t, <-closed, tt.wantErr)
				require.Equal(t, tt.wantOffset, session.CommittedOffset())
			})
		})
	}
}

func testReaderCloseDuringRetryStop(t *testing.T, onStop func()) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		deciding := make(chan struct{})
		stop := errors.New("stop retrying")
		var r *readerReconnector
		reader := newReaderWithBlockedStream(t, true, func(cfg *ReaderConfig) {
			cfg.RetrySettings.StartTimeout = topic.DefaultStartTimeout
			cfg.RetrySettings.CheckError = func(arg topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
				if errors.Is(arg.Error, stop) {
					close(deciding)
					// Let the caller enter Close before the loop decides to stop.
					<-r.background.Done()
					onStop()
				}

				return topic.PublicRetryDecisionStop
			}
		})
		r = reader.reader.(*readerReconnector)
		// The pending commit cannot be sent until the stalled data request returns.
		stream := r.streamVal.(*topicStreamReaderImpl)
		session := newTestPartitionSessionReaderID(reader.ID(), 1)
		require.NoError(t, stream.sessionController.Add(session))
		require.NoError(t, reader.Commit(t.Context(), &topicreadercommon.CommitRange{
			PartitionSession: session, CommitOffsetEnd: 1,
		}))
		r.reconnectFromBadStream <- newReconnectRequest(r.streamVal, stop)
		<-deciding
		require.NoError(t, reader.Close(t.Context()))
	})
}

func newReaderWithBlockedStream(t *testing.T, blockSend bool, opts ...PublicReaderOption) *Reader {
	t.Helper()
	stream := NewMockRawTopicReaderStream(gomock.NewController(t))
	connect := func(ctx context.Context, _ int64, _ *trace.Topic) (topicreadercommon.RawTopicReaderStream, error) {
		stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.InitRequest{}))
		stream.EXPECT().Recv().Return(&rawtopicreader.InitResponse{}, nil)
		stream.EXPECT().Recv().DoAndReturn(func() (rawtopicreader.ServerMessage, error) {
			<-ctx.Done()

			return nil, ctx.Err()
		})
		if blockSend {
			stream.EXPECT().Send(gomock.Any()).DoAndReturn(func(rawtopicreader.ClientMessage) error {
				<-ctx.Done()

				return ctx.Err()
			}).MinTimes(1)
			stream.EXPECT().CloseSend()
		} else {
			stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.ReadRequest{}))
			stream.EXPECT().CloseSend().DoAndReturn(func() error { return ctx.Err() })
		}

		return stream, nil
	}
	reader, err := NewReader(nil, connect, "consumer", []topicreadercommon.PublicReadSelector{{Path: "orders"}}, opts...)
	require.NoError(t, err)
	require.NoError(t, reader.WaitInit(t.Context()))
	synctest.Wait()

	return &reader
}

func requireCloseWaiting(t *testing.T, closed <-chan error) {
	t.Helper()
	synctest.Wait()
	select {
	case err := <-closed:
		t.Fatalf("reader closed before the buffered commit was acknowledged: %v", err)
	default:
	}
}

func (e *streamEnv) commitRange(start, end rawtopiccommon.Offset) {
	e.t.Helper()
	require.NoError(e.t, e.reader.Commit(e.ctx, topicreadercommon.CommitRange{
		PartitionSession: e.partitionSession, CommitOffsetStart: start, CommitOffsetEnd: end,
	}))
}

func (e *streamEnv) acknowledge(offset rawtopiccommon.Offset) {
	e.SendFromServer(&rawtopicreader.CommitOffsetResponse{
		PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{
			{PartitionSessionID: e.partitionSessionID, CommittedOffset: offset},
		},
	})
}
