//go:build go1.25

package topicreaderinternal

import (
	"context"
	"errors"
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

func TestCloseWaitsForBufferedCommit(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		e := newTopicReaderTestEnv(t)
		e.reader.committer.BufferTimeLagTrigger = time.Hour
		e.Start()

		offset := e.partitionSession.CommittedOffset()
		sent := make(chan struct{}, 2)
		e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.CommitOffsetRequest{})).
			DoAndReturn(func(rawtopicreader.ClientMessage) error {
				sent <- struct{}{}

				return nil
			}).Times(2)
		commit := func(start, end rawtopiccommon.Offset) {
			t.Helper()
			require.NoError(t, e.reader.Commit(e.ctx, topicreadercommon.CommitRange{
				PartitionSession: e.partitionSession, CommitOffsetStart: start, CommitOffsetEnd: end,
			}))
		}
		commit(offset, offset+1)
		require.NoError(t, e.reader.committer.Flush())
		<-sent
		commit(offset+1, offset+2)
		commit(offset+3, offset+4)

		closed := make(chan error, 1)
		go func() { closed <- e.reader.CloseWithError(e.ctx, errReaderClosed) }()
		<-sent
		synctest.Wait()
		select {
		case <-closed:
			t.Fatal("reader closed before the buffered commit was acknowledged")
		default:
		}

		e.SendFromServer(&rawtopicreader.CommitOffsetResponse{
			PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{
				{PartitionSessionID: e.partitionSessionID, CommittedOffset: offset + 2},
			},
		})
		require.NoError(t, <-closed)
		require.Equal(t, offset+2, e.partitionSession.CommittedOffset())
	})
}

func TestReaderCloseWithCommitStreamFailure(t *testing.T) {
	recvErr := errors.New("read stream failed")
	for _, tt := range []struct {
		name              string
		acknowledged      bool
		waitForDisconnect bool
		wantOffset        rawtopiccommon.Offset
		wantErr           error
	}{
		{name: "acknowledged during send", acknowledged: true, waitForDisconnect: true, wantOffset: 1},
		{name: "unacknowledged during send", waitForDisconnect: true, wantErr: recvErr},
		{name: "acknowledged after send", acknowledged: true, wantOffset: 1},
		{name: "unacknowledged after send", wantErr: recvErr},
	} {
		t.Run(tt.name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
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

							return nil
						})
					stream.EXPECT().CloseSend()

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
				go func() { closed <- reader.Close(t.Context()) }()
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
				responses <- testStreamResult{err: recvErr}

				require.ErrorIs(t, <-closed, tt.wantErr)
				require.Equal(t, tt.wantOffset, session.CommittedOffset())
			})
		})
	}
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
