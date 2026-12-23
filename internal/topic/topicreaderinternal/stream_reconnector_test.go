package topicreaderinternal

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var _ batchedStreamReader = &readerReconnector{} // check interface implementation

func TestTopicReaderReconnectorReadMessageBatch(t *testing.T) {
	xtest.TestManyTimesWithName(t, "Ok", func(t testing.TB) {
		mc := gomock.NewController(t)

		baseReader := NewMockbatchedStreamReader(mc)

		opts := ReadMessageBatchOptions{batcherGetOptions: batcherGetOptions{MaxCount: 10}}
		batch := &topicreadercommon.PublicBatch{
			Messages: []*topicreadercommon.PublicMessage{{WrittenAt: time.Date(2022, 0o6, 15, 17, 56, 0, 0, time.UTC)}},
		}
		baseReader.EXPECT().ReadMessageBatch(gomock.Any(), opts).Return(batch, nil)
		baseReader.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

		reader := &readerReconnector{
			streamVal:           baseReader,
			streamContextCancel: func(cause error) {},
			tracer:              &trace.Topic{},
		}
		reader.initChannelsAndClock()
		t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
		res, err := reader.ReadMessageBatch(context.Background(), opts)
		require.NoError(t, err)
		require.Equal(t, batch, res)
	})

	xtest.TestManyTimesWithName(t, "WithConnect", func(t testing.TB) {
		mc := gomock.NewController(t)

		baseReader := NewMockbatchedStreamReader(mc)
		opts := ReadMessageBatchOptions{batcherGetOptions: batcherGetOptions{MaxCount: 10}}
		batch := &topicreadercommon.PublicBatch{
			Messages: []*topicreadercommon.PublicMessage{{WrittenAt: time.Date(2022, 0o6, 15, 17, 56, 0, 0, time.UTC)}},
		}
		baseReader.EXPECT().ReadMessageBatch(gomock.Any(), opts).Return(batch, nil)
		baseReader.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

		connectCalled := 0
		var connectionCtx context.Context
		reader := &readerReconnector{
			readerConnect: func(ctx context.Context) (batchedStreamReader, error) {
				connectCalled++
				if connectCalled > 1 {
					return nil, errors.New("unexpected call test connect function")
				}
				connectionCtx = ctx

				return baseReader, nil
			},
			retrySettings: topic.RetrySettings{
				StartTimeout: topic.DefaultStartTimeout,
			},
			streamErr:      errUnconnected,
			tracer:         &trace.Topic{},
			connectTimeout: value.InfiniteDuration,
		}
		reader.initChannelsAndClock()
		reader.start()
		t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })

		res, err := reader.ReadMessageBatch(context.Background(), opts)
		require.NoError(t, err)
		require.Equal(t, batch, res)
		require.NoError(t, connectionCtx.Err(), "a successful read needs a live connection")
	})

	xtest.TestManyTimesWithName(t, "WithReConnect", func(t testing.TB) {
		mc := gomock.NewController(t)

		opts := ReadMessageBatchOptions{batcherGetOptions: batcherGetOptions{MaxCount: 10}}

		broken := NewMockbatchedStreamReader(mc)
		broken.EXPECT().ReadMessageBatch(gomock.Any(), opts).MinTimes(1).
			Return(nil, xerrors.Retryable(errors.New("stream failed")))
		broken.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

		replacement := NewMockbatchedStreamReader(mc)
		batch := &topicreadercommon.PublicBatch{
			Messages: []*topicreadercommon.PublicMessage{{WrittenAt: time.Date(2022, 0o6, 15, 17, 56, 0, 0, time.UTC)}},
		}
		replacement.EXPECT().ReadMessageBatch(gomock.Any(), opts).Return(batch, nil)
		replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

		reader := &readerReconnector{
			readerConnect: readerConnectFuncMock(
				readerConnectFuncAnswer{stream: broken},
				readerConnectFuncAnswer{stream: replacement},
			),
			retrySettings: topic.RetrySettings{
				StartTimeout: topic.DefaultStartTimeout,
			},
			streamErr:      errUnconnected,
			tracer:         &trace.Topic{},
			connectTimeout: value.InfiniteDuration,
		}
		reader.initChannelsAndClock()
		reader.start()
		t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })

		res, err := reader.ReadMessageBatch(context.Background(), opts)
		require.NoError(t, err)
		require.Equal(t, batch, res)
	})

	xtest.TestManyTimesWithName(t, "StartWithCancelledContext", func(t testing.TB) {
		cancelledCtx, cancelledCtxCancel := xcontext.WithCancel(context.Background())
		cancelledCtxCancel()

		for range 100 {
			reconnector := &readerReconnector{tracer: &trace.Topic{}}
			reconnector.initChannelsAndClock()

			_, err := reconnector.ReadMessageBatch(cancelledCtx, ReadMessageBatchOptions{})
			require.ErrorIs(t, err, context.Canceled)
		}
	})

	xtest.TestManyTimesWithName(t, "OnClose", func(t testing.TB) {
		reconnector := &readerReconnector{
			tracer:    &trace.Topic{},
			streamErr: errUnconnected,
		}
		reconnector.initChannelsAndClock()
		testErr := errors.New("test'")

		go func() {
			_ = reconnector.CloseWithError(context.Background(), testErr)
		}()

		_, err := reconnector.ReadMessageBatch(context.Background(), ReadMessageBatchOptions{})
		require.ErrorIs(t, err, testErr)
	})
}

func TestTopicReaderReconnectorReadAndCommitDuringBackoff(t *testing.T) {
	for _, scenario := range []struct {
		name    string
		retired bool
	}{
		{name: "first connection"},
		{name: "replacement connection", retired: true},
	} {
		t.Run(scenario.name, func(t *testing.T) {
			ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
			clock := clockwork.NewFakeClock()
			connectErr := xerrors.Retryable(errors.New("attempt failed"))
			reader := &readerReconnector{
				clock:     clock,
				streamErr: connectErr,
				tracer:    &trace.Topic{},
			}
			controller := gomock.NewController(t)
			if scenario.retired {
				retired := NewMockbatchedStreamReader(controller)
				retired.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
				reader.streamVal = retired
			}
			replacement := NewMockbatchedStreamReader(controller)
			want := &topicreadercommon.PublicBatch{}
			replacement.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(want, nil)
			replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)
			reader.initChannelsAndClock()
			t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })

			type readResult struct {
				batch *topicreadercommon.PublicBatch
				err   error
			}
			result := make(chan readResult, 1)
			go func() {
				batch, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
				result <- readResult{batch: batch, err: err}
			}()
			require.NoError(t, clock.BlockUntilContext(ctx, 1))
			require.ErrorIs(t, reader.Commit(ctx, topicreadercommon.CommitRange{}), connectErr)
			require.Empty(t, reader.reconnectFromBadStream, "the failed connection owns its retry request")

			reader.m.WithLock(func() {
				reader.streamVal = replacement
				reader.streamErr = nil
			})
			clock.Advance(time.Second)
			got := xtest.Receive(t, result, "read after reconnect")
			require.NoError(t, got.err)
			require.Same(t, want, got.batch)
		})
	}
}

func TestTopicReaderReconnectorCommit(t *testing.T) {
	type k struct{}
	ctx := context.WithValue(context.Background(), k{}, "v")
	expectedCommitRange := topicreadercommon.CommitRange{CommitOffsetStart: 1, CommitOffsetEnd: 2}
	testErr := errors.New("test")
	testErr2 := errors.New("test2")
	t.Run("AllOk", func(t *testing.T) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		stream := NewMockbatchedStreamReader(mc)
		stream.EXPECT().Commit(
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, offset topicreadercommon.CommitRange) error {
			require.Equal(t, "v", ctx.Value(k{}))
			require.Equal(t, expectedCommitRange, offset)

			return nil
		})

		reconnector := &readerReconnector{
			streamVal:           stream,
			streamContextCancel: func(cause error) {},
			tracer:              &trace.Topic{},
		}
		reconnector.initChannelsAndClock()
		require.NoError(t, reconnector.Commit(ctx, expectedCommitRange))
	})
	t.Run("StreamOkCommitErr", func(t *testing.T) {
		mc := gomock.NewController(t)
		stream := NewMockbatchedStreamReader(mc)
		stream.EXPECT().Commit(
			gomock.Any(),
			gomock.Any(),
		).DoAndReturn(func(ctx context.Context, offset topicreadercommon.CommitRange) error {
			require.Equal(t, "v", ctx.Value(k{}))
			require.Equal(t, expectedCommitRange, offset)

			return testErr
		})

		reconnector := &readerReconnector{
			streamVal:           stream,
			streamContextCancel: func(cause error) {},
			tracer:              &trace.Topic{},
		}
		reconnector.initChannelsAndClock()
		require.ErrorIs(t, reconnector.Commit(ctx, expectedCommitRange), testErr)
	})
	t.Run("RetryableStreamErr", func(t *testing.T) {
		reconnector := &readerReconnector{streamErr: xerrors.Retryable(testErr), tracer: &trace.Topic{}}
		reconnector.initChannelsAndClock()
		t.Cleanup(func() { _ = reconnector.CloseWithError(ctx, errReaderClosed) })
		require.ErrorIs(t, reconnector.Commit(ctx, expectedCommitRange), testErr)
		require.Empty(t, reconnector.reconnectFromBadStream, "the failed connection owns its retry request")
	})
	t.Run("CloseErr", func(t *testing.T) {
		reconnector := &readerReconnector{tracer: &trace.Topic{}}
		_ = reconnector.background.Close(ctx, testErr)
		reconnector.initChannelsAndClock()
		require.ErrorIs(t, reconnector.Commit(ctx, expectedCommitRange), testErr)
	})
	t.Run("StreamAndCloseErr", func(t *testing.T) {
		reconnector := &readerReconnector{streamErr: testErr2, tracer: &trace.Topic{}}
		_ = reconnector.background.Close(ctx, testErr)
		reconnector.initChannelsAndClock()
		require.ErrorIs(t, reconnector.Commit(ctx, expectedCommitRange), testErr)
	})
}

func TestTopicReaderReconnectorConnectionLoop(t *testing.T) {
	t.Run("Reconnect", func(t *testing.T) {
		ctx := xtest.Context(t)
		mc := gomock.NewController(t)
		defer mc.Finish()

		newStream1 := NewMockbatchedStreamReader(mc)
		newStream1.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).MinTimes(1)
		newStream2 := NewMockbatchedStreamReader(mc)

		newStream2.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).MinTimes(1)

		reconnector := &readerReconnector{
			background: *background.NewWorker(ctx, "test-worker, "+t.Name()),
			retrySettings: topic.RetrySettings{
				StartTimeout: value.InfiniteDuration,
			},
			tracer:         &trace.Topic{},
			connectTimeout: value.InfiniteDuration,
		}
		reconnector.initChannelsAndClock()

		stream1Ready := make(empty.Chan)
		stream2Ready := make(empty.Chan)
		reconnector.readerConnect = readerConnectFuncMock([]readerConnectFuncAnswer{
			{
				callback: func(ctx context.Context) (batchedStreamReader, error) {
					close(stream1Ready)

					return newStream1, nil
				},
			},
			{
				err: xerrors.Retryable(errors.New("test reconnect error")),
			},
			{
				callback: func(ctx context.Context) (batchedStreamReader, error) {
					close(stream2Ready)

					return newStream2, nil
				},
			},
			{
				callback: func(ctx context.Context) (batchedStreamReader, error) {
					t.Fatal()

					return nil, errors.New("unexpected call")
				},
			},
		}...)

		reconnector.start()

		<-stream1Ready

		// skip bad (old) stream
		reconnector.reconnectFromBadStream <- newReconnectRequest(&streamWithSessionID{}, nil)

		reconnector.reconnectFromBadStream <- newReconnectRequest(newStream1, nil)

		<-stream2Ready

		// wait apply stream2 connection
		xtest.SpinWaitCondition(t, &reconnector.m, func() bool {
			return reconnector.streamVal == newStream2
		})

		require.NoError(t, reconnector.CloseWithError(ctx, errReaderClosed))
	})

	t.Run("StartWithCancelledContext", func(t *testing.T) {
		ctx, cancel := xcontext.WithCancel(context.Background())
		cancel()
		reconnector := &readerReconnector{
			tracer: &trace.Topic{},
		}
		reconnector.initChannelsAndClock()
		reconnector.reconnectionLoop(ctx) // must return
	})
}

func TestTopicReaderReconnectorStart(t *testing.T) {
	mc := gomock.NewController(t)
	defer mc.Finish()

	ctx := context.Background()

	reconnector := &readerReconnector{
		connectTimeout: value.InfiniteDuration,
		tracer:         &trace.Topic{},
	}
	reconnector.initChannelsAndClock()

	var installedContext context.Context
	var contextErrAtClose, streamCloseReason error
	flushErr := errors.New("commit flush failed")
	stream := NewMockbatchedStreamReader(mc)
	stream.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, err error) error {
		streamCloseReason = err
		contextErrAtClose = installedContext.Err()

		return flushErr
	})

	connectionRequested := make(empty.Chan)
	reconnector.readerConnect = readerConnectFuncMock([]readerConnectFuncAnswer{
		{callback: func(ctx context.Context) (batchedStreamReader, error) {
			installedContext = ctx
			close(connectionRequested)

			return stream, nil
		}},
		{callback: func(ctx context.Context) (batchedStreamReader, error) {
			t.Error()

			return nil, errors.New("unexpected call")
		}},
	}...)

	reconnector.start()

	<-connectionRequested
	require.NoError(t, reconnector.WaitInit(ctx))
	require.ErrorIs(t, reconnector.CloseWithError(ctx, nil), flushErr)
	require.ErrorIs(t, streamCloseReason, errReaderClosed)
	require.NoError(t, contextErrAtClose, "the installed stream can still flush commits during Close")
	require.ErrorIs(t, context.Cause(installedContext), errReaderClosed)
}

func TestTopicReaderReconnectorWaitInit(t *testing.T) {
	t.Run("OK", func(t *testing.T) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		reconnector := &readerReconnector{
			tracer: &trace.Topic{},
		}
		reconnector.initChannelsAndClock()

		stream := NewMockbatchedStreamReader(mc)

		reconnector.readerConnect = readerConnectFuncMock(readerConnectFuncAnswer{
			callback: func(ctx context.Context) (batchedStreamReader, error) {
				return stream, nil
			},
		})

		reconnector.start()

		err := reconnector.WaitInit(context.Background())
		require.NoError(t, err)

		// one more run is needed to check idempotency
		err = reconnector.WaitInit(context.Background())
		require.NoError(t, err)
	})

	t.Run("contextDeadlineInProgress", func(t *testing.T) {
		xtest.TestManyTimes(t, func(t testing.TB) {
			mc := gomock.NewController(t)
			defer mc.Finish()

			reconnector := &readerReconnector{
				tracer: &trace.Topic{},
			}
			reconnector.initChannelsAndClock()

			stream := NewMockbatchedStreamReader(mc)

			waitInitReturned := make(empty.Chan)
			ctx, cancel := context.WithCancel(context.Background())
			reconnector.readerConnect = readerConnectFuncMock(readerConnectFuncAnswer{
				callback: func(ctx context.Context) (batchedStreamReader, error) {
					cancel()
					<-waitInitReturned

					return stream, nil
				},
			})
			reconnector.start()

			err := reconnector.WaitInit(ctx)
			close(waitInitReturned)
			require.ErrorIs(t, err, ctx.Err())
		})
	})

	t.Run("contextDeadlineBeforeStart", func(t *testing.T) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		reconnector := &readerReconnector{
			tracer: &trace.Topic{},
		}
		reconnector.initDoneCh = make(empty.Chan, 1)
		reconnector.initChannelsAndClock()

		stream := NewMockbatchedStreamReader(mc)

		reconnector.readerConnect = readerConnectFuncMock(readerConnectFuncAnswer{
			callback: func(ctx context.Context) (batchedStreamReader, error) {
				return stream, nil
			},
		})

		ctx, cancel := context.WithCancel(context.Background())
		cancel()
		err := reconnector.WaitInit(ctx)

		require.ErrorIs(t, err, ctx.Err())
	})

	t.Run("UnretriableError", func(t *testing.T) {
		reconnector := &readerReconnector{
			tracer: &trace.Topic{},
		}
		reconnector.initChannelsAndClock()

		testErr := errors.New("test error")
		ctx := context.Background()
		reconnector.readerConnect = readerConnectFuncMock(readerConnectFuncAnswer{
			callback: func(ctx context.Context) (batchedStreamReader, error) {
				return nil, testErr
			},
		})
		reconnector.start()

		err := reconnector.WaitInit(ctx)
		require.ErrorIs(t, err, testErr)
	})
}

func TestTopicReaderReconnectorFireReconnectOnRetryableError(t *testing.T) {
	t.Run("Ok", func(t *testing.T) {
		mc := gomock.NewController(t)
		stream := NewMockbatchedStreamReader(mc)
		reconnector := &readerReconnector{
			streamVal: stream,
			tracer:    &trace.Topic{},
		}

		reconnector.initChannelsAndClock()

		reconnector.fireReconnectOnRetryableError(stream, nil)
		select {
		case <-reconnector.reconnectFromBadStream:
			t.Fatal()
		default:
			// OK
		}

		reconnector.fireReconnectOnRetryableError(stream, xerrors.Wrap(errors.New("test")))
		select {
		case <-reconnector.reconnectFromBadStream:
			t.Fatal()
		default:
			// OK
		}

		testErr := errors.New("test")
		reconnector.fireReconnectOnRetryableError(stream, xerrors.Retryable(testErr))
		res := <-reconnector.reconnectFromBadStream
		require.Equal(t, stream, res.oldReader)
		require.ErrorIs(t, res.reason, testErr)
	})

	t.Run("SkipWriteOnFullChannel", func(t *testing.T) {
		stream := NewMockbatchedStreamReader(gomock.NewController(t))
		reconnector := &readerReconnector{
			streamVal: stream,
			tracer:    &trace.Topic{},
		}
		reconnector.initChannelsAndClock()

		first := xerrors.Retryable(errors.New("first operation failed"))
		reconnector.fireReconnectOnRetryableError(stream, first)
		reconnector.fireReconnectOnRetryableError(stream, xerrors.Retryable(errors.New("another operation failed")))
		res := <-reconnector.reconnectFromBadStream
		require.Equal(t, stream, res.oldReader)
		require.ErrorIs(t, res.reason, first)
	})

	t.Run("SkipRetiredStream", func(t *testing.T) {
		reconnector := &readerReconnector{
			streamVal: &streamWithSessionID{},
			tracer:    &trace.Topic{},
		}
		reconnector.initChannelsAndClock()
		retired := &streamWithSessionID{sessionID: "retired"}

		reconnector.fireReconnectOnRetryableError(retired, xerrors.Retryable(errors.New("late operation failed")))

		require.Empty(t, reconnector.reconnectFromBadStream)
	})
}

func TestTopicReaderReconnectorKeepsReplacementRequest(t *testing.T) {
	const (
		beforePublication = "old read finishes during replacement"
		beforeFailure     = "old read finishes before the replacement fails"
		afterFailure      = "old read finishes after the replacement fails"
	)
	for _, order := range []string{beforePublication, beforeFailure, afterFailure} {
		t.Run(order, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			firstErr := xerrors.Retryable(errors.New("first stream failed"), xerrors.WithBackoff(backoff.TypeFast))
			lateErr := xerrors.Retryable(errors.New("late read failed"))
			replacementErr := xerrors.Retryable(errors.New("replacement stream failed"), xerrors.WithBackoff(backoff.TypeFast))
			terminalErr := status.Error(codes.PermissionDenied, "next connection rejected")
			commit := topicreadercommon.CommitRange{}
			readCtx, stopReading := context.WithCancel(ctx)
			defer stopReading()
			lateSent := make(chan bool, 1)
			oldReadStarted := make(chan struct{})
			finishOldRead := make(chan struct{})
			controller := gomock.NewController(t)
			old := NewMockbatchedStreamReader(controller)
			old.EXPECT().Commit(ctx, commit).Return(firstErr)
			old.EXPECT().ReadMessageBatch(readCtx, ReadMessageBatchOptions{}).
				DoAndReturn(func(ctx context.Context, _ ReadMessageBatchOptions) (*topicreadercommon.PublicBatch, error) {
					close(oldReadStarted)
					select {
					case <-finishOldRead:
						return nil, lateErr
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				})
			old.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)
			replacement := NewMockbatchedStreamReader(controller)
			replacement.EXPECT().Commit(ctx, commit).Return(replacementErr)
			replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).MinTimes(1)

			replacementStarted := make(chan struct{})
			publishReplacement := make(chan struct{})
			connect := readerConnectFuncMock(
				readerConnectFuncAnswer{stream: old},
				readerConnectFuncAnswer{callback: func(context.Context) (batchedStreamReader, error) {
					close(replacementStarted)
					select {
					case <-publishReplacement:
						return replacement, nil
					case <-ctx.Done():
						return nil, ctx.Err()
					}
				}},
				readerConnectFuncAnswer{err: terminalErr},
			)
			replacementReady := make(chan struct{})
			finishReplacementTrace := make(chan struct{})
			nextConnection := make(chan error, 1)
			replacementTraceDone := make(chan struct{})
			type staleEvent struct {
				err              error
				afterReplacement bool
			}
			staleResult := make(chan staleEvent, 1)
			tracer := &trace.Topic{
				OnReaderReconnectRequest: func(req trace.TopicReaderReconnectRequestInfo) {
					if errors.Is(req.Reason, lateErr) {
						lateSent <- req.WasSent
						stopReading()
					}
				},
				OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
					switch {
					case errors.Is(start.Reason, firstErr):
						return func(trace.TopicReaderReconnectDoneInfo) {
							defer close(replacementTraceDone)
							close(replacementReady)
							select {
							case <-finishReplacementTrace:
							case <-ctx.Done():
							}
						}
					case errors.Is(start.Reason, replacementErr):
						return func(done trace.TopicReaderReconnectDoneInfo) { nextConnection <- done.Error }
					case errors.Is(start.Reason, lateErr):
						afterReplacement := false
						select {
						case <-replacementTraceDone:
							afterReplacement = true
						default:
						}

						return func(done trace.TopicReaderReconnectDoneInfo) {
							staleResult <- staleEvent{err: done.Error, afterReplacement: afterReplacement}
						}
					default:
						return nil
					}
				},
			}
			reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Minute,
				topic.RetrySettings{StartTimeout: topic.DefaultStartTimeout}, tracer)
			t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
			require.NoError(t, reader.WaitInit(ctx))

			oldReadResult := make(chan error, 1)
			go func() {
				_, err := reader.ReadMessageBatch(readCtx, ReadMessageBatchOptions{})
				oldReadResult <- err
			}()
			finishLateRead := func() {
				t.Helper()
				close(finishOldRead)
				require.ErrorIs(t, xtest.Receive(t, oldReadResult, "late read result"), context.Canceled)
				require.Equal(t, order == beforePublication, xtest.Receive(t, lateSent, "was stale sent"))
			}
			xtest.Receive(t, oldReadStarted, "read on the first stream")
			require.ErrorIs(t, reader.Commit(ctx, commit), firstErr)
			xtest.Receive(t, replacementStarted, "start of replacement connection")
			if order == beforePublication {
				finishLateRead()
			}
			close(publishReplacement)
			xtest.Receive(t, replacementReady, "ready replacement stream")
			if order == beforeFailure {
				finishLateRead()
			}

			require.ErrorIs(t, reader.Commit(ctx, commit), replacementErr)
			if order == afterFailure {
				finishLateRead()
			}
			close(finishReplacementTrace)
			require.ErrorIs(t, xtest.Receive(t, nextConnection, "connection after the replacement stream failed"), terminalErr)
			_, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
			require.ErrorIs(t, err, terminalErr)
			if order == beforePublication {
				stale := xtest.Receive(t, staleResult, "discarded queued request")
				require.ErrorIs(t, stale.err, errReconnectRequestOutdated)
				require.True(t, stale.afterReplacement, "replacement trace completes before the stale trace starts")
			}
			require.Empty(t, staleResult)
		})
	}
}

func TestTopicReaderReconnectorTracesAbandonedRequests(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	clock := clockwork.NewFakeClock()
	firstErr := xerrors.Retryable(errors.New("first commit failed"))
	secondErr := xerrors.Retryable(errors.New("second commit failed"))
	stream := NewMockbatchedStreamReader(gomock.NewController(t))
	commit := topicreadercommon.CommitRange{}
	gomock.InOrder(
		stream.EXPECT().Commit(ctx, commit).Return(firstErr),
		stream.EXPECT().Commit(ctx, commit).Return(secondErr),
	)
	stream.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

	type reconnectResult struct {
		reason error
		err    error
	}
	var results []reconnectResult
	reader := &readerReconnector{
		streamVal: stream,
		clock:     clock,
		retrySettings: topic.RetrySettings{
			StartTimeout: topic.DefaultStartTimeout,
		},
		tracer: &trace.Topic{
			OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
				return func(done trace.TopicReaderReconnectDoneInfo) {
					results = append(results, reconnectResult{reason: start.Reason, err: done.Error})
				}
			},
		},
	}
	reader.initChannelsAndClock()
	t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
	reader.background.Start("reconnect", reader.reconnectionLoop)

	require.ErrorIs(t, reader.Commit(ctx, commit), firstErr)
	require.NoError(t, clock.BlockUntilContext(ctx, 1))
	require.ErrorIs(t, reader.Commit(ctx, commit), secondErr)
	require.NoError(t, reader.CloseWithError(ctx, errReaderClosed))

	require.Len(t, results, 2)
	require.ErrorIs(t, results[0].reason, firstErr)
	require.ErrorIs(t, results[0].err, context.Canceled)
	require.ErrorIs(t, results[1].reason, secondErr)
	require.ErrorIs(t, results[1].err, context.Canceled)
	require.False(t, reader.sendStreamReconnectRequest(newReconnectRequest(stream, secondErr)))
}

func TestTopicReaderReconnectorTracesStreamRequestWhenBudgetExpires(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	clock := clockwork.NewFakeClock()
	commitErr := xerrors.Retryable(errors.New("commit failed"))
	stream := NewMockbatchedStreamReader(gomock.NewController(t))
	commit := topicreadercommon.CommitRange{}
	stream.EXPECT().Commit(ctx, commit).Return(commitErr)
	stream.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)
	result := make(chan error, 1)
	sessionErrors := make(chan trace.TopicReaderSessionErrorInfo, 1)
	reader := &readerReconnector{
		clock:          clock,
		streamErr:      errUnconnected,
		connectTimeout: time.Minute,
		readerConnect:  readerConnectFuncMock(readerConnectFuncAnswer{stream: stream}),
		retrySettings:  topic.RetrySettings{StartTimeout: time.Second},
		tracer: &trace.Topic{
			OnReaderSessionError: func(info trace.TopicReaderSessionErrorInfo) { sessionErrors <- info },
			OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
				if !errors.Is(start.Reason, commitErr) {
					return nil
				}

				return func(done trace.TopicReaderReconnectDoneInfo) { result <- done.Error }
			},
		},
	}
	reader.initChannelsAndClock()
	t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
	reader.start()
	require.NoError(t, reader.WaitInit(ctx))
	clock.Advance(2 * time.Second)

	require.ErrorIs(t, reader.Commit(ctx, commit), commitErr)
	traceErr := xtest.Receive(t, result, "rejected reconnect request")
	_, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
	require.ErrorIs(t, err, commitErr)
	require.ErrorContains(t, err, "reconnection timeout")
	require.ErrorIs(t, traceErr, err)
	require.Len(t, sessionErrors, 1)
	require.Equal(t, trace.TopicReaderSessionErrorInfo{Error: err}, <-sessionErrors)
}

func TestTopicReaderReconnectorTracesStaleRequestAfterTerminalInit(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	firstErr := xerrors.Retryable(errors.New("first stream failed"), xerrors.WithBackoff(backoff.TypeFast))
	lateErr := xerrors.Retryable(errors.New("late operation on the retired stream"))
	terminalErr := status.Error(codes.PermissionDenied, "replacement init rejected")
	stream := NewMockbatchedStreamReader(gomock.NewController(t))
	stream.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).MinTimes(1)
	var staleTraces []error
	var lateAccepted bool
	reader := &readerReconnector{
		streamVal:      stream,
		connectTimeout: time.Minute,
		retrySettings:  topic.RetrySettings{StartTimeout: topic.DefaultStartTimeout},
		tracer: &trace.Topic{
			OnReaderReconnectRequest: func(info trace.TopicReaderReconnectRequestInfo) {
				if errors.Is(info.Reason, lateErr) {
					lateAccepted = info.WasSent
				}
			},
			OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
				if !errors.Is(start.Reason, lateErr) {
					return nil
				}

				return func(done trace.TopicReaderReconnectDoneInfo) { staleTraces = append(staleTraces, done.Error) }
			},
		},
	}
	reader.initChannelsAndClock()
	reader.readerConnect = func(context.Context) (batchedStreamReader, error) {
		reader.fireReconnectOnRetryableError(stream, lateErr)

		return nil, terminalErr
	}
	loopDone := make(chan struct{})
	reader.background.Start("reconnect", func(ctx context.Context) {
		defer close(loopDone)
		reader.reconnectionLoop(ctx)
	})
	t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })

	reader.fireReconnectOnRetryableError(stream, firstErr)
	xtest.Receive(t, loopDone, "reconnect loop exit")

	require.ErrorIs(t, reader.WaitInit(ctx), terminalErr)
	require.True(t, lateAccepted)
	require.Len(t, staleTraces, 1)
	require.ErrorIs(t, staleTraces[0], errReconnectRequestOutdated)
}

func TestTopicReaderReconnectorReconnectWithError(t *testing.T) {
	ctx := context.Background()
	testErr := errors.New("test")
	reconnector := &readerReconnector{
		connectTimeout: value.InfiniteDuration,
		readerConnect: func(ctx context.Context) (batchedStreamReader, error) {
			return nil, testErr
		},
		streamErr: errors.New("start-error"),
		tracer:    &trace.Topic{},
	}
	reconnector.initChannelsAndClock()
	err := reconnector.reconnect(ctx, newReconnectRequest(nil, errors.New("test-reconnect")))
	require.ErrorIs(t, err, testErr)
	require.ErrorIs(t, reconnector.streamErr, testErr)
}

func TestTopicReaderReconnectorClosesDuringTerminalInit(t *testing.T) {
	ctx := t.Context()
	initStarted := make(chan struct{})
	finishInit := make(chan struct{})
	connect := func(context.Context) (batchedStreamReader, error) {
		close(initStarted)
		select {
		case <-finishInit:
			return nil, status.Error(codes.PermissionDenied, "init rejected")
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Minute,
		topic.RetrySettings{StartTimeout: time.Minute}, &trace.Topic{})
	t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
	xtest.Receive(t, initStarted, "reader init")

	closeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- reader.CloseWithError(closeCtx, errReaderClosed) }()
	xtest.Receive(t, reader.background.Done(), "reader cancellation")
	close(finishInit)

	require.NoError(t, <-closed)
	require.ErrorIs(t, reader.WaitInit(ctx), errReaderClosed)
}

func TestTopicReaderReconnectorCloseCancelsPendingInit(t *testing.T) {
	ctx := t.Context()
	initStarted := make(chan struct{})
	initCanceled := make(chan error, 1)
	var checked []error
	connect := func(connectionCtx context.Context) (batchedStreamReader, error) {
		close(initStarted)
		select {
		case <-connectionCtx.Done():
			initCanceled <- context.Cause(connectionCtx)

			return nil, connectionCtx.Err()
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, value.InfiniteDuration,
		topic.RetrySettings{
			StartTimeout: time.Minute,
			CheckError: func(args topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
				checked = append(checked, args.Error)

				return topic.PublicRetryDecisionRetry
			},
		}, &trace.Topic{})
	t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
	xtest.Receive(t, initStarted, "reader init")

	closeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	require.NoError(t, reader.CloseWithError(closeCtx, errReaderClosed))
	require.ErrorIs(t, xtest.Receive(t, initCanceled, "init cancellation"), errReaderClosed)
	require.ErrorIs(t, reader.WaitInit(ctx), errReaderClosed)
	require.Empty(t, checked, "a connection interrupted by Close has no retry decision")
}

func TestTopicReaderReconnectorDiscardsInitCompletedAfterClose(t *testing.T) {
	ctx := t.Context()
	initStarted := make(chan context.Context, 1)
	finishInit := make(chan struct{})
	traceResult := make(chan error, 1)
	stream := NewMockbatchedStreamReader(gomock.NewController(t))
	stream.EXPECT().CloseWithError(gomock.Any(), errReaderClosed).Return(nil)
	connect := func(connectionCtx context.Context) (batchedStreamReader, error) {
		initStarted <- connectionCtx
		select {
		case <-finishInit:
			return stream, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	tracer := &trace.Topic{
		OnReaderReconnect: func(trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			return func(done trace.TopicReaderReconnectDoneInfo) { traceResult <- done.Error }
		},
	}
	reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Minute,
		topic.RetrySettings{StartTimeout: time.Minute}, tracer)
	t.Cleanup(func() { _ = reader.CloseWithError(context.Background(), errReaderClosed) })
	connectionCtx := xtest.Receive(t, initStarted, "reader init")

	closeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	closed := make(chan error, 1)
	go func() { closed <- reader.CloseWithError(closeCtx, errReaderClosed) }()
	xtest.Receive(t, reader.background.Done(), "reader cancellation")
	cancel()
	require.ErrorIs(t, xtest.Receive(t, closed, "reader close"), context.Canceled)
	close(finishInit)

	require.ErrorIs(t, xtest.Receive(t, traceResult, "discarded init result"), errReaderClosed)
	require.ErrorIs(t, context.Cause(connectionCtx), errReaderClosed)
	require.ErrorIs(t, reader.WaitInit(ctx), errReaderClosed)
}

func TestTopicReaderReconnectorCloseReturnsLateStreamCleanupError(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	cleanupErr := errors.New("late stream cleanup failed")
	initStarted := make(chan struct{})
	finishInit := make(chan struct{})
	stream := NewMockbatchedStreamReader(gomock.NewController(t))
	stream.EXPECT().CloseWithError(gomock.Any(), errReaderClosed).
		DoAndReturn(func(ctx context.Context, _ error) error {
			if err := ctx.Err(); err != nil {
				return err
			}

			return cleanupErr
		})
	connect := func(context.Context) (batchedStreamReader, error) {
		close(initStarted)
		select {
		case <-finishInit:
			return stream, nil
		case <-ctx.Done():
			return nil, ctx.Err()
		}
	}
	reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Minute,
		topic.RetrySettings{StartTimeout: time.Minute}, &trace.Topic{})
	xtest.Receive(t, initStarted, "reader init")

	closed := make(chan error, 1)
	go func() { closed <- reader.CloseWithError(ctx, errReaderClosed) }()
	xtest.Receive(t, reader.background.Done(), "reader cancellation")
	close(finishInit)

	require.ErrorIs(t, xtest.Receive(t, closed, "reader cleanup result"), cleanupErr)
	require.ErrorIs(t, reader.CloseWithError(ctx, errReaderClosed), cleanupErr)
}

func TestTopicReaderReconnectorClosesDuringReconnectStartTrace(t *testing.T) {
	ctx := t.Context()
	traceStarted := make(chan struct{})
	finishTraceStart := make(chan struct{})
	traceResult := make(chan error, 1)
	tracer := &trace.Topic{
		OnReaderReconnect: func(trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			close(traceStarted)
			select {
			case <-finishTraceStart:
			case <-ctx.Done():
			}

			return func(done trace.TopicReaderReconnectDoneInfo) { traceResult <- done.Error }
		},
	}
	connect := readerConnectFuncMock(readerConnectFuncAnswer{err: errors.New("unexpected connection attempt")})
	reader := newReaderReconnector(ctx, 1, trace.TopicReaderInfo{}, connect, time.Minute,
		topic.RetrySettings{StartTimeout: time.Minute}, tracer)
	xtest.Receive(t, traceStarted, "reconnect trace start")

	closeCtx, cancel := context.WithTimeout(ctx, time.Second)
	defer cancel()
	closeResult := make(chan error, 1)
	go func() { closeResult <- reader.CloseWithError(closeCtx, errReaderClosed) }()
	xtest.Receive(t, reader.background.Done(), "reader cancellation")
	close(finishTraceStart)

	require.NoError(t, <-closeResult)
	require.ErrorIs(t, xtest.Receive(t, traceResult, "reconnect trace result"), context.Canceled)
}

func TestTopicReaderReconnectorDoesNotTraceCanceledReconnect(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	started := 0
	reader := &readerReconnector{tracer: &trace.Topic{
		OnReaderReconnect: func(trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
			started++

			return nil
		},
	}}

	require.ErrorIs(t, reader.reconnect(ctx, newReconnectRequest(nil, nil)), context.Canceled)
	require.Zero(t, started)
}

func TestTopicReaderReconnectorIgnoresStaleRequestBeforePolicy(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	controller := gomock.NewController(t)
	old := NewMockbatchedStreamReader(controller)
	replacement := NewMockbatchedStreamReader(controller)
	want := &topicreadercommon.PublicBatch{Messages: []*topicreadercommon.PublicMessage{{}}}
	replacement.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(want, nil).AnyTimes()
	replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

	staleErr := xerrors.Transport(status.Error(codes.Unavailable, "old stream failed"))
	checked := false
	starts := 0
	type reconnectResult struct {
		reason error
		err    error
	}
	result := make(chan reconnectResult, 2)
	r := &readerReconnector{
		streamVal: replacement,
		retrySettings: topic.RetrySettings{
			StartTimeout: topic.DefaultStartTimeout,
			CheckError: func(topic.PublicCheckErrorRetryArgs) topic.PublicCheckRetryResult {
				checked = true

				return topic.PublicRetryDecisionStop
			},
		},
		tracer: &trace.Topic{
			OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
				starts++

				return func(done trace.TopicReaderReconnectDoneInfo) {
					result <- reconnectResult{reason: start.Reason, err: done.Error}
				}
			},
		},
	}
	r.initChannelsAndClock()
	t.Cleanup(func() { _ = r.CloseWithError(context.Background(), errReaderClosed) })
	r.background.Start("reconnect", r.reconnectionLoop)
	r.reconnectFromBadStream <- newReconnectRequest(old, staleErr)

	traced := xtest.Receive(t, result, "pending reconnect request")
	got, err := r.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
	require.NoError(t, err, "a stale request must leave the replacement readable")
	require.Same(t, want, got)
	require.NoError(t, r.CloseWithError(ctx, errReaderClosed))
	require.ErrorIs(t, traced.reason, staleErr)
	require.ErrorIs(t, traced.err, errReconnectRequestOutdated)
	require.Equal(t, 1, starts)
	require.Len(t, result, 0)
	require.False(t, checked)
}

func TestTopicReaderReconnectorRetriesFailedReplacementWithLatestCause(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	controller := gomock.NewController(t)
	old := NewMockbatchedStreamReader(controller)
	old.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).MinTimes(1)
	replacement := NewMockbatchedStreamReader(controller)
	replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)

	streamErr := xerrors.Transport(status.Error(codes.Unavailable, "old stream failed"))
	connectErr := xerrors.Transport(status.Error(codes.Internal, "replacement failed"))
	var attemptedCauses []error
	r := &readerReconnector{
		streamVal:      old,
		connectTimeout: time.Minute,
		retrySettings:  topic.RetrySettings{StartTimeout: topic.DefaultStartTimeout},
		tracer: &trace.Topic{
			OnReaderReconnect: func(start trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
				return func(done trace.TopicReaderReconnectDoneInfo) {
					if !errors.Is(done.Error, errReconnectRequestOutdated) {
						attemptedCauses = append(attemptedCauses, start.Reason)
					}
				}
			},
		},
	}
	r.initChannelsAndClock()
	r.readerConnect = readerConnectFuncMock(
		readerConnectFuncAnswer{callback: func(context.Context) (batchedStreamReader, error) {
			// Another operation on the retired stream fails during replacement.
			r.fireReconnectOnRetryableError(old, streamErr)

			return nil, connectErr
		}},
		readerConnectFuncAnswer{stream: replacement},
	)
	t.Cleanup(func() { _ = r.CloseWithError(context.Background(), errReaderClosed) })
	r.background.Start("reconnect", r.reconnectionLoop)
	r.fireReconnectOnRetryableError(old, streamErr)
	require.NoError(t, r.WaitInit(ctx))
	require.NoError(t, r.CloseWithError(ctx, errReaderClosed))

	require.Equal(t, []error{streamErr, connectErr}, attemptedCauses)
}

func TestTopicReaderReconnectorStopsWhenRetryBudgetExpires(t *testing.T) {
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	clock := clockwork.NewFakeClockAt(time.Unix(0, 0))
	firstErr := xerrors.Transport(status.Error(codes.Unavailable, "first attempt failed"))
	secondErr := xerrors.Transport(status.Error(codes.Internal, "second attempt failed"))
	thirdErr := status.Error(codes.PermissionDenied, "attempt after retry budget expired")
	results := make(chan error, 3)
	r := &readerReconnector{
		clock:          clock,
		connectTimeout: 100 * time.Millisecond,
		retrySettings:  topic.RetrySettings{StartTimeout: time.Second},
		readerConnect: readerConnectFuncMock(
			readerConnectFuncAnswer{err: firstErr},
			readerConnectFuncAnswer{err: secondErr},
			readerConnectFuncAnswer{err: thirdErr},
		),
		tracer: &trace.Topic{
			OnReaderReconnect: func(trace.TopicReaderReconnectStartInfo) func(trace.TopicReaderReconnectDoneInfo) {
				return func(done trace.TopicReaderReconnectDoneInfo) { results <- done.Error }
			},
		},
	}
	r.initChannelsAndClock()
	t.Cleanup(func() { _ = r.CloseWithError(context.Background(), errReaderClosed) })
	loopDone := make(chan struct{})
	r.background.Start("reconnect", func(ctx context.Context) {
		defer close(loopDone)
		r.reconnectionLoop(ctx)
	})
	r.reconnectFromBadStream <- newReconnectRequest(nil, nil)

	require.ErrorIs(t, xtest.Receive(t, results, "first connection"), firstErr)
	require.NoError(t, clock.BlockUntilContext(ctx, 1))
	commitCtx, cancelCommit := context.WithTimeout(ctx, time.Second)
	defer cancelCommit()
	require.ErrorIs(t, r.Commit(commitCtx, topicreadercommon.CommitRange{}), firstErr)
	// This backoff exceeds the idle threshold, but no stream has been established.
	clock.Advance(2 * time.Second)
	require.ErrorIs(t, xtest.Receive(t, results, "replacement connection"), secondErr)

	// If the loop retries after the deadline, let the extra attempt return its distinct terminal error.
	waitCtx, cancel := context.WithCancel(ctx)
	advanced := make(chan struct{})
	go func() {
		defer close(advanced)
		if clock.BlockUntilContext(waitCtx, 1) == nil {
			clock.Advance(2 * time.Second)
		}
	}()
	err := r.WaitInit(ctx)
	cancel()
	<-advanced

	require.ErrorIs(t, err, secondErr)
	require.ErrorContains(t, err, "reconnection timeout")
	xtest.Receive(t, loopDone, "reconnect loop exit")
	require.Len(t, results, 0, "stopping the reader must not report another connection attempt")
}

// streamWithSessionID is a minimal batchedStreamReader stub that also implements
// readSessionIDer, allowing tests to verify ReadSessionID delegation without
// pulling in the full topicStreamReaderImpl.
type streamWithSessionID struct {
	MockbatchedStreamReader

	sessionID string
}

func (s *streamWithSessionID) ReadSessionID() string {
	return s.sessionID
}

func TestReaderReconnectorReadSessionID(t *testing.T) {
	t.Run("NilStream", func(t *testing.T) {
		r := &readerReconnector{}
		r.initChannelsAndClock()
		require.Equal(t, "", r.ReadSessionID())
	})

	t.Run("StreamWithoutSessionID", func(t *testing.T) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		// Plain mock does not implement readSessionIDer — should return empty string.
		stream := NewMockbatchedStreamReader(mc)
		r := &readerReconnector{
			streamVal:           stream,
			streamContextCancel: func(cause error) {},
			tracer:              &trace.Topic{},
		}
		r.initChannelsAndClock()
		require.Equal(t, "", r.ReadSessionID())
	})

	t.Run("StreamWithSessionID", func(t *testing.T) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		stream := &streamWithSessionID{
			MockbatchedStreamReader: *NewMockbatchedStreamReader(mc),
			sessionID:               "test-session-id",
		}
		r := &readerReconnector{
			streamVal:           stream,
			streamContextCancel: func(cause error) {},
			tracer:              &trace.Topic{},
		}
		r.initChannelsAndClock()
		require.Equal(t, "test-session-id", r.ReadSessionID())
	})
}

type readerConnectFuncAnswer struct {
	callback readerConnectFunc
	stream   batchedStreamReader
	err      error
}

func readerConnectFuncMock(answers ...readerConnectFuncAnswer) readerConnectFunc {
	return func(ctx context.Context) (batchedStreamReader, error) {
		res := answers[0]
		if len(answers) > 1 {
			answers = answers[1:]
		}

		if res.callback == nil {
			return res.stream, res.err
		}

		return res.callback(ctx)
	}
}
