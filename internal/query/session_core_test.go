package query

import (
	"context"
	"errors"
	"io"
	"runtime"
	"runtime/debug"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestSessionCorePreservesRowDecoding(t *testing.T) {
	cc := newWireResultConn(t, &wireResultServer{})
	for _, tt := range []struct {
		name string
		wire bool
	}{
		{name: "standard"},
		{name: "wire", wire: true},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client := Ydb_Query_V1.NewQueryServiceClient(cc)
			if tt.wire {
				client = WireQueryClient(client)
			}
			ctx := t.Context()
			decorated := struct {
				Ydb_Query_V1.QueryServiceClient
			}{client}
			c, err := newWithQueryServiceClient(ctx, decorated, cc, config.New(config.WithProtoWireDecoding(tt.wire)))
			require.NoError(t, err)
			defer c.Close(ctx)

			row, err := c.QueryRow(ctx, "SELECT id FROM test LIMIT 1")
			require.NoError(t, err)
			var id uint64
			require.NoError(t, row.Scan(&id))
			require.Equal(t, uint64(42), id)
			_, wire := row.(*wireRow)
			require.Equal(t, tt.wire, wire, "binding the session to its node must preserve row decoding")
		})
	}
}

func TestSessionCoreCancelAttachOnDone(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
			Status:    Ydb.StatusIds_SUCCESS,
			SessionId: "123",
		}, nil)
		attachStream := NewMockQueryService_AttachSessionClient(ctrl)
		stubAttachStreamContext(attachStream)
		var (
			corePtr        atomic.Pointer[sessionCore]
			startRecv      = make(chan struct{}, 1)
			stopRecv       = make(chan struct{}, 1)
			recvMsgCounter atomic.Uint32
		)
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			startRecv <- struct{}{}
			recvMsgCounter.Add(1)
			if c := corePtr.Load(); c != nil && c.closed.Load() {
				return nil, errSessionClosed
			}
			stopRecv <- struct{}{}

			return &Ydb_Query.SessionState{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil
		}).AnyTimes()
		client.EXPECT().AttachSession(gomock.Any(), &Ydb_Query.AttachSessionRequest{
			SessionId: "123",
		}).Return(attachStream, nil)
		core, err := Open(ctx, context.Background(), client)
		require.NoError(t, err)
		require.NotNil(t, core)
		corePtr.Store(core)
		<-stopRecv
		require.Equal(t, uint32(1), recvMsgCounter.Load())
		<-startRecv
		<-stopRecv
		require.Equal(t, uint32(2), recvMsgCounter.Load())
		<-startRecv
		core.releaseSession()
		require.GreaterOrEqual(t, recvMsgCounter.Load(), uint32(2))
		require.LessOrEqual(t, recvMsgCounter.Load(), uint32(3))
		require.Equal(t, core.Status(), StatusClosed.String())
	}, xtest.StopAfter(time.Second))
}

func TestSessionCoreAttachError(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
			Status:    Ydb.StatusIds_SUCCESS,
			SessionId: "123",
		}, nil)
		client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *Ydb_Query.DeleteSessionRequest, _ ...grpc.CallOption) (
				*Ydb_Query.DeleteSessionResponse, error,
			) {
				return &Ydb_Query.DeleteSessionResponse{}, nil
			})
		attachStream := NewMockQueryService_AttachSessionClient(ctrl)
		stubAttachStreamContext(attachStream)
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			return nil, errSessionClosed
		}).AnyTimes()
		client.EXPECT().AttachSession(gomock.Any(), &Ydb_Query.AttachSessionRequest{
			SessionId: "123",
		}).Return(attachStream, nil)
		var closedEvents atomic.Uint32
		core, err := Open(ctx, context.Background(), client,
			WithPoolName("/local"),
			WithTrace(&trace.Query{
				OnSessionClosed: func(trace.QuerySessionClosedInfo) {
					closedEvents.Add(1)
				},
			}),
		)
		require.ErrorIs(t, err, errSessionClosed)
		require.Nil(t, core)
		require.Zero(t, closedEvents.Load(), "initial attach failure must not close a working session")
	}, xtest.StopAfter(time.Second))
}

func TestCreateSessionDeletesSessionOnCanceledAttach(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	type traceKey struct{}
	cfg := config.New(config.WithTrace(&trace.Query{
		OnSessionCreate: func(info trace.QuerySessionCreateStartInfo) func(trace.QuerySessionCreateDoneInfo) {
			parent := *info.Context
			*info.Context = context.WithValue(parent, traceKey{}, true)

			return func(trace.QuerySessionCreateDoneInfo) { *info.Context = parent }
		},
	}))

	cc := newSessionConn(gomock.NewController(t))
	cc.EXPECT().NewStream(gomock.Any(), gomock.Any(),
		Ydb_Query_V1.QueryService_AttachSession_FullMethodName, gomock.Any()).DoAndReturn(
		func(context.Context, *grpc.StreamDesc, string, ...grpc.CallOption) (grpc.ClientStream, error) {
			cancel()

			return nil, context.Canceled
		},
	)

	returned := make(chan struct{})
	deleted := make(chan error, 1)
	cc.EXPECT().Invoke(gomock.Any(), Ydb_Query_V1.QueryService_DeleteSession_FullMethodName,
		&Ydb_Query.DeleteSessionRequest{SessionId: "123"}, gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ string, _, _ any, _ ...grpc.CallOption) error {
			if ctx.Value(traceKey{}) == nil {
				t.Error("DeleteSession lost the session creation trace context")
			}
			if _, ok := ctx.Deadline(); !ok {
				err := errors.New("DeleteSession has no deadline")
				deleted <- err

				return err
			}
			select {
			case <-returned:
			case <-ctx.Done():
			}
			deleted <- ctx.Err()

			return nil
		},
	)

	_, err := CreateSession(ctx, cc, cfg)
	close(returned)
	require.ErrorIs(t, err, context.Canceled)
	select {
	case err := <-deleted:
		require.NoError(t, err)
	case <-time.After(5 * time.Second):
		t.Fatal("DeleteSession was not called")
	}
}

func TestCreateSessionAttachWaitContext(t *testing.T) {
	serverDeadline := grpcStatus.Error(grpcCodes.DeadlineExceeded, "attach timeout")
	for _, tt := range []struct {
		name     string
		response func(attachCtx context.Context) error
		check    func(err error) bool
	}{
		{
			name: "canceled before the response is accepted",
			response: func(attachCtx context.Context) error {
				<-attachCtx.Done()

				return nil
			},
			check: xerrors.IsContextError,
		},
		{
			name: "transport error is preserved",
			response: func(context.Context) error {
				err := xerrors.Transport(grpcStatus.Error(grpcCodes.PermissionDenied, ""))

				return xerrors.Join(context.Canceled, err)
			},
			check: func(err error) bool {
				return xerrors.IsTransportError(err, grpcCodes.PermissionDenied) && !xerrors.IsContextError(err)
			},
		},
		{
			name: "server deadline is preserved",
			response: func(context.Context) error {
				return xerrors.Join(context.Canceled, xerrors.Transport(serverDeadline))
			},
			check: func(err error) bool {
				return errors.Is(err, serverDeadline) && !xerrors.IsContextError(err)
			},
		},
		{
			name: "server error is preserved",
			response: func(context.Context) error {
				return xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAUTHORIZED))
			},
			check: func(err error) bool {
				return xerrors.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			_, attachCtx, err := createSessionWithAttach(ctx, t, func(attachCtx context.Context) error {
				cancel()

				return tt.response(attachCtx)
			})
			require.True(t, tt.check(err), "unexpected error: %v", err)
			require.Error(t, attachCtx.Err())
		})
	}
}

func TestCreateSessionCanceledBeforeAttachCallback(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	waitCtx := delayedAfterFuncContext{Context: t.Context(), canceled: ctx}
	s, attachCtx, err := createSessionWithAttach(waitCtx, t, func(context.Context) error {
		cancel()

		return nil
	})
	if s != nil {
		_ = s.Close(t.Context())
	}
	require.ErrorIs(t, err, context.Canceled)
	require.Nil(t, s)
	require.ErrorIs(t, attachCtx.Err(), context.Canceled)
}

func TestCreateSessionAttachWaitContextRace(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		s, attachCtx, err := createSessionWithAttach(ctx, t, func(context.Context) error {
			go cancel()

			return nil
		})
		if err != nil {
			require.ErrorIs(t, err, context.Canceled)
			require.Error(t, attachCtx.Err())

			return
		}

		<-ctx.Done()
		require.NoError(t, attachCtx.Err(), "an attached session must not depend on the wait context")
		require.True(t, s.IsAlive())
		require.NoError(t, s.Close(t.Context()))
		require.Error(t, attachCtx.Err())
	}, xtest.StopAfter(time.Second))
}

func TestSessionCoreShutdownOnAttach(t *testing.T) {
	for _, tt := range []struct {
		name    string
		msg     *Ydb_Query.SessionState
		err     error
		penalty error
	}{
		{
			name: "NodeShutdown",
			msg: &Ydb_Query.SessionState{SessionHint: &Ydb_Query.SessionState_NodeShutdown{
				NodeShutdown: &Ydb_Query.NodeShutdownHint{},
			}},
			err:     conn.ErrNodeShutdown,
			penalty: conn.ErrNodeShutdown,
		},
		{
			name: "SessionShutdown",
			msg: &Ydb_Query.SessionState{SessionHint: &Ydb_Query.SessionState_SessionShutdown{
				SessionShutdown: &Ydb_Query.SessionShutdownHint{},
			}},
			err: errSessionShutdownHint,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := NewMockQueryServiceClient(ctrl)
			stream := NewMockQueryService_AttachSessionClient(ctrl)
			var penalty error
			stubAttachStreamContextWith(conn.WithPenaltyCallback(t.Context(), func(err error) {
				penalty = err
			}), stream)
			client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).Return(stream, nil)
			stream.EXPECT().Recv().Return(tt.msg, nil)

			core := &sessionCore{Client: client, Trace: &trace.Query{}}
			require.ErrorIs(t, core.attach(t.Context(), t.Context()), tt.err)
			require.ErrorIs(t, penalty, tt.penalty)
		})
	}
}

func TestSessionCoreClosedReasons(t *testing.T) {
	tests := []struct {
		name   string
		reason string
		msg    *Ydb_Query.SessionState
		err    error
	}{
		{
			name:   "AttachStreamClosed",
			reason: "attach_closed",
			err:    io.EOF,
		},
		{
			name:   "AttachStreamError",
			reason: "transport_error",
			err:    grpcStatus.Error(grpcCodes.Unavailable, "attach stream failed"),
		},
		{
			name:   "NodeShutdown",
			reason: "node_shutdown",
			msg: &Ydb_Query.SessionState{
				SessionHint: &Ydb_Query.SessionState_NodeShutdown{
					NodeShutdown: &Ydb_Query.NodeShutdownHint{},
				},
			},
		},
		{
			name:   "SessionShutdown",
			reason: "session_shutdown",
			msg: &Ydb_Query.SessionState{
				SessionHint: &Ydb_Query.SessionState_SessionShutdown{
					SessionShutdown: &Ydb_Query.SessionShutdownHint{},
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().DeleteSession(gomock.Any(), &Ydb_Query.DeleteSessionRequest{
				SessionId: "123",
			}).Return(&Ydb_Query.DeleteSessionResponse{}, nil)

			var events []trace.QuerySessionClosedInfo
			core := &sessionCore{
				Client: client,
				Trace: &trace.Query{
					OnSessionClosed: func(info trace.QuerySessionClosedInfo) {
						events = append(events, info)
					},
				},
				id:       "123",
				poolName: "/local",
			}
			core.status.Store(uint32(StatusIdle))

			attachStream := NewMockQueryService_AttachSessionClient(ctrl)
			stubAttachStreamContext(attachStream)
			attachStream.EXPECT().Recv().Return(test.msg, test.err)
			core.listenAttachStream(attachStream)
			require.NoError(t, core.Close(t.Context()))

			require.Equal(t, []trace.QuerySessionClosedInfo{{
				PoolName: "/local",
				Reason:   test.reason,
			}}, events)
		})
	}
}

func TestSessionCoreLocalCloseDoesNotReportClosedMetric(t *testing.T) {
	tests := []struct {
		name string
		msg  *Ydb_Query.SessionState
		err  error
	}{
		{
			name: "TransportError",
			err:  context.Canceled,
		},
		{
			name: "SessionShutdown",
			msg: &Ydb_Query.SessionState{
				SessionHint: &Ydb_Query.SessionState_SessionShutdown{
					SessionShutdown: &Ydb_Query.SessionShutdownHint{},
				},
			},
		},
		{
			name: "NodeShutdown",
			msg: &Ydb_Query.SessionState{
				SessionHint: &Ydb_Query.SessionState_NodeShutdown{
					NodeShutdown: &Ydb_Query.NodeShutdownHint{},
				},
			},
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			attachStream := NewMockQueryService_AttachSessionClient(ctrl)
			stubAttachStreamContext(attachStream)
			recvStarted := make(chan struct{})
			unblockRecv := make(chan struct{})
			attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
				close(recvStarted)
				<-unblockRecv

				return test.msg, test.err
			})

			var events atomic.Uint32
			core := &sessionCore{
				Trace: &trace.Query{
					OnSessionClosed: func(trace.QuerySessionClosedInfo) {
						events.Add(1)
					},
				},
				poolName: "/local",
			}
			core.status.Store(uint32(StatusIdle))

			done := make(chan struct{})
			go func() {
				defer close(done)
				core.listenAttachStream(attachStream)
			}()
			<-recvStarted
			core.closed.Store(true)
			close(unblockRecv)
			<-done

			require.Zero(t, events.Load())
		})
	}
}

func TestSessionCoreClosedMetricDisabledWithoutClientPool(t *testing.T) {
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)
	client.EXPECT().DeleteSession(gomock.Any(), &Ydb_Query.DeleteSessionRequest{
		SessionId: "123",
	}).Return(&Ydb_Query.DeleteSessionResponse{}, nil)

	var events atomic.Uint32
	core := &sessionCore{
		Client: client,
		Trace: &trace.Query{
			OnSessionClosed: func(trace.QuerySessionClosedInfo) {
				events.Add(1)
			},
		},
		id: "123",
	}
	core.status.Store(uint32(StatusIdle))

	attachStream := NewMockQueryService_AttachSessionClient(ctrl)
	attachStream.EXPECT().Recv().Return(nil, io.EOF)
	core.listenAttachStream(attachStream)
	require.NoError(t, core.Close(t.Context()))
	require.Zero(t, events.Load())
}

func TestSessionCoreClose(t *testing.T) {
	debug.SetTraceback("all")
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
			Status:    Ydb.StatusIds_SUCCESS,
			SessionId: "123",
		}, nil)
		attachStream := NewMockQueryService_AttachSessionClient(ctrl)
		stubAttachStreamContext(attachStream)
		var (
			corePtr        atomic.Pointer[sessionCore]
			startRecv      = make(chan struct{}, 1)
			stopRecv       = make(chan struct{}, 1)
			unblock        atomic.Bool
			sessionDeletes atomic.Uint32
		)
		unblock.Store(false)
		sessionDeletes.Store(0)
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			select {
			case startRecv <- struct{}{}:
			case <-t.Context().Done():
				return nil, t.Context().Err()
			}

			if c := corePtr.Load(); c != nil && c.closed.Load() {
				return nil, errSessionClosed
			}

			select {
			case stopRecv <- struct{}{}:
			case <-t.Context().Done():
				return nil, t.Context().Err()
			}

			return &Ydb_Query.SessionState{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil
		}).AnyTimes()
		client.EXPECT().AttachSession(gomock.Any(), &Ydb_Query.AttachSessionRequest{
			SessionId: "123",
		}).Return(attachStream, nil)
		client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).DoAndReturn(
			func(_ context.Context, _ *Ydb_Query.DeleteSessionRequest, _ ...grpc.CallOption) (
				*Ydb_Query.DeleteSessionResponse, error,
			) {
				if sessionDeletes.CompareAndSwap(0, 1) {
					return &Ydb_Query.DeleteSessionResponse{
						Status: Ydb.StatusIds_SUCCESS,
					}, nil
				}
				sessionDeletes.Add(1)

				return nil, errors.New("session not found")
			}).AnyTimes()
		core, err := Open(ctx, context.Background(), client)
		require.NoError(t, err)
		require.NotNil(t, core)
		corePtr.Store(core)
		<-stopRecv

		var wg sync.WaitGroup
		parallel := min(runtime.GOMAXPROCS(0), 10)
		for range parallel {
			wg.Add(1)
			go func() {
				defer wg.Done()
				for {
					if unblock.Load() {
						_ = core.Close(ctx)

						break
					}
				}
			}()
		}
		unblock.Store(true)
		wg.Wait()
		require.True(t, core.closed.Load())
		require.GreaterOrEqual(t, sessionDeletes.Load(), uint32(1))
		require.LessOrEqual(t, sessionDeletes.Load(), uint32(10))
	}, xtest.StopAfter(time.Second))
}

func TestSessionCoreNodeShutdownHintPenalizesConnection(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
			Status:    Ydb.StatusIds_SUCCESS,
			SessionId: "123",
			NodeId:    1,
		}, nil)

		var (
			firstRecv   atomic.Bool
			deliverHint = make(chan struct{})
			closeGate   sync.Once
		)
		t.Cleanup(func() {
			closeGate.Do(func() { close(deliverHint) })
		})

		attachStream := NewMockQueryService_AttachSessionClient(ctrl)
		var penalized atomic.Bool
		ctx = conn.WithPenaltyCallback(ctx, func(cause error) {
			penalized.Store(errors.Is(cause, conn.ErrNodeShutdown))
		})
		stubAttachStreamContextWith(ctx, attachStream)
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			if !firstRecv.Swap(true) {
				return &Ydb_Query.SessionState{
					Status: Ydb.StatusIds_SUCCESS,
				}, nil
			}

			<-deliverHint

			return &Ydb_Query.SessionState{
				Status: Ydb.StatusIds_SUCCESS,
				SessionHint: &Ydb_Query.SessionState_NodeShutdown{
					NodeShutdown: &Ydb_Query.NodeShutdownHint{},
				},
			}, nil
		}).AnyTimes()
		client.EXPECT().AttachSession(gomock.Any(), &Ydb_Query.AttachSessionRequest{
			SessionId: "123",
		}).Return(attachStream, nil)

		core, err := Open(ctx, context.Background(), client)
		require.NoError(t, err)
		require.NotNil(t, core)

		closeGate.Do(func() { close(deliverHint) })

		require.Eventually(t, func() bool {
			return penalized.Load() && !core.IsAlive()
		}, time.Second, time.Millisecond,
			"NodeShutdown hint must penalize the connection and release the session",
		)
		require.Equal(t, StatusClosed.String(), core.Status())
	}, xtest.StopAfter(time.Second))
}

func TestSessionCoreSessionShutdownHintClosesSession(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx := t.Context()

		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
			Status:    Ydb.StatusIds_SUCCESS,
			SessionId: "123",
		}, nil)

		var (
			firstRecv   atomic.Bool
			deliverHint = make(chan struct{})
			closeGate   sync.Once
		)
		t.Cleanup(func() {
			closeGate.Do(func() { close(deliverHint) })
		})

		attachStream := NewMockQueryService_AttachSessionClient(ctrl)
		stubAttachStreamContext(attachStream)
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			if !firstRecv.Swap(true) {
				return &Ydb_Query.SessionState{
					Status: Ydb.StatusIds_SUCCESS,
				}, nil
			}

			<-deliverHint

			return &Ydb_Query.SessionState{
				Status: Ydb.StatusIds_SUCCESS,
				SessionHint: &Ydb_Query.SessionState_SessionShutdown{
					SessionShutdown: &Ydb_Query.SessionShutdownHint{},
				},
			}, nil
		}).AnyTimes()
		client.EXPECT().AttachSession(gomock.Any(), &Ydb_Query.AttachSessionRequest{
			SessionId: "123",
		}).Return(attachStream, nil)

		core, err := Open(ctx, context.Background(), client)
		require.NoError(t, err)
		require.NotNil(t, core)

		closeGate.Do(func() { close(deliverHint) })

		require.Eventually(t, func() bool {
			return !core.IsAlive()
		}, time.Second, time.Millisecond,
			"SessionShutdown hint must release the session",
		)
		require.Equal(t, StatusClosed.String(), core.Status())
	})
}

//nolint:containedctx // The test separates closing Done from running AfterFunc callbacks.
type delayedAfterFuncContext struct {
	context.Context

	canceled context.Context
}

func (c delayedAfterFuncContext) Done() <-chan struct{} { return c.canceled.Done() }
func (c delayedAfterFuncContext) Err() error            { return c.canceled.Err() }
func (c delayedAfterFuncContext) AfterFunc(f func()) func() bool {
	return context.AfterFunc(c.Context, f)
}

func newSessionConn(ctrl *gomock.Controller) *mock.MockClientConnInterface {
	cc := mock.NewMockClientConnInterface(ctrl)
	cc.EXPECT().Invoke(gomock.Any(), Ydb_Query_V1.QueryService_CreateSession_FullMethodName,
		gomock.Any(), gomock.Any(), gomock.Any()).SetArg(3, Ydb_Query.CreateSessionResponse{
		Status:    Ydb.StatusIds_SUCCESS,
		SessionId: "123",
	})

	return cc
}

func createSessionWithAttach(
	ctx context.Context, t testing.TB, first func(context.Context) error,
) (*Session, context.Context, error) {
	t.Helper()

	ctrl := gomock.NewController(t)
	cc := newSessionConn(ctrl)
	cc.EXPECT().Invoke(gomock.Any(), Ydb_Query_V1.QueryService_DeleteSession_FullMethodName,
		gomock.Any(), gomock.Any(), gomock.Any()).Return(nil).AnyTimes()

	var attachCtx context.Context
	stream := mock.NewMockClientStream(ctrl)
	stream.EXPECT().SendMsg(&Ydb_Query.AttachSessionRequest{SessionId: "123"}).Return(nil)
	stream.EXPECT().CloseSend().Return(nil)
	gomock.InOrder(
		stream.EXPECT().RecvMsg(gomock.Any()).DoAndReturn(func(msg any) error {
			msg.(*Ydb_Query.SessionState).Status = Ydb.StatusIds_SUCCESS

			return first(attachCtx)
		}),
		stream.EXPECT().RecvMsg(gomock.Any()).DoAndReturn(func(any) error {
			<-attachCtx.Done()

			return attachCtx.Err()
		}).AnyTimes(),
	)
	cc.EXPECT().NewStream(gomock.Any(), gomock.Any(),
		Ydb_Query_V1.QueryService_AttachSession_FullMethodName, gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *grpc.StreamDesc, _ string, _ ...grpc.CallOption) (grpc.ClientStream, error) {
			attachCtx = ctx

			return stream, nil
		},
	)

	s, err := CreateSession(ctx, cc, config.New())

	return s, attachCtx, err
}
