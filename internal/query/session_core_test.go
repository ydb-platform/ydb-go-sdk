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

	client := NewMockQueryServiceClient(gomock.NewController(t))
	client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
		Status:    Ydb.StatusIds_SUCCESS,
		SessionId: "123",
	}, nil)
	client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).DoAndReturn(
		func(context.Context, *Ydb_Query.AttachSessionRequest, ...grpc.CallOption) (
			Ydb_Query_V1.QueryService_AttachSessionClient, error,
		) {
			cancel()

			return nil, context.Canceled
		},
	)

	returned := make(chan struct{})
	deleted := make(chan error, 1)
	client.EXPECT().DeleteSession(gomock.Any(), &Ydb_Query.DeleteSessionRequest{SessionId: "123"}).DoAndReturn(
		func(ctx context.Context, _ *Ydb_Query.DeleteSessionRequest, _ ...grpc.CallOption) (
			*Ydb_Query.DeleteSessionResponse, error,
		) {
			if _, ok := ctx.Deadline(); !ok {
				err := errors.New("DeleteSession has no deadline")
				deleted <- err

				return nil, err
			}
			select {
			case <-returned:
			case <-ctx.Done():
			}
			deleted <- ctx.Err()

			return &Ydb_Query.DeleteSessionResponse{}, nil
		},
	)

	_, err := CreateSession(ctx, client, config.New())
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
	for _, tt := range []struct {
		name     string
		response func(attachCtx context.Context) (*Ydb_Query.SessionState, error)
		check    func(err error) bool
	}{
		{
			name: "canceled before the response is accepted",
			response: func(attachCtx context.Context) (*Ydb_Query.SessionState, error) {
				<-attachCtx.Done()

				return &Ydb_Query.SessionState{Status: Ydb.StatusIds_SUCCESS}, nil
			},
			check: xerrors.IsContextError,
		},
		{
			name: "transport error is preserved",
			response: func(context.Context) (*Ydb_Query.SessionState, error) {
				err := xerrors.Transport(grpcStatus.Error(grpcCodes.PermissionDenied, ""))

				return nil, xerrors.Join(context.Canceled, err)
			},
			check: func(err error) bool {
				return xerrors.IsTransportError(err, grpcCodes.PermissionDenied) && !xerrors.IsContextError(err)
			},
		},
		{
			name: "server error is preserved",
			response: func(context.Context) (*Ydb_Query.SessionState, error) {
				return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAUTHORIZED))
			},
			check: func(err error) bool {
				return xerrors.IsOperationError(err, Ydb.StatusIds_UNAUTHORIZED)
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()

			client, attachCtx := attachSessionClient(t, func(attachCtx context.Context) (*Ydb_Query.SessionState, error) {
				cancel()

				return tt.response(attachCtx)
			})
			_, err := CreateSession(ctx, client, config.New())
			require.True(t, tt.check(err), "unexpected error: %v", err)
			require.Error(t, (*attachCtx).Err())
		})
	}
}

func TestCreateSessionAttachWaitContextRace(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		client, attachCtx := attachSessionClient(t, func(context.Context) (*Ydb_Query.SessionState, error) {
			go cancel()

			return &Ydb_Query.SessionState{Status: Ydb.StatusIds_SUCCESS}, nil
		})
		s, err := CreateSession(ctx, client, config.New())
		if err != nil {
			require.ErrorIs(t, err, context.Canceled)
			require.Error(t, (*attachCtx).Err())

			return
		}

		<-ctx.Done()
		require.NoError(t, (*attachCtx).Err(), "an attached session must not depend on the wait context")
		require.True(t, s.IsAlive())
		require.NoError(t, s.Close(t.Context()))
		require.Error(t, (*attachCtx).Err())
	}, xtest.StopAfter(time.Second))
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
				id:             "123",
				poolName:       "/local",
				onNodeShutdown: func(error) {},
			}
			core.status.Store(uint32(StatusIdle))

			attachStream := NewMockQueryService_AttachSessionClient(ctrl)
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
				poolName:       "/local",
				onNodeShutdown: func(error) {},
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

func TestSessionCoreNodeShutdownHintBansConnection(t *testing.T) {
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
		var banned atomic.Bool
		ctx = conn.WithBanCallback(ctx, func(cause error) {
			banned.Store(true)
			require.ErrorIs(t, cause, errNodeShutdownHint)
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
			return banned.Load() && !core.IsAlive()
		}, time.Second, time.Millisecond,
			"NodeShutdown hint must ban the connection and release the session",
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

// attachSessionClient returns a client whose attach stream responds with first once
// and then waits for cancellation, and a pointer to the context of that stream.
func attachSessionClient(
	t testing.TB, first func(attachCtx context.Context) (*Ydb_Query.SessionState, error),
) (*MockQueryServiceClient, *context.Context) {
	t.Helper()

	attachCtx := new(context.Context)
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)
	client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
		Status:    Ydb.StatusIds_SUCCESS,
		SessionId: "123",
	}, nil)
	client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.DeleteSessionResponse{}, nil).AnyTimes()

	attachStream := NewMockQueryService_AttachSessionClient(ctrl)
	stubAttachStreamContext(attachStream)
	gomock.InOrder(
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			return first(*attachCtx)
		}),
		attachStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.SessionState, error) {
			<-(*attachCtx).Done()

			return nil, (*attachCtx).Err()
		}).AnyTimes(),
	)
	client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).DoAndReturn(
		func(ctx context.Context, _ *Ydb_Query.AttachSessionRequest, _ ...grpc.CallOption) (
			Ydb_Query_V1.QueryService_AttachSessionClient, error,
		) {
			*attachCtx = ctx

			return attachStream, nil
		})

	return client, attachCtx
}
