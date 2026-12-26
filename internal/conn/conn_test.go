package conn

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	grpc_testing "google.golang.org/grpc/interop/grpc_testing"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	grpcStatus "google.golang.org/grpc/status"
	"google.golang.org/grpc/test/bufconn"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var _ grpc.ClientConnInterface = (*connMock)(nil)

type connMock struct {
	cc grpc.ClientConnInterface
}

func (c connMock) Invoke(ctx context.Context, method string, args any, reply any, opts ...grpc.CallOption) error {
	_, _, err := invoke(ctx, method, args, reply, c.cc, "", 0, opts...)

	return err
}

func (c connMock) NewStream(
	ctx context.Context, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	return c.cc.NewStream(ctx, desc, method, opts...)
}

func TestConn(t *testing.T) {
	t.Run("Invoke", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			ctx := xtest.Context(t)
			ctrl := gomock.NewController(t)
			cc := mock.NewMockClientConnInterface(ctrl)
			cc.EXPECT().Invoke(
				gomock.Any(),
				Ydb_Discovery_V1.DiscoveryService_WhoAmI_FullMethodName,
				&Ydb_Discovery.WhoAmIRequest{},
				&Ydb_Discovery.WhoAmIResponse{},
			).DoAndReturn(func(ctx context.Context, method string, args any, reply any, opts ...grpc.CallOption) error {
				res, ok := reply.(*Ydb_Discovery.WhoAmIResponse)
				if !ok {
					return fmt.Errorf("reply is not *Ydb_Discovery.WhoAmIResponse: %T", reply)
				}

				res.Operation = &Ydb_Operations.Operation{
					Ready:  true,
					Status: Ydb.StatusIds_SUCCESS,
				}

				return nil
			})
			client := Ydb_Discovery_V1.NewDiscoveryServiceClient(&connMock{
				cc,
			})
			response, err := client.WhoAmI(ctx, &Ydb_Discovery.WhoAmIRequest{})
			require.NoError(t, err)
			require.NotNil(t, response)
		})
		t.Run("TransportError", func(t *testing.T) {
			ctx := xtest.Context(t)
			ctrl := gomock.NewController(t)
			cc := mock.NewMockClientConnInterface(ctrl)
			expectedErr := grpcStatus.Error(grpcCodes.Unavailable, "")
			cc.EXPECT().Invoke(
				gomock.Any(),
				Ydb_Discovery_V1.DiscoveryService_WhoAmI_FullMethodName,
				&Ydb_Discovery.WhoAmIRequest{},
				&Ydb_Discovery.WhoAmIResponse{},
			).Return(expectedErr)
			client := Ydb_Discovery_V1.NewDiscoveryServiceClient(&connMock{
				cc,
			})
			response, err := client.WhoAmI(ctx, &Ydb_Discovery.WhoAmIRequest{})
			require.Error(t, err)
			require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
			require.Nil(t, response)
		})
		t.Run("ContextCanceledReturnsContextError", func(t *testing.T) {
			ctx, cancel := context.WithCancel(xtest.Context(t))
			cancel()

			ctrl := gomock.NewController(t)
			cc := mock.NewMockClientConnInterface(ctrl)
			cc.EXPECT().Invoke(
				gomock.Any(),
				Ydb_Discovery_V1.DiscoveryService_WhoAmI_FullMethodName,
				&Ydb_Discovery.WhoAmIRequest{},
				&Ydb_Discovery.WhoAmIResponse{},
			).Return(grpcStatus.Error(grpcCodes.Canceled, "rpc canceled"))

			client := Ydb_Discovery_V1.NewDiscoveryServiceClient(&connMock{
				cc,
			})
			response, err := client.WhoAmI(ctx, &Ydb_Discovery.WhoAmIRequest{})
			require.Error(t, err)
			require.ErrorIs(t, err, context.Canceled)
			require.False(t, xerrors.IsTransportError(err, grpcCodes.Canceled))
			require.Nil(t, response)
		})
		t.Run("OperationNotReady", func(t *testing.T) {
			reply := &Ydb_Discovery.WhoAmIResponse{
				Operation: &Ydb_Operations.Operation{Ready: false, Status: Ydb.StatusIds_UNAVAILABLE},
			}
			cc := mock.NewMockClientConnInterface(gomock.NewController(t))
			cc.EXPECT().Invoke(gomock.Any(), "/test", nil, reply).Return(nil)

			_, _, err := invoke(t.Context(), "/test", nil, reply, cc, "", 0)
			require.ErrorIs(t, err, errOperationNotReady)
		})
		t.Run("OperationError", func(t *testing.T) {
			ctx := xtest.Context(t)
			ctrl := gomock.NewController(t)
			t.Run("discovery.WhoAmI", func(t *testing.T) {
				cc := mock.NewMockClientConnInterface(ctrl)
				cc.EXPECT().Invoke(
					gomock.Any(),
					Ydb_Discovery_V1.DiscoveryService_WhoAmI_FullMethodName,
					&Ydb_Discovery.WhoAmIRequest{},
					&Ydb_Discovery.WhoAmIResponse{},
				).DoAndReturn(func(ctx context.Context, method string, args any, reply any, opts ...grpc.CallOption) error {
					res, ok := reply.(*Ydb_Discovery.WhoAmIResponse)
					if !ok {
						return fmt.Errorf("reply is not *Ydb_Discovery.WhoAmIResponse: %T", reply)
					}

					res.Operation = &Ydb_Operations.Operation{
						Ready:  true,
						Status: Ydb.StatusIds_UNAVAILABLE,
					}

					return nil
				})
				client := Ydb_Discovery_V1.NewDiscoveryServiceClient(&connMock{
					cc,
				})
				response, err := client.WhoAmI(ctx, &Ydb_Discovery.WhoAmIRequest{})
				require.Error(t, err)
				require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
				require.Nil(t, response)
			})
			t.Run("query.BeginTransaction", func(t *testing.T) {
				cc := mock.NewMockClientConnInterface(ctrl)
				cc.EXPECT().Invoke(
					gomock.Any(),
					Ydb_Query_V1.QueryService_BeginTransaction_FullMethodName,
					&Ydb_Query.BeginTransactionRequest{},
					&Ydb_Query.BeginTransactionResponse{},
				).DoAndReturn(func(ctx context.Context, method string, args any, reply any, opts ...grpc.CallOption) error {
					res, ok := reply.(*Ydb_Query.BeginTransactionResponse)
					if !ok {
						return fmt.Errorf("reply is not *Ydb_Query.BeginTransactionResponse: %T", reply)
					}

					res.Status = Ydb.StatusIds_UNAVAILABLE

					return nil
				})
				client := Ydb_Query_V1.NewQueryServiceClient(&connMock{
					cc,
				})
				response, err := client.BeginTransaction(ctx, &Ydb_Query.BeginTransactionRequest{})
				require.Error(t, err)
				require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
				require.Nil(t, response)
			})
		})
	})
}

func TestModificationMark(t *testing.T) {
	t.Run("NewMarkCanRetry", func(t *testing.T) {
		mark := &modificationMark{}
		require.True(t, mark.canRetry())
	})

	t.Run("DirtyMarkCannotRetry", func(t *testing.T) {
		mark := &modificationMark{}
		mark.markDirty()
		require.False(t, mark.canRetry())
	})

	t.Run("MarkDirtyMultipleTimes", func(t *testing.T) {
		mark := &modificationMark{}
		mark.markDirty()
		mark.markDirty()
		require.False(t, mark.canRetry())
	})
}

func TestMarkContext(t *testing.T) {
	t.Run("MarkContextCreatesNewMark", func(t *testing.T) {
		ctx := context.Background()
		newCtx, mark := markContext(ctx)
		require.NotNil(t, newCtx)
		require.NotNil(t, mark)
		require.True(t, mark.canRetry())
	})

	t.Run("GetContextMarkFromMarkedContext", func(t *testing.T) {
		ctx := context.Background()
		ctx, mark := markContext(ctx)
		retrievedMark := getContextMark(ctx)
		require.NotNil(t, retrievedMark)
		require.Equal(t, mark, retrievedMark)
	})

	t.Run("GetContextMarkFromUnmarkedContext", func(t *testing.T) {
		ctx := context.Background()
		mark := getContextMark(ctx)
		require.NotNil(t, mark)
		require.True(t, mark.canRetry())
	})

	t.Run("MarkFromContextReflectsDirtyState", func(t *testing.T) {
		ctx := context.Background()
		ctx, mark := markContext(ctx)
		mark.markDirty()
		retrievedMark := getContextMark(ctx)
		require.False(t, retrievedMark.canRetry())
	})
}

func TestReplyWrapper(t *testing.T) {
	t.Run("OperationResponse", func(t *testing.T) {
		resp := &Ydb_Discovery.WhoAmIResponse{
			Operation: &Ydb_Operations.Operation{
				Id:     "test-op-id",
				Ready:  true,
				Status: Ydb.StatusIds_SUCCESS,
			},
		}

		opID, issues := replyWrapper(resp)
		require.Equal(t, "test-op-id", opID)
		require.Empty(t, issues)
	})

	t.Run("StatusResponse", func(t *testing.T) {
		resp := &Ydb_Query.BeginTransactionResponse{
			Status: Ydb.StatusIds_SUCCESS,
		}

		opID, issues := replyWrapper(resp)
		require.Empty(t, opID)
		require.Empty(t, issues)
	})

	t.Run("NonOperationResponse", func(t *testing.T) {
		resp := &Ydb_Discovery.WhoAmIRequest{}

		opID, issues := replyWrapper(resp)
		require.Empty(t, opID)
		require.Empty(t, issues)
	})
}

func TestConnEndpoint(t *testing.T) {
	e := endpoint.New("test-endpoint:2135", endpoint.WithID(123))
	c := &Conn{endpoint: e}
	require.Equal(t, "test-endpoint:2135", c.Address())
	require.Equal(t, uint32(123), c.NodeID())
	require.Same(t, e, c.Endpoint())

	stream := &grpcClientStream{parentConn: c}
	require.Same(t, e, stream.Endpoint())

	var noConn *Conn
	require.Equal(t, uint32(0), noConn.NodeID())
	require.Nil(t, noConn.Endpoint())
}

func TestConnPropagatesTraceContext(t *testing.T) {
	const (
		traceparent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01"
		method      = "/test"
	)
	checkContext := func(ctx context.Context) {
		md, ok := metadata.FromOutgoingContext(ctx)
		require.True(t, ok)
		require.Equal(t, []string{traceparent}, md.Get(meta.HeaderTraceParent))
		require.Len(t, md.Get(meta.HeaderTraceID), 1)
	}

	e := endpoint.New("passthrough:///test")
	streamErr := grpcStatus.Error(grpcCodes.Unavailable, "stream creation failed")
	c := newTestAdapter(t, e, &trace.Driver{
		OnConnInvoke: func(info trace.DriverConnInvokeStartInfo) func(trace.DriverConnInvokeDoneInfo) {
			require.Same(t, e, info.Endpoint)
			require.Equal(t, trace.Method(method), info.Method)
			*info.Context = meta.WithTraceParent(*info.Context, traceparent)

			return nil
		},
		OnConnNewStream: func(info trace.DriverConnNewStreamStartInfo) func(trace.DriverConnNewStreamDoneInfo) {
			require.Same(t, e, info.Endpoint)
			require.Equal(t, trace.Method(method), info.Method)
			*info.Context = meta.WithTraceParent(*info.Context, traceparent)

			return nil
		},
	}, grpc.WithUnaryInterceptor(func(
		ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		checkContext(ctx)

		return nil
	}), grpc.WithStreamInterceptor(func(
		ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		checkContext(ctx)

		return nil, streamErr
	}))

	ctx := WithoutWrapping(t.Context())
	require.NoError(t, c.Invoke(ctx, method, nil, nil))
	_, err := c.NewStream(ctx, &grpc.StreamDesc{}, method)
	require.ErrorIs(t, err, streamErr)
}

func TestStatsHandler(t *testing.T) {
	t.Run("TagRPC", func(t *testing.T) {
		handler := statsHandler{}
		ctx := context.Background()
		newCtx := handler.TagRPC(ctx, &stats.RPCTagInfo{})
		require.Equal(t, ctx, newCtx)
	})

	t.Run("TagConn", func(t *testing.T) {
		handler := statsHandler{}
		ctx := context.Background()
		newCtx := handler.TagConn(ctx, &stats.ConnTagInfo{})
		require.Equal(t, ctx, newCtx)
	})

	t.Run("HandleConn", func(t *testing.T) {
		ctx := t.Context()
		e := endpoint.New("test")
		var changes [][2]trace.ConnState
		handler := statsHandler{
			endpoint: e,
			trace: &trace.Driver{
				OnConnStateChange: func(start trace.DriverConnStateChangeStartInfo) func(trace.DriverConnStateChangeDoneInfo) {
					require.Same(t, e, start.Endpoint)
					require.Equal(t, ctx, *start.Context)

					return func(done trace.DriverConnStateChangeDoneInfo) {
						changes = append(changes, [2]trace.ConnState{start.State, done.State})
					}
				},
			},
		}
		handler.HandleConn(ctx, &stats.ConnBegin{})
		handler.HandleConn(ctx, &stats.ConnBegin{})
		handler.HandleConn(ctx, nil)
		handler.HandleConn(ctx, &stats.ConnEnd{})
		handler.HandleConn(ctx, &stats.ConnEnd{})
		require.Equal(t, [][2]trace.ConnState{
			{state.Created, state.Online},
			{state.Created, state.Online},
			{state.Online, state.Destroyed},
			{state.Online, state.Destroyed},
		}, changes)
	})

	t.Run("HandleRPC_Begin", func(t *testing.T) {
		handler := statsHandler{}
		ctx, mark := markContext(context.Background())
		require.True(t, mark.canRetry())
		handler.HandleRPC(ctx, &stats.Begin{})
		// Begin should not mark as dirty
		require.True(t, mark.canRetry())
	})

	t.Run("HandleRPC_End", func(t *testing.T) {
		handler := statsHandler{}
		ctx, mark := markContext(context.Background())
		require.True(t, mark.canRetry())
		handler.HandleRPC(ctx, &stats.End{})
		// End should not mark as dirty
		require.True(t, mark.canRetry())
	})

	t.Run("HandleRPC_Other", func(t *testing.T) {
		handler := statsHandler{}
		ctx, mark := markContext(context.Background())
		require.True(t, mark.canRetry())
		handler.HandleRPC(ctx, &stats.InPayload{})
		// Other stats should mark as dirty
		require.False(t, mark.canRetry())
	})
}

func TestConnNewStreamWithoutWrappingPreservesStatus(t *testing.T) {
	ctx, cancel := context.WithCancel(WithoutWrapping(t.Context()))
	cancel()

	for _, code := range []grpcCodes.Code{grpcCodes.Canceled, grpcCodes.DeadlineExceeded} {
		t.Run(code.String(), func(t *testing.T) {
			expected := grpcStatus.Error(code, "stream creation failed")
			c := newTestAdapter(t, endpoint.New("test"), &trace.Driver{}, grpc.WithStreamInterceptor(func(
				context.Context, *grpc.StreamDesc, *grpc.ClientConn, string, grpc.Streamer, ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				return nil, expected
			}))
			_, err := c.NewStream(ctx, &grpc.StreamDesc{}, "/test")
			require.Same(t, expected, err)
		})
	}
}

func TestConnWrappedRPCErrors(t *testing.T) {
	interceptorErr := fmt.Errorf("interceptor failed: %w", context.DeadlineExceeded)
	tests := []struct {
		name       string
		rpcErr     error
		cancel     bool
		sent       bool
		contextErr error
		retryable  bool
	}{
		{
			name:       "ContextErrorFromInterceptor",
			rpcErr:     interceptorErr,
			contextErr: interceptorErr,
		},
		{
			name:       "CanceledContext",
			rpcErr:     grpcStatus.Error(grpcCodes.Canceled, "rpc canceled"),
			cancel:     true,
			contextErr: context.Canceled,
		},
		{
			name:      "ServerCanceledWhileContextIsActive",
			rpcErr:    grpcStatus.Error(grpcCodes.Canceled, "server canceled"),
			retryable: true,
		},
		{
			name:   "MessageTooLargeToSend",
			rpcErr: grpcStatus.Error(grpcCodes.ResourceExhausted, "trying to send message larger than max (100 vs. 10)"),
		},
		{
			name:   "MessageTooLarge",
			rpcErr: grpcStatus.Error(grpcCodes.ResourceExhausted, "grpc: message too large (100 bytes)"),
		},
		{
			name:      "ResourceExhausted",
			rpcErr:    grpcStatus.Error(grpcCodes.ResourceExhausted, "resource exhausted"),
			retryable: true,
		},
		{
			name:   "OutOfRange",
			rpcErr: grpcStatus.Error(grpcCodes.OutOfRange, "permanent failure"),
		},
		{
			name:   "InvalidArgument",
			rpcErr: grpcStatus.Error(grpcCodes.InvalidArgument, "invalid argument"),
		},
		{
			name:   "UnavailableAfterSendAndCancellation",
			rpcErr: grpcStatus.Error(grpcCodes.Unavailable, "transport failed"),
			cancel: true,
			sent:   true,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			if tt.cancel {
				cancel()
			}
			failRPC := func(ctx context.Context) error {
				if tt.sent {
					statsHandler{}.HandleRPC(ctx, &stats.OutHeader{})
				}

				return tt.rpcErr
			}
			c := newTestAdapter(t, endpoint.New("test"), &trace.Driver{}, grpc.WithUnaryInterceptor(func(
				ctx context.Context, _ string, _, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
			) error {
				return failRPC(ctx)
			}), grpc.WithStreamInterceptor(func(
				ctx context.Context, _ *grpc.StreamDesc, _ *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption,
			) (grpc.ClientStream, error) {
				return nil, failRPC(ctx)
			}))

			unaryErr := c.Invoke(ctx, "/test", nil, nil)
			stream, streamErr := c.NewStream(ctx, &grpc.StreamDesc{}, "/test")
			require.Nil(t, stream)
			for _, err := range []error{unaryErr, streamErr} {
				require.Equal(t, tt.retryable, xerrors.IsRetryableError(err))
				require.Equal(t, tt.retryable, retry.Check(err).MustRetry(false))
				if tt.contextErr != nil {
					require.ErrorIs(t, err, tt.contextErr)
					require.False(t, xerrors.IsTransportError(err))
				} else {
					require.ErrorIs(t, err, tt.rpcErr)
					require.True(t, xerrors.IsTransportError(err, grpcStatus.Code(tt.rpcErr)))
				}
			}
		})
	}
}

func TestConnStreamFinish(t *testing.T) {
	for _, finish := range []string{"Server", "CancelContext", "CloseConnection"} {
		t.Run(finish, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			service := &inFlightTestService{halfClosed: make(chan struct{}), release: make(chan struct{})}
			listener := bufconn.Listen(1 << 20)
			server := grpc.NewServer()
			grpc_testing.RegisterTestServiceServer(server, service)
			t.Cleanup(server.Stop)
			t.Cleanup(func() { _ = listener.Close() })
			go func() { _ = server.Serve(listener) }()
			finished := make(chan struct{})
			requireActive := func() {
				t.Helper()
				select {
				case <-finished:
					t.Fatal("stream finished prematurely")
				default:
				}
			}
			c := newTestAdapter(t, endpoint.New("passthrough:///test"), &trace.Driver{
				OnConnStreamFinish: func(trace.DriverConnStreamFinishInfo) { close(finished) },
			}, grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
				return listener.DialContext(ctx)
			}))
			streamCtx, stopStream := context.WithCancel(ctx)
			defer stopStream()
			stream, err := grpc_testing.NewTestServiceClient(c).FullDuplexCall(streamCtx)
			require.NoError(t, err)
			requireActive()
			require.NoError(t, stream.Send(&grpc_testing.StreamingOutputCallRequest{}))
			_, err = stream.Recv()
			require.NoError(t, err)
			requireActive()
			require.NoError(t, stream.CloseSend())
			select {
			case <-service.halfClosed:
			case <-ctx.Done():
				t.Fatal("server did not observe half-close")
			}
			requireActive()
			switch finish {
			case "Server":
				close(service.release)
			case "CancelContext":
				stopStream()
			case "CloseConnection":
				c.value.pool.Put(ctx, c)
				require.Equal(t, state.Destroyed, c.State())
				select {
				case <-finished:
				case <-ctx.Done():
					t.Fatal("closing the connection did not finish the stream")
				}
				require.NoError(t, streamCtx.Err())
			}
			_, err = stream.Recv()
			switch finish {
			case "Server":
				require.ErrorIs(t, err, io.EOF)
			case "CancelContext":
				require.True(t, xerrors.IsTransportError(err, grpcCodes.Canceled))
			case "CloseConnection":
				require.True(t, xerrors.IsTransportError(err), "received %v", err)
			}
			select {
			case <-finished:
			case <-ctx.Done():
				t.Fatal("stream did not finish")
			}
		})
	}
}

// The interceptor skips transport to measure the SDK and gRPC call wrappers.
func BenchmarkConnInvoke(b *testing.B) {
	for _, parallel := range []bool{false, true} {
		name := "Serial"
		if parallel {
			name = "Parallel"
		}
		b.Run(name, func(b *testing.B) {
			ctx := WithoutWrapping(b.Context())
			c := newTestAdapter(b, endpoint.New("test"), &trace.Driver{}, grpc.WithUnaryInterceptor(func(
				context.Context, string, any, any, *grpc.ClientConn, grpc.UnaryInvoker, ...grpc.CallOption,
			) error {
				return nil
			}))
			require.NoError(b, c.Invoke(ctx, "/test", nil, nil))
			b.ReportAllocs()
			b.ResetTimer()
			if parallel {
				b.RunParallel(func(pb *testing.PB) {
					for pb.Next() {
						if err := c.Invoke(ctx, "/test", nil, nil); err != nil {
							b.Error(err)
						}
					}
				})
			} else {
				for range b.N {
					if err := c.Invoke(ctx, "/test", nil, nil); err != nil {
						b.Fatal(err)
					}
				}
			}
		})
	}
}

func newTestAdapter(t testing.TB, e endpoint.Endpoint, tr *trace.Driver, opts ...grpc.DialOption) *Conn {
	t.Helper()
	pool := newTestPool(t, &mockConfig{
		driverTrace:  tr,
		grpcDialOpts: append(opts, grpc.WithTransportCredentials(insecure.NewCredentials())),
	})

	return getTestConn(t, pool, e)
}

type inFlightTestService struct {
	grpc_testing.UnimplementedTestServiceServer

	halfClosed chan struct{}
	release    chan struct{}
}

func (s *inFlightTestService) FullDuplexCall(stream grpc_testing.TestService_FullDuplexCallServer) error {
	for {
		_, err := stream.Recv()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			return err
		}
		if err = stream.Send(&grpc_testing.StreamingOutputCallResponse{}); err != nil {
			return err
		}
	}
	close(s.halfClosed)
	select {
	case <-s.release:
		return nil
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}
