package query

import (
	"context"
	"errors"
	"io"
	"math/rand"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Query_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_TableStats"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/pool"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestNewRowDecoding(t *testing.T) {
	for _, tt := range []struct {
		name string
		opts []config.Option
		want Ydb_Query_V1.QueryServiceClient
	}{
		{name: "default", want: Ydb_Query_V1.NewQueryServiceClient(nil)},
		{name: "enabled", opts: []config.Option{config.WithProtoWireDecoding(true)}, want: wireQueryClient{}},
		{
			name: "disabled",
			opts: []config.Option{config.WithProtoWireDecoding(false)},
			want: Ydb_Query_V1.NewQueryServiceClient(nil),
		},
		{
			name: "last option wins",
			opts: []config.Option{config.WithProtoWireDecoding(true), config.WithProtoWireDecoding(false)},
			want: Ydb_Query_V1.NewQueryServiceClient(nil),
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			client, err := New(t.Context(), nil, config.New(tt.opts...))
			require.NoError(t, err)
			defer client.Close(t.Context())

			require.IsType(t, tt.want, client.client)
		})
	}
}

func TestCreateSessionDoesNotRetryNonRetryableErrorAfterAttemptContextDeadline(t *testing.T) {
	const createSessionTimeout = 10 * time.Millisecond

	nonRetryableErr := xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_REQUEST))
	ctrl := gomock.NewController(t)
	cc := mock.NewMockClientConnInterface(ctrl)
	cc.EXPECT().Invoke(gomock.Any(), Ydb_Query_V1.QueryService_CreateSession_FullMethodName,
		gomock.Any(), gomock.Any(), gomock.Any()).Return(nonRetryableErr)

	cfg := config.New(
		config.WithSessionCreateTimeout(createSessionTimeout),
		config.WithTrace(&trace.Query{
			OnSessionCreate: func(info trace.QuerySessionCreateStartInfo) func(trace.QuerySessionCreateDoneInfo) {
				createCtx := *info.Context

				return func(info trace.QuerySessionCreateDoneInfo) {
					if info.Error != nil {
						<-createCtx.Done()
					}
				}
			},
		}),
	)

	_, err := CreateSession(t.Context(), cc, cfg)

	require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_BAD_REQUEST))
}

func TestClientQueryRowSnapshotRO(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	service := NewMockQueryServiceClient(ctrl)
	stream := newExecuteQueryStreamMock(ctrl)
	stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
		Status:    Ydb.StatusIds_SUCCESS,
		ResultSet: &Ydb.ResultSet{Rows: []*Ydb.Value{{}}},
	}, nil)
	stream.EXPECT().Recv().Return(nil, io.EOF)
	service.EXPECT().ExecuteQuery(gomock.Any(), gomock.Cond(func(v any) bool {
		control := v.(*Ydb_Query.ExecuteQueryRequest).GetTxControl()

		return control.GetBeginTx().GetSnapshotReadOnly() != nil && control.GetCommitTx()
	})).Return(stream, nil)
	client, err := newWithQueryServiceClient(ctx, service, nil, config.New(config.AllowImplicitSessions()))
	require.NoError(t, err)
	defer client.Close(ctx)

	row, err := client.QueryRow(ctx, "SELECT 1", query.SnapshotRO)
	require.NoError(t, err)
	require.NotNil(t, row)
}

func TestClient(t *testing.T) {
	ctx := t.Context()
	t.Run("createSession", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			attachStream := NewMockQueryService_AttachSessionClient(ctrl)
			stubAttachStreamContext(attachStream)
			attachStream.EXPECT().Recv().Return(&Ydb_Query.SessionState{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil).AnyTimes()
			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
				Status:    Ydb.StatusIds_SUCCESS,
				SessionId: "test",
			}, nil)
			client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).Return(attachStream, nil)
			client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.DeleteSessionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil)
			attached := 0
			s, err := createSession(ctx, context.Background(), client, WithTrace(
				&trace.Query{
					OnSessionAttach: func(info trace.QuerySessionAttachStartInfo) func(info trace.QuerySessionAttachDoneInfo) {
						return func(info trace.QuerySessionAttachDoneInfo) {
							if info.Error == nil {
								attached++
							}
						}
					},
					OnSessionDelete: func(info trace.QuerySessionDeleteStartInfo) func(info trace.QuerySessionDeleteDoneInfo) {
						attached--

						return nil
					},
				},
			))
			require.NoError(t, err)
			require.EqualValues(t, "test", s.ID())
			require.EqualValues(t, 1, attached)
			err = s.Close(ctx)
			require.NoError(t, err)
			require.EqualValues(t, 0, attached)
		})
		t.Run("TransportError", func(t *testing.T) {
			t.Run("OnCall", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(nil, grpcStatus.Error(grpcCodes.Unavailable, ""))
				_, err := createSession(ctx, context.Background(), client)
				require.Error(t, err)
				require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
			})
			t.Run("OnAttach", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
					Status:    Ydb.StatusIds_SUCCESS,
					SessionId: "test",
				}, nil)
				client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).Return(nil, grpcStatus.Error(grpcCodes.Unavailable, ""))
				client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).Return(nil, grpcStatus.Error(grpcCodes.Unavailable, ""))
				_, err := createSession(ctx, context.Background(), client)
				require.Error(t, err)
				require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
			})
			t.Run("OnRecv", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				attachStream := NewMockQueryService_AttachSessionClient(ctrl)
				stubAttachStreamContext(attachStream)
				attachStream.EXPECT().Recv().Return(nil, grpcStatus.Error(grpcCodes.Unavailable, "")).AnyTimes()
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
					Status:    Ydb.StatusIds_SUCCESS,
					SessionId: "test",
				}, nil)
				client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).Return(attachStream, nil)
				client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.DeleteSessionResponse{
					Status: Ydb.StatusIds_SUCCESS,
				}, nil)
				_, err := createSession(ctx, context.Background(), client)
				require.Error(t, err)
				require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
			})
		})
		t.Run("OperationError", func(t *testing.T) {
			t.Run("OnCall", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(nil,
					xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE)),
				)
				_, err := createSession(ctx, context.Background(), client)
				require.Error(t, err)
				require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
			})
			t.Run("OnRecv", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				attachStream := NewMockQueryService_AttachSessionClient(ctrl)
				stubAttachStreamContext(attachStream)
				attachStream.EXPECT().Recv().Return(nil,
					xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE)),
				)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().CreateSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CreateSessionResponse{
					Status:    Ydb.StatusIds_SUCCESS,
					SessionId: "test",
				}, nil)
				client.EXPECT().AttachSession(gomock.Any(), gomock.Any()).Return(attachStream, nil)
				client.EXPECT().DeleteSession(gomock.Any(), gomock.Any()).Return(&Ydb_Query.DeleteSessionResponse{
					Status: Ydb.StatusIds_SUCCESS,
				}, nil)
				_, err := createSession(ctx, context.Background(), client)
				require.Error(t, err)
				require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
			})
		})
	})
	t.Run("Do", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			var visited bool
			err := do(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				return newTestSession("123"), nil
			}), func(ctx context.Context, s *Session) error {
				visited = true

				return nil
			})
			require.NoError(t, err)
			require.True(t, visited)
		})
		t.Run("RetryableError", func(t *testing.T) {
			counter := 0
			err := do(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				return newTestSession("123"), nil
			}), func(ctx context.Context, s *Session) error {
				counter++
				if counter < 10 {
					return xerrors.Retryable(errors.New(""))
				}

				return nil
			})
			require.NoError(t, err)
			require.Equal(t, 10, counter)
		})
	})
	t.Run("DoTx", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			t.Run("LazyTx", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
					client := NewMockQueryServiceClient(ctrl)
					stream := newExecuteQueryStreamMock(ctrl)
					stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
						client.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CommitTransactionResponse{
							Status: Ydb.StatusIds_SUCCESS,
						}, nil)

						return &Ydb_Query.ExecuteQueryResponsePart{
							Status: Ydb.StatusIds_SUCCESS,
							TxMeta: &Ydb_Query.TransactionMeta{
								Id: "456",
							},
							ResultSetIndex: 0,
							ResultSet: &Ydb.ResultSet{
								Columns: []*Ydb.Column{
									{
										Name: "a",
										Type: &Ydb.Type{
											Type: &Ydb.Type_TypeId{
												TypeId: Ydb.Type_UINT64,
											},
										},
									},
									{
										Name: "b",
										Type: &Ydb.Type{
											Type: &Ydb.Type_TypeId{
												TypeId: Ydb.Type_UTF8,
											},
										},
									},
								},
								Rows: []*Ydb.Value{
									{
										Items: []*Ydb.Value{{
											Value: &Ydb.Value_Uint64Value{
												Uint64Value: 1,
											},
										}, {
											Value: &Ydb.Value_TextValue{
												TextValue: "1",
											},
										}},
									},
									{
										Items: []*Ydb.Value{{
											Value: &Ydb.Value_Uint64Value{
												Uint64Value: 2,
											},
										}, {
											Value: &Ydb.Value_TextValue{
												TextValue: "2",
											},
										}},
									},
									{
										Items: []*Ydb.Value{{
											Value: &Ydb.Value_Uint64Value{
												Uint64Value: 3,
											},
										}, {
											Value: &Ydb.Value_TextValue{
												TextValue: "3",
											},
										}},
									},
								},
							},
						}, nil
					})
					stream.EXPECT().Recv().Return(nil, io.EOF)
					client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

					return newTestSessionWithClient("123", client, true), nil
				}), func(ctx context.Context, tx query.TxActor) error {
					defer func() {
						require.Equal(t, "456", tx.ID())
					}()

					return tx.Exec(ctx, "")
				}, tx.NewSettings(tx.WithDefaultTxMode()), nil)
				require.NoError(t, err)
			})
			t.Run("NoLazyTx", func(t *testing.T) {
				ctrl := gomock.NewController(t)
				err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
					client := NewMockQueryServiceClient(ctrl)
					client.EXPECT().BeginTransaction(gomock.Any(), gomock.Any()).DoAndReturn(
						func(ctx context.Context, request *Ydb_Query.BeginTransactionRequest, option ...grpc.CallOption) (
							*Ydb_Query.BeginTransactionResponse, error,
						) {
							client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
								func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
									Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
								) {
									stream := newExecuteQueryStreamMock(ctrl)
									stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
										client.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CommitTransactionResponse{
											Status: Ydb.StatusIds_SUCCESS,
										}, nil)

										return &Ydb_Query.ExecuteQueryResponsePart{
											Status: Ydb.StatusIds_SUCCESS,
											TxMeta: &Ydb_Query.TransactionMeta{
												Id: "456",
											},
											ResultSetIndex: 0,
											ResultSet: &Ydb.ResultSet{
												Columns: []*Ydb.Column{
													{
														Name: "a",
														Type: &Ydb.Type{
															Type: &Ydb.Type_TypeId{
																TypeId: Ydb.Type_UINT64,
															},
														},
													},
													{
														Name: "b",
														Type: &Ydb.Type{
															Type: &Ydb.Type_TypeId{
																TypeId: Ydb.Type_UTF8,
															},
														},
													},
												},
												Rows: []*Ydb.Value{
													{
														Items: []*Ydb.Value{{
															Value: &Ydb.Value_Uint64Value{
																Uint64Value: 1,
															},
														}, {
															Value: &Ydb.Value_TextValue{
																TextValue: "1",
															},
														}},
													},
													{
														Items: []*Ydb.Value{{
															Value: &Ydb.Value_Uint64Value{
																Uint64Value: 2,
															},
														}, {
															Value: &Ydb.Value_TextValue{
																TextValue: "2",
															},
														}},
													},
													{
														Items: []*Ydb.Value{{
															Value: &Ydb.Value_Uint64Value{
																Uint64Value: 3,
															},
														}, {
															Value: &Ydb.Value_TextValue{
																TextValue: "3",
															},
														}},
													},
												},
											},
										}, nil
									})
									stream.EXPECT().Recv().Return(nil, io.EOF)

									return stream, nil
								},
							)

							return &Ydb_Query.BeginTransactionResponse{
								Status: Ydb.StatusIds_SUCCESS,
								TxMeta: &Ydb_Query.TransactionMeta{Id: "456"},
							}, nil
						},
					)

					return newTestSessionWithClient("123", client, false), nil
				}), func(ctx context.Context, tx query.TxActor) error {
					defer func() {
						require.Equal(t, "456", tx.ID())
					}()

					return tx.Exec(ctx, "")
				}, tx.NewSettings(tx.WithDefaultTxMode()), nil)
				require.NoError(t, err)
			})
		})
		t.Run("RetryableError", func(t *testing.T) {
			counter := 0
			ctrl := gomock.NewController(t)
			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().BeginTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.BeginTransactionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil).AnyTimes()
			client.EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.RollbackTransactionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil).AnyTimes()
			client.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CommitTransactionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil).AnyTimes()
			err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				return newTestSessionWithClient("123", client, true), nil
			}), func(ctx context.Context, tx query.TxActor) error {
				counter++
				if counter < 10 {
					return xerrors.Retryable(errors.New(""))
				}

				return nil
			}, tx.NewSettings(tx.WithDefaultTxMode()), nil)
			require.NoError(t, err)
			require.Equal(t, 10, counter)
		})
		t.Run("TxLeak", func(t *testing.T) {
			t.Run("OnExec", func(t *testing.T) {
				t.Run("WithoutCommit", func(t *testing.T) {
					xtest.TestManyTimes(t, func(t testing.TB) {
						txInFlight := 0
						ctrl := gomock.NewController(t)
						err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
							client := NewMockQueryServiceClient(ctrl)
							client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
								func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
									Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
								) {
									if rand.Int31n(100) < 50 {
										return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
									}

									txInFlight++

									stream := newExecuteQueryStreamMock(ctrl)
									stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
										stream.EXPECT().Recv().Return(nil, io.EOF)
										client.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).DoAndReturn(
											func(
												ctx context.Context, request *Ydb_Query.CommitTransactionRequest,
												option ...grpc.CallOption,
											) (
												*Ydb_Query.CommitTransactionResponse, error,
											) {
												txInFlight--

												return &Ydb_Query.CommitTransactionResponse{
													Status: Ydb.StatusIds_SUCCESS,
												}, nil
											})

										return &Ydb_Query.ExecuteQueryResponsePart{
											Status: Ydb.StatusIds_SUCCESS,
											TxMeta: &Ydb_Query.TransactionMeta{
												Id: "456",
											},
											ExecStats: &Ydb_TableStats.QueryStats{},
										}, nil
									})

									return stream, nil
								})

							return newTestSessionWithClient("123", client, true), nil
						}), func(ctx context.Context, tx query.TxActor) error {
							return tx.Exec(ctx, "")
						}, tx.NewSettings(tx.WithSerializableReadWrite()), nil)
						require.NoError(t, err)
						require.Zero(t, txInFlight)
					})
				})
				t.Run("WithCommit", func(t *testing.T) {
					xtest.TestManyTimes(t, func(t testing.TB) {
						ctrl := gomock.NewController(t)
						txInFlight := 0
						err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
							client := NewMockQueryServiceClient(ctrl)
							client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
								func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
									Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
								) {
									require.True(t, request.GetTxControl().GetCommitTx())

									if rand.Int31n(100) < 50 {
										return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
									}

									txInFlight++

									stream := newExecuteQueryStreamMock(ctrl)
									stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
										if rand.Int31n(100) < 50 {
											txInFlight--

											return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
										}

										stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
											txInFlight--

											return nil, io.EOF
										})

										return &Ydb_Query.ExecuteQueryResponsePart{
											Status: Ydb.StatusIds_SUCCESS,
											TxMeta: &Ydb_Query.TransactionMeta{
												Id: "456",
											},
											ExecStats: &Ydb_TableStats.QueryStats{},
										}, nil
									})

									return stream, nil
								})

							return newTestSessionWithClient("123", client, true), nil
						}), func(ctx context.Context, tx query.TxActor) error {
							return tx.Exec(ctx, "", options.WithCommit())
						}, tx.NewSettings(tx.WithSerializableReadWrite()), nil)
						require.NoError(t, err)
						require.Zero(t, txInFlight)
					})
				})
			})
			t.Run("OnSecondExec", func(t *testing.T) {
				t.Run("WithoutCommit", func(t *testing.T) {
					xtest.TestManyTimes(t, func(t testing.TB) {
						ctrl := gomock.NewController(t)
						txInFlight := 0
						err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
							client := NewMockQueryServiceClient(ctrl)
							client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
								func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
									Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
								) {
									if rand.Int31n(100) < 50 {
										return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
									}

									txInFlight++

									firstStream := newExecuteQueryStreamMock(ctrl)
									firstStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
										firstStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
											client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
												func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
													Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
												) {
													if rand.Int31n(100) < 50 {
														client.EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).DoAndReturn(
															func(ctx context.Context,
																request *Ydb_Query.RollbackTransactionRequest,
																option ...grpc.CallOption,
															) (*Ydb_Query.RollbackTransactionResponse, error) {
																txInFlight--

																return &Ydb_Query.RollbackTransactionResponse{}, nil
															})

														return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
													}

													secondStream := newExecuteQueryStreamMock(ctrl)
													secondStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
														secondStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
															client.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).DoAndReturn(
																func(ctx context.Context, request *Ydb_Query.CommitTransactionRequest, option ...grpc.CallOption) (
																	*Ydb_Query.CommitTransactionResponse, error,
																) {
																	txInFlight--

																	return &Ydb_Query.CommitTransactionResponse{
																		Status: Ydb.StatusIds_SUCCESS,
																	}, nil
																})

															return nil, io.EOF
														})

														return &Ydb_Query.ExecuteQueryResponsePart{
															Status:    Ydb.StatusIds_SUCCESS,
															TxMeta:    &Ydb_Query.TransactionMeta{},
															ExecStats: &Ydb_TableStats.QueryStats{},
														}, nil
													})

													return secondStream, nil
												})

											return nil, io.EOF
										})

										return &Ydb_Query.ExecuteQueryResponsePart{
											Status: Ydb.StatusIds_SUCCESS,
											TxMeta: &Ydb_Query.TransactionMeta{
												Id: "456",
											},
											ExecStats: &Ydb_TableStats.QueryStats{},
										}, nil
									})

									return firstStream, nil
								})

							return newTestSessionWithClient("123", client, true), nil
						}), func(ctx context.Context, tx query.TxActor) error {
							if err := tx.Exec(ctx, ""); err != nil {
								return err
							}

							return tx.Exec(ctx, "")
						}, tx.NewSettings(tx.WithSerializableReadWrite()), nil)
						require.NoError(t, err)
					})
				})
				t.Run("WithCommit", func(t *testing.T) {
					xtest.TestManyTimes(t, func(t testing.TB) {
						ctrl := gomock.NewController(t)
						txInFlight := 0
						err := doTx(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
							client := NewMockQueryServiceClient(ctrl)
							client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
								func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
									Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
								) {
									if rand.Int31n(100) < 50 {
										return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
									}

									txInFlight++

									firstStream := newExecuteQueryStreamMock(ctrl)
									firstStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
										firstStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
											client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).DoAndReturn(
												func(ctx context.Context, request *Ydb_Query.ExecuteQueryRequest, option ...grpc.CallOption) (
													Ydb_Query_V1.QueryService_ExecuteQueryClient, error,
												) {
													require.True(t, request.GetTxControl().GetCommitTx())

													if rand.Int31n(100) < 50 {
														client.EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).DoAndReturn(
															func(ctx context.Context,
																request *Ydb_Query.RollbackTransactionRequest,
																option ...grpc.CallOption,
															) (*Ydb_Query.RollbackTransactionResponse, error) {
																txInFlight--

																return &Ydb_Query.RollbackTransactionResponse{}, nil
															})

														return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
													}

													secondStream := newExecuteQueryStreamMock(ctrl)
													secondStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
														secondStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
															return nil, io.EOF
														})

														return &Ydb_Query.ExecuteQueryResponsePart{
															Status:    Ydb.StatusIds_SUCCESS,
															TxMeta:    &Ydb_Query.TransactionMeta{},
															ExecStats: &Ydb_TableStats.QueryStats{},
														}, nil
													})

													return secondStream, nil
												})

											return nil, io.EOF
										})

										return &Ydb_Query.ExecuteQueryResponsePart{
											Status: Ydb.StatusIds_SUCCESS,
											TxMeta: &Ydb_Query.TransactionMeta{
												Id: "456",
											},
											ExecStats: &Ydb_TableStats.QueryStats{},
										}, nil
									})

									return firstStream, nil
								})

							return newTestSessionWithClient("123", client, true), nil
						}), func(ctx context.Context, tx query.TxActor) error {
							if err := tx.Exec(ctx, ""); err != nil {
								return err
							}

							return tx.Exec(ctx, "", options.WithCommit())
						}, tx.NewSettings(tx.WithSerializableReadWrite()), nil)
						require.NoError(t, err)
					})
				})
			})
		})
	})
	t.Run("Exec", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			err := clientExec(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				stream := newExecuteQueryStreamMock(ctrl)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status: Ydb.StatusIds_SUCCESS,
					TxMeta: &Ydb_Query.TransactionMeta{
						Id: "456",
					},
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "a",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "b",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 2,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "2",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 3,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "3",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status:         Ydb.StatusIds_SUCCESS,
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 4,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "4",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 5,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "5",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status:         Ydb.StatusIds_SUCCESS,
					ResultSetIndex: 1,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "c",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "d",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
							{
								Name: "e",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_BOOL,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}, {
									Value: &Ydb.Value_BoolValue{
										BoolValue: true,
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 2,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "2",
									},
								}, {
									Value: &Ydb.Value_BoolValue{
										BoolValue: false,
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(nil, io.EOF)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)
		})

		t.Run("AllowImplicitSessions", func(t *testing.T) {
			err := mockClientForImplicitSessionTest(ctx, t).
				Exec(ctx, "SELECT 1")

			require.NoError(t, err)
		})
	})
	t.Run("Query", func(t *testing.T) {
		_uint64 := func(v uint64) *Ydb.Value {
			return &Ydb.Value{Value: &Ydb.Value_Uint64Value{Uint64Value: v}}
		}
		_str := func(v string) *Ydb.Value {
			return &Ydb.Value{Value: &Ydb.Value_TextValue{TextValue: v}}
		}
		_bool := func(v bool) *Ydb.Value {
			return &Ydb.Value{Value: &Ydb.Value_BoolValue{BoolValue: v}}
		}
		_respPart := func(idx int, columns []*Ydb.Column, rows [][]*Ydb.Value) *Ydb_Query.ExecuteQueryResponsePart {
			return &Ydb_Query.ExecuteQueryResponsePart{
				Status:         Ydb.StatusIds_SUCCESS,
				TxMeta:         &Ydb_Query.TransactionMeta{Id: "456"},
				ResultSetIndex: int64(idx),
				ResultSet: &Ydb.ResultSet{
					Columns: columns,
					Rows: func() []*Ydb.Value {
						out := make([]*Ydb.Value, len(rows))
						for i, items := range rows {
							out[i] = &Ydb.Value{Items: items}
						}

						return out
					}(),
				},
			}
		}
		t.Run("HappyWay", func(t *testing.T) {
			ctrl := gomock.NewController(t)

			colsAB := []*Ydb.Column{
				{Name: "a", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
				{Name: "b", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UTF8}}},
			}

			colsCDE := []*Ydb.Column{
				{Name: "c", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
				{Name: "d", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UTF8}}},
				{Name: "e", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_BOOL}}},
			}

			respParts := []struct {
				idx     int
				columns []*Ydb.Column
				rows    [][]*Ydb.Value
			}{
				{
					idx:     0,
					columns: colsAB,
					rows: [][]*Ydb.Value{
						{_uint64(1), _str("1")},
						{_uint64(2), _str("2")},
						{_uint64(3), _str("3")},
					},
				},
				{
					idx: 0,
					rows: [][]*Ydb.Value{
						{_uint64(4), _str("4")},
						{_uint64(5), _str("5")},
					},
				},
				{
					idx:     1,
					columns: colsCDE,
					rows: [][]*Ydb.Value{
						{_uint64(1), _str("1"), _bool(true)},
						{_uint64(2), _str("2"), _bool(false)},
					},
				},
			}

			stream := newExecuteQueryStreamMock(ctrl)

			for _, p := range respParts {
				stream.EXPECT().Recv().Return(
					_respPart(p.idx, p.columns, p.rows),
					nil,
				)
			}

			stream.EXPECT().Recv().Return(nil, io.EOF)

			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

			r, err := clientQuery(ctx, testPool(t, func(context.Context) (*Session, error) {
				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)

			{
				rs, err := r.NextResultSet(ctx)
				require.NoError(t, err)
				for _, want := range []struct {
					a uint64
					b string
				}{
					{1, "1"},
					{2, "2"},
					{3, "3"},
					{4, "4"},
					{5, "5"},
				} {
					row, err := rs.NextRow(ctx)
					if want.a == 5 {
						require.NoError(t, err)
					}
					if xerrors.Is(err, io.EOF) {
						require.Fail(t, "unexpected EOF")
					}
					var a uint64
					var b string
					require.NoError(t, row.Scan(&a, &b))
					require.EqualValues(t, want.a, a)
					require.EqualValues(t, want.b, b)
				}
				row, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, row)
			}

			{
				rs, err := r.NextResultSet(ctx)
				require.NoError(t, err)

				for _, want := range []struct {
					a uint64
					b string
					c bool
				}{
					{1, "1", true},
					{2, "2", false},
				} {
					row, err := rs.NextRow(ctx)
					require.NoError(t, err)
					var a uint64
					var b string
					var c bool
					require.NoError(t, row.Scan(&a, &b, &c))
					require.EqualValues(t, want.a, a)
					require.EqualValues(t, want.b, b)
					require.EqualValues(t, want.c, c)
				}

				row, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, row)
			}
		})
		t.Run("ResultSetIndexesWithGaps", func(t *testing.T) {
			ctrl := gomock.NewController(t)

			colsAB := []*Ydb.Column{
				{Name: "a", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
				{Name: "b", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UTF8}}},
			}

			colsCDE := []*Ydb.Column{
				{Name: "c", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
				{Name: "d", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UTF8}}},
				{Name: "e", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_BOOL}}},
			}

			respParts := []struct {
				idx     int
				columns []*Ydb.Column
				rows    [][]*Ydb.Value
			}{
				{
					idx:     0,
					columns: colsAB,
					rows: [][]*Ydb.Value{
						{_uint64(1), _str("1")},
						{_uint64(2), _str("2")},
						{_uint64(3), _str("3")},
					},
				},
				{
					idx: 0,
					rows: [][]*Ydb.Value{
						{_uint64(4), _str("4")},
						{_uint64(5), _str("5")},
					},
				},
				{
					idx:     2,
					columns: colsCDE,
					rows: [][]*Ydb.Value{
						{_uint64(1), _str("1"), _bool(true)},
						{_uint64(2), _str("2"), _bool(false)},
					},
				},
			}

			stream := newExecuteQueryStreamMock(ctrl)

			for _, p := range respParts {
				stream.EXPECT().Recv().Return(
					_respPart(p.idx, p.columns, p.rows),
					nil,
				)
			}

			stream.EXPECT().Recv().Return(nil, io.EOF)

			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

			r, err := clientQuery(ctx, testPool(t, func(context.Context) (*Session, error) {
				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)

			{
				rs, err := r.NextResultSet(ctx)
				require.NoError(t, err)
				for _, want := range []struct {
					a uint64
					b string
				}{
					{1, "1"},
					{2, "2"},
					{3, "3"},
					{4, "4"},
					{5, "5"},
				} {
					row, err := rs.NextRow(ctx)
					if want.a == 5 {
						require.NoError(t, err)
					}
					if xerrors.Is(err, io.EOF) {
						require.Fail(t, "unexpected EOF")
					}
					var a uint64
					var b string
					require.NoError(t, row.Scan(&a, &b))
					require.EqualValues(t, want.a, a)
					require.EqualValues(t, want.b, b)
				}
				row, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, row)
			}

			{
				rs, err := r.NextResultSet(ctx)
				require.NoError(t, err)

				for _, want := range []struct {
					a uint64
					b string
					c bool
				}{
					{1, "1", true},
					{2, "2", false},
				} {
					row, err := rs.NextRow(ctx)
					require.NoError(t, err)
					var a uint64
					var b string
					var c bool
					require.NoError(t, row.Scan(&a, &b, &c))
					require.EqualValues(t, want.a, a)
					require.EqualValues(t, want.b, b)
					require.EqualValues(t, want.c, c)
				}

				row, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, row)
			}
		})
		t.Run("ResultSetsType", func(t *testing.T) {
			ctrl := gomock.NewController(t)

			colsAB := []*Ydb.Column{
				{Name: "a", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
				{Name: "b", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UTF8}}},
			}

			colsCDE := []*Ydb.Column{
				{Name: "c", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
				{Name: "d", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UTF8}}},
				{Name: "e", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_BOOL}}},
			}

			respParts := []struct {
				idx     int
				columns []*Ydb.Column
				rows    [][]*Ydb.Value
			}{
				{
					idx:     0,
					columns: colsAB,
					rows: [][]*Ydb.Value{
						{_uint64(1), _str("1")},
						{_uint64(2), _str("2")},
						{_uint64(3), _str("3")},
					},
				},
				{
					idx:     1,
					columns: colsCDE,
					rows: [][]*Ydb.Value{
						{_uint64(1), _str("1"), _bool(true)},
						{_uint64(2), _str("2"), _bool(false)},
					},
				},
				{
					idx: 0,
					rows: [][]*Ydb.Value{
						{_uint64(4), _str("4")},
						{_uint64(5), _str("5")},
					},
				},
			}

			stream := newExecuteQueryStreamMock(ctrl)

			for _, p := range respParts {
				stream.EXPECT().Recv().Return(
					_respPart(p.idx, p.columns, p.rows),
					nil,
				)
			}

			stream.EXPECT().Recv().Return(nil, io.EOF)

			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

			r, err := clientQuery(ctx, testPool(t, func(context.Context) (*Session, error) {
				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)

			{
				rs, err := r.NextResultSet(ctx)
				require.NoError(t, err)

				for _, want := range []struct {
					a uint64
					b string
				}{
					{1, "1"},
					{2, "2"},
					{3, "3"},
					{4, "4"},
					{5, "5"},
				} {
					row, err := rs.NextRow(ctx)
					if xerrors.Is(err, io.EOF) {
						require.Fail(t, "unexpected EOF in RS0")
					}
					require.NoError(t, err)
					var a uint64
					var b string
					require.NoError(t, row.Scan(&a, &b))
					require.EqualValues(t, want.a, a)
					require.EqualValues(t, want.b, b)
				}

				row, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, row)
			}

			{
				rs, err := r.NextResultSet(ctx)
				require.NoError(t, err)

				for _, want := range []struct {
					a uint64
					b string
					c bool
				}{
					{1, "1", true},
					{2, "2", false},
				} {
					row, err := rs.NextRow(ctx)
					require.NoError(t, err)
					var a uint64
					var b string
					var c bool
					require.NoError(t, row.Scan(&a, &b, &c))
					require.EqualValues(t, want.a, a)
					require.EqualValues(t, want.b, b)
					require.EqualValues(t, want.c, c)
				}

				row, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, row)
			}
		})
		t.Run("CancelWhileReadResult", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			executeCtx, cancel := context.WithCancel(t.Context())

			stream := newExecuteQueryStreamMock(ctrl)
			stream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
				cancel()

				<-executeCtx.Done()

				return nil, executeCtx.Err()
			})

			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

			_, err := clientQuery(executeCtx, testPool(t, func(context.Context) (*Session, error) {
				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())

			require.ErrorIs(t, err, context.Canceled)
		})
		t.Run("EmptyResultSet", func(t *testing.T) {
			ctrl := gomock.NewController(t)

			stream := newExecuteQueryStreamMock(ctrl)

			stream.EXPECT().Recv().Return(
				&Ydb_Query.ExecuteQueryResponsePart{
					Status:         Ydb.StatusIds_SUCCESS,
					TxMeta:         &Ydb_Query.TransactionMeta{Id: "456"},
					ResultSetIndex: int64(0),
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{Name: "a", Type: &Ydb.Type{Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_UINT64}}},
						},
						Rows: []*Ydb.Value{},
					},
				},
				nil,
			)

			stream.EXPECT().Recv().Return(nil, io.EOF)

			client := NewMockQueryServiceClient(ctrl)
			client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

			r, err := clientQuery(ctx, testPool(t, func(context.Context) (*Session, error) {
				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)

			rs, err := r.NextResultSet(ctx)
			require.NoError(t, err)

			row, err := rs.NextRow(ctx)
			require.ErrorIs(t, err, io.EOF)
			require.Nil(t, row)
		})
		t.Run("AllowImplicitSessions", func(t *testing.T) {
			_, err := mockClientForImplicitSessionTest(ctx, t).
				Query(ctx, "SELECT 1")

			require.NoError(t, err)
		})
	})
	t.Run("QueryResultSet", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			rs, rowsCount, err := clientQueryResultSet(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				stream := newExecuteQueryStreamMock(ctrl)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status: Ydb.StatusIds_SUCCESS,
					TxMeta: &Ydb_Query.TransactionMeta{
						Id: "456",
					},
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "a",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "b",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 2,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "2",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 3,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "3",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status:         Ydb.StatusIds_SUCCESS,
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 4,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "4",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 5,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "5",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(nil, io.EOF)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)
			require.NotNil(t, rs)
			require.Equal(t, 5, rowsCount)
			{
				require.NoError(t, err)
				r1, err := rs.NextRow(ctx)
				require.NoError(t, err)
				var (
					a uint64
					b string
				)
				err = r1.Scan(&a, &b)
				require.NoError(t, err)
				require.EqualValues(t, 1, a)
				require.EqualValues(t, "1", b)
				r2, err := rs.NextRow(ctx)
				require.NoError(t, err)
				err = r2.Scan(&a, &b)
				require.NoError(t, err)
				require.EqualValues(t, 2, a)
				require.EqualValues(t, "2", b)
				r3, err := rs.NextRow(ctx)
				require.NoError(t, err)
				err = r3.Scan(&a, &b)
				require.NoError(t, err)
				require.EqualValues(t, 3, a)
				require.EqualValues(t, "3", b)
				r4, err := rs.NextRow(ctx)
				require.NoError(t, err)
				err = r4.Scan(&a, &b)
				require.NoError(t, err)
				require.EqualValues(t, 4, a)
				require.EqualValues(t, "4", b)
				r5, err := rs.NextRow(ctx)
				require.NoError(t, err)
				err = r5.Scan(&a, &b)
				require.NoError(t, err)
				require.EqualValues(t, 5, a)
				require.EqualValues(t, "5", b)
				r6, err := rs.NextRow(ctx)
				require.ErrorIs(t, err, io.EOF)
				require.Nil(t, r6)
			}
		})
		t.Run("MoreThanOneResultSet", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			rs, rowsCount, err := clientQueryResultSet(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				stream := newExecuteQueryStreamMock(ctrl)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status: Ydb.StatusIds_SUCCESS,
					TxMeta: &Ydb_Query.TransactionMeta{
						Id: "456",
					},
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "a",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "b",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 2,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "2",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 3,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "3",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status:         Ydb.StatusIds_SUCCESS,
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 4,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "4",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 5,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "5",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status:         Ydb.StatusIds_SUCCESS,
					ResultSetIndex: 1,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "c",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "d",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
							{
								Name: "e",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_BOOL,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}, {
									Value: &Ydb.Value_BoolValue{
										BoolValue: true,
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 2,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "2",
									},
								}, {
									Value: &Ydb.Value_BoolValue{
										BoolValue: false,
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(nil, io.EOF)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.ErrorIs(t, err, ErrMoreThanOneResultSet)
			require.Nil(t, rs)
			require.Equal(t, 0, rowsCount)
		})
		t.Run("AllowImplicitSessions", func(t *testing.T) {
			_, err := mockClientForImplicitSessionTest(ctx, t).
				QueryResultSet(ctx, "SELECT 1")

			require.NoError(t, err)
		})
	})
	t.Run("QueryRow", func(t *testing.T) {
		t.Run("HappyWay", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			row, err := clientQueryRow(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				stream := newExecuteQueryStreamMock(ctrl)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status: Ydb.StatusIds_SUCCESS,
					TxMeta: &Ydb_Query.TransactionMeta{
						Id: "456",
					},
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "a",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "b",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(nil, io.EOF)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.NoError(t, err)
			require.NotNil(t, row)
			{
				var (
					a uint64
					b string
				)
				err = row.Scan(&a, &b)
				require.NoError(t, err)
				require.EqualValues(t, 1, a)
				require.EqualValues(t, "1", b)
			}
		})
		t.Run("MoreThanOneRow", func(t *testing.T) {
			ctrl := gomock.NewController(t)
			row, err := clientQueryRow(ctx, testPool(t, func(ctx context.Context) (*Session, error) {
				stream := newExecuteQueryStreamMock(ctrl)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status: Ydb.StatusIds_SUCCESS,
					TxMeta: &Ydb_Query.TransactionMeta{
						Id: "456",
					},
					ResultSetIndex: 0,
					ResultSet: &Ydb.ResultSet{
						Columns: []*Ydb.Column{
							{
								Name: "a",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UINT64,
									},
								},
							},
							{
								Name: "b",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{
										TypeId: Ydb.Type_UTF8,
									},
								},
							},
						},
						Rows: []*Ydb.Value{
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 1,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "1",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 2,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "2",
									},
								}},
							},
							{
								Items: []*Ydb.Value{{
									Value: &Ydb.Value_Uint64Value{
										Uint64Value: 3,
									},
								}, {
									Value: &Ydb.Value_TextValue{
										TextValue: "3",
									},
								}},
							},
						},
					},
				}, nil)
				stream.EXPECT().Recv().Return(nil, io.EOF)
				client := NewMockQueryServiceClient(ctrl)
				client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

				return newTestSessionWithClient("123", client, true), nil
			}), "", options.ExecuteSettings())
			require.ErrorIs(t, err, ErrMoreThanOneRow)
			require.Nil(t, row)
		})

		t.Run("AllowImplicitSessions", func(t *testing.T) {
			_, err := mockClientForImplicitSessionTest(ctx, t).
				QueryRow(ctx, "SELECT 1")

			require.NoError(t, err)
		})
	})

	t.Run("Close", func(t *testing.T) {
		t.Run("AllowImplicitSessions", func(t *testing.T) {
			var closedEvents atomic.Uint32
			client := mockClientForImplicitSessionTest(ctx, t,
				config.WithPoolName("/local"),
				config.WithTrace(&trace.Query{
					OnSessionClosed: func(trace.QuerySessionClosedInfo) {
						closedEvents.Add(1)
					},
				}),
			)
			_, err := client.QueryRow(ctx, "SELECT 1")
			require.NoError(t, err)

			err = client.Close(t.Context())

			require.NoError(t, err)
			require.Zero(t, closedEvents.Load())
		})
	})
}

// mockClientForImplicitSessionTest creates a new Client with a test balancer
// for simulating implicit session scenarios in query client testing. It configures
// the mock in such way that calling `CreateSession` or `AttachSession` will result in an error.
func mockClientForImplicitSessionTest(ctx context.Context, t *testing.T, opts ...config.Option) *Client {
	ctrl := gomock.NewController(t)

	stream := newExecuteQueryStreamMock(ctrl)
	stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
		ResultSet: &Ydb.ResultSet{Rows: []*Ydb.Value{{}}},
	}, nil)
	stream.EXPECT().Recv().Return(nil, io.EOF)

	queryService := NewMockQueryServiceClient(ctrl)
	queryService.EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(stream, nil)

	cfg := config.New(append([]config.Option{config.AllowImplicitSessions()}, opts...)...)

	c, err := newWithQueryServiceClient(ctx, queryService, nil, cfg)
	require.NoError(t, err)

	return c
}

type sessionControllerMock struct {
	id     string
	status Status
}

func (s *sessionControllerMock) IsAlive() bool {
	return IsAlive(s.status)
}

func (s *sessionControllerMock) Close(ctx context.Context) error {
	return nil
}

func (s *sessionControllerMock) SetStatus(status Status) {
	s.status = status
}

func (s *sessionControllerMock) ID() string {
	return s.id
}

func (s *sessionControllerMock) NodeID() uint32 {
	return 0
}

func (s sessionControllerMock) Status() string {
	return s.status.String()
}

func newTestSession(id string) *Session {
	return &Session{
		Core: &sessionControllerMock{
			id: id,
		},
		trace: &trace.Query{},
	}
}

func newTestSessionWithClient(id string, client Ydb_Query_V1.QueryServiceClient, lazyTx bool) *Session {
	return &Session{
		Core: &sessionControllerMock{
			id: id,
		},
		client: client,
		trace:  &trace.Query{},
		lazyTx: lazyTx,
	}
}

func testPool(
	t testing.TB,
	createSession func(ctx context.Context) (*Session, error),
) *pool.Pool[*Session, Session] {
	t.Helper()

	p, err := pool.New[*Session, Session](t.Context(),
		pool.WithLimit[*Session, Session](1),
		pool.WithCreateItemFunc(createSession),
	)
	require.NoError(t, err)

	return p
}

func TestQueryScript(t *testing.T) {
	ctx := t.Context()
	t.Run("HappyWay", func(t *testing.T) {
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().ExecuteScript(gomock.Any(), gomock.Any()).Return(&Ydb_Operations.Operation{
			Id:     "123",
			Ready:  true,
			Status: Ydb.StatusIds_SUCCESS,
			Metadata: xtest.Must(anypb.New(&Ydb_Query.ExecuteScriptMetadata{
				ExecutionId: "123",
				ExecStatus:  Ydb_Query.ExecStatus_EXEC_STATUS_STARTING,
				ScriptContent: &Ydb_Query.QueryContent{
					Syntax: Ydb_Query.Syntax_SYNTAX_YQL_V1,
					Text:   "SELECT 1 AS a, 2 AS b",
				},
				ResultSetsMeta: []*Ydb_Query.ResultSetMeta{
					{
						Columns: []*Ydb.Column{
							{
								Name: "a",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_INT32},
								},
							},
							{
								Name: "b",
								Type: &Ydb.Type{
									Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_INT32},
								},
							},
						},
					},
				},
				ExecMode: Ydb_Query.ExecMode_EXEC_MODE_EXECUTE,
				ExecStats: &Ydb_TableStats.QueryStats{
					QueryPhases:      nil,
					Compilation:      nil,
					ProcessCpuTimeUs: 0,
					QueryPlan:        "",
					QueryAst:         "",
					TotalDurationUs:  0,
					TotalCpuTimeUs:   0,
				},
			})),
			CostInfo: nil,
		}, nil)
		client.EXPECT().FetchScriptResults(gomock.Any(), gomock.Any()).Return(&Ydb_Query.FetchScriptResultsResponse{
			Status:         Ydb.StatusIds_SUCCESS,
			ResultSetIndex: 0,
			ResultSet: &Ydb.ResultSet{
				Columns: []*Ydb.Column{
					{
						Name: "a",
						Type: &Ydb.Type{
							Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_INT32},
						},
					},
					{
						Name: "b",
						Type: &Ydb.Type{
							Type: &Ydb.Type_TypeId{TypeId: Ydb.Type_INT32},
						},
					},
				},
				Rows: []*Ydb.Value{
					{
						Items: []*Ydb.Value{
							{
								Value: &Ydb.Value_Int32Value{
									Int32Value: 1,
								},
								VariantIndex: 0,
							},
							{
								Value: &Ydb.Value_Int32Value{
									Int32Value: 2,
								},
								VariantIndex: 0,
							},
						},
					},
				},
				Truncated: false,
			},
			NextFetchToken: "456",
		}, nil)
		op, err := executeScript(ctx, client, &Ydb_Query.ExecuteScriptRequest{})
		require.NoError(t, err)
		require.EqualValues(t, "123", op.ID)
		r, err := fetchScriptResults(ctx, client, op.ID)
		require.NoError(t, err)
		require.EqualValues(t, 0, r.ResultSetIndex)
		require.Equal(t, "456", r.NextToken)
		require.NotNil(t, r.ResultSet)
		row, err := r.ResultSet.NextRow(ctx)
		require.NoError(t, err)
		var (
			a int
			b int
		)
		err = row.Scan(&a, &b)
		require.NoError(t, err)
		require.EqualValues(t, 1, a)
		require.EqualValues(t, 2, b)
	})
	t.Run("Error", func(t *testing.T) {
		t.Run("OnExecute", func(t *testing.T) {
		})
		t.Run("OnFetch", func(t *testing.T) {
		})
	})
}
