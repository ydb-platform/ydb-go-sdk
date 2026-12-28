package query

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	baseTx "github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var _ baseTx.Transaction = &Transaction{}

func TestBegin(t *testing.T) {
	t.Run("HappyWay", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().BeginTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.BeginTransactionResponse{
			Status: Ydb.StatusIds_SUCCESS,
			TxMeta: &Ydb_Query.TransactionMeta{
				Id: "123",
			},
		}, nil)
		t.Log("begin")
		txID, err := begin(ctx, newTestSessionWithClient("123", client, false), query.TxSettings())
		require.NoError(t, err)
		require.Equal(t, "123", txID)
	})
	t.Run("TransportError", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().BeginTransaction(gomock.Any(), gomock.Any()).Return(nil, grpcStatus.Error(grpcCodes.Unavailable, ""))
		t.Log("begin")
		_, err := begin(ctx, newTestSessionWithClient("123", client, false), query.TxSettings())
		require.Error(t, err)
		require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
	})
	t.Run("OperationError", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		client := NewMockQueryServiceClient(ctrl)
		client.EXPECT().BeginTransaction(gomock.Any(), gomock.Any()).Return(nil,
			xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE)),
		)
		t.Log("begin")
		_, err := begin(ctx, newTestSessionWithClient("123", client, false), query.TxSettings())
		require.Error(t, err)
		require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
	})
}

func TestCommitTx(t *testing.T) {
	t.Run("HappyWay", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		service := NewMockQueryServiceClient(ctrl)
		service.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(
			&Ydb_Query.CommitTransactionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil,
		)
		t.Log("commit")
		_, err := commitTx(ctx, service, "123", "456")
		require.NoError(t, err)
	})
	t.Run("TransportError", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		service := NewMockQueryServiceClient(ctrl)
		service.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(
			nil, grpcStatus.Error(grpcCodes.Unavailable, ""),
		)
		t.Log("commit")
		_, err := commitTx(ctx, service, "123", "456")
		require.Error(t, err)
		require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
	})
	t.Run("OperationError", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		service := NewMockQueryServiceClient(ctrl)
		service.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(nil,
			xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE)),
		)
		t.Log("commit")
		_, err := commitTx(ctx, service, "123", "456")
		require.Error(t, err)
		require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
	})
}

func TestTxOnCompleted(t *testing.T) {
	t.Run("OnCommitTxSuccess", func(t *testing.T) {
		e := fixenv.New(t)

		QueryGrpcMock(e).EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(
			&Ydb_Query.CommitTransactionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil,
		)

		tx := TransactionOverGrpcMock(e)

		var completed []error
		tx.OnCompleted(func(transactionResult error) {
			completed = append(completed, transactionResult)
		})
		err := tx.CommitTx(sf.Context(e))
		require.NoError(t, err)
		require.Equal(t, []error{nil}, completed)
	})
	t.Run("OnCommitTxFailed", func(t *testing.T) {
		e := fixenv.New(t)

		testError := errors.New("test-error")

		QueryGrpcMock(e).EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(nil,
			testError,
		)

		tx := TransactionOverGrpcMock(e)

		var completed []error
		tx.OnCompleted(func(transactionResult error) {
			completed = append(completed, transactionResult)
		})
		err := tx.CommitTx(sf.Context(e))
		require.ErrorIs(t, err, testError)
		require.Len(t, completed, 1)
		require.ErrorIs(t, completed[0], err)
	})
	t.Run("OnRollback", func(t *testing.T) {
		e := fixenv.New(t)

		rollbackCalled := false
		QueryGrpcMock(e).EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).DoAndReturn(
			func(
				ctx context.Context,
				request *Ydb_Query.RollbackTransactionRequest,
				option ...grpc.CallOption,
			) (
				*Ydb_Query.RollbackTransactionResponse,
				error,
			) {
				rollbackCalled = true

				return &Ydb_Query.RollbackTransactionResponse{
					Status: Ydb.StatusIds_SUCCESS,
				}, nil
			})

		tx := TransactionOverGrpcMock(e)
		var completed error

		tx.OnCompleted(func(transactionResult error) {
			// notification before call to the server
			require.False(t, rollbackCalled)
			completed = transactionResult
		})

		_ = tx.Rollback(sf.Context(e))
		require.ErrorIs(t, completed, ErrTransactionRollingBack)
	})
	t.Run("OnExecWithoutCommitTxSuccess", func(t *testing.T) {
		e := fixenv.New(t)

		responseStream := newExecuteQueryStreamMock(MockController(e))
		responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
			Status: Ydb.StatusIds_SUCCESS,
		}, nil)
		responseStream.EXPECT().Recv().Return(nil, io.EOF)

		QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

		tx := TransactionOverGrpcMock(e)
		var completed []error

		tx.OnCompleted(func(transactionResult error) {
			completed = append(completed, transactionResult)
		})

		err := tx.Exec(sf.Context(e), "")
		require.NoError(t, err)
		require.Empty(t, completed)
	})
	t.Run("OnQueryWithoutCommitTxSuccess", func(t *testing.T) {
		e := fixenv.New(t)

		responseStream := newExecuteQueryStreamMock(MockController(e))
		responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
			Status: Ydb.StatusIds_SUCCESS,
		}, nil)

		QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

		tx := TransactionOverGrpcMock(e)
		var completed []error

		tx.OnCompleted(func(transactionResult error) {
			completed = append(completed, transactionResult)
		})

		_, err := tx.Query(sf.Context(e), "")
		require.NoError(t, err)
		require.Empty(t, completed)
	})
	t.Run("OnExecWithoutTxSuccess", func(t *testing.T) {
		xtest.TestManyTimes(t, func(t testing.TB) {
			e := fixenv.New(t)

			responseStream := newExecuteQueryStreamMock(MockController(e))
			responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil)
			responseStream.EXPECT().Recv().Return(nil, io.EOF)

			QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

			tx := TransactionOverGrpcMock(e)
			var completedMutex sync.Mutex
			var completed []error

			tx.OnCompleted(func(transactionResult error) {
				completedMutex.Lock()
				completed = append(completed, transactionResult)
				completedMutex.Unlock()
			})

			err := tx.Exec(sf.Context(e), "")
			require.NoError(t, err)
			require.Empty(t, completed)
		})
	})
	t.Run("OnQueryWithoutTxSuccess", func(t *testing.T) {
		xtest.TestManyTimes(t, func(t testing.TB) {
			e := fixenv.New(t)

			responseStream := newExecuteQueryStreamMock(MockController(e))
			responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil)
			responseStream.EXPECT().Recv().Return(nil, io.EOF)

			QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

			tx := TransactionOverGrpcMock(e)
			var completedMutex sync.Mutex
			var completed []error

			tx.OnCompleted(func(transactionResult error) {
				completedMutex.Lock()
				completed = append(completed, transactionResult)
				completedMutex.Unlock()
			})

			res, err := tx.Query(sf.Context(e), "")
			require.NoError(t, err)
			_, err = res.NextResultSet(sf.Context(e))
			require.NoError(t, err)
			_, err = res.NextResultSet(sf.Context(e))
			require.ErrorIs(t, err, io.EOF)
			_ = res.Close(sf.Context(e))
			time.Sleep(time.Millisecond) // time for reaction for closing channel
			require.Empty(t, completed)
		})
	})
	t.Run("OnExecWithTxSuccess", func(t *testing.T) {
		xtest.TestManyTimes(t, func(t testing.TB) {
			e := fixenv.New(t)

			responseStream := newExecuteQueryStreamMock(MockController(e))
			responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil)
			responseStream.EXPECT().Recv().Return(nil, io.EOF)

			QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

			tx := TransactionOverGrpcMock(e)
			var completedMutex sync.Mutex
			var completed []error

			tx.OnCompleted(func(transactionResult error) {
				completedMutex.Lock()
				completed = append(completed, transactionResult)
				completedMutex.Unlock()
			})

			err := tx.Exec(sf.Context(e), "", options.WithCommit())
			require.NoError(t, err)
			xtest.SpinWaitCondition(t, &completedMutex, func() bool {
				return len(completed) != 0
			})
			require.Equal(t, []error{nil}, completed)
		})
	})
	t.Run("OnQueryWithTxSuccess", func(t *testing.T) {
		xtest.TestManyTimes(t, func(t testing.TB) {
			e := fixenv.New(t)

			responseStream := newExecuteQueryStreamMock(MockController(e))
			responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil)
			responseStream.EXPECT().Recv().Return(nil, io.EOF)

			QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

			tx := TransactionOverGrpcMock(e)
			var completedMutex sync.Mutex
			var completed []error

			tx.OnCompleted(func(transactionResult error) {
				completedMutex.Lock()
				completed = append(completed, transactionResult)
				completedMutex.Unlock()
			})

			res, err := tx.Query(sf.Context(e), "", options.WithCommit())
			require.NoError(t, err)
			_, err = res.NextResultSet(sf.Context(e))
			require.NoError(t, err)
			_, err = res.NextResultSet(sf.Context(e))
			require.ErrorIs(t, err, io.EOF)
			err = res.Close(sf.Context(e))
			require.NoError(t, err)
			xtest.SpinWaitCondition(t, &completedMutex, func() bool {
				return len(completed) != 0
			})
			require.Equal(t, []error{nil}, completed)
		})
	})
	t.Run("OnQueryWithTxSuccessWithTwoResultSet", func(t *testing.T) {
		xtest.TestManyTimes(t, func(t testing.TB) {
			e := fixenv.New(t)

			responseStream := newExecuteQueryStreamMock(MockController(e))
			responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
				ResultSetIndex: 0,
				ResultSet:      &Ydb.ResultSet{},
			}, nil)
			responseStream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
				Status:         Ydb.StatusIds_SUCCESS,
				ResultSetIndex: 1,
				ResultSet:      &Ydb.ResultSet{},
			}, nil)
			responseStream.EXPECT().Recv().Return(nil, io.EOF)

			QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

			tx := TransactionOverGrpcMock(e)
			var completedMutex sync.Mutex
			var completed []error

			tx.OnCompleted(func(transactionResult error) {
				completedMutex.Lock()
				completed = append(completed, transactionResult)
				completedMutex.Unlock()
			})

			res, err := tx.Query(sf.Context(e), "", options.WithCommit())
			require.NoError(t, err)

			// time for event happened if is
			time.Sleep(time.Millisecond)
			require.Empty(t, completed)

			_, err = res.NextResultSet(sf.Context(e))
			require.NoError(t, err)
			// time for event happened if is
			time.Sleep(time.Millisecond)
			require.Empty(t, completed)

			_, err = res.NextResultSet(sf.Context(e))
			require.NoError(t, err)

			_, err = res.NextResultSet(sf.Context(e))
			require.ErrorIs(t, err, io.EOF)

			err = res.Close(sf.Context(e))
			require.NoError(t, err)
			xtest.SpinWaitCondition(t, &completedMutex, func() bool {
				return len(completed) != 0
			})
			require.Equal(t, []error{nil}, completed)
		})
	})
	t.Run("OnExecuteFailedOnInitResponse", func(t *testing.T) {
		for _, commit := range []bool{true, false} {
			t.Run(fmt.Sprint("commit:", commit), func(t *testing.T) {
				e := fixenv.New(t)

				testErr := errors.New("test")
				responseStream := newExecuteQueryStreamMock(MockController(e))
				responseStream.EXPECT().Recv().Return(nil, testErr)

				QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

				tx := TransactionOverGrpcMock(e)
				var transactionResult error

				tx.OnCompleted(func(err error) {
					transactionResult = err
				})

				err := tx.Exec(sf.Context(e), "", query.WithCommit())
				require.ErrorIs(t, err, testErr)
				require.Error(t, transactionResult)
				require.ErrorIs(t, transactionResult, testErr)
			})
		}
	})
	t.Run("OnExecuteFailedInResponsePart", func(t *testing.T) {
		for _, commit := range []bool{true, false} {
			t.Run(fmt.Sprint("commit:", commit), func(t *testing.T) {
				xtest.TestManyTimes(t, func(t testing.TB) {
					e := fixenv.New(t)

					errorReturned := false
					responseStream := newExecuteQueryStreamMock(MockController(e))
					responseStream.EXPECT().Recv().DoAndReturn(func() (*Ydb_Query.ExecuteQueryResponsePart, error) {
						errorReturned = true

						return nil, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_BAD_SESSION))
					})

					QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).Return(responseStream, nil)

					tx := TransactionOverGrpcMock(e)
					var transactionResult error

					tx.OnCompleted(func(err error) {
						transactionResult = err
					})

					err := tx.Exec(sf.Context(e), "", query.WithCommit())
					require.True(t, errorReturned)
					require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_BAD_SESSION))
					require.Error(t, transactionResult)
					require.True(t, xerrors.IsOperationError(transactionResult, Ydb.StatusIds_BAD_SESSION))
				})
			})
		}
	})
}

func TestRollback(t *testing.T) {
	t.Run("HappyWay", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		service := NewMockQueryServiceClient(ctrl)
		service.EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).Return(
			&Ydb_Query.RollbackTransactionResponse{
				Status: Ydb.StatusIds_SUCCESS,
			}, nil,
		)
		t.Log("rollback")
		err := rollback(ctx, service, "123", "456")
		require.NoError(t, err)
	})
	t.Run("TransportError", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		service := NewMockQueryServiceClient(ctrl)
		service.EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).Return(
			nil, grpcStatus.Error(grpcCodes.Unavailable, ""),
		)
		t.Log("rollback")
		err := rollback(ctx, service, "123", "456")
		require.Error(t, err)
		require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
	})
	t.Run("OperationError", func(t *testing.T) {
		ctx := t.Context()
		ctrl := gomock.NewController(t)
		service := NewMockQueryServiceClient(ctrl)
		service.EXPECT().RollbackTransaction(gomock.Any(), gomock.Any()).Return(nil,
			xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE)),
		)
		t.Log("rollback")
		err := rollback(ctx, service, "123", "456")
		require.Error(t, err)
		require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
	})
}

func TestTransactionSessionIDAndNodeID(t *testing.T) {
	e := fixenv.New(t)
	tx := TransactionOverGrpcMock(e)

	sessionID := tx.SessionID()
	require.Contains(t, sessionID, "test-session-id")

	nodeID := tx.NodeID()
	require.Equal(t, uint32(0), nodeID)
}

func TestTransactionOnBeforeCommit(t *testing.T) {
	e := fixenv.New(t)
	ctx := t.Context()

	tx := TransactionOverGrpcMock(e)

	// Test OnBeforeCommit
	callbackCalled := false
	tx.OnBeforeCommit(func(ctx context.Context) error {
		callbackCalled = true

		return nil
	})

	// Setup commit expectation
	client := QueryGrpcMock(e)
	client.EXPECT().CommitTransaction(gomock.Any(), gomock.Any()).Return(&Ydb_Query.CommitTransactionResponse{
		Status: Ydb.StatusIds_SUCCESS,
	}, nil)

	err := tx.CommitTx(ctx)
	require.NoError(t, err)
	require.True(t, callbackCalled)
}

func TestTransactionOnBeforeCommitWithError(t *testing.T) {
	e := fixenv.New(t)
	ctx := t.Context()

	tx := TransactionOverGrpcMock(e)

	// Test OnBeforeCommit with error
	expectedErr := errors.New("before commit error")
	tx.OnBeforeCommit(func(ctx context.Context) error {
		return expectedErr
	})

	// Commit should fail due to OnBeforeCommit error
	err := tx.CommitTx(ctx)
	require.Error(t, err)
	require.ErrorIs(t, err, expectedErr)
}

func TestTransactionRejectsIsolation(t *testing.T) {
	type wrapped struct{ query.ExecuteOption }

	tx := &Transaction{
		s:          newTestSessionWithClient("s", NewMockQueryServiceClient(gomock.NewController(t)), false),
		txSettings: query.TxSettings(query.WithSnapshotReadOnly()),
	}
	for _, id := range []string{baseTx.LazyTxID, "open"} {
		tx.SetTxID(id)
		for _, allowMatching := range []bool{false, true} {
			tx.s.allowMatchingTxControl = allowMatching
			for _, opt := range []query.ExecuteOption{query.SnapshotRO, wrapped{query.SnapshotRO}} {
				err := tx.Exec(t.Context(), "SELECT 1", opt)
				require.ErrorIs(t, err, query.ErrOptionNotForTxExecute)
				require.ErrorContains(t, err, "Set isolation at Begin or DoTx")
				require.ErrorContains(t, err, "matching BeginTx and no CommitTx")
				require.Equal(t, id, tx.ID())
			}
		}
	}
}

func TestTransactionExecuteSettingsWithTxControl(t *testing.T) {
	compatSession := func(e fixenv.Env) *Session {
		s := SessionOverGrpcMock(e)
		s.allowMatchingTxControl = true

		return s
	}

	t.Run("MatchingTxControlWithLazyTx", func(t *testing.T) {
		e := fixenv.New(t)
		// Create a transaction without setting its ID (lazy transaction)
		tx := &Transaction{
			LazyID: func() (id baseTx.LazyID) {
				// Don't set the ID, keep it as LazyTxID
				return id
			}(),
			s:          compatSession(e),
			txSettings: query.TxSettings(query.WithSerializableReadWrite()),
		}

		// Try to execute with the same TxControl
		txControl := baseTx.SerializableReadWriteTxControl()
		settings, err := tx.executeSettings(options.WithTxControl(txControl))

		// Should not return an error since TxControl matches
		require.NoError(t, err)
		// Verify that the returned settings use BeginTx selector (not TxID) for lazy transactions
		actualControl := settings.TxControl().ToYdbQueryTransactionControl()
		require.NotNil(t, actualControl)
		require.NotNil(t, actualControl.GetBeginTx(), "Expected BeginTx selector for lazy transaction")
		require.Empty(t, actualControl.GetTxId(), "Expected no TxID for lazy transaction")
	})

	t.Run("DifferentTxControlWithLazyTx", func(t *testing.T) {
		e := fixenv.New(t)
		// Create a transaction without setting its ID (lazy transaction)
		tx := &Transaction{
			LazyID: func() (id baseTx.LazyID) {
				// Don't set the ID, keep it as LazyTxID
				return id
			}(),
			s:          compatSession(e),
			txSettings: query.TxSettings(query.WithSerializableReadWrite()),
		}

		// Try to execute with a different TxControl (SnapshotReadOnly)
		txControl := baseTx.SnapshotReadOnlyTxControl()
		_, err := tx.executeSettings(options.WithTxControl(txControl))

		// Should return an error since TxControl doesn't match
		require.Error(t, err)
		require.ErrorIs(t, err, ErrOptionNotForTxExecute)
	})

	t.Run("MatchingTxControlWithCommitDiffers", func(t *testing.T) {
		e := fixenv.New(t)
		// Create a transaction without setting its ID (lazy transaction)
		tx := &Transaction{
			LazyID: func() (id baseTx.LazyID) {
				// Don't set the ID, keep it as LazyTxID
				return id
			}(),
			s:          compatSession(e),
			txSettings: query.TxSettings(query.WithSerializableReadWrite()),
		}

		// Try to execute with the same TxControl but with commit flag
		txControl := baseTx.SerializableReadWriteTxControl(baseTx.CommitTx())
		_, err := tx.executeSettings(options.WithTxControl(txControl))

		// Should return an error since commit flag differs
		require.Error(t, err)
		require.ErrorIs(t, err, ErrOptionNotForTxExecute)
	})

	t.Run("WithMatchingTxID", func(t *testing.T) {
		e := fixenv.New(t)
		// Create a transaction with txSettings set to SerializableReadWrite
		tx := &Transaction{
			LazyID: func() (id baseTx.LazyID) {
				id.SetTxID(fmt.Sprintf("test-transaction-id-%v", e.T().Name()))

				return id
			}(),
			s:          compatSession(e),
			txSettings: query.TxSettings(query.WithSerializableReadWrite()),
		}

		// Try to execute with a TxControl that matches the txSettings used to begin the transaction
		txControl := baseTx.SerializableReadWriteTxControl()
		settings, err := tx.executeSettings(options.WithTxControl(txControl))

		// Should not return an error since TxControl matches the original txSettings
		require.NoError(t, err)
		// Verify that the returned settings use TxID selector (not BeginTx) for started transactions
		actualControl := settings.TxControl().ToYdbQueryTransactionControl()
		require.NotNil(t, actualControl)
		require.Equal(t, tx.ID(), actualControl.GetTxId(), "Expected TxID selector to match transaction ID")
		require.Nil(t, actualControl.GetBeginTx(), "Expected no BeginTx selector for started transaction")
	})

	t.Run("WithDifferentTxID", func(t *testing.T) {
		e := fixenv.New(t)
		// Create a transaction with txSettings set to SerializableReadWrite
		tx := &Transaction{
			LazyID: func() (id baseTx.LazyID) {
				id.SetTxID(fmt.Sprintf("test-transaction-id-%v", e.T().Name()))

				return id
			}(),
			s:          compatSession(e),
			txSettings: query.TxSettings(query.WithSerializableReadWrite()),
		}

		// Try to execute with a TxControl that uses a different transaction mode
		txControl := baseTx.SnapshotReadOnlyTxControl()
		_, err := tx.executeSettings(options.WithTxControl(txControl))

		// Should return an error since TxControl doesn't match
		require.Error(t, err)
		require.ErrorIs(t, err, ErrOptionNotForTxExecute)
	})

	t.Run("WithBeginTxOnStartedTx", func(t *testing.T) {
		e := fixenv.New(t)
		// Create a transaction with txSettings set to SnapshotReadOnly
		tx := &Transaction{
			LazyID: func() (id baseTx.LazyID) {
				id.SetTxID(fmt.Sprintf("test-transaction-id-%v", e.T().Name()))

				return id
			}(),
			s:          compatSession(e),
			txSettings: query.TxSettings(query.WithSnapshotReadOnly()),
		}

		// Try to execute with a TxControl that tries to begin a different transaction type
		txControl := baseTx.SerializableReadWriteTxControl()
		_, err := tx.executeSettings(options.WithTxControl(txControl))

		// Should return an error since the transaction settings don't match
		require.Error(t, err)
		require.ErrorIs(t, err, ErrOptionNotForTxExecute)
	})
}

func TestTransactionTraceWithCommit(t *testing.T) {
	stopExecute := errors.New("execute stopped")

	for _, withCommit := range []bool{false, true} {
		t.Run(fmt.Sprintf("WithCommit=%v", withCommit), func(t *testing.T) {
			var executeOpts []options.Execute
			if withCommit {
				executeOpts = append(executeOpts, query.WithCommit())
			}

			t.Run("Exec", func(t *testing.T) {
				var gotWithCommit bool

				e := fixenv.New(t)
				QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).
					Return(nil, stopExecute).AnyTimes()

				tx := TransactionOverGrpcMock(e)
				tx.s.trace = &trace.Query{
					OnTxExec: func(info trace.QueryTxExecStartInfo) func(trace.QueryTxExecDoneInfo) {
						gotWithCommit = info.WithCommit

						return func(trace.QueryTxExecDoneInfo) {}
					},
				}

				_ = tx.Exec(sf.Context(e), "", executeOpts...)
				require.Equal(t, withCommit, gotWithCommit)
			})

			t.Run("Query", func(t *testing.T) {
				var gotWithCommit bool

				e := fixenv.New(t)
				QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).
					Return(nil, stopExecute).AnyTimes()

				tx := TransactionOverGrpcMock(e)
				tx.s.trace = &trace.Query{
					OnTxQuery: func(info trace.QueryTxQueryStartInfo) func(trace.QueryTxQueryDoneInfo) {
						gotWithCommit = info.WithCommit

						return func(trace.QueryTxQueryDoneInfo) {}
					},
				}

				_, _ = tx.Query(sf.Context(e), "", executeOpts...)
				require.Equal(t, withCommit, gotWithCommit)
			})

			t.Run("QueryResultSet", func(t *testing.T) {
				var gotWithCommit bool

				e := fixenv.New(t)
				QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).
					Return(nil, stopExecute).AnyTimes()

				tx := TransactionOverGrpcMock(e)
				tx.s.trace = &trace.Query{
					OnTxQueryResultSet: func(info trace.QueryTxQueryResultSetStartInfo) func(trace.QueryTxQueryResultSetDoneInfo) {
						gotWithCommit = info.WithCommit

						return func(trace.QueryTxQueryResultSetDoneInfo) {}
					},
				}

				_, _ = tx.QueryResultSet(sf.Context(e), "", executeOpts...)
				require.Equal(t, withCommit, gotWithCommit)
			})

			t.Run("QueryRow", func(t *testing.T) {
				var gotWithCommit bool

				e := fixenv.New(t)
				QueryGrpcMock(e).EXPECT().ExecuteQuery(gomock.Any(), gomock.Any()).
					Return(nil, stopExecute).AnyTimes()

				tx := TransactionOverGrpcMock(e)
				tx.s.trace = &trace.Query{
					OnTxQueryRow: func(info trace.QueryTxQueryRowStartInfo) func(trace.QueryTxQueryRowDoneInfo) {
						gotWithCommit = info.WithCommit

						return func(trace.QueryTxQueryRowDoneInfo) {}
					},
				}

				_, _ = tx.QueryRow(sf.Context(e), "", executeOpts...)
				require.Equal(t, withCommit, gotWithCommit)
			})
		})
	}
}
