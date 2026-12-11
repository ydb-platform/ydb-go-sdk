package topicreaderinternal

import (
	"context"
	"errors"
	"runtime"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestReaderCountsSuccessfulDeliveries(t *testing.T) {
	base := NewMockbatchedStreamReader(gomock.NewController(t))
	var counts []int
	delivered := func(info trace.TopicReaderMessagesInfo) {
		require.Equal(t, "orders", info.Topic)
		counts = append(counts, info.MessagesCount)
	}
	reader := Reader{reader: base, tracer: &trace.Topic{OnReaderDeliveredMessages: delivered}}
	session := newTestPartitionSessionReaderID(1, 1)
	session.Topic = "orders"
	one := mustNewBatch(session, []*topicreadercommon.PublicMessage{{}})
	two := mustNewBatch(session, []*topicreadercommon.PublicMessage{{}, {}})
	expired := newTestPartitionSessionReaderID(1, 2)
	expired.Close()
	base.EXPECT().ReadMessageBatch(gomock.Any(), gomock.Any()).
		Return(mustNewBatch(expired, []*topicreadercommon.PublicMessage{{}}), nil)
	base.EXPECT().ReadMessageBatch(gomock.Any(), gomock.Any()).Return(one, nil)
	_, err := reader.ReadMessage(t.Context())
	require.NoError(t, err)
	base.EXPECT().ReadMessageBatch(gomock.Any(), gomock.Any()).Return(two, nil)
	_, err = reader.ReadMessageBatch(t.Context())
	require.NoError(t, err)
	base.EXPECT().PopMessagesBatchTx(gomock.Any(), nil, gomock.Any()).Return(two, nil)
	_, err = reader.PopBatchTx(t.Context(), nil)
	require.NoError(t, err)
	base.EXPECT().PopMessagesBatchTx(gomock.Any(), nil, gomock.Any()).Return(nil, context.Canceled)
	_, err = reader.PopBatchTx(t.Context(), nil)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, []int{1, 2, 2}, counts)
}

func TestReaderTraceOptionEnablesDeliveries(t *testing.T) {
	var delivered []int
	// The connection stays pending until the test ends, then the reader closes itself.
	connect := func(context.Context, int64, *trace.Topic) (topicreadercommon.RawTopicReaderStream, error) {
		<-t.Context().Done()

		return nil, t.Context().Err()
	}
	// Only a reader-level subscription, as with topicoptions.WithReaderTrace.
	reader, err := NewReader(nil, connect, "consumer", []topicreadercommon.PublicReadSelector{{Path: "orders"}},
		WithTrace(&trace.Topic{OnReaderDeliveredMessages: func(info trace.TopicReaderMessagesInfo) {
			delivered = append(delivered, info.MessagesCount)
		}}),
	)
	require.NoError(t, err)
	require.Nil(t, reader.Tracer().OnReaderReceivedMessages)
	require.Nil(t, reader.Tracer().OnReaderReceivedBytes)
	base := NewMockbatchedStreamReader(gomock.NewController(t))
	base.EXPECT().ReadMessageBatch(gomock.Any(), gomock.Any()).
		Return(mustNewBatch(newTestPartitionSessionReaderID(1, 1), []*topicreadercommon.PublicMessage{{}, {}}), nil)
	reader.reader = base
	_, err = reader.ReadMessageBatch(t.Context())
	require.NoError(t, err)
	require.Equal(t, []int{2}, delivered)
}

func TestReader_Close(t *testing.T) {
	xtest.TestManyTimes(t, func(t testing.TB) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		testErr := errors.New("test error")
		readerContext, readerCancel := xcontext.WithCancel(context.Background())
		baseReader := NewMockbatchedStreamReader(mc)
		baseReader.EXPECT().ReadMessageBatch(gomock.Any(), ReadMessageBatchOptions{}).
			DoAndReturn(func(ctx context.Context, options ReadMessageBatchOptions) (*topicreadercommon.PublicBatch, error) {
				<-readerContext.Done()

				return nil, testErr
			})
		baseReader.EXPECT().ReadMessageBatch(
			gomock.Any(),
			ReadMessageBatchOptions{batcherGetOptions: batcherGetOptions{MaxCount: 1, MinCount: 1}},
		).DoAndReturn(func(ctx context.Context, options ReadMessageBatchOptions) (*topicreadercommon.PublicBatch, error) {
			<-readerContext.Done()

			return nil, testErr
		})
		baseReader.EXPECT().Commit(gomock.Any(), gomock.Any()).DoAndReturn(
			func(ctx context.Context, commitRange topicreadercommon.CommitRange) error {
				<-readerContext.Done()

				return testErr
			})
		baseReader.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).DoAndReturn(func(_ context.Context, _ error) error {
			readerCancel()

			return nil
		})

		reader := &Reader{
			reader: baseReader,
		}

		type callState struct {
			callCompleted empty.Chan
			err           error
		}

		isCallCompleted := func(state *callState) bool {
			select {
			case <-state.callCompleted:
				return true
			default:
				return false
			}
		}

		var allStates []*callState
		newCallState := func() *callState {
			state := &callState{
				callCompleted: make(empty.Chan),
			}
			allStates = append(allStates, state)

			return state
		}

		readerCommitState := newCallState()
		readerReadMessageState := newCallState()
		readerReadMessageBatchState := newCallState()

		go func() {
			readerCommitState.err = reader.Commit(
				context.Background(),
				topicreadercommon.MessageWithSetCommitRangeForTest(
					&topicreadercommon.PublicMessage{},
					topicreadercommon.CommitRange{
						PartitionSession: &topicreadercommon.PartitionSession{},
					},
				),
			)
			close(readerCommitState.callCompleted)
		}()

		go func() {
			_, readerReadMessageState.err = reader.ReadMessage(context.Background())
			close(readerReadMessageState.callCompleted)
		}()

		go func() {
			_, readerReadMessageBatchState.err = reader.ReadMessageBatch(context.Background())
			close(readerReadMessageBatchState.callCompleted)
		}()

		runtime.Gosched()

		// check about no methods finished before close
		for i := range allStates {
			require.False(t, isCallCompleted(allStates[i]))
		}
		require.NoError(t, reader.Close(context.Background()))

		// check about all methods stop work after close
		for i := range allStates {
			<-allStates[i].callCompleted
			require.Error(t, allStates[i].err, i)
		}
	})
}

func TestReader_Commit(t *testing.T) {
	t.Run("OK", func(t *testing.T) {
		mc := gomock.NewController(t)
		defer mc.Finish()

		readerID := topicreadercommon.NextReaderID()
		baseReader := NewMockbatchedStreamReader(mc)
		reader := &Reader{
			reader:   baseReader,
			readerID: readerID,
		}

		expectedRangeOk := topicreadercommon.CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   10,
			PartitionSession:  newTestPartitionSessionReaderID(readerID, 10),
		}
		baseReader.EXPECT().Commit(gomock.Any(), expectedRangeOk).Return(nil)
		require.NoError(t, reader.Commit(
			context.Background(),
			topicreadercommon.MessageWithSetCommitRangeForTest(&topicreadercommon.PublicMessage{}, expectedRangeOk),
		))

		expectedRangeErr := topicreadercommon.CommitRange{
			CommitOffsetStart: 15,
			CommitOffsetEnd:   20,
			PartitionSession:  newTestPartitionSessionReaderID(readerID, 30),
		}

		testErr := errors.New("test err")
		baseReader.EXPECT().Commit(gomock.Any(), expectedRangeErr).Return(testErr)
		require.ErrorIs(t, reader.Commit(
			context.Background(),
			topicreadercommon.MessageWithSetCommitRangeForTest(
				&topicreadercommon.PublicMessage{},
				expectedRangeErr,
			),
		), testErr)
	})

	t.Run("CommitFromOtherReader", func(t *testing.T) {
		ctx := xtest.Context(t)
		reader := &Reader{readerID: 1}
		forCommit := topicreadercommon.CommitRange{
			CommitOffsetStart: 1,
			CommitOffsetEnd:   2,
			PartitionSession:  newTestPartitionSessionReaderID(2, 0),
		}
		err := reader.Commit(ctx, forCommit)
		require.ErrorIs(t, err, errCommitSessionFromOtherReader)
	})
}

func TestReader_WaitInit(t *testing.T) {
	mc := gomock.NewController(t)
	defer mc.Finish()

	readerID := topicreadercommon.NextReaderID()
	baseReader := NewMockbatchedStreamReader(mc)
	reader := &Reader{
		reader:   baseReader,
		readerID: readerID,
	}

	baseReader.EXPECT().WaitInit(gomock.Any())
	err := reader.WaitInit(context.Background())
	require.NoError(t, err)
}

func newTestPartitionSessionReaderID(
	readerID int64,
	partitionSessionID rawtopicreader.PartitionSessionID,
) *topicreadercommon.PartitionSession {
	return topicreadercommon.NewPartitionSession(
		context.Background(),
		"",
		0,
		readerID,
		"",
		partitionSessionID,
		int64(partitionSessionID+100),
		0,
	)
}
