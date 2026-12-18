package topicreaderinternal

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestPullGaugesOnTransactionalReadsAndRollback(t *testing.T) {
	var buffered, credit atomic.Int64
	initialCredit := make(chan struct{})
	e := newTopicReaderTestEnv(t, func(cfg *topicStreamReaderConfig) {
		cfg.Trace.OnReaderStreamGauge = func(
			info trace.TopicReaderStreamGaugeStartInfo,
		) func(trace.TopicReaderStreamGaugeUpdateInfo) {
			*info.Enabled = true

			return func(update trace.TopicReaderStreamGaugeUpdateInfo) {
				switch info.Kind {
				case trace.TopicReaderLocalBufferMessages:
					buffered.Store(update.Value)
				case trace.TopicReaderCreditBalanceBytes:
					credit.Store(update.Value)
					if update.Value == int64(cfg.BufferSizeProtoBytes) {
						close(initialCredit)
					}
				}
			}
		}
	})
	e.stream.EXPECT().Send(gomock.AssignableToTypeOf(&rawtopicreader.ReadRequest{})).AnyTimes()
	e.Start()
	xtest.WaitChannelClosed(t, initialCredit)
	e.SendFromServer(&rawtopicreader.ReadResponse{
		BytesSize: 8,
		PartitionData: []rawtopicreader.PartitionData{{
			PartitionSessionID: e.partitionSessionID,
			Batches: []rawtopicreader.Batch{{
				MessageData: []rawtopicreader.MessageData{{Offset: 20}, {Offset: 21}, {Offset: 22}, {Offset: 23}},
			}},
		}},
	})
	e.WaitMessageReceived()
	require.EqualValues(t, 4, buffered.Load())
	require.Equal(t, e.initialBufferSizeBytes-8, credit.Load())

	opts := readExplicitMessagesCount(1).Apply(newReadMessageBatchOptions())
	materializeErr := errors.New("transaction materialization failed")
	_, err := e.reader.PopMessagesBatchTx(e.ctx, &unavailableTransaction{
		mockTransaction: newMockTransactionWrapper("session", "a"),
		err:             materializeErr,
	}, opts)
	require.ErrorIs(t, err, materializeErr)
	require.EqualValues(t, 3, buffered.Load())

	tx := newMockTransactionWrapper("session", "b")
	batch, err := e.reader.PopMessagesBatchTx(e.ctx, tx, opts)
	require.NoError(t, err)
	require.Len(t, batch.Messages, 1)
	require.EqualValues(t, 2, buffered.Load())
	require.NoError(t, tx.Rollback(e.ctx))
	require.Zero(t, buffered.Load())
	require.Zero(t, credit.Load())
}

type unavailableTransaction struct {
	*mockTransaction

	err error
}

func (tx *unavailableTransaction) UnLazy(context.Context) error { return tx.err }
