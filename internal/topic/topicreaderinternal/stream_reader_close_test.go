//go:build go1.25

package topicreaderinternal

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
)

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
