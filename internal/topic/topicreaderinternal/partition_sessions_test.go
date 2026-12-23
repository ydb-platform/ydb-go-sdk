package topicreaderinternal

import (
	"slices"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamReaderReportsEachPartitionSessionOnce(t *testing.T) {
	for _, graceful := range []bool{true, false} {
		t.Run(map[bool]string{true: "graceful", false: "forced"}[graceful], func(t *testing.T) {
			e := newTopicReaderTestEnv(t)
			var (
				m      sync.Mutex
				deltas []int
			)
			e.reader.sessionController.TrackActive(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					m.Lock()
					defer m.Unlock()
					deltas = append(deltas, info.Delta)
				},
			}, e.reader.cfg.TopicReaderInfo)
			reported := func() []int {
				m.Lock()
				defer m.Unlock()

				return slices.Clone(deltas)
			}

			stopped, kept := e.partitionSessionID+1, e.partitionSessionID+2
			for _, id := range []partitionSessionID{stopped, kept} {
				require.NoError(t, e.reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
					PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/test"},
				}))
			}
			require.Equal(t, []int{1, 1}, reported())

			stop := &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: stopped, Graceful: graceful}
			require.NoError(t, e.reader.onStopPartitionSessionRequest(stop))
			if graceful {
				require.Equal(t, []int{1, 1}, reported(), "a graceful stop ends the session on local close")
				e.stream.EXPECT().Send(&rawtopicreader.StopPartitionSessionResponse{PartitionSessionID: stopped}).
					DoAndReturn(func(rawtopicreader.ClientMessage) error {
						require.Equal(t, []int{1, 1, -1}, reported(), "the session ends before acknowledgement")

						return nil
					})
			} else {
				require.Equal(t, []int{1, 1, -1}, reported(), "a forced stop ends the session on receipt")
			}
			require.NoError(t, e.reader.onStopPartitionSessionRequestFromBuffer(stop))
			require.Equal(t, []int{1, 1, -1}, reported())

			require.NoError(t, e.reader.CloseWithError(e.ctx, errReaderClosed))
			require.Equal(t, []int{1, 1, -1, -1}, reported(), "closing the stream ends the kept session")
		})
	}
}
