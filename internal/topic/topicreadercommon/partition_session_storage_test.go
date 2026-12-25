package topicreadercommon

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestPartitionSessionStorageReportsEndWhenStreamIsCanceled(t *testing.T) {
	stream, cancel := context.WithCancel(t.Context())
	defer cancel()
	deltas := make(chan int, 2)
	storage := NewPartitionSessionStorage(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			deltas <- info.Delta
		},
	}, trace.TopicReaderInfo{})
	session := NewPartitionSession(stream, "/orders", 1, 1, "", 1, 1, 0)
	require.NoError(t, storage.Add(session))
	require.Equal(t, 1, xtest.Receive(t, deltas, "partition session started"))

	require.Error(t, storage.Add(session))
	require.Empty(t, deltas, "a duplicate must not report another start")

	cancel()
	require.Equal(t, -1, xtest.Receive(t, deltas, "partition session ended"))

	late := NewPartitionSession(stream, "/late", 2, 1, "", 2, 2, 0)
	require.NoError(t, storage.Add(late))
	require.Empty(t, deltas, "an already canceled session must not report a start")
}
