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
	first := NewPartitionSession(stream, "/orders", 1, 1, "", 1, 1, 0)
	require.NoError(t, storage.Add(first))
	require.Equal(t, 1, xtest.Receive(t, deltas, "first partition started"))

	require.Error(t, storage.Add(first))
	require.Empty(t, deltas, "a duplicate must not report another start")

	second := NewPartitionSession(stream, "/orders", 2, 1, "", 2, 2, 0)
	require.NoError(t, storage.Add(second))
	require.Equal(t, 1, xtest.Receive(t, deltas, "second partition of the same topic started"))

	first.Close()
	require.Equal(t, -1, xtest.Receive(t, deltas, "first partition stopped"))
	require.NoError(t, second.Context().Err())

	cancel()
	require.Equal(t, -1, xtest.Receive(t, deltas, "stream cancellation ended the remaining session"))

	late := NewPartitionSession(stream, "/late", 3, 1, "", 3, 3, 0)
	require.NoError(t, storage.Add(late))
	require.Empty(t, deltas, "an already canceled session must not report a start")
}
