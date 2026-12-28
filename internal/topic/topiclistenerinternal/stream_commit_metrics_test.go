package topiclistenerinternal

import (
	"context"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestListenerCommitMetricsOnConfirmAndForcedStop(t *testing.T) {
	ctx := xtest.Context(t)
	handler := NewMockEventHandler(gomock.NewController(t))
	handler.EXPECT().OnStartPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(_ context.Context, e *PublicEventStartPartitionSession) error {
			e.Confirm()

			return nil
		})
	batches := make(chan *PublicReadMessages, 1)
	handler.EXPECT().OnReadMessages(gomock.Any(), gomock.Any()).Times(2).
		DoAndReturn(func(_ context.Context, e *PublicReadMessages) error {
			batches <- e

			return nil
		})
	stopped := make(chan struct{})
	handler.EXPECT().OnStopPartitionSessionRequest(gomock.Any(), gomock.Any()).
		DoAndReturn(func(context.Context, *PublicEventStopPartitionSession) error {
			close(stopped)

			return nil
		})

	cfg := NewStreamListenerConfig()
	cfg.Consumer = "consumer"
	cfg.Selectors = []*topicreadercommon.PublicReadSelector{{Path: "/orders"}}
	var queued, acknowledged []int64
	var current *PublicReadMessages
	cfg.Tracer.OnReaderCommitMetrics = func(
		info trace.TopicReaderCommitMetricsStartInfo,
	) func(trace.TopicReaderCommitMetricsUpdateInfo) {
		require.Equal(t, "/orders", info.Topic)
		*info.TrackAcknowledged = true

		return func(update trace.TopicReaderCommitMetricsUpdateInfo) {
			if update.TrackAcknowledged != nil {
				*update.TrackAcknowledged = true

				return
			}
			if update.Queued > 0 {
				queued = append(queued, update.Queued)
				current.Confirm()
			}
			if update.Acknowledged > 0 {
				acknowledged = append(acknowledged, update.Acknowledged)
			}
		}
	}
	client := &testTopicClient{stream: rawtopicreader.StreamReader{Stream: &testInitGrpcStream{}, Tracer: &trace.Topic{}}}
	l, err := newStreamListener(ctx, client, handler, &cfg, &atomic.Int64{})
	require.NoError(t, err)
	t.Cleanup(func() { require.NoError(t, l.Close(ctx, nil)) })
	const id rawtopicreader.PartitionSessionID = 42
	require.NoError(t, l.routeMessage(ctx, &rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: id, Path: "/orders"},
	}))
	for i, offset := range []rawtopiccommon.Offset{2, 5} {
		require.NoError(t, l.routeMessage(ctx, &rawtopicreader.ReadResponse{
			ServerMessageMetadata: rawtopiccommon.ServerMessageMetadata{Status: rawydb.StatusSuccess},
			PartitionData: []rawtopicreader.PartitionData{{PartitionSessionID: id, Batches: []rawtopicreader.Batch{{
				MessageData: []rawtopicreader.MessageData{{Offset: offset}},
			}}}},
		}))
		current = xtest.Receive(t, batches, "delivered batch")
		require.Len(t, queued, i)
		current.Confirm()
	}
	require.NoError(t, l.flushCommits())
	require.Equal(t, []int64{3, 3}, queued)

	require.NoError(t, l.routeMessage(ctx, &rawtopicreader.StopPartitionSessionRequest{
		PartitionSessionID: id, CommittedOffset: 4,
	}))
	xtest.WaitChannelClosed(t, stopped)
	s, err := l.sessions.Get(id)
	require.NoError(t, err)
	require.Zero(t, s.CommittedOffset())
	require.NoError(t, l.routeMessage(ctx, &rawtopicreader.CommitOffsetResponse{
		PartitionsCommittedOffsets: []rawtopicreader.PartitionCommittedOffset{{PartitionSessionID: id, CommittedOffset: 6}},
	}))
	require.Equal(t, []int64{3}, acknowledged)
}
