package topicmultiwriter

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmultiwriter/partitionchooser"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmultiwriter/stubs"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestMultiWriterCounterEventsCountAcceptedPrefix(t *testing.T) {
	ctx := xtest.Context(t)
	client := stubs.NewStubTopicClient(t, stubs.DefaultStubTopicDescription(t))
	identity := trace.TopicWriterInfo{Topic: "test/topic", WriterName: "billing"}
	var (
		mu       sync.Mutex
		accepted []trace.TopicWriterAcceptedMessagesInfo
		written  []trace.TopicWriterWrittenMessagesInfo
		children []topicwriterinternal.WriterReconnectorConfig
	)
	w := newTestMultiWriterWithCustomWritersFactory(t, client.Describe, testWritersFactory(
		func(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
			mu.Lock()
			defer mu.Unlock()
			children = append(children, cfg)

			return &orderedSeqWriter{writes: make(chan int64, 2), onAckReceivedCallback: cfg.OnAckReceivedCallback}, nil
		},
	), func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.WriterName = identity.WriterName
		cfg.Tracer = &trace.Topic{
			OnWriterAcceptedMessages: func(info trace.TopicWriterAcceptedMessagesInfo) {
				mu.Lock()
				defer mu.Unlock()
				accepted = append(accepted, info)
			},
			OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) {
				mu.Lock()
				defer mu.Unlock()
				written = append(written, info)
			},
		}
	})
	err := w.Write(ctx, []topicwriterinternal.PublicMessage{
		{SeqNo: 1, Data: strings.NewReader("hello"), Metadata: map[string][]byte{"key": []byte("value")}},
		{SeqNo: 2},
		{SeqNo: 2, Data: strings.NewReader("rejected")},
	})
	require.ErrorIs(t, err, ErrUnorderedSeqNo)
	require.NoError(t, w.Close(ctx))

	mu.Lock()
	defer mu.Unlock()
	require.Equal(t, []trace.TopicWriterAcceptedMessagesInfo{
		{Writer: identity, MessagesCount: 1, BytesSize: 5},
		{Writer: identity, MessagesCount: 1},
	}, accepted)
	require.Equal(t, []trace.TopicWriterWrittenMessagesInfo{
		{Writer: identity, MessagesCount: 1},
		{Writer: identity, MessagesCount: 1},
	}, written)
	require.NotEmpty(t, children)
	for _, child := range children {
		require.True(t, child.MultiMode)
		require.Equal(t, identity, child.TopicWriterInfo)
	}
}

func TestMultiWriterCounterEventsCountSplitConfirmations(t *testing.T) {
	for _, tc := range []struct {
		name     string
		routeErr error
	}{
		{name: "remaining message is resent"},
		{name: "remaining message cannot be routed", routeErr: errors.New("cannot route message")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(xtest.Context(t))
			bg := background.NewWorker(ctx, "split counters test")
			t.Cleanup(func() {
				cancel()
				require.NoError(t, bg.Close(context.Background(), nil))
			})
			var (
				o                 *orchestrator
				messages, written int
			)
			cfg := &topicwriterinternal.WriterReconnectorConfig{}
			cfg.Tracer = &trace.Topic{
				OnWriterAcceptedMessages: func(info trace.TopicWriterAcceptedMessagesInfo) {
					require.True(t, o.mu.TryLock())
					o.mu.Unlock()
					messages += info.MessagesCount
				},
				OnWriterWrittenMessages: func(info trace.TopicWriterWrittenMessagesInfo) {
					require.True(t, o.mu.TryLock())
					o.mu.Unlock()
					written += info.MessagesCount
				},
			}
			chooser := partitionchooser.NewBoundPartitionChooser()
			writes := make(chan int64, 1)
			factory := testWritersFactory(func(child topicwriterinternal.WriterReconnectorConfig) (writer, error) {
				require.True(t, child.MultiMode)

				return &orderedSeqWriter{lastSeqNo: 2, writes: writes}, nil
			})
			desc := splitTopicDescription()
			o = newOrchestrator(ctx, cancel, func(context.Context, string) (topictypes.TopicDescription, error) {
				return desc, nil
			}, bg, cfg, &MultiWriterConfig{PartitionChooser: chooser, writersFactory: factory})
			parent := topictypes.PartitionInfo{PartitionID: 0, Active: true}
			o.partitions[0] = &PartitionInfo{PartitionInfo: parent}
			require.NoError(t, chooser.AddNewPartitions(parent))
			for seqNo := int64(1); seqNo <= 3; seqNo++ {
				require.NoError(t, o.pushMessage(ctx, message{MessageWithDataContent: topicwritercommon.MessageWithDataContent{
					PublicMessage: topicwritercommon.PublicMessage{SeqNo: seqNo},
				}}))
			}

			if tc.routeErr != nil {
				o.partitionChooser = &errorPartitionChooser{err: tc.routeErr}
			}
			err := o.onPartitionSplit(0)
			require.Equal(t, 2, written)
			if tc.routeErr != nil {
				require.ErrorIs(t, err, tc.routeErr)
			} else {
				require.NoError(t, err)
				childID := o.buf.inFlightMessages.Front().Value.PartitionID
				child, err := o.writerPool.get(childID)
				require.NoError(t, err)
				require.NoError(t, child.waitInit(ctx, bg.Done()))
				require.NoError(t, o.sender.step())
				require.Len(t, writes, 1)
				o.onAckReceived(childID, <-writes)
				o.onAckReceived(0, 2)
				require.Equal(t, 3, written)
			}
			require.Equal(t, 3, messages)
		})
	}
}

type testWritersFactory func(topicwriterinternal.WriterReconnectorConfig) (writer, error)

func (f testWritersFactory) Create(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
	return f(cfg)
}
