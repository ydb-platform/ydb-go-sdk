package topicmultiwriter

import (
	"context"
	"errors"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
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
				ackDurations      []time.Duration
			)
			clock := clockwork.NewFakeClock()
			cfg := &topicwriterinternal.WriterReconnectorConfig{}
			topicwriterinternal.WithClock(clock)(cfg)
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
				OnWriterMessageAcknowledged: func(info trace.TopicWriterMessageAcknowledgedInfo) {
					require.True(t, o.mu.TryLock())
					o.mu.Unlock()
					ackDurations = append(ackDurations, info.Duration)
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
				// The split can confirm a SeqNo that an earlier writer sent, so the first message has no send time.
				if seqNo > 1 {
					o.buf.inFlightMessages.Back().Value.Timing.MarkSent(clock.Now())
					clock.Advance(time.Second)
				}
			}

			if tc.routeErr != nil {
				o.partitionChooser = &errorPartitionChooser{err: tc.routeErr}
			}
			err := o.onPartitionSplit(0)
			require.Equal(t, 2, written)
			require.Equal(t, []time.Duration{2 * time.Second}, ackDurations)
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
				clock.Advance(4 * time.Second)
				o.onAckReceived(childID, <-writes)
				o.onAckReceived(0, 2)
				require.Equal(t, 3, written)
				require.Equal(t, []time.Duration{2 * time.Second, 5 * time.Second}, ackDurations)
			}
			require.Equal(t, 3, messages)
		})
	}
}

func TestMultiWriterDurationEventsAfterCapacityWait(t *testing.T) {
	ctx, cancel := context.WithCancel(xtest.Context(t))
	bg := background.NewWorker(ctx, "capacity wait test")
	t.Cleanup(func() {
		cancel()
		require.NoError(t, bg.Close(context.Background(), nil))
	})
	clock := clockwork.NewFakeClock()
	var (
		waits      []time.Duration
		processing []trace.TopicWriterMessageProcessedInfo
	)
	cfg := &topicwriterinternal.WriterReconnectorConfig{MaxQueueLen: 1}
	topicwriterinternal.WithClock(clock)(cfg)
	topicwriterinternal.WithCodec(rawtopiccommon.CodecGzip)(cfg)
	cfg.Tracer = &trace.Topic{
		OnWriterAcceptedMessages: func(info trace.TopicWriterAcceptedMessagesInfo) {
			waits = append(waits, info.BufferWait)
		},
		OnWriterMessageProcessed: func(info trace.TopicWriterMessageProcessedInfo) {
			processing = append(processing, info)
		},
	}
	o := newOrchestrator(ctx, cancel, nil, bg, cfg, &MultiWriterConfig{
		PartitionChooser: partitionchooser.NewByPartitionIDPartitionChooser(),
	})
	o.partitions[0] = &PartitionInfo{}
	var first, second message
	first.SeqNo, second.SeqNo = 1, 2
	require.NoError(t, o.pushMessage(ctx, first))

	startBlockedWrite := func(ctx context.Context, msg message) <-chan error {
		blocked := &notifyingDoneContext{Context: ctx, observed: make(chan struct{}, 1)}
		done := make(chan error, 1)
		go func() { done <- o.pushMessage(blocked, msg) }()
		<-blocked.observed

		return done
	}
	cancelCtx, cancelWait := context.WithCancel(ctx)
	cancelled := startBlockedWrite(cancelCtx, second)
	cancelWait()
	require.ErrorIs(t, <-cancelled, context.Canceled)

	accepted := startBlockedWrite(ctx, second)
	clock.Advance(3 * time.Second)
	o.onAckReceived(0, 1)
	require.NoError(t, <-accepted)

	rejected := startBlockedWrite(ctx, first)
	o.onAckReceived(0, 2)
	require.ErrorIs(t, <-rejected, ErrUnorderedSeqNo)

	require.Equal(t, []time.Duration{0, 3 * time.Second}, waits)
	require.Len(t, processing, 1, "admitted gzip messages finish processing in their partition writer")
	require.Equal(t, rawtopiccommon.CodecGzip.ToInt32(), processing[0].Codec)
	require.ErrorIs(t, processing[0].Error, ErrUnorderedSeqNo)
}

type testWritersFactory func(topicwriterinternal.WriterReconnectorConfig) (writer, error)

func (f testWritersFactory) Create(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
	return f(cfg)
}
