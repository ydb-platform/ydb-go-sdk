package topicmultiwriter

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
)

func TestMultiWriterWriteCancellationWhenSplitRoutingDoesNotProgress(t *testing.T) {
	parent := &orderedSeqWriter{writes: make(chan int64, 1)}
	w, ctx := newMultiWriterForSplitRace(t, &lastSeqWritersFactory{
		writers: map[int64]*orderedSeqWriter{0: parent},
	}, WithWriterPartitionByPartitionID())
	require.NoError(t, w.Write(ctx, cancellationTestMessage()))
	require.Equal(t, int64(1), <-parent.writes)
	require.NoError(t, w.Flush(ctx))

	reader := &blockingReader{started: make(chan struct{}), release: make(chan struct{}), data: []byte("message")}
	writeCtx, cancel := context.WithCancel(ctx)
	defer cancel()
	done := make(chan error, 1)
	go func() {
		done <- w.Write(writeCtx, []topicwriterinternal.PublicMessage{{PartitionID: 0, Data: reader}})
	}()
	<-reader.started
	w.orchestrator.mu.WithLock(func() {
		// Metadata can reveal children before split handling updates the chooser.
		w.orchestrator.partitions[0].ChildPartitionIDs = []int64{2, 3}
	})
	cancel()
	close(reader.release)

	select {
	case err := <-done:
		require.ErrorIs(t, err, context.Canceled)
	case <-time.After(time.Second):
		w.orchestrator.stop()
		<-done
		t.Fatal("Write ignored cancellation while repeatedly choosing a split partition")
	}
	require.Empty(t, w.orchestrator.buf.messagesSema, "cancelled writes must release their queue slot")
	require.Equal(t, int64(1), w.orchestrator.currentSeqNo.value.Load(), "cancelled writes must not receive a SeqNo")
}

func TestMultiWriterWriteCancellationDuringSplit(t *testing.T) {
	for _, stage := range []string{"describe", "probe"} {
		t.Run(stage, func(t *testing.T) {
			started := make(chan struct{})
			release := make(chan struct{})
			var once sync.Once
			var describes atomic.Int32
			child := &orderedSeqWriter{writes: make(chan int64, 1)}
			factory := &splitWritersFactory{child: child, skipSplitCallback: true}
			if stage == "probe" {
				factory.probe = &splitBaselineProbe{started: started, release: release}
			}
			w, ctx := newMultiWriterForSplitRaceWithDescriber(t, factory, func(ctx context.Context, _ string) (
				topictypes.TopicDescription, error,
			) {
				if describes.Add(1) == 1 {
					return topictypes.TopicDescription{Partitions: []topictypes.PartitionInfo{
						{PartitionID: 0, Active: true, ToBound: []byte("m")},
					}}, nil
				}
				if stage == "describe" {
					once.Do(func() { close(started) })
					select {
					case <-release:
					case <-ctx.Done():
						return topictypes.TopicDescription{}, ctx.Err()
					}
				}

				return splitTopicDescription(), nil
			})
			releaseSplit := sync.OnceFunc(func() { close(release) })
			t.Cleanup(releaseSplit)
			writeCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			done := make(chan error, 1)
			go func() { done <- w.Write(writeCtx, cancellationTestMessage()) }()
			<-started
			cancel()
			select {
			case err := <-done:
				require.ErrorIs(t, err, context.Canceled)
			case <-time.After(time.Second):
				t.Fatal("Write did not return after cancellation during " + stage)
			}
			releaseSplit()
			require.NoError(t, w.Write(ctx, cancellationTestMessage()))
			require.Equal(t, int64(101), <-child.writes)
			require.NoError(t, w.Flush(ctx))
			require.NoError(t, w.Close(ctx))
		})
	}
}

func TestMultiWriterCancelledWriteKeepsSessionForOtherWaiter(t *testing.T) {
	for _, cancelOther := range []bool{false, true} {
		t.Run(fmt.Sprintf("cancel_other=%t", cancelOther), func(t *testing.T) {
			factory := &cancellationInitFactory{writer: newCancellationInitWriter()}
			w, ctx := newMultiWriterForSplitRace(t, factory, WithWriterIdleTimeout(time.Nanosecond))
			release := sync.OnceFunc(func() { close(factory.writer.release) })
			t.Cleanup(release)
			writeCtx, cancel := context.WithCancel(ctx)
			defer cancel()
			firstDone := make(chan error, 1)
			go func() { firstDone <- w.Write(writeCtx, cancellationTestMessage()) }()
			<-factory.writer.started
			otherCtx, cancelSecond := context.WithCancel(ctx)
			defer cancelSecond()
			secondCtx := &notifyingDoneContext{Context: otherCtx, observed: make(chan struct{}, 10)}
			secondDone := make(chan error, 1)
			go func() { secondDone <- w.Write(secondCtx, cancellationTestMessage()) }()
			for {
				<-secondCtx.observed
				var bothWaiting bool
				w.orchestrator.mu.WithLock(func() {
					w.orchestrator.writerPool.mu.WithLock(func() {
						bothWaiting = w.orchestrator.writerPool.writers[0].initWaiters == 2
					})
				})
				if bothWaiting {
					break
				}
			}
			cancel()
			require.ErrorIs(t, <-firstDone, context.Canceled)
			require.Zero(t, w.orchestrator.writerPool.idle.getWritersCount(), "a waiting caller still needs the session")
			if cancelOther {
				cancelSecond()
				require.ErrorIs(t, <-secondDone, context.Canceled)
				select {
				case <-factory.writer.closed:
				case <-time.After(time.Second):
					t.Fatal("session stayed open after its last waiting caller cancelled")
				}

				return
			}
			release()
			require.NoError(t, <-secondDone)
			require.Equal(t, int64(1), <-factory.writer.writes)
			require.NoError(t, w.Flush(ctx))
			require.NoError(t, w.Close(ctx))
		})
	}
}

func TestOrchestratorCancelledInitKeepsQueuedSession(t *testing.T) {
	factory := &cancellationInitFactory{writer: newCancellationInitWriter()}
	w, ctx := newMultiWriterForSplitRace(t, factory, WithWriterIdleTimeout(time.Nanosecond))
	t.Cleanup(func() { close(factory.writer.release) })
	wr, err := w.orchestrator.writerPool.get(0)
	require.NoError(t, err)
	<-factory.writer.started
	require.NoError(t, w.orchestrator.buf.acquireMessage(ctx))
	w.orchestrator.mu.WithLock(func() {
		wr.initWaiters++
		w.orchestrator.buf.pushNeedLock(message{MessageWithDataContent: topicwritercommon.MessageWithDataContent{
			PublicMessage: topicwritercommon.PublicMessage{PartitionID: 0, SeqNo: 1},
		}})
	})
	writeCtx, cancel := context.WithCancel(ctx)
	cancel()
	require.ErrorIs(t, w.orchestrator.waitWriterInit(writeCtx, 0, wr), context.Canceled)
	require.Zero(t, w.orchestrator.writerPool.idle.getWritersCount(), "queued messages still need the session")
	current, err := w.orchestrator.writerPool.get(0)
	require.NoError(t, err)
	require.Same(t, wr, current)
}

func TestMultiWriterCloseDuringSplit(t *testing.T) {
	for _, stage := range []string{"parent_close", "probe"} {
		for _, expired := range []bool{false, true} {
			t.Run(fmt.Sprintf("%s/expired=%t", stage, expired), func(t *testing.T) {
				var release chan struct{}
				if expired {
					// Keep split cleanup pending so successful shutdown cannot race the expired deadline.
					release = make(chan struct{})
				}
				parent := &splitCloseWriter{
					writer:  &overloadedSplitWriter{},
					started: make(chan struct{}), release: release, closed: make(chan struct{}),
				}
				probe := &splitBaselineProbe{started: make(chan struct{}), release: make(chan struct{})}
				probeWriter := &splitCloseWriter{
					writer: probe, started: make(chan struct{}), release: release, closed: make(chan struct{}),
				}
				started := parent.started
				if stage == "probe" {
					parent.release = make(chan struct{})
					close(parent.release)
					started = probe.started
				}
				factory := &splitWritersFactory{parent: parent, probe: probeWriter}
				w, ctx := newMultiWriterForSplitRaceWithDescriber(t, factory, splitRaceDescriber())
				writeDone := make(chan error, 1)
				go func() { writeDone <- w.Write(ctx, cancellationTestMessage()) }()
				<-started
				closeCtx := ctx
				if expired {
					var cancel context.CancelFunc
					closeCtx, cancel = context.WithDeadline(ctx, time.Now().Add(-time.Second))
					defer cancel()
				}
				err := w.Close(closeCtx)
				if expired {
					close(release)
					require.ErrorIs(t, err, context.DeadlineExceeded)
				} else {
					require.NoError(t, err)
				}
				require.Error(t, <-writeDone)
				<-parent.closed
				require.EqualValues(t, 1, parent.closeCalls.Load())
				if stage == "probe" {
					<-probeWriter.closed
					require.EqualValues(t, 1, probeWriter.closeCalls.Load())
				}
			})
		}
	}
}

func TestMultiWriterClosingSplitParentDoesNotBlockOtherPartitions(t *testing.T) {
	parent := &splitCloseWriter{
		writer:  &overloadedSplitWriter{},
		started: make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{}),
	}
	probe := &splitBaselineProbe{started: make(chan struct{}), release: make(chan struct{})}
	close(probe.release)
	child := &orderedSeqWriter{writes: make(chan int64, 1)}
	other := &orderedSeqWriter{writes: make(chan int64, 1)}
	factory := &splitWritersFactory{parent: parent, probe: probe, child: child, other: other}
	w, ctx := newMultiWriterForSplitRaceWithDescriber(t, factory, splitRaceDescriber())
	release := sync.OnceFunc(func() { close(parent.release) })
	t.Cleanup(release)
	writeDone := make(chan error, 1)
	go func() { writeDone <- w.Write(ctx, cancellationTestMessage()) }()
	<-parent.started

	msg := cancellationTestMessage()
	msg[0].Key = "z"
	require.NoError(t, w.Write(ctx, msg))
	require.Equal(t, int64(1), <-other.writes)
	release()
	require.NoError(t, <-writeDone)
	require.Equal(t, int64(101), <-child.writes)
	require.True(t, probe.closed.Load())
	require.NoError(t, w.Flush(ctx))
	require.NoError(t, w.Close(ctx))
}

func cancellationTestMessage() []topicwriterinternal.PublicMessage {
	return []topicwriterinternal.PublicMessage{{Data: bytes.NewReader([]byte("message")), Key: "a"}}
}

type cancellationInitWriter struct {
	orderedSeqWriter

	started chan struct{}
	release chan struct{}
	closed  chan struct{}
	once    sync.Once
}

func newCancellationInitWriter() *cancellationInitWriter {
	return &cancellationInitWriter{
		orderedSeqWriter: orderedSeqWriter{writes: make(chan int64, 1)},
		started:          make(chan struct{}), release: make(chan struct{}), closed: make(chan struct{}),
	}
}

func (w *cancellationInitWriter) WaitInitInfo(ctx context.Context) (topicwriterinternal.InitialInfo, error) {
	close(w.started)
	select {
	case <-w.release:
		return topicwriterinternal.InitialInfo{}, nil
	case <-w.closed:
		return topicwriterinternal.InitialInfo{}, ErrAlreadyClosed
	case <-ctx.Done():
		return topicwriterinternal.InitialInfo{}, ctx.Err()
	}
}

func (w *cancellationInitWriter) Close(ctx context.Context) error {
	w.once.Do(func() { close(w.closed) })

	return nil
}

func (w *cancellationInitWriter) WriteInternal(
	ctx context.Context,
	msgs []topicwritercommon.MessageWithDataContent,
) error {
	select {
	case <-w.closed:
		return ErrAlreadyClosed
	default:
		return w.orderedSeqWriter.WriteInternal(ctx, msgs)
	}
}

type cancellationInitFactory struct {
	writer *cancellationInitWriter
}

func (f *cancellationInitFactory) Create(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
	f.writer.onAckReceivedCallback = cfg.OnAckReceivedCallback

	return f.writer, nil
}

type notifyingDoneContext struct {
	context.Context //nolint:containedctx // Observe context waits without changing cancellation behavior.

	observed chan struct{}
}

func (ctx *notifyingDoneContext) Done() <-chan struct{} {
	select {
	case ctx.observed <- struct{}{}:
	default:
	}

	return ctx.Context.Done()
}

type splitCloseWriter struct {
	writer

	started    chan struct{}
	release    chan struct{}
	closed     chan struct{}
	closeCalls atomic.Int32
	once       sync.Once
}

func (w *splitCloseWriter) Close(ctx context.Context) error {
	w.closeCalls.Add(1)
	w.once.Do(func() {
		close(w.started)
		if w.release != nil {
			<-w.release
		} else {
			<-ctx.Done()
		}
		_ = w.writer.Close(ctx)
		close(w.closed)
	})

	return nil
}
