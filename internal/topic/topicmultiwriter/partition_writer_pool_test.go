package topicmultiwriter

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

var errCreate = errors.New("create error")

// poolTestWriter is a writer implementation that tracks Close calls for tests.
type poolTestWriter struct {
	closed      atomic.Bool
	closeErr    error
	onClose     func()
	writeCalled atomic.Int64
}

func (w *poolTestWriter) Close(_ context.Context) error {
	w.closed.Store(true)
	if w.onClose != nil {
		w.onClose()
	}

	return w.closeErr
}

func (w *poolTestWriter) WaitInitInfo(_ context.Context) (topicwriterinternal.InitialInfo, error) {
	return topicwriterinternal.InitialInfo{}, nil
}

func (w *poolTestWriter) WriteInternal(_ context.Context, _ []topicwritercommon.MessageWithDataContent) error {
	w.writeCalled.Add(1)

	return nil
}

// poolMockFactory records Create calls and returns configurable writers or error.
type poolMockFactory struct {
	createCalls  int
	partitionIDs []int64
	producerIDs  []string
	returnError  bool
	writers      []*poolTestWriter
	lastCfg      topicwriterinternal.WriterReconnectorConfig
}

func (f *poolMockFactory) Create(cfg topicwriterinternal.WriterReconnectorConfig) (writer, error) {
	f.createCalls++
	f.lastCfg = cfg
	if partID, ok := cfg.PartitionID(); ok {
		f.partitionIDs = append(f.partitionIDs, partID)
	}
	f.producerIDs = append(f.producerIDs, cfg.ProducerID())

	if f.returnError {
		return nil, errCreate
	}

	w := &poolTestWriter{}
	f.writers = append(f.writers, w)

	return w, nil
}

func newPoolForTest(t *testing.T, factory *poolMockFactory) *partitionWriterPool {
	t.Helper()

	ctx, cancel := context.WithCancel(xtest.Context(t))
	bg := background.NewWorker(ctx, "pool-test")
	t.Cleanup(func() {
		cancel()
		_ = bg.Close(context.Background(), nil)
	})

	writerCfg := &topicwriterinternal.WriterReconnectorConfig{}
	cfg := &MultiWriterConfig{
		ProducerIDPrefix:  "test-prefix",
		WriterIdleTimeout: defaultWriterIdleTimeout,
	}
	cfg.writersFactory = factory

	return newPartitionWriterPool(
		ctx,
		cfg,
		writerCfg,
		bg,
		&seqNoCounter{},
		func(partitionID, seqNo int64) {},
		func(partitionID int64, reason error) {},
		func() {},
		func(err error) {},
	)
}

func TestSenderStepReturnsNonOverloadedWriterInitError(t *testing.T) {
	t.Parallel()

	ctx, cancel := context.WithCancel(xtest.Context(t))
	defer cancel()

	initErr := errors.New("writer init failed")
	testWriter := &poolTestWriter{}
	wrapper := &writerWrapper{writer: testWriter}
	wrapper.setInitErr(initErr)
	wrapper.initDone.Store(true)

	mu := &xsync.Mutex{}
	writerCfg := &topicwriterinternal.WriterReconnectorConfig{}
	topicwriterinternal.WithMaxQueueLen(10)(writerCfg)
	buf := newInflightBuffer(ctx, mu, writerCfg, func() error { return nil })
	partitions := map[int64]*PartitionInfo{1: {}}

	mu.WithLock(func() {
		buf.pushNeedLock(message{
			MessageWithDataContent: topicwritercommon.MessageWithDataContent{
				PublicMessage: topicwritercommon.PublicMessage{
					SeqNo:       1,
					PartitionID: 1,
				},
			},
		})
	})

	s := newSender(
		ctx,
		partitions,
		mu,
		buf,
		&partitionWriterPool{ctx: ctx, writers: map[int64]*writerWrapper{1: wrapper}},
		newPartitionSplitReceiver(func(partitionID int64) error { return nil }, func(err error) {}),
		func(err error) {},
	)

	err := s.step()
	require.ErrorIs(t, err, initErr)
	require.Equal(t, int64(0), testWriter.writeCalled.Load())
}

func TestPartitionWriterPool_CreateDirectWriterSeedsDirectWritePartition(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	pool.cfg.DirectWrite = true

	_, err := pool.get(7)
	require.NoError(t, err)
	require.Equal(t, []int64{7}, factory.partitionIDs)
}

func TestPartitionWriterPool_GetCreatesWriterAndReturnsSameOnSecondGet(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	w1, err := pool.get(1)
	require.NoError(t, err)
	require.NotNil(t, w1)
	require.Equal(t, 1, factory.createCalls)
	require.Equal(t, []int64{1}, factory.partitionIDs)
	require.Equal(t, []string{"test-prefix-1"}, factory.producerIDs)

	w2, err := pool.get(1)
	require.NoError(t, err)
	require.Same(t, w1, w2)
	require.Equal(t, 1, factory.createCalls)
}

func TestPartitionWriterPool_GetReturnsFromIdleAfterEvict(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	w1, err := pool.get(1)
	require.NoError(t, err)
	require.NotNil(t, w1)
	require.Equal(t, 1, factory.createCalls)

	pool.evict(1)

	w2, err := pool.get(1)
	require.NoError(t, err)
	require.Same(t, w1, w2)
	require.Equal(t, 1, factory.createCalls)
}

func TestPartitionWriterPool_RemoveKeepsReplacement(t *testing.T) {
	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)
	old, err := pool.get(1)
	require.NoError(t, err)
	pool.discard(1, old)
	replacement, err := pool.get(1)
	require.NoError(t, err)
	pool.remove(1, old)
	require.Zero(t, pool.idle.getWritersCount())
	current, err := pool.get(1)
	require.NoError(t, err)
	require.Same(t, replacement, current)
}

func TestPartitionWriterPool_CloseAllClosesAllWriters(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	_, err := pool.get(1)
	require.NoError(t, err)
	_, err = pool.get(2)
	require.NoError(t, err)
	require.Len(t, factory.writers, 2)

	pool.close(xtest.Context(t))

	require.True(t, factory.writers[0].closed.Load())
	require.True(t, factory.writers[1].closed.Load())
}

func TestPartitionWriterPool_CloseAllClosesIdleWriters(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	_, err := pool.get(1)
	require.NoError(t, err)
	require.Len(t, factory.writers, 1)

	pool.evict(1)
	require.Equal(t, 1, pool.idle.getWritersCount())

	pool.close(xtest.Context(t))
	require.True(t, factory.writers[0].closed.Load())
	require.Equal(t, 0, pool.idle.getWritersCount())
}

func TestPartitionWriterPool_CloseContinuesAfterErrors(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	closeErr := errors.New("session close failed")
	var closeCalls [4]int
	for id := range closeCalls {
		_, err := pool.get(int64(id))
		require.NoError(t, err)
		factory.writers[id].closeErr = closeErr
		factory.writers[id].onClose = func() { closeCalls[id]++ }
	}
	pool.evict(2)
	pool.evict(3)

	pool.close(xtest.Context(t))
	for id, calls := range closeCalls {
		require.Equalf(t, 1, calls, "Close calls for partition %d", id)
	}
}

func TestMultiWriter_CloseAfterCancelClosesEachWriterOnce(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	w, ctx := newMultiWriterForSplitRace(t, factory)
	pool := w.orchestrator.writerPool

	const activePartition, idlePartition = 0, 1
	_, err := pool.get(activePartition)
	require.NoError(t, err)
	_, err = pool.get(idlePartition)
	require.NoError(t, err)
	pool.evict(idlePartition)

	active, idle := factory.writers[0], factory.writers[1]
	activeCloseCalls, idleCloseCalls := 0, 0
	active.closeErr = context.Canceled
	active.onClose = func() {
		activeCloseCalls++
		// A late ACK can try to evict the writer while Close is running.
		pool.evict(activePartition)
	}
	idle.onClose = func() { idleCloseCalls++ }

	closeCtx, cancel := context.WithCancel(ctx)
	cancel()
	_ = w.Close(closeCtx)
	require.Equal(t, 1, activeCloseCalls, "active writer")
	require.Equal(t, 1, idleCloseCalls, "idle writer")
}

func TestPartitionWriterPool_GetProducerIDFormat(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{}
	pool := newPoolForTest(t, factory)

	_, err := pool.get(5)
	require.NoError(t, err)
	require.Equal(t, []string{"test-prefix-5"}, factory.producerIDs)
	require.Equal(t, []int64{5}, factory.partitionIDs)
}

func TestPartitionWriterPool_GetReturnsErrorWhenCreateFails(t *testing.T) {
	t.Parallel()

	factory := &poolMockFactory{returnError: true}
	pool := newPoolForTest(t, factory)

	w, err := pool.get(1)
	require.ErrorIs(t, err, errCreate)
	require.Nil(t, w)
	require.Equal(t, 1, factory.createCalls)
}

func TestPartitionWriterPool_DetachTransfersOwnership(t *testing.T) {
	for _, state := range []string{"active", "idle"} {
		t.Run(state, func(t *testing.T) {
			factory := &poolMockFactory{}
			pool := newPoolForTest(t, factory)
			w, err := pool.get(1)
			require.NoError(t, err)
			if state == "idle" {
				pool.evict(1)
			}

			require.Same(t, w, pool.detach(1))
			require.Zero(t, pool.getWritersCount())
			require.Nil(t, pool.detach(1))
			pool.close(xtest.Context(t))
			require.False(t, factory.writers[0].closed.Load(), "the detached writer belongs to the caller")
			require.NoError(t, w.Close(xtest.Context(t)))
		})
	}
}
