package topicmultiwriter

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmultiwriter/partitionchooser"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type orchestrator struct {
	ctx  context.Context //nolint:containedctx
	err  error
	stop context.CancelFunc

	multiWriterCfg *MultiWriterConfig
	writerCfg      *topicwriterinternal.WriterReconnectorConfig
	mu             *xsync.Mutex

	partitionChooser PartitionChooser
	topicDescriber   TopicDescriber

	partitions map[int64]*PartitionInfo
	initDone   empty.Chan

	currentSeqNo seqNoCounter

	background *background.Worker

	buf                    *inflightBuffer
	writerPool             *partitionWriterPool
	ackReceiver            *ackReceiver
	partitionSplitReceiver *partitionSplitReceiver
	sender                 *sender
}

//nolint:funlen
func newOrchestrator(
	ctx context.Context,
	stop context.CancelFunc,
	topicDescriber TopicDescriber,
	background *background.Worker,
	writerCfg *topicwriterinternal.WriterReconnectorConfig,
	multiWriterCfg *MultiWriterConfig,
) *orchestrator {
	if multiWriterCfg.writersFactory == nil {
		multiWriterCfg.writersFactory = newBaseWritersFactory()
	}

	if multiWriterCfg.WriterIdleTimeout == 0 {
		multiWriterCfg.WriterIdleTimeout = defaultWriterIdleTimeout
	}

	if writerCfg.MaxQueueLen == 0 {
		writerCfg.MaxQueueLen = defaultInFlightMessagesBufferSize
	}

	o := &orchestrator{
		writerCfg:        writerCfg,
		multiWriterCfg:   multiWriterCfg,
		mu:               &xsync.Mutex{},
		topicDescriber:   topicDescriber,
		ctx:              ctx,
		stop:             stop,
		partitions:       make(map[int64]*PartitionInfo),
		initDone:         make(empty.Chan),
		background:       background,
		partitionChooser: multiWriterCfg.PartitionChooser,
	}

	o.buf = newInflightBuffer(ctx, o.mu, writerCfg, func() error { return o.getResultErr() })
	o.ackReceiver = newAckReceiver(o.onAckReceived)
	o.partitionSplitReceiver = newPartitionSplitReceiver(
		o.onPartitionSplit,
		o.stopWithError,
	)
	o.writerPool = newPartitionWriterPool(
		ctx,
		multiWriterCfg,
		writerCfg,
		background,
		&o.currentSeqNo,
		o.ackReceiver.push,
		o.partitionSplitReceiver.push,
		func() {
			o.sender.wakeup()
		},
		o.stopWithError,
	)
	o.sender = newSender(
		ctx,
		o.partitions,
		o.mu,
		o.buf,
		o.writerPool,
		o.partitionSplitReceiver,
		o.stopWithError,
	)

	return o
}

func (o *orchestrator) startWorkers() {
	o.background.Start("ack receiver", func(ctx context.Context) {
		o.ackReceiver.run(o.ctx)
	})
	o.background.Start("partition splitter", func(ctx context.Context) {
		o.partitionSplitReceiver.run(ctx)
	})
	o.background.Start("sender", func(ctx context.Context) {
		o.sender.run()
	})
}

func isOperationErrorOverloaded(err error) bool {
	return xerrors.IsOperationError(err, Ydb.StatusIds_OVERLOADED)
}

func (o *orchestrator) sleepOrDone(delay time.Duration) error {
	timer := time.NewTimer(delay)
	defer timer.Stop()

	select {
	case <-o.ctx.Done():
		return o.ctx.Err()
	case <-timer.C:
		return nil
	}
}

func (o *orchestrator) init() (err error) {
	defer close(o.initDone)

	describeResult, err := o.topicDescriber(o.ctx, o.writerCfg.Topic)
	if err != nil {
		o.stopWithError(err)

		return err
	}

	o.mu.WithLock(func() {
		for _, partition := range describeResult.Partitions {
			o.partitions[partition.PartitionID] = &PartitionInfo{
				PartitionInfo: partition,
			}
		}
	})

	o.mu.WithLock(func() {
		if o.partitionChooser == nil {
			o.partitionChooser = partitionchooser.NewByPartitionIDPartitionChooser()
		}

		partitionsToAdd := make([]topictypes.PartitionInfo, 0, len(o.partitions))
		for _, partition := range o.partitions {
			if partition.Splitted() || !partition.Active {
				continue
			}

			partitionsToAdd = append(partitionsToAdd, partition.PartitionInfo)
		}

		err = o.partitionChooser.AddNewPartitions(partitionsToAdd...)
	})
	if err != nil {
		o.stopWithError(err)

		return err
	}

	o.startWorkers()

	return nil
}

func (o *orchestrator) choosePartition(msg message) (partitionID int64, err error) {
	if msg.Key == "" {
		msg.Key = o.multiWriterCfg.ProducerIDPrefix
	}

	partitionID, err = o.partitionChooser.ChoosePartition(msg.PublicMessage)
	if err != nil {
		return 0, fmt.Errorf("choose partition: %w", err)
	}

	return partitionID, nil
}

func (o *orchestrator) pushMessage(ctx context.Context, msg message) (err error) {
	var timings []topicwritercommon.MessageTiming
	acquired := false
	defer func() {
		if err != nil && acquired {
			o.buf.releaseMessage()
			if ctx.Err() == nil && o.ctx.Err() == nil {
				o.writerCfg.FinishProcessing(timings, err)
			}
		}
	}()

	autoSetSeqNo := o.writerCfg.AutoSetSeqNo

	switch {
	case !autoSetSeqNo && msg.SeqNo == 0:
		return ErrNoSeqNo
	case autoSetSeqNo && msg.SeqNo != 0:
		return topicwriterinternal.ErrNonZeroSeqNo
	}

	var bufferWait time.Duration
	bufferWait, timings, err = o.acquireMessage(ctx, &msg)
	if err != nil {
		return err
	}
	acquired = true

	if o.writerCfg.AutoSetCreatedTime {
		if err := topicwritercommon.FillCreatedAt(
			[]topicwritercommon.MessageWithDataContent{msg.MessageWithDataContent},
			o.writerCfg.Now(),
			false,
		); err != nil {
			return err
		}
	}

	if msg.Metadata == nil {
		msg.Metadata = make(map[string][]byte)
	}
	o.mu.WithLock(func() {
		msg.PartitionID, err = o.choosePartition(msg)
	})
	if err != nil {
		return err
	}

	// saveMessageContent must run after choosePartition: BoundPartitionChooser may
	// write choose_partition_key into msg.Metadata; CacheMessageData (inside saveMessageContent)
	// freezes Metadata and would discard that key if it ran earlier. Keeping this outside
	// o.mu avoids holding the lock over user io.Reader reads.
	if err := o.saveMessageContent(&msg); err != nil {
		return err
	}
	if err := o.enqueueMessage(ctx, msg, autoSetSeqNo); err != nil {
		return err
	}
	acquired = false
	if tracer := o.writerCfg.Tracer; tracer != nil {
		gtrace.TopicOnWriterAcceptedMessages(tracer, o.writerCfg.TopicWriterInfo, 1, msg.BufUncompressedSize, bufferWait)
	}

	return nil
}

// acquireMessage reserves buffer capacity and starts the timing of msg. It measures the wait for capacity only
// when the tracer reports admissions.
func (o *orchestrator) acquireMessage(
	ctx context.Context,
	msg *message,
) (time.Duration, []topicwritercommon.MessageTiming, error) {
	tracer := o.writerCfg.Tracer
	if tracer == nil {
		return 0, nil, o.buf.acquireMessage(ctx)
	}
	var (
		bufferWait time.Duration
		err        error
	)
	if tracer.OnWriterAcceptedMessages != nil {
		bufferWait, err = o.buf.acquireMessageWait(ctx, o.writerCfg)
	} else {
		err = o.buf.acquireMessage(ctx)
	}
	if err != nil {
		return 0, nil, err
	}
	timings := o.writerCfg.NewMessageTimings(1)
	if timings != nil {
		msg.Timing = &timings[0]
	}

	return bufferWait, timings, nil
}

func (o *orchestrator) assignSeqNoNeedLock(msg *message, autoSetSeqNo bool) (notReady bool, err error) {
	if !autoSetSeqNo {
		return false, o.reserveSeqNoNeedLock(msg.PartitionID, msg.SeqNo)
	}
	if partition := o.partitions[msg.PartitionID]; partition != nil &&
		(partition.Splitted() || partition.seqNoReady != nil) {
		return true, nil
	}
	msg.SeqNo = o.currentSeqNo.next()

	return false, nil
}

func (o *orchestrator) enqueueMessage(ctx context.Context, msg message, autoSetSeqNo bool) (err error) {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		if autoSetSeqNo {
			if err = o.waitAutoSeqNoWriter(ctx, &msg); err != nil {
				return err
			}
		}

		retry := false
		o.mu.WithLock(func() {
			retry, err = o.assignSeqNoNeedLock(&msg, autoSetSeqNo)
			if retry || err != nil {
				return
			}
			o.buf.pushNeedLock(msg)
			o.sender.wakeup()
		})
		if !retry {
			return err
		}
	}
}

//nolint:funlen // Keep session readiness and split retry handling in one loop.
func (o *orchestrator) waitAutoSeqNoWriter(ctx context.Context, msg *message) error {
	for {
		var (
			writer     *writerWrapper
			seqNoReady <-chan struct{}
			err        error
		)
		// Route away from split parents and wait for their SeqNo baseline before
		// opening a child session.
		o.mu.WithLock(func() {
			if partition := o.partitions[msg.PartitionID]; partition != nil && partition.Splitted() {
				err = o.rechoosePartition(msg)
			}
			if err == nil {
				if partition := o.partitions[msg.PartitionID]; partition != nil {
					seqNoReady = partition.seqNoReady
				}
				if seqNoReady == nil {
					writer, err = o.writerPool.get(msg.PartitionID)
					if err == nil {
						writer.initWaiters++
					}
				}
			}
		})
		if err != nil {
			return err
		}
		if seqNoReady != nil {
			select {
			case <-ctx.Done():
				return ctx.Err()
			case <-o.ctx.Done():
				if err := o.getResultErr(); err != nil {
					return err
				}

				return ErrAlreadyClosed
			case <-seqNoReady:
				continue
			}
		}
		if err = o.waitWriterInit(ctx, msg.PartitionID, writer); err == nil {
			return nil
		}
		if isOperationErrorOverloaded(err) {
			if splitErr := o.waitPartitionSplit(ctx, msg.PartitionID, err); splitErr != nil {
				return splitErr
			}

			continue
		}

		var splitted bool
		o.mu.WithLock(func() {
			partition := o.partitions[msg.PartitionID]
			splitted = partition != nil && partition.Splitted()
		})
		if !splitted || o.ctx.Err() != nil || ctx.Err() != nil {
			if writer.initDone.Load() && writer.getInitErr() != nil {
				o.writerPool.discard(msg.PartitionID, writer)
			}

			return err
		}
	}
}

func (o *orchestrator) waitPartitionSplit(ctx context.Context, partitionID int64, reason error) error {
	err := o.partitionSplitReceiver.wait(ctx, o.ctx.Done(), partitionID, reason)
	if errors.Is(err, ErrAlreadyClosed) {
		if resultErr := o.getResultErr(); resultErr != nil {
			return resultErr
		}
	}

	return err
}

func (o *orchestrator) waitWriterInit(ctx context.Context, partitionID int64, writer *writerWrapper) error {
	defer o.mu.WithLock(func() {
		writer.initWaiters--
		if ctx.Err() == nil || writer.initWaiters != 0 || writer.getInitErr() != nil {
			return
		}
		partition := o.partitions[partitionID]
		inflight := o.buf.inFlightMessagesIndex[partitionID]
		if partition == nil || partition.Splitted() || (inflight != nil && inflight.Len() > 0) {
			return
		}
		// The last cancelled waiter has no queued messages to trigger eviction by
		// an acknowledgement. Return only its own direct session to idle management.
		o.writerPool.remove(partitionID, writer)
	})

	return writer.waitInit(ctx, o.background.Done())
}

func (o *orchestrator) saveMessageContent(msg *message) error {
	tracer := o.writerCfg.Tracer
	if tracer == nil {
		tracer = &trace.Topic{}
	}
	logCtx := o.writerCfg.LogContext
	onCompressDone := gtrace.TopicOnWriterCompressMessages(
		tracer,
		&logCtx,
		o.writerCfg.TopicWriterInfo,
		o.multiWriterCfg.ProducerIDPrefix,
		"",
		rawtopiccommon.CodecRaw.ToInt32(),
		msg.SeqNo,
		1,
		trace.TopicWriterCompressMessagesReasonCompressDataOnWriteReadData,
	)
	// Materialize raw payload before the message is exposed to writer reconnector.
	// This keeps multiwriter-owned messages resendable even if a downstream writer
	// reads the original reader and fails before enqueueing to its own buffer.
	err := msg.CacheMessageData(rawtopiccommon.CodecRaw)

	traceErr := err
	var uncompressedSize, compressedSize int
	if traceErr == nil && tracer.OnWriterCompressMessages != nil {
		var content []byte
		content, traceErr = msg.GetEncodedBytes(rawtopiccommon.CodecRaw)
		if traceErr == nil {
			compressedSize = len(content)
			uncompressedSize = msg.BufUncompressedSize
		}
	}
	onCompressDone(traceErr, uncompressedSize, compressedSize)
	if err != nil {
		return err
	}

	return nil
}

func (o *orchestrator) onAckReceived(partitionID, seqNo int64) {
	var confirmed acks
	o.mu.WithLock(func() {
		o.onAckReceivedNeedLock(partitionID, seqNo, &confirmed)
	})
	o.onWritten(confirmed)
}

// acks collects the acknowledgements confirmed under o.mu, so they are reported after it is released.
type acks struct {
	count     int
	now       time.Time
	durations []time.Duration
}

func (o *orchestrator) confirmNeedLock(confirmed *acks, timing *topicwritercommon.MessageTiming) {
	confirmed.count++
	if timing == nil || o.writerCfg.Tracer.OnWriterMessageAcknowledged == nil {
		return
	}
	if confirmed.now.IsZero() {
		confirmed.now = o.writerCfg.Now()
	}
	if duration, ok := timing.AckDuration(confirmed.now); ok {
		confirmed.durations = append(confirmed.durations, duration)
	}
}

func (o *orchestrator) onWritten(confirmed acks) {
	tracer := o.writerCfg.Tracer
	if tracer == nil {
		return
	}
	if confirmed.count > 0 {
		gtrace.TopicOnWriterWrittenMessages(tracer, o.writerCfg.TopicWriterInfo, confirmed.count)
	}
	for _, duration := range confirmed.durations {
		gtrace.TopicOnWriterMessageAcknowledged(tracer, o.writerCfg.TopicWriterInfo, duration)
	}
}

func (o *orchestrator) onAckReceivedNeedLock(partitionID, seqNo int64, confirmed *acks) {
	indexChain, ok := o.buf.inFlightMessagesIndex[partitionID]
	if !ok {
		return
	}

	message := indexChain.Front()
	if message == nil {
		return
	}

	if message.Value.Value.SeqNo != 0 && message.Value.Value.SeqNo != seqNo {
		panic(fmt.Sprintf("seqNo mismatch, expected: %d, got: %d", message.Value.Value.SeqNo, seqNo))
	}

	message.Value.Value.ackReceived = true
	o.confirmNeedLock(confirmed, message.Value.Value.Timing)

	indexChain.Remove(message)
	if indexChain.Len() == 0 {
		delete(o.buf.inFlightMessagesIndex, partitionID)
		o.writerPool.evict(partitionID)
	}

	partition := o.partitions[partitionID]
	if partition != nil && partition.PendingResend > 0 {
		partition.PendingResend--
		if partition.PendingResend == 0 {
			partition.Locked = false
		}
	}

	o.buf.sweep()
	if len(o.buf.pendingMessagesIndex) > 0 || (partition != nil && partition.PendingResend == 0) {
		o.sender.wakeup()
	}
}

func (o *orchestrator) addNewPartitions(
	parentPartition *PartitionInfo,
	describeResult *topictypes.TopicDescription,
	splittedPartitionID int64,
) error {
	var (
		childPartitions = make([]int64, 0, 2)
		partitionsToAdd = make([]topictypes.PartitionInfo, 0, 2)
	)

	for _, partition := range describeResult.Partitions {
		if len(partition.ParentPartitionIDs) > 0 && partition.ParentPartitionIDs[0] == splittedPartitionID {
			childPartitions = append(childPartitions, partition.PartitionID)
			partitionsToAdd = append(partitionsToAdd, partition)
			o.partitions[partition.PartitionID] = &PartitionInfo{
				PartitionInfo: partition,
				Locked:        true,
				seqNoReady:    make(chan struct{}),
			}
		}
	}

	parentPartition.ChildPartitionIDs = childPartitions

	return o.partitionChooser.AddNewPartitions(partitionsToAdd...)
}

func (o *orchestrator) rechoosePartition(msg *message) (err error) {
	msg.PartitionID = 0
	msg.PartitionID, err = o.choosePartition(*msg)

	return err
}

func (o *orchestrator) reserveSeqNoNeedLock(partitionID, seqNo int64) error {
	partition := o.partitions[partitionID]
	if partition == nil {
		return fmt.Errorf("partition not found: %d", partitionID)
	}
	if seqNo <= partition.LastQueuedSeqNo {
		return fmt.Errorf(
			"%w: seqNo %d <= last seqNo %d for partition %d",
			ErrUnorderedSeqNo,
			seqNo,
			partition.LastQueuedSeqNo,
			partitionID,
		)
	}

	partition.LastQueuedSeqNo = seqNo

	return nil
}

//nolint:funlen
func (o *orchestrator) scheduleResendMessages(
	partitionID,
	maxSeqNo int64,
) (confirmed acks, err error) {
	inFlightIndexChain, ok := o.buf.inFlightMessagesIndex[partitionID]
	if !ok {
		return confirmed, nil
	}

	var (
		inFlightMessagesToAdd    []messagePtr
		messagesToResendToAdd    []messagePtr
		pendingResendByPartition = make(map[int64]int)
	)

	for inFlightIndexChain.Len() > 0 {
		iter := inFlightIndexChain.Front()

		msg := iter.Value.Value
		if msg.SeqNo <= maxSeqNo {
			if msg.ackReceived {
				o.buf.sweep()

				continue
			}

			o.onAckReceivedNeedLock(partitionID, msg.SeqNo, &confirmed)

			continue
		}

		if err := o.rechoosePartition(&msg); err != nil {
			return confirmed, err
		}

		iter.Value.Value.PartitionID = msg.PartitionID
		if partition := o.partitions[msg.PartitionID]; partition != nil {
			partition.LastQueuedSeqNo = max(partition.LastQueuedSeqNo, msg.SeqNo)
		}
		inFlightMessagesToAdd = append(inFlightMessagesToAdd, iter.Value)
		iter.Value.Value.sent = false
		messagesToResendToAdd = append(messagesToResendToAdd, iter.Value)
		pendingResendByPartition[msg.PartitionID]++
		inFlightIndexChain.Remove(iter)
	}

	for _, msg := range slices.Backward(inFlightMessagesToAdd) {
		o.buf.getInflightMessagesIndex(msg.Value.PartitionID).PushFront(msg)
	}
	for _, msg := range slices.Backward(messagesToResendToAdd) {
		o.buf.getMessagesToResendIndex(msg.Value.PartitionID).PushFront(msg)
	}

	for resendPartitionID, count := range pendingResendByPartition {
		partition := o.partitions[resendPartitionID]
		partition.PendingResend += count
		partition.Locked = true
	}

	delete(o.buf.inFlightMessagesIndex, partitionID)
	delete(o.buf.pendingMessagesIndex, partitionID)
	delete(o.buf.messagesToResendIndex, partitionID)
	o.buf.sweep()

	if len(o.buf.pendingMessagesIndex) > 0 || len(o.buf.messagesToResendIndex) > 0 {
		o.sender.wakeup()
	}

	return confirmed, nil
}

func (o *orchestrator) describeTopicWithRetries(splitPartitionID int64) (topictypes.TopicDescription, error) {
	const (
		maxRetries = 5
		retryDelay = 100 * time.Millisecond
	)

	for range maxRetries {
		describeResult, err := o.topicDescriber(o.ctx, o.writerCfg.Topic)
		if err == nil {
			var needRetry bool
			for _, partition := range describeResult.Partitions {
				if partition.PartitionID == splitPartitionID {
					needRetry = len(partition.ChildPartitionIDs) == 0

					break
				}
			}

			if !needRetry {
				return describeResult, nil
			}
		}

		if err := o.sleepOrDone(retryDelay); err != nil {
			return topictypes.TopicDescription{}, err
		}
	}

	return topictypes.TopicDescription{}, errors.New("failed to describe topic")
}

//nolint:funlen
func (o *orchestrator) onPartitionSplit(partitionID int64) (resultErr error) {
	var isAlreadySplitted bool
	o.mu.WithLock(func() {
		partition := o.partitions[partitionID]
		isAlreadySplitted = partition != nil && partition.Splitted()
	})
	if isAlreadySplitted {
		return nil
	}

	describeResult, err := o.describeTopicWithRetries(partitionID)
	if err != nil {
		return err
	}

	o.mu.WithLock(func() {
		partition := o.partitions[partitionID]
		if partition == nil {
			resultErr = fmt.Errorf("partition not found: %d", partitionID)

			return
		}
		if partition.Splitted() {
			isAlreadySplitted = true

			return
		}

		partition.Locked = true
		if resultErr = o.addNewPartitions(partition, &describeResult, partitionID); resultErr != nil {
			return
		}
		o.partitionChooser.RemovePartition(partitionID)
	})

	if resultErr != nil || isAlreadySplitted {
		return resultErr
	}

	lastSeqNo, err := o.probePartitionSeqNo(partitionID)
	if err != nil {
		return err
	}
	o.currentSeqNo.advance(lastSeqNo)
	var confirmed acks
	o.mu.WithLock(func() {
		partition := o.partitions[partitionID]
		if partition == nil {
			resultErr = fmt.Errorf("partition not found: %d", partitionID)

			return
		}

		confirmed, err = o.scheduleResendMessages(partitionID, lastSeqNo)
		if err != nil {
			resultErr = err

			return
		}

		partition.Locked = false
		for _, child := range partition.ChildPartitionIDs {
			childPartition := o.partitions[child]
			childPartition.Locked = false
			close(childPartition.seqNoReady)
			childPartition.seqNoReady = nil
		}
	})
	o.onWritten(confirmed)

	return resultErr
}

// probePartitionSeqNo owns the retired session and the temporary probe. The
// existing split worker completes their cleanup before it exits during shutdown.
func (o *orchestrator) probePartitionSeqNo(partitionID int64) (int64, error) {
	if old := o.writerPool.detach(partitionID); old != nil {
		_ = old.Close(o.ctx)
	}
	if err := o.ctx.Err(); err != nil {
		return 0, err
	}

	// Each partition has its own ProducerID. An ancestor's SeqNo cannot
	// acknowledge a message sent to this partition after a process restart.
	cfg := *o.writerCfg
	cfg.MultiMode = true
	topicwriterinternal.WithProducerID(o.writerPool.getProducerID(partitionID))(&cfg)
	probe, err := o.multiWriterCfg.writersFactory.Create(cfg)
	if err != nil {
		return 0, err
	}
	defer func() { _ = probe.Close(o.ctx) }()

	info, err := probe.WaitInitInfo(o.ctx)

	return info.LastSeqNum, err
}

func (o *orchestrator) getResultErr() error {
	o.mu.Lock()
	defer o.mu.Unlock()

	return o.err
}

func (o *orchestrator) stopWithError(err error) {
	o.mu.WithLock(func() {
		if o.ctx.Err() != nil {
			return
		}

		o.err = err
		o.stop()
	})
}

func (o *orchestrator) flush(ctx context.Context) error {
	waitCh := make(empty.Chan)

	o.mu.WithLock(func() {
		if o.buf.inFlightMessages.Len() == 0 {
			close(waitCh)

			return
		}

		lastInFlightMessage := o.buf.inFlightMessages.Back()
		prevAckCallback := lastInFlightMessage.Value.onAckCallback
		lastInFlightMessage.Value.onAckCallback = func() {
			if prevAckCallback != nil {
				prevAckCallback()
			}

			close(waitCh)
		}
	})

	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-o.ctx.Done():
		return o.getResultErr()
	case <-waitCh:
		return nil
	}
}

func (o *orchestrator) waitInitDone(ctx context.Context) error {
	select {
	case <-ctx.Done():
		return ctx.Err()
	case <-o.initDone:
		return o.getResultErr()
	}
}
