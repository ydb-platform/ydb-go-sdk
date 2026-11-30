package topicreadercommon

import (
	"fmt"
	"sync"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type StreamTraceQueue struct {
	work *xsync.UnboundedChan[func()]
	// acks is a separate lane, so the receive loop never waits for
	// unrelated worker observers queued in work.
	acks    *xsync.UnboundedChan[func()]
	mu      sync.Mutex
	closed  bool
	onPanic atomic.Pointer[func(error)]
	// ackQueued tells the receive loop that the current response queued an ACK.
	ackQueued atomic.Bool
	// One reusable marker per stream keeps the barrier allocation-free.
	ackDone    chan struct{}
	signalACKs func()
}

func (q *StreamTraceQueue) Close() {
	q.mu.Lock()
	defer q.mu.Unlock()
	q.closed = true
	q.onPanic.Store(nil) // Queued deliveries no longer need to retire this stream.
	if q.work != nil {
		q.work.Close()
	}
	if q.acks != nil {
		q.acks.Close()
	}
}

// WaitForACKs bounds queued ACKs to one wire response. It waits only for ACK
// observers, never for other worker observers. An observer may call Close, so
// the receive loop must stop waiting when shutdown joins it. A response that
// queued no ACK does not wait.
func (q *StreamTraceQueue) WaitForACKs(stop <-chan struct{}) bool {
	if q.acks == nil || !q.ackQueued.Swap(false) {
		return true
	}
	q.acks.Send(q.signalACKs)
	select {
	case <-q.ackDone:
		return true
	case <-stop:
		return false
	}
}

// Each hook owns its keys. Queue a callback only on the first update to a key;
// later updates accumulate there until the consumer takes it, even across other keys.
func coalesceTrace[K comparable, V any](q *StreamTraceQueue, observe func(V), sum func(V, V) V) func(K, V) {
	const largeBacklog = 64
	var pending map[K]V
	var peakReached bool

	return func(key K, latest V) {
		q.mu.Lock()
		defer q.mu.Unlock()
		if q.closed {
			return
		}
		if previous, ok := pending[key]; ok {
			pending[key] = sum(latest, previous)

			return
		}
		if pending == nil {
			pending = make(map[K]V)
		}
		pending[key] = latest
		peakReached = peakReached || len(pending) >= largeBacklog
		q.work.Send(func() {
			q.mu.Lock()
			event := pending[key]
			delete(pending, key)
			if peakReached && len(pending) == 0 {
				pending = nil
				peakReached = false
			}
			q.mu.Unlock()
			observe(event)
		})
	}
}

type streamHooks struct {
	received *func(trace.TopicReaderMessagesReceivedInfo)
	credit   *func(trace.TopicReaderCreditBalanceChangedInfo)
	local    *func(trace.TopicReaderLocalBufferChangedInfo)
}

func workerHooks(t *trace.Topic, listener bool) streamHooks {
	if listener {
		return streamHooks{
			received: &t.OnListenerMessagesReceived,
			credit:   &t.OnListenerCreditBalanceChanged,
			local:    &t.OnListenerLocalBufferChanged,
		}
	}

	return streamHooks{
		received: &t.OnReaderMessagesReceived,
		credit:   &t.OnReaderCreditBalanceChanged,
		local:    &t.OnReaderLocalBufferChanged,
	}
}

// StreamTraceFactory binds each stream's FIFO and panic handler to the same pair
// of dispatch lanes. A nil factory means there are no asynchronous observers.
type StreamTraceFactory func(onPanic func(error)) (*trace.Topic, *StreamTraceQueue)

func StreamTrace(t *trace.Topic, info ReaderInfo) StreamTraceFactory {
	if t == nil {
		return nil
	}
	h := workerHooks(t, info.Listener)
	if *h.credit == nil && *h.local == nil && *h.received == nil && t.OnReaderCommittedNotify == nil {
		return nil
	}
	var work, acks traceLane

	return func(onPanic func(error)) (*trace.Topic, *StreamTraceQueue) {
		q := &StreamTraceQueue{}
		if onPanic != nil {
			onPanic = firstPanicOnly(onPanic)
			q.onPanic.Store(&onPanic)
		}

		return q.wrap(t, info, &work, &acks), q
	}
}

func (q *StreamTraceQueue) wrap(t *trace.Topic, info ReaderInfo, work, acks *traceLane) *trace.Topic {
	wrapped := *t
	h := workerHooks(&wrapped, info.Listener)
	if *h.credit != nil || *h.local != nil || *h.received != nil {
		q.work = xsync.NewUnboundedChan[func()]()
		work.submit(func() { q.drain(q.work) })
	}
	if fn := *h.credit; fn != nil {
		send := coalesceTrace[int](q, fn, func(
			a, b trace.TopicReaderCreditBalanceChangedInfo,
		) trace.TopicReaderCreditBalanceChangedInfo {
			a.BytesDelta += b.BytesDelta

			return a
		})
		*h.credit = func(i trace.TopicReaderCreditBalanceChangedInfo) { send(0, i) }
	}
	if fn := *h.local; fn != nil {
		send := coalesceTrace[int](q, fn, func(
			a, b trace.TopicReaderLocalBufferChangedInfo,
		) trace.TopicReaderLocalBufferChangedInfo {
			a.MessagesDelta += b.MessagesDelta

			return a
		})
		*h.local = func(i trace.TopicReaderLocalBufferChangedInfo) { send(0, i) }
	}
	if fn := *h.received; fn != nil {
		send := coalesceTrace[string](q, fn, func(
			a, b trace.TopicReaderMessagesReceivedInfo,
		) trace.TopicReaderMessagesReceivedInfo {
			a.MessagesCount += b.MessagesCount

			return a
		})
		*h.received = func(i trace.TopicReaderMessagesReceivedInfo) { send(i.Topic, i) }
	}
	if fn := t.OnReaderCommittedNotify; fn != nil {
		wrapped.OnReaderCommittedNotify = q.startACKLane(fn)
		acks.submit(func() { q.drain(q.acks) })
	}

	return &wrapped
}

func (q *StreamTraceQueue) startACKLane(
	observe func(trace.TopicReaderCommittedNotifyInfo),
) func(trace.TopicReaderCommittedNotifyInfo) {
	q.acks = xsync.NewUnboundedChan[func()]()
	q.ackDone = make(chan struct{}, 1)
	q.signalACKs = func() {
		// A marker that runs after shutdown left the wait must not block the consumer.
		select {
		case q.ackDone <- struct{}{}:
		default:
		}
	}

	return func(i trace.TopicReaderCommittedNotifyInfo) {
		q.ackQueued.Store(true)
		q.acks.Send(func() { observe(i) })
	}
}

// firstPanicOnly retires the stream once even when both lanes panic.
func firstPanicOnly(onPanic func(error)) func(error) {
	var reported atomic.Bool

	return func(err error) {
		if reported.CompareAndSwap(false, true) {
			onPanic(err)
		}
	}
}

func (q *StreamTraceQueue) drain(events *xsync.UnboundedChan[func()]) {
	events.Range(func(observe func()) {
		// Retire once on the first panic, but keep delivering the rest of the FIFO,
		// including compensation. A broken observer must not terminate the application.
		onPanic := q.onPanic.Load()
		defer func() {
			if p := recover(); p != nil && onPanic != nil {
				(*onPanic)(fmt.Errorf("ydb: topic stream trace panic: %v", p))
			}
		}()
		observe()
	})
}
