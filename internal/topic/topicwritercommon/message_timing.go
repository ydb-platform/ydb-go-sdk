package topicwritercommon

import (
	"sync"
	"sync/atomic"
	"time"
)

// MessageTiming holds the timestamps of one logical message. Its queue entries, send attempts and the partition
// writers of a multiwriter share it by pointer.
type MessageTiming struct {
	processingStart time.Time
	processed       atomic.Bool

	mu        sync.Mutex
	firstSend time.Time
}

// NewMessageTimings starts the processing of count messages at processingStart, which is zero when processing
// is not measured.
func NewMessageTimings(count int, processingStart time.Time) []MessageTiming {
	timings := make([]MessageTiming, count)
	for i := range timings {
		timings[i].processingStart = processingStart
	}

	return timings
}

func (t *MessageTiming) FinishProcessing(now time.Time) (time.Duration, bool) {
	if t.processingStart.IsZero() || !t.processed.CompareAndSwap(false, true) {
		return 0, false
	}

	return now.Sub(t.processingStart), true
}

func (t *MessageTiming) MarkSent(now time.Time) {
	t.mu.Lock()
	defer t.mu.Unlock()

	if t.firstSend.IsZero() {
		t.firstSend = now
	}
}

// AckDuration returns the time since the first send, or false when the message was never sent.
func (t *MessageTiming) AckDuration(now time.Time) (time.Duration, bool) {
	t.mu.Lock()
	defer t.mu.Unlock()

	return now.Sub(t.firstSend), !t.firstSend.IsZero()
}
