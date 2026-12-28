package topicreadercommon

import (
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

// ReaderBalance keeps the local buffer and the read credit of one stream for OnReaderBalanceChanged.
// Callers use it only when the hook is set.
type ReaderBalance struct {
	mu               sync.Mutex
	bufferedMessages int64
	creditBytes      int64
	closed           bool
}

// Change applies and reports a signed change. It ignores changes after Close and releases of messages
// the buffer does not hold, so a reservation and its release always cancel out.
func (b *ReaderBalance) Change(tracer *trace.Topic, change trace.TopicReaderBalanceInfo) {
	if change.BufferedMessages == 0 && change.CreditBytes == 0 {
		return
	}

	b.mu.Lock()
	accepted := !b.closed && b.bufferedMessages+change.BufferedMessages >= 0
	if accepted {
		b.bufferedMessages += change.BufferedMessages
		b.creditBytes += change.CreditBytes
	}
	b.mu.Unlock()

	if accepted {
		gtrace.TopicOnReaderBalanceChanged(tracer, change.Reader, change.BufferedMessages, change.CreditBytes)
	}
}

// Close reports the negated remaining balance once and ignores later changes.
func (b *ReaderBalance) Close(tracer *trace.Topic, reader trace.TopicReaderInfo) {
	b.mu.Lock()
	bufferedMessages, creditBytes, closed := b.bufferedMessages, b.creditBytes, b.closed
	b.bufferedMessages, b.creditBytes, b.closed = 0, 0, true
	b.mu.Unlock()

	if !closed && (bufferedMessages != 0 || creditBytes != 0) {
		gtrace.TopicOnReaderBalanceChanged(tracer, reader, -bufferedMessages, -creditBytes)
	}
}
