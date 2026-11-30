package topicreadercommon

import "sync"

// traceLane hands the consumer from one stream FIFO to the next. Registering a
// successor neither waits for a blocked observer nor starts a waiting goroutine.
type traceLane struct {
	mu   sync.Mutex
	tail *streamDrain
}

type streamDrain struct {
	run  func()
	next *streamDrain
}

func (l *traceLane) submit(run func()) {
	d := &streamDrain{run: run}
	l.mu.Lock()
	defer l.mu.Unlock()
	if l.tail == nil {
		go l.consume(d)
	} else {
		l.tail.next = d
	}
	l.tail = d
}

func (l *traceLane) consume(d *streamDrain) {
	for d != nil {
		d.run()
		l.mu.Lock()
		d = d.next
		if d == nil {
			l.tail = nil
		}
		l.mu.Unlock()
	}
}
