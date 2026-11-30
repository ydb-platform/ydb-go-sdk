package topicreadercommon

import "github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"

// StreamGauge owns one stream's share of an additive gauge. One caller publishes
// at a time. While it is in the registry, concurrent changes coalesce into the
// next delta. A scrape can therefore miss intermediate values.
type StreamGauge struct {
	observe func(int64)

	m         xsync.Mutex
	value     int64
	published int64
	emitting  bool
	retired   bool
}

func NewStreamGauge(observe func(int64)) *StreamGauge {
	if observe == nil {
		return nil
	}

	return &StreamGauge{observe: observe}
}

func (g *StreamGauge) Add(delta int64) {
	if g == nil || delta == 0 {
		return
	}

	first := xsync.WithLock(&g.m, func() int64 {
		if g.retired {
			return 0
		}
		g.value += delta

		return g.startEmission()
	})
	g.emit(first)
}

// Retire prevents late I/O and queue operations from changing this stream's
// balance. Close publishes the final zero from a caller outside SDK locks.
func (g *StreamGauge) Retire() {
	if g != nil {
		g.m.WithLock(func() {
			g.retired = true
			g.value = 0
		})
	}
}

func (g *StreamGauge) Close() {
	if g == nil {
		return
	}
	g.Retire()
	g.emit(xsync.WithLock(&g.m, g.startEmission))
}

// Called with m held. published includes the delta handed to the active caller.
func (g *StreamGauge) startEmission() int64 {
	if g.emitting {
		return 0
	}
	delta := g.value - g.published
	g.published = g.value
	g.emitting = delta != 0

	return delta
}

func (g *StreamGauge) emit(delta int64) {
	if delta == 0 {
		return
	}
	defer func() {
		if p := recover(); p != nil {
			g.m.WithLock(func() { g.emitting = false })
			panic(p)
		}
	}()
	for delta != 0 {
		g.observe(delta)
		delta = xsync.WithLock(&g.m, func() int64 {
			g.emitting = false

			return g.startEmission()
		})
	}
}
