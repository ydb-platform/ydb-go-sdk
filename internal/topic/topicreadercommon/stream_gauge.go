package topicreadercommon

import (
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

// StreamGauge publishes one stream's absolute balance. Concurrent changes
// coalesce while the observer runs, and Close publishes the final zero.
type StreamGauge struct {
	observe func(int64)

	m         xsync.Mutex
	value     int64
	published int64
	emitting  bool
	retired   bool
}

type gaugeEmission struct {
	value   int64
	publish bool
}

func NewStreamGauge(observe func(int64)) *StreamGauge {
	if observe == nil {
		return nil
	}

	return &StreamGauge{observe: observe}
}

// NewReaderStreamGauge binds a gauge only when an observer supports it.
func NewReaderStreamGauge(
	tracer *trace.Topic, reader trace.TopicReaderInfo, kind trace.TopicReaderStreamGaugeKind,
) *StreamGauge {
	if tracer == nil || tracer.OnReaderStreamGauge == nil {
		return nil
	}
	var enabled bool
	observe := gtrace.TopicOnReaderStreamGauge(tracer, reader, kind, &enabled)
	if !enabled {
		return nil
	}

	return NewStreamGauge(observe)
}

func (g *StreamGauge) Add(delta int64) {
	if g == nil || delta == 0 {
		return
	}

	first := xsync.WithLock(&g.m, func() gaugeEmission {
		if g.retired {
			return gaugeEmission{}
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

// Called with m held.
func (g *StreamGauge) startEmission() gaugeEmission {
	if g.emitting || g.value == g.published {
		return gaugeEmission{}
	}
	g.published = g.value
	g.emitting = true

	return gaugeEmission{value: g.published, publish: true}
}

func (g *StreamGauge) emit(emission gaugeEmission) {
	if !emission.publish {
		return
	}
	defer func() {
		if p := recover(); p != nil {
			g.m.WithLock(func() { g.emitting = false })
			panic(p)
		}
	}()
	for emission.publish {
		g.observe(emission.value)
		emission = xsync.WithLock(&g.m, func() gaugeEmission {
			g.emitting = false

			return g.startEmission()
		})
	}
}
