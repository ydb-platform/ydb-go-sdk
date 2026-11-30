package topicreadercommon

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestStreamGaugeCloseWhilePublishing(t *testing.T) {
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var deltas []int64
	g := NewStreamGauge(func(delta int64) {
		deltas = append(deltas, delta)
		if len(deltas) == 1 {
			close(started)
			<-release
		}
	})
	go func() {
		defer close(done)
		g.Add(9)
	}()
	xtest.WaitChannelClosed(t, started)
	for range 1000 {
		g.Add(2)
		g.Add(-1)
	}
	g.Close()
	g.Add(100)
	close(release)
	xtest.WaitChannelClosed(t, done)
	g.Close()
	require.Equal(t, []int64{9, -9}, deltas)
}

func TestStreamGaugeAllocations(t *testing.T) {
	for _, g := range []*StreamGauge{NewStreamGauge(nil), NewStreamGauge(func(int64) {})} {
		require.Zero(t, testing.AllocsPerRun(100, func() {
			g.Add(1)
			g.Add(-1)
		}))
		g.Close()
	}
}

func TestStreamGaugeCanCloseAfterRegistryPanic(t *testing.T) {
	var deltas []int64
	g := NewStreamGauge(func(d int64) {
		deltas = append(deltas, d)
		if len(deltas) == 1 {
			panic("registry panic")
		}
	})
	require.Panics(t, func() { g.Add(8) })
	g.Close()
	require.Equal(t, []int64{8, -8}, deltas)
}
