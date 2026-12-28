package topicreadercommon

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestStreamGaugeCloseWhilePublishing(t *testing.T) {
	started, release, done := make(chan struct{}), make(chan struct{}), make(chan struct{})
	var values []int64
	g := NewStreamGauge(func(value int64) {
		values = append(values, value)
		if len(values) == 1 {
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
	require.Equal(t, []int64{9, 0}, values)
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
	var values []int64
	g := NewStreamGauge(func(d int64) {
		values = append(values, d)
		if len(values) == 1 {
			panic("registry panic")
		}
	})
	require.Panics(t, func() { g.Add(8) })
	g.Close()
	require.Equal(t, []int64{8, 0}, values)
}
