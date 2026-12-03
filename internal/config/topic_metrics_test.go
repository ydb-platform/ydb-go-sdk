package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTopicReaderMetricsLastFactoryWins(t *testing.T) {
	var c Common
	var calls [2]int
	for i := range calls {
		SetTopicReaderMetrics(&c, func(labels TopicReaderLabels, listener bool) TopicReaderMetrics {
			require.True(t, listener)
			require.Equal(t, TopicReaderLabels{
				Endpoint: "host:2135", Database: "/db", Consumer: "consumer", ReaderName: "default",
			}, labels)

			return TopicReaderMetrics{ReceivedBytes: func(n int) { calls[i] += n }}
		})
	}
	m := NewTopicReaderMetricsConfig(&c, "host:2135", "a/../db").Bind("consumer", "", true)
	m.ReceivedBytes(72)
	require.Equal(t, [2]int{0, 72}, calls)
	require.Nil(t, m.Received)

	SetTopicReaderMetrics(&c, nil)
	require.Nil(t, NewTopicReaderMetricsConfig(&c, "host:2135", "db").Bind("consumer", "", true).ReceivedBytes)
}
