package config

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestTopicReaderMetricsComposition(t *testing.T) {
	var c Common
	var received, bytes [2]int
	for i := range received {
		AddTopicReaderMetrics(&c, func(labels TopicReaderLabels, listener bool) TopicReaderMetrics {
			require.True(t, listener)
			require.Equal(t, TopicReaderLabels{
				Endpoint: "host:2135", Database: "/db", Consumer: "consumer", ReaderName: "default",
			}, labels)

			return TopicReaderMetrics{
				Received: func(topic string, n int) {
					require.Equal(t, "orders", topic)
					received[i] += n
				},
				ReceivedBytes: func(n int) { bytes[i] += n },
			}
		})
	}
	m := NewTopicReaderMetricsConfig(&c, "host:2135", "a/../db").Bind("consumer", "", true)
	m.Received("orders", 3)
	m.ReceivedBytes(72)
	require.Equal(t, [2]int{3, 3}, received)
	require.Equal(t, [2]int{72, 72}, bytes)
	require.Nil(t, m.Delivered)
	require.Nil(t, m.SessionError)
}
