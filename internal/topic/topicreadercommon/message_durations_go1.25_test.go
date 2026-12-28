//go:build go1.25

package topicreadercommon

import (
	"io"
	"strings"
	"testing"
	"testing/iotest"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestMessageDurationExcludesConsumerPauses(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		decoders := NewMultiDecoder()
		decoders.AddDecoder(rawtopiccommon.CodecGzip, func(io.Reader) (io.Reader, error) {
			time.Sleep(2 * time.Second)
			src := iotest.DataErrReader(strings.NewReader("ab"))

			return durationReadFunc(func(p []byte) (int, error) {
				time.Sleep(3 * time.Second)

				return src.Read(p)
			}), nil
		})
		var samples []trace.TopicReaderMessageProcessedInfo
		tracer := &trace.Topic{OnReaderMessageProcessed: func(sample trace.TopicReaderMessageProcessedInfo) {
			samples = append(samples, sample)
		}}
		msg := durationTestMessage(t, rawtopiccommon.CodecGzip, nil, decoders, tracer, trace.TopicReaderInfo{})
		time.Sleep(time.Hour)
		buf := make([]byte, 1)
		_, err := msg.Read(buf)
		require.NoError(t, err)
		require.Empty(t, samples)
		time.Sleep(time.Hour)
		_, err = msg.Read(buf)
		require.ErrorIs(t, err, io.EOF)
		require.Len(t, samples, 1)
		require.Equal(t, 8*time.Second, samples[0].CompressionDuration)
		require.Equal(t, 8*time.Second, samples[0].ProcessingDuration)
	})
}

type durationReadFunc func([]byte) (int, error)

func (f durationReadFunc) Read(p []byte) (int, error) { return f(p) }
