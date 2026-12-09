package topicwritercommon

import (
	"bytes"
	"compress/gzip"
	"io"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

func TestMessageWithDataContent_GetEncodedBytesCachesEncodedRawContent(t *testing.T) {
	t.Parallel()

	const payload = "message payload cached as raw content before compression"
	var writes int
	encoders := NewMultiEncoder()
	encoders.AddEncoder(rawtopiccommon.CodecGzip, func(writer io.Writer) (io.WriteCloser, error) {
		return &countingMessageEncoder{
			WriteCloser: gzip.NewWriter(writer),
			writes:      &writes,
		}, nil
	})
	message := NewMessageDataWithContent(PublicMessage{Data: strings.NewReader(payload)}, encoders)
	require.NoError(t, message.CacheMessageData(rawtopiccommon.CodecRaw))

	encoded, err := message.GetEncodedBytes(rawtopiccommon.CodecGzip)
	require.NoError(t, err)
	cached := bytes.Clone(encoded)
	for range 3 {
		encoded, err = message.GetEncodedBytes(rawtopiccommon.CodecGzip)
		require.NoError(t, err)
		require.Equal(t, cached, encoded)
	}
	require.Equal(t, 1, writes, "the cached message must be compressed only once")

	reader, err := gzip.NewReader(bytes.NewReader(encoded))
	require.NoError(t, err)
	decoded, err := io.ReadAll(reader)
	require.NoError(t, err)
	require.NoError(t, reader.Close())
	require.Equal(t, payload, string(decoded))

	raw, err := message.GetEncodedBytes(rawtopiccommon.CodecRaw)
	require.NoError(t, err)
	require.Equal(t, payload, string(raw))
}

type countingMessageEncoder struct {
	io.WriteCloser

	writes *int
}

func (encoder *countingMessageEncoder) Write(data []byte) (int, error) {
	*encoder.writes++

	return encoder.WriteCloser.Write(data)
}
