package topicreadercommon

import (
	"bytes"
	"compress/gzip"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestMessageDurationTrace(t *testing.T) {
	var compressed bytes.Buffer
	writer := gzip.NewWriter(&compressed)
	_, err := writer.Write([]byte("message"))
	require.NoError(t, err)
	require.NoError(t, writer.Close())
	valid := compressed.Bytes()
	corrupt := bytes.Clone(valid)
	corrupt[len(corrupt)-1] ^= 0xff

	for _, tc := range []struct {
		name    string
		codec   rawtopiccommon.Codec
		data    []byte
		partial bool
		failed  bool
		sample  bool
	}{
		{name: "raw", codec: rawtopiccommon.CodecRaw, data: []byte("message")},
		{name: "partial", codec: rawtopiccommon.CodecGzip, data: valid, partial: true},
		{name: "complete", codec: rawtopiccommon.CodecGzip, data: valid, sample: true},
		{name: "empty gzip", codec: rawtopiccommon.CodecGzip, failed: true, sample: true},
		{
			name: "invalid header", codec: rawtopiccommon.CodecGzip, data: []byte("invalid gzip header"),
			failed: true, sample: true,
		},
		{
			name: "invalid checksum", codec: rawtopiccommon.CodecGzip, data: corrupt, failed: true, sample: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			info := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "reader"}
			var samples []trace.TopicReaderMessageProcessedInfo
			tracer := &trace.Topic{OnReaderMessageProcessed: func(sample trace.TopicReaderMessageProcessedInfo) {
				samples = append(samples, sample)
			}}
			msg := durationTestMessage(t, tc.codec, tc.data, NewMultiDecoder(), tracer, info)
			require.Empty(t, samples)
			if tc.partial {
				_, err := msg.Read(make([]byte, 1))
				require.NoError(t, err)
				require.Empty(t, samples)

				return
			}

			_, err := io.ReadAll(msg)
			if tc.failed {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}
			_, _ = msg.Read(make([]byte, 1))
			if !tc.sample {
				require.Empty(t, samples)

				return
			}
			require.Len(t, samples, 1)
			sample := samples[0]
			require.Equal(t, info, sample.Reader)
			require.Equal(t, "/orders", sample.Topic)
			require.Equal(t, int32(tc.codec), sample.Codec)
			require.Equal(t, tc.failed, sample.Error != nil)
			if tc.failed {
				require.ErrorIs(t, sample.Error, err)
			}
			require.GreaterOrEqual(t, sample.CompressionDuration, time.Duration(0))
			require.GreaterOrEqual(t, sample.ProcessingDuration, sample.CompressionDuration)
		})
	}
}

func durationTestMessage(
	t *testing.T,
	codec rawtopiccommon.Codec,
	data []byte,
	decoders *MultiDecoder,
	tracer *trace.Topic,
	reader trace.TopicReaderInfo,
) *PublicMessage {
	t.Helper()
	var sessions PartitionSessionStorage
	require.NoError(t, sessions.Add(&PartitionSession{Topic: "/orders"}))
	response := &rawtopicreader.ReadResponse{PartitionData: []rawtopicreader.PartitionData{{
		Batches: []rawtopicreader.Batch{{Codec: codec, MessageData: []rawtopicreader.MessageData{{Data: data}}}},
	}}}
	batches, err := ReadRawBatchesToPublicBatches(response, &sessions, decoders, tracer, reader)
	require.NoError(t, err)

	return batches[0].Messages[0]
}
