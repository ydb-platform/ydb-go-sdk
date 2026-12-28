package topicreadercommon

import (
	"io"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type timedDecoder struct {
	decoders    *MultiDecoder
	rawBytes    []byte
	decoder     io.Reader
	tracer      *trace.Topic
	reader      trace.TopicReaderInfo
	topic       string
	codec       rawtopiccommon.Codec
	processing  time.Duration
	compression time.Duration
}

func (r *timedDecoder) Read(p []byte) (int, error) {
	start := time.Now()
	if r.decoder == nil {
		r.decoder = decodeMessage(r.decoders, r.codec, r.rawBytes)
		r.decoders = nil
		r.rawBytes = nil
	}
	n, err := r.decoder.Read(p)
	r.compression += time.Since(start)

	return n, err
}

func (r *timedDecoder) finish(err error) {
	r.decoder = nil
	// A setup error can wrap io.EOF. Only an exact EOF indicates success.
	if err == io.EOF { //nolint:errorlint
		err = nil
	}
	gtrace.TopicOnReaderMessageProcessed(
		r.tracer, r.reader, r.topic, int32(r.codec), r.processing+r.compression, r.compression, err,
	)
}
