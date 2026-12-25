package topicwritercommon

import (
	"bytes"
	"compress/gzip"
	"context"
	"fmt"
	"io"
	"strings"
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

const (
	CodecMeasureIntervalBatches = 100
	codecUnknown                = rawtopiccommon.CodecUNSPECIFIED
)

type PublicResetableWriter interface {
	io.WriteCloser
	Reset(wr io.Writer)
}

// Encoder reuses compression writers for one codec configuration.
// It can be shared by topic writers using the same encoder option.
type Encoder struct {
	create PublicCreateEncoderFunc
	pool   sync.Pool
}

func NewEncoder(create PublicCreateEncoderFunc) *Encoder {
	return &Encoder{create: create}
}

func (e *Encoder) EncodeBytes(target io.Writer, data []byte) (int, error) {
	return e.encode(target, func(enc io.Writer) (int, error) {
		return enc.Write(data)
	})
}

// EncodeFrom compresses the data of source without copying it into an intermediate buffer.
// The source must write all its data in a single Write, as bytes.Reader and bytes.Buffer do,
// so the encoder gets the same writes as with EncodeBytes.
func (e *Encoder) EncodeFrom(target io.Writer, source io.WriterTo) (int, error) {
	return e.encode(target, func(enc io.Writer) (int, error) {
		n, err := source.WriteTo(enc)
		if err == nil && n == 0 {
			// keep the Write before Close that EncodeBytes does for empty data
			_, err = enc.Write(nil)
		}

		return int(n), err
	})
}

func (e *Encoder) encode(target io.Writer, write func(enc io.Writer) (int, error)) (int, error) {
	enc, err := e.newWriter(target)
	if err != nil {
		return 0, err
	}
	n, err := write(enc)
	if err != nil {
		_ = enc.Close()

		return 0, err
	}
	if err = enc.Close(); err != nil {
		return 0, err
	}
	if reusable, ok := enc.(PublicResetableWriter); ok {
		e.pool.Put(reusable)
	}

	return n, nil
}

func (e *Encoder) newWriter(target io.Writer) (io.WriteCloser, error) {
	if enc, ok := e.pool.Get().(PublicResetableWriter); ok {
		enc.Reset(target)

		return enc, nil
	}

	return e.create(target)
}

type MultiEncoder struct {
	m map[rawtopiccommon.Codec]*Encoder

	bp xsync.Pool[bytes.Buffer]
}

func NewMultiEncoder() *MultiEncoder {
	me := &MultiEncoder{
		m: make(map[rawtopiccommon.Codec]*Encoder),
		bp: xsync.Pool[bytes.Buffer]{
			New: func() *bytes.Buffer {
				return &bytes.Buffer{}
			},
		},
	}

	me.AddEncoder(rawtopiccommon.CodecRaw, func(writer io.Writer) (io.WriteCloser, error) {
		return nopWriteCloser{writer}, nil
	})
	me.AddEncoder(rawtopiccommon.CodecGzip, func(writer io.Writer) (io.WriteCloser, error) {
		return gzip.NewWriter(writer), nil
	})

	return me
}

func (e *MultiEncoder) AddEncoder(codec rawtopiccommon.Codec, creator PublicCreateEncoderFunc) {
	e.AddSharedEncoder(codec, NewEncoder(creator))
}

func (e *MultiEncoder) AddSharedEncoder(codec rawtopiccommon.Codec, encoder *Encoder) {
	e.m[codec] = encoder
}

func (e *MultiEncoder) Encode(codec rawtopiccommon.Codec, target io.Writer, source io.Reader) (int, error) {
	switch src := source.(type) {
	case *strings.Reader:
		// strings.Reader.WriteTo would convert the whole string to a new []byte
		// for writers without WriteString, so copy it into a pooled buffer instead.
		return e.encodeBuffered(codec, target, func(buf *bytes.Buffer) error {
			buf.Grow(src.Len())
			_, err := src.WriteTo(buf)

			return err
		})
	case *bytes.Reader:
		return e.encodeFrom(codec, target, src)
	case *bytes.Buffer:
		return e.encodeFrom(codec, target, src)
	default:
		return e.encodeBuffered(codec, target, func(buf *bytes.Buffer) error {
			_, err := buf.ReadFrom(src)

			return err
		})
	}
}

func (e *MultiEncoder) encodeFrom(codec rawtopiccommon.Codec, target io.Writer, source io.WriterTo) (int, error) {
	encoder, ok := e.m[codec]
	if !ok {
		return 0, errUnexpectedEncodeCodec(codec)
	}

	return encoder.EncodeFrom(target, source)
}

func (e *MultiEncoder) encodeBuffered(
	codec rawtopiccommon.Codec,
	target io.Writer,
	fill func(buf *bytes.Buffer) error,
) (int, error) {
	buf := e.bp.GetOrNew()
	defer e.bp.Put(buf)

	buf.Reset()
	if err := fill(buf); err != nil {
		return 0, err
	}

	return e.EncodeBytes(codec, target, buf.Bytes())
}

func (e *MultiEncoder) EncodeBytes(codec rawtopiccommon.Codec, target io.Writer, data []byte) (int, error) {
	if encoder, ok := e.m[codec]; ok {
		return encoder.EncodeBytes(target, data)
	}

	return 0, errUnexpectedEncodeCodec(codec)
}

func errUnexpectedEncodeCodec(codec rawtopiccommon.Codec) error {
	return xerrors.WithStackTrace(
		xerrors.Wrap(fmt.Errorf("ydb: unexpected codec '%v' for encode message", codec)),
		xerrors.WithSkipDepth(1),
	)
}

func (e *MultiEncoder) GetSupportedCodecs() rawtopiccommon.SupportedCodecs {
	res := make(rawtopiccommon.SupportedCodecs, 0, len(e.m))
	for codec := range e.m {
		res = append(res, codec)
	}

	return res
}

func (e *MultiEncoder) IsSupported(codec rawtopiccommon.Codec) bool {
	_, ok := e.m[codec]

	return ok
}

type PublicCreateEncoderFunc func(writer io.Writer) (io.WriteCloser, error)

type nopWriteCloser struct {
	io.Writer
}

func (nopWriteCloser) Close() error {
	return nil
}

// EncoderSelector not thread safe
type EncoderSelector struct {
	m *MultiEncoder

	tracer              *trace.Topic
	writer              trace.TopicWriterInfo
	writerReconnectorID string
	sessionID           string

	allowedCodecs          rawtopiccommon.SupportedCodecs
	lastSelectedCodec      rawtopiccommon.Codec
	parallelCompressors    int
	batchCounter           int
	measureIntervalBatches int
	logContext             context.Context //nolint:containedctx
}

func NewEncoderSelector(
	logContext context.Context,
	m *MultiEncoder,
	allowedCodecs rawtopiccommon.SupportedCodecs,
	parallelCompressors int,
	tracer *trace.Topic,
	writer trace.TopicWriterInfo,
	writerReconnectorID, sessionID string,
) EncoderSelector {
	if parallelCompressors <= 0 {
		panic("ydb: need leas one allowed compressor")
	}

	res := EncoderSelector{
		m:                      m,
		parallelCompressors:    parallelCompressors,
		measureIntervalBatches: CodecMeasureIntervalBatches,
		tracer:                 tracer,
		writer:                 writer,
		writerReconnectorID:    writerReconnectorID,
		sessionID:              sessionID,
		logContext:             logContext,
	}
	res.ResetAllowedCodecs(allowedCodecs)

	return res
}

func (s *EncoderSelector) CompressMessages(messages []MessageWithDataContent) (rawtopiccommon.Codec, error) {
	codec, err := s.selectCodec(messages)
	if err == nil && s.tracer.OnWriterCompressMessages != nil && encodedWith(messages, codec) {
		// Messages compressed on write or by an earlier send attempt run no compressor.
		return codec, CacheMessages(messages, codec, s.parallelCompressors)
	}
	if err == nil {
		logCtx := s.logContext
		onCompressDone := gtrace.TopicOnWriterCompressMessages(
			s.tracer,
			&logCtx,
			s.writer,
			s.writerReconnectorID,
			s.sessionID,
			codec.ToInt32(),
			messages[0].SeqNo,
			len(messages),
			trace.TopicWriterCompressMessagesReasonCompressData,
		)
		err = CacheMessages(messages, codec, s.parallelCompressors)

		traceErr := err
		var uncompressedSize, compressedSize int
		if traceErr == nil && s.tracer.OnWriterCompressMessages != nil {
			compressedSize, traceErr = CompressedContentSize(messages, codec)
			if traceErr == nil {
				uncompressedSize = UncompressedContentSize(messages)
			}
		}
		onCompressDone(traceErr, uncompressedSize, compressedSize)
	}

	return codec, err
}

func encodedWith(messages []MessageWithDataContent, codec rawtopiccommon.Codec) bool {
	for i := range messages {
		if !messages[i].HasEncodedContent || messages[i].BufCodec != codec {
			return false
		}
	}

	return true
}

// UncompressedContentSize returns the total uncompressed size in bytes of the messages.
func UncompressedContentSize(messages []MessageWithDataContent) int {
	size := 0
	for i := range messages {
		size += messages[i].BufUncompressedSize
	}

	return size
}

// CompressedContentSize returns the total size in bytes of already cached messages
// encoded with the given codec.
func CompressedContentSize(
	messages []MessageWithDataContent,
	codec rawtopiccommon.Codec,
) (int, error) {
	size := 0
	for i := range messages {
		content, err := messages[i].GetEncodedBytes(codec)
		if err != nil {
			return 0, err
		}
		size += len(content)
	}

	return size, nil
}

func (s *EncoderSelector) ResetAllowedCodecs(allowedCodecs rawtopiccommon.SupportedCodecs) {
	if s.allowedCodecs.IsEqualsTo(allowedCodecs) {
		return
	}

	s.allowedCodecs = allowedCodecs.Clone()
	s.lastSelectedCodec = codecUnknown
	s.batchCounter = 0
}

func (s *EncoderSelector) selectCodec(messages []MessageWithDataContent) (rawtopiccommon.Codec, error) {
	if len(s.allowedCodecs) == 0 {
		return codecUnknown, errNoAllowedCodecs
	}
	if len(s.allowedCodecs) == 1 {
		return s.allowedCodecs[0], nil
	}

	defer func() {
		s.batchCounter++
	}()

	if s.batchCounter < 0 {
		s.batchCounter = 0
	}

	// Try every codec at start - for fast reader fail if unexpected include codec, incompatible with readers
	if s.batchCounter < len(s.allowedCodecs) {
		return s.allowedCodecs[s.batchCounter], nil
	}

	if s.lastSelectedCodec == codecUnknown || s.batchCounter%s.measureIntervalBatches == 0 {
		if codec, err := s.measureCodecs(messages); err == nil {
			s.lastSelectedCodec = codec
		} else {
			return codecUnknown, err
		}
	}

	return s.lastSelectedCodec, nil
}

func (s *EncoderSelector) measureCodecs(messages []MessageWithDataContent) (rawtopiccommon.Codec, error) {
	if len(s.allowedCodecs) == 0 {
		return codecUnknown, errNoAllowedCodecs
	}

	sizes := make([]int, len(s.allowedCodecs))

	for codecIndex, codec := range s.allowedCodecs {
		firstSeqNo := int64(-1)
		if len(messages) > 0 {
			firstSeqNo = messages[0].SeqNo
		}
		logCtx := s.logContext
		onCompressDone := gtrace.TopicOnWriterCompressMessages(
			s.tracer,
			&logCtx,
			s.writer,
			s.writerReconnectorID,
			s.sessionID,
			codec.ToInt32(),
			firstSeqNo,
			len(messages),
			trace.TopicWriterCompressMessagesReasonCodecsMeasure,
		)
		err := CacheMessages(messages, codec, s.parallelCompressors)

		var uncompressedSize, compressedSize int
		if err == nil {
			compressedSize, err = CompressedContentSize(messages, codec)
			if err == nil {
				uncompressedSize = UncompressedContentSize(messages)
			}
		}
		onCompressDone(err, uncompressedSize, compressedSize)
		if err != nil {
			return codecUnknown, err
		}

		sizes[codecIndex] = compressedSize
	}

	minSizeIndex := 0
	for i := range sizes {
		if sizes[i] < sizes[minSizeIndex] {
			minSizeIndex = i
		}
	}

	return s.allowedCodecs[minSizeIndex], nil
}

func CacheMessages(messages []MessageWithDataContent, codec rawtopiccommon.Codec, workerCount int) error {
	if len(messages) < workerCount {
		workerCount = len(messages)
	}

	// no need goroutines and synchronization for zero or one worker
	if workerCount < 2 { //nolint:mnd
		for i := range messages {
			if _, err := messages[i].GetEncodedBytes(codec); err != nil {
				return err
			}
		}
	}

	tasks := make(chan *MessageWithDataContent, len(messages))

	for i := range messages {
		tasks <- &messages[i]
	}
	close(tasks)

	var resErrMutex xsync.Mutex
	var resErr error

	var wg sync.WaitGroup
	worker := func() {
		defer wg.Done()

		for task := range tasks {
			var localErr error
			resErrMutex.WithLock(func() {
				localErr = resErr
			})

			if localErr != nil {
				return
			}
			localErr = task.CacheMessageData(codec)
			if localErr != nil {
				resErrMutex.WithLock(func() {
					resErr = localErr
				})

				return
			}
		}
	}

	wg.Add(workerCount)
	for i := 0; i < workerCount; i++ {
		go worker()
	}

	wg.Wait()

	return resErr
}
