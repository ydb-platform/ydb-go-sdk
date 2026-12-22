package topicwriterinternal

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/background"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/empty"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var errSingleStreamWriterDoubleClose = xerrors.Wrap(errors.New("ydb: single stream writer impl double closed"))

type SingleStreamWriterConfig struct {
	WritersCommonConfig

	stream                RawTopicWriterStream
	queue                 *messageQueue
	encodersMap           *topicwritercommon.MultiEncoder
	getLastSeqNum         bool
	reconnectorInstanceID string
	endpoint              trace.EndpointInfo
}

func newSingleStreamWriterConfig(
	common WritersCommonConfig, //nolint:gocritic
	stream RawTopicWriterStream,
	queue *messageQueue,
	encodersMap *topicwritercommon.MultiEncoder,
	getLastSeqNum bool,
	reconnectorID string,
	endpoint trace.EndpointInfo,
) SingleStreamWriterConfig {
	return SingleStreamWriterConfig{
		WritersCommonConfig:   common,
		stream:                stream,
		queue:                 queue,
		encodersMap:           encodersMap,
		getLastSeqNum:         getLastSeqNum,
		reconnectorInstanceID: reconnectorID,
		endpoint:              endpoint,
	}
}

type SingleStreamWriter struct {
	cfg                 SingleStreamWriterConfig
	Encoder             topicwritercommon.EncoderSelector
	background          background.Worker
	CodecsFromServer    rawtopiccommon.SupportedCodecs
	allowedCodecs       rawtopiccommon.SupportedCodecs
	SessionID           string
	closeReason         streamCloseReason
	ReceivedLastSeqNum  int64
	PartitionID         int64
	closeCompleted      empty.Chan
	closed              atomic.Bool
	LastSeqNumRequested bool
}

func NewSingleStreamWriter(
	ctx context.Context,
	cfg SingleStreamWriterConfig, //nolint:gocritic
) (_ *SingleStreamWriter, initSendTimedOut bool, err error) {
	res := newSingleStreamWriterStopped(ctx, cfg)

	initSendTimedOut, err = res.initStream(ctx)
	if err != nil {
		_ = res.close(context.Background(), err)

		return nil, initSendTimedOut, err
	}

	res.start()

	return res, false, nil
}

func newSingleStreamWriterStopped(
	ctxForPProfLabelsOnly context.Context,
	cfg SingleStreamWriterConfig, //nolint:gocritic
) *SingleStreamWriter {
	return &SingleStreamWriter{
		cfg: cfg,
		background: *background.NewWorker(
			xcontext.ValueOnly(ctxForPProfLabelsOnly),
			"ydb-topic-stream-writer-background",
		),
		closeCompleted: make(empty.Chan),
	}
}

type streamCloseReason struct {
	err     error
	fromRPC bool
}

func (w *SingleStreamWriter) close(ctx context.Context, reason error) error {
	return w.closeWithReason(ctx, streamCloseReason{err: reason})
}

func (w *SingleStreamWriter) closeWithReason(ctx context.Context, reason streamCloseReason) error {
	if !w.closed.CompareAndSwap(false, true) {
		return xerrors.WithStackTrace(errSingleStreamWriterDoubleClose)
	}

	defer close(w.closeCompleted)
	w.closeReason = reason

	resErr := w.cfg.stream.CloseSend()
	bgWaitErr := w.background.Close(ctx, reason.err)
	if resErr == nil {
		resErr = bgWaitErr
	}

	return resErr
}

func (w *SingleStreamWriter) WaitClose(ctx context.Context) streamCloseReason {
	select {
	case <-ctx.Done():
		return streamCloseReason{err: ctx.Err()}
	case <-w.closeCompleted:
		return w.closeReason
	}
}

func (w *SingleStreamWriter) start() {
	w.background.Start("topic writer update token", w.updateTokenLoop)
	w.background.Start("topic writer send messages", w.sendMessagesFromQueueToStreamLoop)
	w.background.Start("topic writer receive messages", w.receiveMessagesLoop)
}

func (w *SingleStreamWriter) initStream(ctx context.Context) (initSendTimedOut bool, err error) {
	logCtx := w.cfg.LogContext
	traceOnDone := gtrace.TopicOnWriterInitStream(
		w.cfg.Tracer,
		&logCtx,
		w.cfg.reconnectorInstanceID,
		w.cfg.topic,
		w.cfg.producerID,
	)
	defer func() {
		traceOnDone(w.SessionID, w.cfg.endpoint, err)
	}()

	req := w.createInitRequest()
	if initSendTimedOut, err = sendInitRequest(ctx, w.cfg.stream, &req); err != nil {
		return initSendTimedOut, err
	}
	recvMessage, err := w.cfg.stream.Recv()
	if err != nil {
		return false, err
	}
	result, ok := recvMessage.(*rawtopicwriter.InitResult)
	if !ok {
		return false, xerrors.WithStackTrace(
			fmt.Errorf("ydb: failed init response message type: %v", reflect.TypeOf(recvMessage)),
		)
	}

	w.allowedCodecs = calculateAllowedCodecs(w.cfg.forceCodec, w.cfg.encodersMap, result.SupportedCodecs)
	if len(w.allowedCodecs) == 0 {
		return false, xerrors.WithStackTrace(errNoAllowedCodecs)
	}

	w.Encoder = topicwritercommon.NewEncoderSelector(
		w.cfg.LogContext,
		w.cfg.encodersMap,
		w.allowedCodecs,
		w.cfg.compressorCount,
		w.cfg.Tracer,
		w.cfg.reconnectorInstanceID,
		w.SessionID,
	)

	w.SessionID = result.SessionID
	w.LastSeqNumRequested = req.GetLastSeqNo
	w.ReceivedLastSeqNum = result.LastSeqNo
	w.PartitionID = result.PartitionID
	w.CodecsFromServer = result.SupportedCodecs

	return false, nil
}

func sendInitRequest(
	ctx context.Context, stream RawTopicWriterStream, req *rawtopicwriter.InitRequest,
) (timedOut bool, err error) {
	if raw, ok := stream.(*rawtopicwriter.StreamWriter); ok {
		canceled, err := raw.SendInit(ctx, req)

		return canceled && errors.Is(context.Cause(ctx), errConnTimeout), err
	}
	err = stream.Send(req)

	return err != nil && errors.Is(context.Cause(ctx), errConnTimeout), err
}

func (w *SingleStreamWriter) createInitRequest() rawtopicwriter.InitRequest {
	return rawtopicwriter.InitRequest{
		Path:             w.cfg.topic,
		ProducerID:       w.cfg.producerID,
		WriteSessionMeta: w.cfg.writerMeta,
		Partitioning:     w.cfg.partitioning,
		GetLastSeqNo:     w.cfg.getLastSeqNum,
	}
}

func (w *SingleStreamWriter) receiveMessagesLoop(ctx context.Context) {
	for {
		if ctx.Err() != nil {
			return
		}

		mess, err := w.cfg.stream.Recv()
		if err != nil {
			err = xerrors.WithStackTrace(fmt.Errorf("ydb: failed to receive message from write stream: %w", err))
			_ = w.closeWithReason(ctx, streamCloseReason{err: err, fromRPC: true})

			return
		}

		switch m := mess.(type) {
		case *rawtopicwriter.WriteResult:
			logCtx := w.cfg.LogContext
			gtrace.TopicOnWriterReceiveResult(
				w.cfg.Tracer,
				&logCtx,
				w.cfg.reconnectorInstanceID,
				w.SessionID,
				m.PartitionID,
				m,
			)
			if err = w.cfg.queue.AcksReceived(m.Acks); err != nil && !errors.Is(err, errCloseClosedMessageQueue) {
				reason := xerrors.WithStackTrace(err)
				closeCtx, closeCtxCancel := xcontext.WithCancel(ctx)
				closeCtxCancel()
				_ = w.close(closeCtx, reason)

				return
			}
		case *rawtopicwriter.UpdateTokenResponse:
			// pass
		default:
			{
				logCtx := w.cfg.LogContext
				gtrace.TopicOnWriterReadUnknownGrpcMessage(
					w.cfg.Tracer,
					&logCtx,
					w.cfg.reconnectorInstanceID,
					w.SessionID,
					xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
						"ydb: unexpected message type in stream reader: %v",
						reflect.TypeOf(m),
					))),
				)
			}
		}
	}
}

func (w *SingleStreamWriter) sendMessagesFromQueueToStreamLoop(ctx context.Context) {
	for {
		messages, err := w.cfg.queue.GetMessagesForSend(ctx)
		if err != nil {
			_ = w.close(ctx, err)

			return
		}

		targetCodec, err := w.Encoder.CompressMessages(messages)
		if err != nil {
			_ = w.close(ctx, err)

			return
		}

		fromRPC, err := sendMessagesToStream(w.cfg.stream, w.cfg.maxBytesPerMessage, targetCodec, messages)

		logCtx := w.cfg.LogContext
		onSentComplete := gtrace.TopicOnWriterSendMessages(
			w.cfg.Tracer,
			&logCtx,
			w.cfg.reconnectorInstanceID,
			w.SessionID,
			targetCodec.ToInt32(),
			messages[0].SeqNo,
			len(messages),
		)
		onSentComplete(err)

		if err != nil {
			err = xerrors.WithStackTrace(fmt.Errorf("ydb: error send message to topic stream: %w", err))
			_ = w.closeWithReason(ctx, streamCloseReason{err: err, fromRPC: fromRPC})

			return
		}
	}
}

func (w *SingleStreamWriter) updateTokenLoop(ctx context.Context) {
	if ctx.Err() != nil {
		return
	}

	ticker := w.cfg.clock.NewTicker(w.cfg.credUpdateInterval)
	defer ticker.Stop()

	ctxDone := ctx.Done()
	tickerChan := ticker.Chan()
	for {
		select {
		case <-ctxDone:
			return
		case <-tickerChan:
			_ = w.sendUpdateToken(ctx)
		}
	}
}

func (w *SingleStreamWriter) sendUpdateToken(ctx context.Context) (err error) {
	token, err := w.cfg.cred.Token(ctx)
	if err != nil {
		return err
	}

	stream := w.cfg.stream
	if stream == nil {
		// not connected yet
		return nil
	}

	req := &rawtopicwriter.UpdateTokenRequest{}
	req.Token = token

	return stream.Send(req)
}

//go:generate mockgen -destination writer_raw_stream_mock_test.go --typed -package topicwriterinternal -write_package_comment=false github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal RawTopicWriterStream

type RawTopicWriterStream interface {
	Recv() (rawtopicwriter.ServerMessage, error)
	Send(mess rawtopicwriter.ClientMessage) error
	CloseSend() error
	Endpoint() endpoint.Endpoint
}

func sendMessagesToStream(
	stream RawTopicWriterStream,
	maxBytesPerMessage int,
	targetCodec rawtopiccommon.Codec,
	messages []messageWithDataContent,
) (fromRPC bool, err error) {
	if len(messages) == 0 {
		return false, nil
	}

	request, err := createWriteRequest(messages, targetCodec)
	if err != nil {
		return false, err
	}

	var rest *rawtopicwriter.WriteRequest
	for request != nil {
		request, rest = cutRequestBytes(request, maxBytesPerMessage)
		err = stream.Send(request)
		if err != nil {
			return true, xerrors.WithStackTrace(fmt.Errorf("ydb: failed send write request: %w", err))
		}
		request = rest
	}

	return false, nil
}

func cutRequestBytes(req *rawtopicwriter.WriteRequest, maxBytes int) (head, rest *rawtopicwriter.WriteRequest) {
	requestSize := req.Size()
	requestMessagesCount := len(req.Messages)

	// it needs 1 message minimum for request
	// reverse order reason:
	// 1. Fast process messages less, than maxBytes, without special way
	// 2. Prevent difficult for account bytes of encode messages count
	for requestSize > maxBytes && requestMessagesCount > 1 {
		requestMessagesCount--
		requestSize -= req.Messages[requestMessagesCount].ProtoWireSizeBytes()
	}

	return req.Cut(requestMessagesCount)
}
