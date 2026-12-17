package rawtopicwriter

import (
	"context"
	"errors"
	"fmt"
	"reflect"
	"sync"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var errConcurrencyReadDenied = xerrors.Wrap(errors.New("ydb: read from rawtopicwriter in parallel"))

type GrpcStream interface {
	Send(messageNew *Ydb_Topic.StreamWriteMessage_FromClient) error
	Recv() (*Ydb_Topic.StreamWriteMessage_FromServer, error)
	CloseSend() error
}

type StreamWriter struct {
	readCounter atomic.Int32

	sendCloseMtx sync.Mutex
	Stream       GrpcStream

	Tracer               *trace.Topic
	InternalStreamID     string
	readMessagesCount    int
	writtenMessagesCount int
	sessionID            string
	LogContext           *context.Context
	// PeerEndpoint is the endpoint this stream is connected to (for logging).
	PeerEndpoint endpoint.Endpoint
}

// Endpoint returns the endpoint this stream is connected to (for logging).
func (w *StreamWriter) Endpoint() endpoint.Endpoint { return w.PeerEndpoint }

//nolint:funlen
func (w *StreamWriter) Recv() (ServerMessage, error) {
	readCnt := w.readCounter.Add(1)
	defer w.readCounter.Add(-1)

	if readCnt != 1 {
		return nil, xerrors.WithStackTrace(errConcurrencyReadDenied)
	}

	grpcMsg, sendErr := w.Stream.Recv()
	w.readMessagesCount++
	defer func() {
		// defer needs for set good session id on first init response before trace the message
		gtrace.TopicOnWriterReceiveGRPCMessage(
			w.Tracer, w.LogContext, w.InternalStreamID, w.sessionID, w.readMessagesCount, grpcMsg, sendErr,
		)
	}()
	if sendErr != nil {
		if !xerrors.IsErrorFromServer(sendErr) {
			sendErr = xerrors.Transport(sendErr)
		}

		return nil, xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
			"ydb: failed to read grpc message from writer stream: %w",
			sendErr,
		)))
	}

	var meta rawtopiccommon.ServerMessageMetadata
	if err := meta.MetaFromStatusAndIssues(grpcMsg); err != nil {
		return nil, err
	}
	if !meta.Status.IsSuccess() {
		opErr := xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_StatusCode(meta.Status)))

		return nil, xerrors.WithStackTrace(fmt.Errorf("ydb: bad status from topic server: %w", opErr))
	}

	switch v := grpcMsg.GetServerMessage().(type) {
	case *Ydb_Topic.StreamWriteMessage_FromServer_InitResponse:
		var res InitResult
		res.ServerMessageMetadata = meta
		res.mustFromProto(v.InitResponse)
		w.sessionID = res.SessionID

		return &res, nil
	case *Ydb_Topic.StreamWriteMessage_FromServer_WriteResponse:
		var res WriteResult
		res.ServerMessageMetadata = meta
		err := res.fromProto(v.WriteResponse)
		if err != nil {
			return nil, err
		}

		return &res, nil
	case *Ydb_Topic.StreamWriteMessage_FromServer_UpdateTokenResponse:
		var res UpdateTokenResponse
		res.MustFromProto(v.UpdateTokenResponse)

		return &res, nil
	default:
		return nil, xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
			"ydb: unexpected message type received from raw writer stream: '%v'",
			reflect.TypeOf(grpcMsg),
		)))
	}
}

func (w *StreamWriter) Send(rawMsg ClientMessage) error {
	return w.send(context.Background(), rawMsg)
}

// InitSendCanceledError marks an [InitRequest] send failure for which local
// context cancellation was visible before writer trace callbacks ran.
type InitSendCanceledError struct {
	error
}

// Unwrap returns the original send error.
func (e *InitSendCanceledError) Unwrap() error { return e.error }

// SendInit sends an [InitRequest], preserving observed local cancellation in an [InitSendCanceledError].
func (w *StreamWriter) SendInit(ctx context.Context, req *InitRequest) error {
	return w.send(ctx, req)
}

func (w *StreamWriter) send(initCtx context.Context, rawMsg ClientMessage) (err error) {
	w.sendCloseMtx.Lock()
	var ctxCanceled bool
	defer func() {
		w.sendCloseMtx.Unlock()
		err = xerrors.Transport(err)
		if ctxCanceled {
			err = &InitSendCanceledError{error: err}
		}
	}()

	var protoMsg Ydb_Topic.StreamWriteMessage_FromClient
	switch v := rawMsg.(type) {
	case *InitRequest:
		initReqProto, initErr := v.toProto()
		if initErr != nil {
			return initErr
		}
		protoMsg.ClientMessage = &Ydb_Topic.StreamWriteMessage_FromClient_InitRequest{
			InitRequest: initReqProto,
		}
	case *WriteRequest:
		writeReqProto, writeErr := v.toProto()
		if writeErr != nil {
			return writeErr
		}

		return w.Stream.Send(&Ydb_Topic.StreamWriteMessage_FromClient{ClientMessage: writeReqProto})
	case *UpdateTokenRequest:
		protoMsg.ClientMessage = &Ydb_Topic.StreamWriteMessage_FromClient_UpdateTokenRequest{
			UpdateTokenRequest: v.ToProto(),
		}
	default:
		return xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
			"ydb: unexpected message type for send to raw writer stream: '%v'",
			reflect.TypeOf(rawMsg),
		)))
	}

	err = w.Stream.Send(&protoMsg)
	if err != nil && initCtx.Err() != nil {
		// The SDK transport records local cancellation on its error before running trace callbacks.
		// A bare gRPC stream needs a context snapshot here, before the writer trace runs.
		var sdkErr xerrors.Error
		ctxCanceled = xerrors.IsContextError(err) || !errors.As(err, &sdkErr)
	}
	w.writtenMessagesCount++
	gtrace.TopicOnWriterSentGRPCMessage(
		w.Tracer,
		w.LogContext,
		w.InternalStreamID,
		w.sessionID,
		w.writtenMessagesCount,
		&protoMsg,
		err,
	)
	if err != nil {
		return xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
			"ydb: failed to send grpc message to writer stream: %w", err,
		)))
	}

	return nil
}

func (w *StreamWriter) CloseSend() error {
	w.sendCloseMtx.Lock()
	defer w.sendCloseMtx.Unlock()

	return w.Stream.CloseSend()
}

type ClientMessage interface {
	isClientMessage()
}

type clientMessageImpl struct{}

func (*clientMessageImpl) isClientMessage() {}

type ServerMessage interface {
	isServerMessage()
	StatusData() rawtopiccommon.ServerMessageMetadata
	SetStatus(status rawydb.StatusCode)
}

type serverMessageImpl struct{}

func (*serverMessageImpl) isServerMessage() {}
