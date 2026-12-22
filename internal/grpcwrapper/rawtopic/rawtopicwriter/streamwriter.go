package rawtopicwriter

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"path"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protoreflect"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawydb"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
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

// IsInitOrWriteRequest identifies sends whose failure terminates a writer session.
func IsInitOrWriteRequest(message any) bool {
	request, ok := message.(*Ydb_Topic.StreamWriteMessage_FromClient)

	return ok && (request.GetInitRequest() != nil || request.GetWriteRequest() != nil)
}

// IsInitRequest reports whether the message initializes a writer session.
func IsInitRequest(message any) bool {
	request, ok := message.(*Ydb_Topic.StreamWriteMessage_FromClient)

	return ok && request.GetInitRequest() != nil
}

// MatchesWriterRequest allows equivalent paths and added metadata in a delegated request.
func MatchesWriterRequest(ctx context.Context, original, forwarded proto.Message) bool {
	a, aOK := original.(*Ydb_Topic.StreamWriteMessage_FromClient)
	b, bOK := forwarded.(*Ydb_Topic.StreamWriteMessage_FromClient)
	if !aOK || !bOK {
		return false
	}
	if left, right := a.GetInitRequest(), b.GetInitRequest(); left != nil && right != nil {
		return sameTopicPath(ctx, left.GetPath(), right.GetPath()) &&
			containsSessionMetadata(left.GetWriteSessionMeta(), right.GetWriteSessionMeta()) &&
			equalExceptFields(a.ProtoReflect(), b.ProtoReflect(), "init_request") &&
			equalExceptFields(left.ProtoReflect(), right.ProtoReflect(), "path", "write_session_meta")
	}
	left, right := a.GetWriteRequest(), b.GetWriteRequest()
	if left == nil || right == nil {
		return false
	}

	return equalExceptFields(a.ProtoReflect(), b.ProtoReflect(), "write_request") &&
		equalExceptFields(left.ProtoReflect(), right.ProtoReflect(), "messages") &&
		slices.EqualFunc(left.GetMessages(), right.GetMessages(), matchesMessageWithMetadata)
}

func containsSessionMetadata(original, forwarded map[string]string) bool {
	for key, value := range original {
		if actual, ok := forwarded[key]; !ok || actual != value {
			return false
		}
	}

	return true
}

func matchesMessageWithMetadata(left, right *Ydb_Topic.StreamWriteMessage_WriteRequest_MessageData) bool {
	return equalExceptFields(left.ProtoReflect(), right.ProtoReflect(), "metadata_items") &&
		containsMetadata(left.GetMetadataItems(), right.GetMetadataItems())
}

func containsMetadata(original, forwarded []*Ydb_Topic.MetadataItem) bool {
	if len(original) == 0 {
		return true
	}
	byKey := make(map[string]*Ydb_Topic.MetadataItem, len(forwarded))
	for _, item := range forwarded {
		key := item.GetKey()
		if _, duplicate := byKey[key]; duplicate {
			return false
		}
		byKey[key] = item
	}
	for _, item := range original {
		if actual, ok := byKey[item.GetKey()]; !ok || !proto.Equal(actual, item) {
			return false
		}
	}

	return true
}

// Compare the remaining protobuf fields without copying the message data.
func equalExceptFields(a, b protoreflect.Message, ignored ...protoreflect.Name) bool {
	if a.IsValid() != b.IsValid() || !bytes.Equal(a.GetUnknown(), b.GetUnknown()) {
		return false
	}
	equal := true
	a.Range(func(field protoreflect.FieldDescriptor, value protoreflect.Value) bool {
		equal = slices.Contains(ignored, field.Name()) || b.Has(field) && value.Equal(b.Get(field))

		return equal
	})
	if !equal {
		return false
	}
	b.Range(func(field protoreflect.FieldDescriptor, _ protoreflect.Value) bool {
		equal = slices.Contains(ignored, field.Name()) || a.Has(field)

		return equal
	})

	return equal
}

// DescribesTopicLocation matches DescribeTopic calls that can locate the writer's partition.
func DescribesTopicLocation(ctx context.Context, message any, topic string) bool {
	request, ok := message.(*Ydb_Topic.DescribeTopicRequest)

	return ok && request.GetIncludeLocation() && sameTopicPath(ctx, topic, request.GetPath())
}

func sameTopicPath(ctx context.Context, left, right string) bool {
	if left == right {
		return true
	}
	database := meta.DatabaseFromContext(ctx)

	return topicPathForStream(database, left) == topicPathForStream(database, right)
}

func topicPathForStream(database, topicPath string) string {
	if topicPath == "" {
		return topicPath
	}
	if !path.IsAbs(topicPath) {
		return path.Join(database, topicPath)
	}

	return path.Clean(topicPath)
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
	_, err := w.send(context.Background(), rawMsg)

	return err
}

// SendInit reports whether local cancellation was visible when sending the request failed.
func (w *StreamWriter) SendInit(ctx context.Context, req *InitRequest) (canceled bool, err error) {
	return w.send(ctx, req)
}

func (w *StreamWriter) send(initCtx context.Context, rawMsg ClientMessage) (canceled bool, err error) {
	w.sendCloseMtx.Lock()
	defer func() {
		w.sendCloseMtx.Unlock()
		err = xerrors.Transport(err)
	}()

	var protoMsg Ydb_Topic.StreamWriteMessage_FromClient
	switch v := rawMsg.(type) {
	case *InitRequest:
		initReqProto, initErr := v.toProto()
		if initErr != nil {
			return false, initErr
		}
		protoMsg.ClientMessage = &Ydb_Topic.StreamWriteMessage_FromClient_InitRequest{
			InitRequest: initReqProto,
		}
	case *WriteRequest:
		writeReqProto, writeErr := v.toProto()
		if writeErr != nil {
			return false, writeErr
		}

		return false, w.Stream.Send(&Ydb_Topic.StreamWriteMessage_FromClient{ClientMessage: writeReqProto})
	case *UpdateTokenRequest:
		protoMsg.ClientMessage = &Ydb_Topic.StreamWriteMessage_FromClient_UpdateTokenRequest{
			UpdateTokenRequest: v.ToProto(),
		}
	default:
		return false, xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
			"ydb: unexpected message type for send to raw writer stream: '%v'",
			reflect.TypeOf(rawMsg),
		)))
	}

	err = w.Stream.Send(&protoMsg)
	if err != nil && initCtx.Err() != nil {
		// The SDK transport records local cancellation on its error before running trace callbacks.
		// A bare gRPC stream needs a context snapshot here, before the writer trace runs.
		var sdkErr xerrors.Error
		canceled = xerrors.IsContextError(err) || !errors.As(err, &sdkErr)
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
		return canceled, xerrors.WithStackTrace(xerrors.Wrap(fmt.Errorf(
			"ydb: failed to send grpc message to writer stream: %w", err,
		)))
	}

	return false, nil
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
