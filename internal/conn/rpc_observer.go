package conn

import (
	"bytes"
	"context"
	"errors"
	"io"
	"reflect"
	"slices"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/operation"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

// RPCErrorObservation records the failure of the RPC returned to the SDK.
type RPCErrorObservation struct {
	grpc.EmptyCallOption

	// ObserveUnary selects unary requests that belong to this operation.
	ObserveUnary func(ctx context.Context, request any) bool

	// ObserveSend selects the requests whose send failures may terminate the stream.
	ObserveSend func(message any) bool
	// IsInit identifies the request that establishes the writer session.
	IsInit func(message any) bool

	// MatchSend identifies a delegated send if an interceptor modifies the request.
	MatchSend func(ctx context.Context, original, forwarded proto.Message) bool

	binding atomic.Pointer[rpcBinding]

	mu                  sync.Mutex
	calls               []*rpcCompletion
	sealed              bool
	trackWrappedIO      bool
	hasStreamCompletion atomic.Bool
	selected            atomic.Pointer[rpcCompletion]
	failure             atomic.Pointer[RPCError]

	initialRequest atomic.Pointer[proto.Message]
	sending        atomic.Pointer[rpcStreamIO]
	receiving      atomic.Pointer[rpcStreamIO]
	sendFailure    atomic.Pointer[rpcIOFailure]
	receiveFailure atomic.Pointer[rpcIOFailure]
}

// RPCError is a failure observed before the RPC's trace callbacks completed.
type RPCError struct {
	Err          error
	ContextCause error

	transportStatus *status.Status
}

// MatchesTransportStatus compares the observed status with the transport status in err.
func (e RPCError) MatchesTransportStatus(err error) bool {
	// Match the underlying gRPC error even if an interceptor wrapped it.
	return e.transportStatus != nil &&
		(rpcStatus(err) == e.transportStatus || errors.Is(err, e.transportStatus.Err()))
}

// Snapshot returns the error observed so far.
func (o *RPCErrorObservation) Snapshot() RPCError {
	if call := o.selected.Load(); call != nil {
		return call.snapshot()
	}
	if failure := o.failure.Load(); failure != nil {
		return *failure
	}

	return RPCError{}
}

type rpcIOFailure struct {
	err            error
	observed       RPCError
	call           *rpcCompletion
	contextErr     error
	sameBuffer     bool
	exactStatus    bool
	response       proto.Message
	responseBytes  []byte
	responseStatus Ydb.StatusIds_StatusCode
}

// SnapshotFor allows a later server status to explain a transport failure.
// Local cancellation is relevant only if it was already visible when the operation failed.
func (o *RPCErrorObservation) SnapshotFor(err error) RPCError {
	sent, received := o.sendFailure.Load(), o.receiveFailure.Load()
	// A wrapper may open its own channel without the SDK interceptor. Its
	// returned response is still visible to the SDK on this logical stream.
	if !o.hasStreamCompletion.Load() && received != nil && sent != nil &&
		sent.call == nil && sent.observed.Err == nil && errors.Is(err, io.EOF) && sent.matches(err) {
		return received.observed
	}
	for _, failure := range []*rpcIOFailure{sent, received} {
		if failure != nil && failure.matches(err) {
			if failure.observed.Err != nil && !xerrors.IsContextError(failure.observed.Err) {
				return failure.observed.withCancellationStatus(err, failure.contextErr)
			}
			if observed := failure.call.snapshot(); observed.Err != nil && !xerrors.IsContextError(observed.Err) {
				return observed.withCancellationStatus(err, failure.contextErr)
			}

			return failure.observed
		}
	}

	observed := o.Snapshot()
	if call := o.selected.Load(); call != nil {
		if returned := call.returnedContext.Load(); returned != nil {
			return observed.withCancellationStatus(err, returned.Err)
		}
	}

	return observed
}

func (e RPCError) withCancellationStatus(err, ctxErr error) RPCError {
	if ctxErr != nil && e.Err != nil && !xerrors.IsContextError(e.Err) &&
		errors.Is(err, status.FromContextError(ctxErr).Err()) {
		e.transportStatus = rpcStatus(err)
	}

	return e
}

func (f *rpcIOFailure) matches(err error) bool {
	// Recv returns a bare EOF, and the raw writer adds the transport wrapper.
	if errors.Is(f.err, io.EOF) && !xerrors.IsTransportError(f.err) {
		return errors.Is(err, io.EOF) && xerrors.IsTransportError(err)
	}

	return errors.Is(err, f.err)
}

func (f *rpcIOFailure) withWrappedError(err error) *rpcIOFailure {
	// Raw writers may retain only the transport error from the SDK wrapper.
	if transport := xerrors.TransportError(err); transport != nil && errors.Is(err, transport) {
		err = transport
	}
	wrapped := *f
	wrapped.err = err

	return &wrapped
}

func (f *rpcIOFailure) observation() RPCError {
	if f.observed.Err != nil {
		return f.observed
	}

	return f.call.snapshot()
}

func (f *rpcIOFailure) withExplicitEOFStatus(err error) *rpcIOFailure {
	observed := explicitEOFStatus(err)
	if observed.Err == nil || f.observed.MatchesTransportStatus(observed.Err) || errors.Is(f.observed.Err, observed.Err) {
		return f
	}
	updated := *f
	updated.observed = observed

	return &updated
}

func (o *RPCErrorObservation) send(stream grpc.ClientStream, message any) (*rpcIOFailure, error) {
	var probe *rpcStreamIO
	if request, ok := message.(proto.Message); o.trackWrappedIO && ok {
		if o.IsInit != nil && o.IsInit(message) && o.initialRequest.Load() == nil {
			initial := proto.Clone(request)
			o.initialRequest.Store(&initial)
		}
		probe = &rpcStreamIO{message: request}
		o.sending.Store(probe)
		defer o.sending.Store(nil)
	}
	err := stream.SendMsg(message)
	if err == nil {
		if probe != nil {
			if init, matched := probe.initStream(); matched {
				o.selected.Store(init)
			}
		}

		return nil, err
	}
	if o.ObserveSend == nil || !o.ObserveSend(message) {
		return nil, err
	}
	if failure := probe.failedSend(err); failure != nil {
		return failure.withExplicitEOFStatus(err), err
	}

	return o.selected.Load().failureAtIO(err).withExplicitEOFStatus(err), err
}

func (o *RPCErrorObservation) receive(stream grpc.ClientStream, message any) (*rpcIOFailure, error) {
	var probe *rpcStreamIO
	if response, ok := message.(proto.Message); o.trackWrappedIO && ok {
		if reflect.TypeOf(response).Kind() == reflect.Pointer {
			probe = &rpcStreamIO{message: response}
			o.receiving.Store(probe)
			defer o.receiving.Store(nil)
		}
	}
	err := o.receiveFromStream(stream, message)
	call := o.selected.Load()
	if call == nil && !o.hasStreamCompletion.Load() {
		return receiveWithoutStreamCompletion(message, err), err
	}
	var received *rpcIOFailure
	var matched bool
	if probe != nil && (err != nil || call == nil || !probe.onlyCall(call)) {
		received, matched = probe.received(message, err)
	}
	if matched && received == nil {
		// Several delegated operations can return the same error. Any
		// previous selection and the wrapper's Context can refer to a
		// stream the interceptor replaced.
		o.selected.Store(nil)
		if err == nil {
			return nil, err
		}

		return (&rpcIOFailure{err: err}).withExplicitEOFStatus(err), err
	}
	if received != nil {
		call = received.call
		if err == nil {
			o.selected.Store(call)
		} else {
			o.selected.CompareAndSwap(nil, call)
		}
	}
	o.afterReceive(stream)
	if err == nil {
		return nil, err
	}
	if call == nil {
		call = o.selected.Load()
	}
	failure := call.failureAtIO(err).withExplicitEOFStatus(err)
	if failure.observed.Err != nil {
		return failure, err
	}
	// An interceptor can cancel the request after a successful read.
	// This also provides local cancellation evidence on a separate channel.
	if received != nil && received.err == nil && matchesContextError(err, failure.contextErr) {
		failure.observed = RPCError{
			Err: failure.contextErr, ContextCause: context.Cause(call.requestContext), transportStatus: rpcStatus(err),
		}
	}

	return failure, err
}

// The SDK stream wrapper returns bare EOF. Keep an explicit status from the
// same error even when no gRPC attempt was wrapped.
func explicitEOFStatus(err error) RPCError {
	if !errors.Is(err, io.EOF) {
		return RPCError{}
	}

	return explicitRPCError(err)
}

func explicitRPCError(err error) RPCError {
	if reported, found := uniqueRPCStatus(err); found {
		if reported == nil {
			return RPCError{}
		}

		return RPCError{Err: reported.Err(), transportStatus: reported}
	}

	return RPCError{Err: xerrors.OperationError(err)}
}

// Skip wrappers that carry no status and distinguish conflicting join branches.
func uniqueRPCStatus(err error) (*status.Status, bool) {
	for err != nil {
		if source, ok := err.(interface{ GRPCStatus() *status.Status }); ok {
			if reported := source.GRPCStatus(); reported.Code() != codes.Unknown && reported.Code() != codes.OK {
				return reported, true
			}
		}
		if group, ok := err.(interface{ Unwrap() []error }); ok {
			var selected *status.Status
			for _, child := range group.Unwrap() {
				reported, found := uniqueRPCStatus(child)
				if !found {
					continue
				}
				if reported == nil || selected != nil && !errors.Is(reported.Err(), selected.Err()) {
					return nil, true
				}
				selected = reported
			}

			return selected, selected != nil
		}
		err = errors.Unwrap(err)
	}

	return nil, false
}

func receiveWithoutStreamCompletion(message any, err error) *rpcIOFailure {
	if err == nil {
		if observed := streamOperationError(message); observed != nil {
			return &rpcIOFailure{observed: RPCError{Err: observed}}
		}

		return nil
	}
	observed := explicitRPCError(err)
	reported := observed.transportStatus
	if xerrors.IsContextError(err) && (observed.Err == nil ||
		errors.Is(err, context.Canceled) && isContextStatus(reported, context.Canceled, false) ||
		errors.Is(err, context.DeadlineExceeded) && isContextStatus(reported, context.DeadlineExceeded, false)) {
		observed = RPCError{Err: err, ContextCause: err, transportStatus: reported}
	}

	return &rpcIOFailure{err: err, observed: observed}
}

func (o *RPCErrorObservation) receiveFromStream(stream grpc.ClientStream, message any) error {
	if o.trackWrappedIO {
		return stream.RecvMsg(message)
	}
	call := o.selected.Load()
	if call == nil || call.foreignPeer != nil {
		return stream.RecvMsg(message)
	}

	return call.receive(stream, message)
}

// A wrapper can hide the chosen stream from NewStream. Track the delegated
// operation while the wrapper is using the message or receiving into the response.
type rpcStreamIO struct {
	message proto.Message

	mu    sync.Mutex
	first *rpcIOFailure
	rest  []*rpcIOFailure
}

func (p *rpcStreamIO) record(failure *rpcIOFailure) {
	if p == nil {
		return
	}
	p.mu.Lock()
	defer p.mu.Unlock()
	if p.first == nil {
		p.first = failure
	} else {
		p.rest = append(p.rest, failure)
	}
}

// A successful read can keep the current stream without comparing its response
// if the interceptor only used that stream.
func (p *rpcStreamIO) onlyCall(call *rpcCompletion) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.first != nil && p.first.call == call && len(p.rest) == 0
}

func (p *rpcStreamIO) matchError(err error) (*rpcIOFailure, bool) {
	if selected, matched := p.matchStatus(err); matched {
		return selected, true
	}

	return p.matchErrorValue(err)
}

func (p *rpcStreamIO) initStream() (*rpcCompletion, bool) {
	init, matched := p.find(func(failure *rpcIOFailure) bool { return failure.err == nil })
	if init != nil {
		return init.call, matched
	}

	return nil, matched
}

func (p *rpcStreamIO) failedSend(err error) *rpcIOFailure {
	if p == nil {
		return nil
	}
	if failure, matched := p.matchError(err); matched {
		if failure == nil {
			return &rpcIOFailure{err: err}
		}

		return failure
	}
	if !errors.Is(err, io.EOF) {
		return nil
	}
	// A wrapper may open its stream, send init, and read the refusal
	// inside SendMsg. Only a uniquely forwarded init identifies it.
	if init, matched := p.initStream(); matched {
		return init.failureAtIO(err)
	}

	return nil
}

func (p *rpcStreamIO) matchErrorValue(err error) (*rpcIOFailure, bool) {
	return p.find(func(failure *rpcIOFailure) bool {
		return !failure.exactStatus && errors.Is(err, failure.err)
	})
}

func (p *rpcStreamIO) matchStatus(err error) (*rpcIOFailure, bool) {
	if want := rpcStatus(err); want != nil {
		return p.find(func(failure *rpcIOFailure) bool {
			return rpcStatus(failure.err) == want
		})
	}

	return nil, false
}

func (p *rpcStreamIO) received(message any, err error) (*rpcIOFailure, bool) {
	if p == nil {
		return nil, false
	}
	if selected, matched := p.matchStatus(err); matched {
		return selected, true
	}
	if selected, matched := p.find(func(read *rpcIOFailure) bool {
		return read.err == nil && read.matchesResponse(message) &&
			(err == nil || matchesContextError(err, read.call.requestContext.Err()))
	}); matched {
		return selected, true
	}
	if err != nil {
		if errors.Is(err, io.EOF) {
			if latest := p.latestErrorResponse(message); latest != nil {
				return latest, true
			}
		}
		if selected, matched := p.matchErrorValue(err); matched {
			return selected, true
		}
	}

	return p.find(func(failure *rpcIOFailure) bool { return failure.sameBuffer })
}

// A response retained in the buffer after a failed retry cannot explain EOF.
func (p *rpcStreamIO) latestErrorResponse(message any) *rpcIOFailure {
	p.mu.Lock()
	defer p.mu.Unlock()
	latest := p.first
	if last := len(p.rest) - 1; last >= 0 {
		latest = p.rest[last]
	}
	if latest == nil || latest.err != nil || latest.responseStatus == Ydb.StatusIds_SUCCESS ||
		latest.response == nil && latest.responseBytes == nil || !latest.matchesResponse(message) {
		return nil
	}

	return latest
}

func (f *rpcIOFailure) matchesResponse(message any) bool {
	if f.response == nil && f.responseBytes == nil {
		return f.sameBuffer
	}
	if current, ok := message.(operation.Status); !ok || current.GetStatus() != f.responseStatus {
		return false
	}
	response, ok := message.(proto.Message)

	return ok && (f.sameBuffer && f.responseStatus == Ydb.StatusIds_SUCCESS || f.matchesSnapshot(response))
}

func (f *rpcIOFailure) matchesSnapshot(response proto.Message) bool {
	if f.responseBytes == nil {
		return proto.Equal(response, f.response)
	}
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(response)
	if err == nil && bytes.Equal(encoded, f.responseBytes) {
		return true
	}
	// An interceptor can preserve message equality while changing the
	// encoding of unknown fields.
	snapshot := response.ProtoReflect().New().Interface()

	return proto.Unmarshal(f.responseBytes, snapshot) == nil && proto.Equal(response, snapshot)
}

func (f *rpcIOFailure) rememberResponse(response proto.Message) {
	if f.sameBuffer && f.responseStatus == Ydb.StatusIds_SUCCESS {
		f.response = response

		return
	}
	// A wrapper can overwrite a failed response or reuse a temporary buffer.
	// Encoding avoids allocating a second protobuf object for every ACK.
	encoded, err := (proto.MarshalOptions{Deterministic: true}).Marshal(response)
	if err != nil || encoded == nil {
		f.response = proto.Clone(response)

		return
	}
	f.responseBytes = encoded
}

func (p *rpcStreamIO) find(match func(*rpcIOFailure) bool) (*rpcIOFailure, bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	var selected *rpcIOFailure
	if p.first != nil && match(p.first) {
		selected = p.first
	}
	for _, failure := range p.rest {
		if match(failure) {
			if selected != nil && selected.call != failure.call &&
				(selected.err == nil || failure.err == nil || !selected.observation().sameFailure(failure.observation())) {
				return nil, true
			}
			selected = failure
		}
	}

	return selected, selected != nil
}

func rpcObservation(opts []grpc.CallOption) *RPCErrorObservation {
	for _, opt := range opts {
		if observer, ok := opt.(*RPCErrorObservation); ok {
			return observer
		}
	}

	return nil
}

type rpcBinding struct {
	method   string
	database string
	cc       grpc.ClientConnInterface
	reply    operation.Response
}

func (o *RPCErrorObservation) matchesRPC(ctx context.Context, method string) bool {
	binding := o.binding.Load()

	return binding != nil && binding.method == method && binding.database == meta.DatabaseFromContext(ctx)
}

// Only the first SDK call owns the observation and can select its final
// result. Interceptors can reuse the options when making another RPC.
func claimRPCObservation(
	ctx context.Context, opts []grpc.CallOption, method string, cc grpc.ClientConnInterface, reply any,
) *RPCErrorObservation {
	if o := rpcObservation(opts); o != nil {
		response, _ := reply.(operation.Response)
		binding := &rpcBinding{method: method, database: meta.DatabaseFromContext(ctx), cc: cc, reply: response}
		if o.binding.CompareAndSwap(nil, binding) {
			return o
		}
	}

	return nil
}

type observedClientStream struct {
	grpc.ClientStream

	completion *rpcCompletion
}

func (s *observedClientStream) Header() (metadata.MD, error) {
	s.completion.readStarted.Store(true)
	header, err := s.ClientStream.Header()
	s.completion.rememberForeignContext(s.ClientStream, true)
	if header == nil && s.completion.terminal.Load() != nil {
		s.completion.readFailed.Store(true)
	}

	return header, err
}

func (s *observedClientStream) SendMsg(message any) error {
	owner := s.completion.owner
	probe := owner.sending.Load()
	read := owner.receiving.Load()
	err := s.ClientStream.SendMsg(message)
	request, ok := message.(proto.Message)
	if !ok {
		return err
	}
	ctx := s.completion.requestContext
	if err == nil {
		if probe != nil && owner.IsInit != nil && owner.IsInit(message) &&
			owner.matchesSend(ctx, probe.message, request) {
			probe.record(&rpcIOFailure{call: s.completion})
		}

		return nil
	}
	if probe != nil && owner.matchesSend(ctx, probe.message, request) {
		probe.record(s.completion.failureAtIO(err))

		return err
	}
	if initial := owner.initialRequest.Load(); (probe != nil || read != nil) && initial != nil &&
		owner.matchesSend(ctx, *initial, request) {
		// An interceptor may reinitialize on another stream inside SendMsg or RecvMsg.
		failure := s.completion.failureAtIO(err)
		probe.record(failure)
		read.record(failure)
	}

	return err
}

func (o *RPCErrorObservation) matchesSend(ctx context.Context, original, forwarded proto.Message) bool {
	return proto.Equal(original, forwarded) || o.MatchSend != nil && o.MatchSend(ctx, original, forwarded)
}

func (s *observedClientStream) RecvMsg(message any) error {
	owner := s.completion.owner
	probe := owner.receiving.Load()
	send := owner.sending.Load()
	err := s.completion.receive(s.ClientStream, message)
	s.completion.rememberForeignContext(s.ClientStream, true)
	if err != nil {
		if send != nil {
			// A send interceptor may read a replacement stream's response.
			failure := s.completion.failureAtIO(err)
			failure.exactStatus = probe != nil
			send.record(failure)
		}
	} else if s.completion.foreignPeer != nil {
		s.completion.observeStreamOperation(message)
	}
	if probe == nil {
		return err
	}
	response, ok := message.(proto.Message)
	if !ok || reflect.TypeOf(response) != reflect.TypeOf(probe.message) {
		return err
	}
	read := &rpcIOFailure{call: s.completion, err: err, sameBuffer: response == probe.message}
	if payload, ok := message.(operation.Status); ok && err == nil {
		read.responseStatus = payload.GetStatus()
		read.rememberResponse(response)
	}
	probe.record(read)

	return err
}

func (o *RPCErrorObservation) selectStream(
	ctx context.Context, stream grpc.ClientStream, err error,
) grpc.ClientStream {
	if returned, ok := stream.(*observedClientStream); ok && returned.completion.owner == o {
		o.selectCompletion(ctx, returned.completion, nil, err)
		if returned.completion.foreignPeer != nil {
			// The alternate channel does not have the SDK's payload stats handler.
			return returned
		}

		return returned.ClientStream
	}
	o.selectCompletion(ctx, nil, nil, err)
	o.trackWrappedIO = err == nil

	return stream
}

func (o *RPCErrorObservation) afterReceive(stream grpc.ClientStream) {
	o.identifyReceivedStream(stream)
	call := o.selected.Load()
	if call != nil && call.foreignContext.Load() == nil {
		call.rememberForeignContext(stream, false)
	}
}

func (o *RPCErrorObservation) identifyReceivedStream(stream grpc.ClientStream) {
	if o.selected.Load() != nil {
		return
	}
	// Only inspect the stream context after a receive, when gRPC permits
	// Context without affecting whether the call can be retried.
	var call *rpcCompletion
	switch marker := stream.Context().Value(rpcCompletionKey{}).(type) {
	case *rpcAttempt:
		call = marker.completion
	case pendingRPCCompletion:
		call = marker.completion
	}
	if call != nil && call.owner == o {
		o.selected.CompareAndSwap(nil, call)
	}
}

func (o *RPCErrorObservation) selectCompletion(
	ctx context.Context, completion *rpcCompletion, reply any, err error,
) {
	o.mu.Lock()
	defer o.mu.Unlock()
	if completion == nil {
		completion = completionForResult(o.calls, reply, err)
	}
	if completion != nil {
		o.selected.Store(completion)
	} else if explicit := explicitEOFStatus(err); explicit.Err != nil {
		o.failure.Store(&explicit)
	} else if xerrors.IsContextError(err) {
		// An interceptor can return a context error before calling gRPC.
		cause := err
		if errors.Is(err, ctx.Err()) {
			cause = context.Cause(ctx)
		}
		o.failure.Store(&RPCError{Err: err, ContextCause: cause})
	}
	o.sealed = true
	o.calls = nil
}

func completionForResult(calls []*rpcCompletion, reply any, err error) *rpcCompletion {
	if err == nil {
		return onlyOpenedStream(calls)
	}
	want := rpcStatus(err)
	if selected, matched := completionForExactStatus(calls, want); matched {
		return selected
	}
	if want == nil && errors.Is(err, io.EOF) && !xerrors.IsOperationError(err) {
		if selected := completionForEOF(calls); selected != nil {
			return selected
		}
	}
	replyCall, hasOperation := completionForReply(calls, reply, err)
	copied, confirmed := completionForCopiedStatus(calls, want)
	// An older status matched by value cannot displace a later ready operation.
	if confirmed && (replyCall == nil || !hasOperation && !xerrors.IsContextError(copied.snapshot().Err) ||
		slices.Index(calls, copied) > slices.Index(calls, replyCall)) {
		return copied
	}
	canceled, observedCancellation := completionForCancellation(calls, err)
	if observedCancellation && (replyCall == nil ||
		slices.Index(calls, canceled) > slices.Index(calls, replyCall)) {
		return canceled
	}
	if replyCall != nil {
		replyCall.rememberCancellation()

		return replyCall
	}
	if canceled != nil {
		canceled.rememberCancellation()

		return canceled
	}

	return copied
}

func completionForEOF(calls []*rpcCompletion) *rpcCompletion {
	hasOpened := slices.ContainsFunc(calls, func(call *rpcCompletion) bool { return call.opened.Load() })
	var selected *rpcCompletion
	for _, call := range calls {
		opened := call.opened.Load()
		if hasOpened && !opened {
			continue
		}
		observed := call.snapshot().Err
		if observed == nil || !call.confirmsFailure(opened, observed) ||
			selected != nil && !selected.sameFailure(call) {
			return nil
		}
		selected = call
	}

	return selected
}

func (c *rpcCompletion) confirmsFailure(opened bool, observed error) bool {
	if xerrors.IsOperationError(observed) {
		return true
	}
	if opened {
		// An interceptor may read a failure while opening the stream.
		return c.readFailed.Load()
	}

	return c.finalStatus().Code() != codes.OK
}

func completionForReply(calls []*rpcCompletion, reply any, err error) (*rpcCompletion, bool) {
	response, ok := reply.(operation.Response)
	if !ok || reflect.TypeOf(response).Kind() != reflect.Pointer {
		return nil, false
	}
	// Reusing the caller's response for a retry can leave the previous
	// operation in the buffer if the new attempt fails at the transport.
	var bound *rpcCompletion
	op := response.GetOperation()
	for _, call := range slices.Backward(calls) {
		if bound != nil {
			break
		}
		if out := call.response.Load(); out != nil && *out == response {
			bound = call
		}
		// Interceptors may move the operation from a temporary response
		// into the caller's buffer.
		if op != nil && call.operation.Load() == op && matchesContextError(err, call.requestContext.Err()) {
			return call, true
		}
	}
	// An interceptor can copy a later reply into a buffer used by an earlier call.
	if op.GetReady() {
		copied := completionForCopiedOperation(calls, op)
		if len(calls) != 0 && errors.Is(err, io.EOF) {
			// A later failed invoke can leave the earlier operation in reply.
			call := calls[len(calls)-1]
			if observed := xerrors.OperationError(call.snapshot().Err); observed != nil &&
				observed.Code() == int32(op.GetStatus()) &&
				(op == call.operation.Load() || proto.Equal(op, call.operationCopy.Load())) {
				return call, true
			}
		}
		if copied != nil &&
			matchesContextError(err, copied.requestContext.Err()) &&
			(bound == nil || slices.Index(calls, copied) > slices.Index(calls, bound)) {
			return copied, true
		}
	}
	if bound != nil && matchesContextError(err, bound.requestContext.Err()) {
		return bound, false
	}

	return nil, false
}

func completionForCopiedOperation(calls []*rpcCompletion, op *Ydb_Operations.Operation) *rpcCompletion {
	var selected *rpcCompletion
	for _, call := range calls {
		if copy := call.operationCopy.Load(); copy != nil && proto.Equal(op, copy) {
			if selected != nil {
				return nil
			}
			selected = call
		}
	}

	return selected
}

func completionForExactStatus(calls []*rpcCompletion, want *status.Status) (*rpcCompletion, bool) {
	if want == nil {
		return nil, false
	}
	// Separate calls may share a status code and description, so prefer the
	// same instance if an interceptor kept the original gRPC status.
	selected, matched := matchCompletion(calls, func(got *status.Status) bool {
		return got == want
	})
	if selected != nil {
		selected.rememberCancellation()
	}

	return selected, matched
}

func completionForCopiedStatus(calls []*rpcCompletion, want *status.Status) (*rpcCompletion, bool) {
	if want == nil {
		return nil, false
	}
	// A proven server status identifies the result even if the interceptor
	// canceled another call's context while cleaning up.
	copied, _ := matchCompletion(calls, func(got *status.Status) bool {
		return got != nil && errors.Is(got.Err(), want.Err())
	})
	if copied == nil {
		return nil, false
	}
	actual := copied.snapshot()

	return copied, actual.transportStatus != nil && errors.Is(actual.transportStatus.Err(), want.Err())
}

func rpcStatus(err error) *status.Status {
	if err == nil {
		return nil
	}
	var reported interface{ GRPCStatus() *status.Status }
	if errors.As(err, &reported) {
		return reported.GRPCStatus()
	}

	return nil
}

func completionForCancellation(calls []*rpcCompletion, err error) (*rpcCompletion, bool) {
	var selected *rpcCompletion
	for _, call := range calls {
		if call.cancellationMatches(err) {
			if selected != nil && !selected.sameFailure(call) {
				return nil, false
			}
			selected = call
		}
	}
	if selected != nil {
		return selected, true
	}

	// If there was no cancellation as the call returned, the interceptor may
	// have canceled it afterward. The surviving observations must agree.
	for _, call := range calls {
		if matchesContextError(err, call.requestContext.Err()) {
			if selected != nil && !selected.sameFailure(call) {
				return nil, false
			}
			selected = call
		}
	}
	if selected != nil {
		return selected, false
	}
	if len(calls) == 1 && xerrors.IsContextError(err) {
		if observed := calls[0].snapshot(); observed.Err != nil && !xerrors.IsContextError(observed.Err) {
			return calls[0], false
		}
	}

	return nil, false
}

func matchCompletion(calls []*rpcCompletion, match func(*status.Status) bool) (*rpcCompletion, bool) {
	var selected *rpcCompletion
	for _, call := range calls {
		if match(call.finalStatus()) {
			if selected != nil && !selected.sameFailure(call) {
				return nil, true
			}
			selected = call
		}
	}

	return selected, selected != nil
}

// A user interceptor can wrap the one stream it successfully opened after
// earlier attempts failed. Failed opens cannot supply its stream.
func onlyOpenedStream(calls []*rpcCompletion) *rpcCompletion {
	var selected *rpcCompletion
	for _, call := range calls {
		if call.opened.Load() {
			if selected != nil {
				return nil
			}
			selected = call
		}
	}

	return selected
}

type rpcCompletionKey struct{}

type pendingRPCCompletion struct {
	method     string
	completion *rpcCompletion
}

type rpcAttempt struct {
	completion *rpcCompletion
	ctx        context.Context //nolint:containedctx
	sent       atomic.Bool
	trailers   atomic.Bool
	committed  atomic.Bool
}

type rpcCompletion struct {
	owner           *RPCErrorObservation
	requestContext  context.Context //nolint:containedctx
	foreignPeer     *peer.Peer
	foreignContext  atomic.Pointer[foreignStreamContext]
	foreignDeadline atomic.Pointer[status.Status]
	stream          bool
	opened          atomic.Bool
	readStarted     atomic.Bool
	readFailed      atomic.Bool
	returnedContext atomic.Pointer[RPCError]
	response        atomic.Pointer[operation.Response]
	operation       atomic.Pointer[Ydb_Operations.Operation]
	operationCopy   atomic.Pointer[Ydb_Operations.Operation]
	observed        atomic.Pointer[RPCError]
	terminal        atomic.Pointer[status.Status]
	attempt         atomic.Pointer[rpcAttemptEnd]
	latestAttempt   atomic.Pointer[rpcAttempt]
}

type foreignStreamContext struct {
	ctx    context.Context //nolint:containedctx
	native bool
}

// Header and RecvMsg have returned before inspecting Context, so gRPC retains
// its normal retry behavior.
func (c *rpcCompletion) rememberForeignContext(stream grpc.ClientStream, native bool) {
	if c.foreignPeer == nil {
		return
	}
	if known := c.foreignContext.Load(); known != nil && (known.native || !native) {
		return
	}
	ctx := &foreignStreamContext{ctx: stream.Context(), native: native}
	if native {
		c.foreignContext.Store(ctx)
	} else {
		c.foreignContext.CompareAndSwap(nil, ctx)
	}
}

func (c *rpcCompletion) rememberCancellation() {
	if err := c.requestContext.Err(); err != nil {
		c.returnedContext.CompareAndSwap(nil, &RPCError{
			Err: err, ContextCause: context.Cause(c.requestContext), transportStatus: status.FromContextError(err),
		})
	}
}

func (c *rpcCompletion) cancellationMatches(err error) bool {
	if returned := c.returnedContext.Load(); returned != nil {
		return matchesContextError(err, returned.Err)
	}

	return false
}

func matchesContextError(err, ctxErr error) bool {
	return ctxErr != nil && (errors.Is(err, ctxErr) || errors.Is(err, status.FromContextError(ctxErr).Err()))
}

// Separate calls can agree on the failure, even when gRPC returns copies of
// the status or reuses one status instance for several local cancellations.
func (c *rpcCompletion) sameFailure(other *rpcCompletion) bool {
	return c.snapshot().sameFailure(other.snapshot())
}

func (e RPCError) sameFailure(other RPCError) bool {
	if e.Err == nil || other.Err == nil {
		return false
	}
	if xerrors.IsContextError(e.Err) || xerrors.IsContextError(other.Err) {
		return errors.Is(e.Err, other.Err) && errors.Is(other.Err, e.Err) &&
			errors.Is(e.ContextCause, other.ContextCause) && errors.Is(other.ContextCause, e.ContextCause)
	}
	if e.transportStatus == nil && other.transportStatus == nil {
		first, second := xerrors.OperationError(e.Err), xerrors.OperationError(other.Err)
		if first != nil && second != nil {
			return first.Code() == second.Code()
		}
	}

	return errors.Is(e.Err, other.Err) && errors.Is(other.Err, e.Err)
}

func (c *rpcCompletion) finalStatus() *status.Status {
	if terminal := c.terminal.Load(); terminal != nil {
		return terminal
	}
	if attempt := c.attempt.Load(); attempt != nil {
		return attempt.status
	}

	return nil
}

type rpcAttemptEnd struct {
	status                  *status.Status
	contextErr              error
	contextCause            error
	contextCodeOnly         bool
	deadlineWithoutTrailers bool
}

func (c *rpcCompletion) snapshot() RPCError {
	if c == nil {
		return RPCError{}
	}
	if observed := c.observed.Load(); observed != nil {
		return *observed
	}
	// The attempt can end before the RPC's OnFinish has run.
	if end := c.attempt.Load(); end != nil && isContextStatus(end.status, end.contextErr, end.contextCodeOnly) {
		return RPCError{Err: end.contextErr, ContextCause: end.contextCause, transportStatus: end.status}
	}

	if returned := c.returnedContext.Load(); returned != nil {
		return *returned
	}

	return RPCError{}
}

func (c *rpcCompletion) failureAtIO(err error) *rpcIOFailure {
	var observed RPCError
	var ctxErr error
	if c != nil {
		observed = c.snapshotAtIO(err)
		ctxErr = c.requestContext.Err()
	}
	if observed.Err == nil && xerrors.IsContextError(err) {
		observed = RPCError{Err: err, ContextCause: err}
	}

	return &rpcIOFailure{err: err, observed: observed, call: c, contextErr: ctxErr}
}

func (c *rpcCompletion) snapshotAtIO(err error) RPCError {
	if end := c.attempt.Load(); end != nil && end.deadlineWithoutTrailers {
		// A read can see an HTTP/2 reset while OnFinish sees a context error.
		if returnedStatus := rpcStatus(err); returnedStatus.Code() == codes.DeadlineExceeded {
			observed := c.snapshot()
			if !xerrors.IsOperationError(observed.Err) {
				observed.Err, observed.ContextCause = end.contextErr, end.contextCause
			}
			observed.transportStatus = returnedStatus

			return observed
		}
	}
	// Recv can return the server status even when cancellation won the
	// race to OnFinish. The status of the failed read identifies its attempt.
	if observed := c.confirmedAttemptFailure(err); observed.Err != nil {
		return observed
	}
	observed := c.snapshot()
	if observed.Err == nil {
		observed = c.localErrorAtStreamFailure()
	}

	return c.confirmForeignDeadline(observed, err)
}

func (c *rpcCompletion) confirmedAttemptFailure(err error) RPCError {
	if end := c.attempt.Load(); end != nil && end.status != nil &&
		end.contextErr == nil && rpcStatus(err) == end.status {
		return RPCError{Err: err, transportStatus: end.status}
	}

	return RPCError{}
}

// gRPC runs OnFinish after closing the transport. If it ran before the first
// Header or RecvMsg, neither read could have closed the transport first.
func (c *rpcCompletion) beginRead() *status.Status {
	if c.readStarted.Load() {
		return nil
	}
	terminal := c.terminal.Load()
	if c.readStarted.Swap(true) || terminal == nil {
		return nil
	}
	if local := c.returnedContext.Load(); local != nil && terminal == local.transportStatus {
		return terminal
	}

	return nil
}

func (c *rpcCompletion) receive(stream grpc.ClientStream, message any) error {
	closedBeforeRead := c.beginRead()
	err := stream.RecvMsg(message)
	if err != nil {
		c.readFailed.Store(true)
		c.rememberReceiveStatus(stream, err, closedBeforeRead)
		if c.foreignPeer != nil {
			// A secondary channel has no SDK stats handler. Accepted trailer
			// metadata can still establish the source of a canonical status.
			if reported := rpcStatus(err); reported.Code() == codes.DeadlineExceeded && len(stream.Trailer()) != 0 {
				c.foreignDeadline.Store(reported)
			}
		}
	}

	return err
}

// Capture the returned status before a wrapper translates it into cancellation.
func (c *rpcCompletion) rememberReceiveStatus(
	stream grpc.ClientStream, err error, closedBeforeRead *status.Status,
) {
	if observed := c.confirmedAttemptFailure(err); observed.Err != nil {
		c.rememberServerFailure(observed)

		return
	}
	// OnFinish can report local cancellation before RecvMsg reads an
	// already delivered server status. A reset without trailers cannot
	// establish that the server returned a gRPC status.
	attempt := c.latestAttempt.Load()
	if attempt == nil || !attempt.trailers.Load() {
		return
	}
	reported := rpcStatus(err)
	if reported == nil {
		return
	}
	canonical := isContextStatus(reported, context.Canceled, false) ||
		isContextStatus(reported, context.DeadlineExceeded, false)
	// Stats sees trailers before gRPC applies them. Accepted metadata or a
	// different status from the already closed transport confirms delivery.
	if !canonical || len(stream.Trailer()) != 0 || closedBeforeRead != nil && closedBeforeRead != reported {
		c.rememberServerFailure(RPCError{Err: err, transportStatus: reported})
	}
}

func (c *rpcCompletion) rememberServerFailure(observed RPCError) {
	for {
		previous := c.observed.Load()
		if previous != nil && !xerrors.IsContextError(previous.Err) {
			return
		}
		if c.observed.CompareAndSwap(previous, &observed) {
			return
		}
	}
}

func (c *rpcCompletion) confirmForeignDeadline(observed RPCError, err error) RPCError {
	foreign := c.foreignContext.Load()
	if foreign == nil || xerrors.IsOperationError(observed.Err) {
		return observed
	}
	if serverStatus := c.foreignDeadline.Load(); serverStatus != nil {
		return RPCError{Err: serverStatus.Err(), transportStatus: serverStatus}
	}

	deadlineStatus := status.FromContextError(context.DeadlineExceeded)
	ctxExpired := errors.Is(foreign.ctx.Err(), context.DeadlineExceeded)
	localDeadline := ctxExpired && (observed.Err == nil || errors.Is(observed.Err, deadlineStatus.Err()))
	if localDeadline || foreign.expiredWithTransportReset(err, observed.Err) {
		cause := context.DeadlineExceeded
		if ctxExpired {
			cause = context.Cause(foreign.ctx)
		}
		if returned := rpcStatus(err); returned.Code() == codes.DeadlineExceeded {
			deadlineStatus = returned
		}
		observed = RPCError{
			Err: context.DeadlineExceeded, ContextCause: cause, transportStatus: deadlineStatus,
		}
		c.observed.Store(&observed)
	}

	return observed
}

// grpc-go can finish the stream on a transport reset before its context
// timer fires. On a secondary channel the status describes the reset.
func (f *foreignStreamContext) expiredWithTransportReset(receiveErr, finishErr error) bool {
	if !f.native {
		return false
	}
	deadline, ok := f.ctx.Deadline()
	if !ok || deadline.After(time.Now()) {
		return false
	}
	// This is the status emitted by grpc-go's http2Client.handleRSTStream.
	reset := status.Error(codes.DeadlineExceeded, "stream terminated by RST_STREAM with error code: CANCEL")

	return errors.Is(receiveErr, reset) || errors.Is(finishErr, reset)
}

func (c *rpcCompletion) localErrorAtStreamFailure() RPCError {
	attempt := c.latestAttempt.Load()
	if attempt == nil {
		return RPCError{}
	}
	ctxErr := attempt.ctx.Err()
	if ctxErr == nil {
		return RPCError{}
	}
	// gRPC cancels its own context after a successful finish as well.
	if end := c.attempt.Load(); end != nil && end.status.Code() == codes.OK {
		return RPCError{}
	}

	return RPCError{
		Err: ctxErr, ContextCause: context.Cause(attempt.ctx), transportStatus: status.FromContextError(ctxErr),
	}
}

func (c *rpcCompletion) contextError(ctx context.Context, finalStatus *status.Status) (err, cause error) {
	attempt := c.attempt.Load()
	// A canceled retry backoff can return the same code and description
	// as an earlier server attempt. Match the actual status instance.
	if attempt != nil && attempt.status == finalStatus {
		return attempt.contextErr, attempt.contextCause
	}
	if actual := c.latestAttempt.Load(); actual != nil {
		// A gRPC method deadline can expire during retry backoff without another stats.End.
		return actual.ctx.Err(), context.Cause(actual.ctx)
	}
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr, context.Cause(ctx)
	}

	// On another channel there are no attempt statistics. The peer option
	// still shows whether gRPC had a transport when the attempt ended.
	if c.foreignPeer != nil && c.foreignPeer.Addr != nil {
		return nil, nil
	}
	switch finalStatus.Code() {
	case codes.Canceled:
		return context.Canceled, context.Canceled
	case codes.DeadlineExceeded:
		return context.DeadlineExceeded, context.DeadlineExceeded
	default:
		return nil, nil
	}
}

func (c *rpcCompletion) contextStatusByCode(finalStatus *status.Status) bool {
	if attempt := c.attempt.Load(); attempt != nil && attempt.status == finalStatus {
		return attempt.contextCodeOnly
	}

	return c.latestAttempt.Load() == nil && (c.foreignPeer == nil || c.foreignPeer.Addr == nil)
}

func isContextStatus(reported *status.Status, ctxErr error, codeOnly bool) bool {
	if reported == nil || ctxErr == nil {
		return false
	}
	canonical := status.FromContextError(ctxErr)

	// gRPC can attach picker, connection, or transport details to a context status.
	return errors.Is(reported.Err(), canonical.Err()) ||
		codeOnly && reported.Code() == canonical.Code()
}

func (o *RPCErrorObservation) registerCompletion(ctx context.Context, stream bool, cc *grpc.ClientConn) *rpcCompletion {
	o.mu.Lock()
	defer o.mu.Unlock()
	if o.sealed && o.sending.Load() == nil && o.receiving.Load() == nil {
		return nil
	}
	completion := &rpcCompletion{owner: o, requestContext: ctx, stream: stream}
	if stream {
		o.hasStreamCompletion.Store(true)
	}
	if binding := o.binding.Load(); binding != nil && binding.cc != cc {
		completion.foreignPeer = &peer.Peer{}
	}
	if !o.sealed {
		o.calls = append(o.calls, completion)
	}

	return completion
}

func (o *RPCErrorObservation) observeRPCCompletion(
	ctx context.Context, method string, opts []grpc.CallOption, stream bool, cc *grpc.ClientConn,
) (context.Context, []grpc.CallOption, *rpcCompletion) {
	completion := o.registerCompletion(ctx, stream, cc)
	if completion == nil {
		return ctx, opts, nil
	}
	finish := grpc.OnFinish(func(err error) {
		observed := completion.observedError(ctx, err)
		if observed != nil {
			// A ready operation may already own the observation. Keep the local
			// error that ended the same call, including a gRPC method deadline.
			if xerrors.IsContextError(observed.Err) {
				completion.returnedContext.CompareAndSwap(nil, observed)
			}
			completion.observed.CompareAndSwap(nil, observed)
			completion.terminal.Store(observed.transportStatus)
		}
	})
	observationOptions := []grpc.CallOption{finish}
	if completion.foreignPeer != nil {
		observationOptions = append(observationOptions, grpc.Peer(completion.foreignPeer))
	}

	return context.WithValue(ctx, rpcCompletionKey{}, pendingRPCCompletion{method, completion}),
		slices.Concat(observationOptions, opts), completion
}

func (c *rpcCompletion) observedError(ctx context.Context, err error) *RPCError {
	if err == nil {
		return nil
	}
	observed := RPCError{Err: err}
	if finalStatus, ok := status.FromError(err); ok {
		observed.transportStatus = finalStatus
		ctxErr, cause := c.contextError(ctx, finalStatus)
		if isContextStatus(finalStatus, ctxErr, c.contextStatusByCode(finalStatus)) {
			observed.Err = ctxErr
			observed.ContextCause = cause
		}
	}

	return &observed
}

func interceptPooledStream(
	ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	observation := rpcObservation(opts)
	if observation == nil || !observation.matchesRPC(ctx, method) {
		return FallbackCodecStreamInterceptor(ctx, desc, cc, method, streamer, opts...)
	}
	ctx, opts, completion := observation.observeRPCCompletion(ctx, method, opts, true, cc)
	send, receive := observation.sending.Load(), observation.receiving.Load()
	stream, err := FallbackCodecStreamInterceptor(ctx, desc, cc, method, streamer, opts...)
	if completion == nil {
		return stream, err
	}
	if err != nil {
		completion.observed.CompareAndSwap(nil, completion.observedError(ctx, err))
		if send != nil || receive != nil {
			failure := completion.failureAtIO(err)
			// With two active probes, a copy cannot identify which one owns the open.
			failure.exactStatus = send != nil && receive != nil
			send.record(failure)
			receive.record(failure)
		}

		return stream, err
	}
	completion.opened.Store(true)

	return &observedClientStream{ClientStream: stream, completion: completion}, nil
}

// Install the observer after user interceptors so it sees the context of the
// actual attempt.
func observeUnaryRPC(
	ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
	invoker grpc.UnaryInvoker, opts ...grpc.CallOption,
) error {
	observation := rpcObservation(opts)
	if observation == nil || !observation.matchesRPC(ctx, method) ||
		observation.ObserveUnary != nil && !observation.ObserveUnary(ctx, req) {
		return invoker(ctx, method, req, reply, cc, opts...)
	}
	ctx, opts, completion := observation.observeRPCCompletion(ctx, method, opts, false, cc)
	contextWasLive := ctx.Err() == nil
	err := invoker(ctx, method, req, reply, cc, opts...)
	if completion != nil {
		if response, ok := reply.(operation.Response); ok {
			completion.response.Store(&response)
		}
		if contextWasLive {
			completion.rememberCancellation()
		}
		if err == nil && completion.operation.Load() == nil {
			completion.observeOperation(reply)
		}
	}

	return err
}

func (c *rpcCompletion) observeOperation(reply any) {
	response, ok := reply.(operation.Response)
	if !ok {
		return
	}
	op := response.GetOperation()
	if !op.GetReady() {
		return
	}
	c.operation.Store(op)
	code := op.GetStatus()
	if binding := c.owner.binding.Load(); binding != nil &&
		reflect.TypeOf(response).Kind() == reflect.Pointer &&
		(code != Ydb.StatusIds_SUCCESS || response != binding.reply) {
		// Keep an owned copy when an interceptor may reuse the operation.
		c.operationCopy.Store(proto.CloneOf(op))
	}
	if code != Ydb.StatusIds_SUCCESS {
		c.rememberServerFailure(RPCError{Err: xerrors.Operation(xerrors.WithStatusCode(code))})
	}
}

func (c *rpcCompletion) observeStreamOperation(payload any) {
	if err := streamOperationError(payload); err != nil {
		c.rememberServerFailure(RPCError{Err: err})
	}
}

func streamOperationError(payload any) error {
	if result, ok := payload.(operation.Status); ok {
		if code := result.GetStatus(); code != Ydb.StatusIds_SUCCESS {
			return xerrors.Operation(xerrors.WithStatusCode(code))
		}
	}

	return nil
}

type rpcCompletionStats struct{}

func (rpcCompletionStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	switch pending := ctx.Value(rpcCompletionKey{}).(type) {
	case nil:
		return ctx
	case pendingRPCCompletion:
		if pending.method == info.FullMethodName {
			attempt := &rpcAttempt{completion: pending.completion, ctx: ctx}
			pending.completion.latestAttempt.Store(attempt)

			return context.WithValue(ctx, rpcCompletionKey{}, attempt)
		}
	}

	// An unrelated RPC or one started by a stats callback does not own this observation.
	return context.WithValue(ctx, rpcCompletionKey{}, nil)
}

func (rpcCompletionStats) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}
func (rpcCompletionStats) HandleConn(context.Context, stats.ConnStats) {}

func (rpcCompletionStats) HandleRPC(ctx context.Context, event stats.RPCStats) {
	switch event.(type) {
	case *stats.End, *stats.InPayload, *stats.OutHeader, *stats.InHeader, *stats.InTrailer:
	default:
		return
	}
	attempt, _ := ctx.Value(rpcCompletionKey{}).(*rpcAttempt)
	if attempt == nil {
		return
	}
	completion := attempt.completion

	switch event := event.(type) {
	case *stats.OutHeader:
		attempt.sent.Store(true)
	case *stats.InHeader:
		attempt.committed.Store(true)
	case *stats.InTrailer:
		attempt.trailers.Store(true)
	case *stats.End:
		// Record timing and the actual RPC context before user stats handlers run.
		attemptStatus, _ := status.FromError(event.Error)
		ctxErr, ctxCause := ctx.Err(), context.Cause(ctx)
		if ctxErr == nil {
			// A user TagRPC can detach cancellation from the stats context.
			ctxErr, ctxCause = attempt.ctx.Err(), context.Cause(attempt.ctx)
		}
		// grpc-go can turn a transport reset into DeadlineExceeded when the
		// deadline has passed, before the context timer signals cancellation.
		deadline, hasDeadline := ctx.Deadline()
		if !hasDeadline {
			deadline, hasDeadline = attempt.ctx.Deadline()
		}
		deadlineWithoutTrailers := attemptStatus.Code() == codes.DeadlineExceeded && !attempt.trailers.Load() &&
			(errors.Is(ctxErr, context.DeadlineExceeded) || hasDeadline && !deadline.After(event.EndTime))
		if deadlineWithoutTrailers && ctxErr == nil {
			ctxErr, ctxCause = context.DeadlineExceeded, context.DeadlineExceeded
		}
		end := &rpcAttemptEnd{
			status:                  attemptStatus,
			contextErr:              ctxErr,
			contextCause:            ctxCause,
			contextCodeOnly:         !attempt.sent.Load() || deadlineWithoutTrailers,
			deadlineWithoutTrailers: deadlineWithoutTrailers,
		}
		completion.attempt.Store(end)
		if attempt.committed.Load() {
			// Response headers or a payload commit the attempt. Publish its final status before user callbacks.
			completion.observed.CompareAndSwap(nil, completion.observedError(ctx, event.Error))
		}
	case *stats.InPayload:
		attempt.committed.Store(true)
		if !completion.stream {
			completion.observeOperation(event.Payload)

			return
		}
		completion.observeStreamOperation(event.Payload)
	}
}
