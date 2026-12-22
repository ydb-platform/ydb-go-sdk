package conn

import (
	"context"
	"errors"
	"fmt"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

func TestRPCCompletionStats_NoAllocationsWithoutObservation(t *testing.T) {
	handler := rpcCompletionStats{}
	ctx := t.Context()
	info := &stats.RPCTagInfo{FullMethodName: "/TopicService/DescribeTopic"}

	require.Zero(t, testing.AllocsPerRun(100, func() {
		handler.TagRPC(ctx, info)
	}))
}

func TestRPCErrorObservation_LocalErrorBeforeFirstAttempt(t *testing.T) {
	for _, want := range []error{context.Canceled, context.DeadlineExceeded} {
		t.Run(want.Error(), func(t *testing.T) {
			observation := &RPCErrorObservation{}
			_, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
			err := status.FromContextError(want).Err()
			opts[0].(grpc.OnFinishCallOption).OnFinish(err)

			observed := observation.Snapshot()
			require.ErrorIs(t, observed.Err, want)
			require.True(t, observed.MatchesTransportStatus(err))
		})
	}
}

func TestRPCErrorObservation_KeepsCauseOfFailedSend(t *testing.T) {
	t.Run("local deadline before failed send", func(t *testing.T) {
		observation := &RPCErrorObservation{}
		_, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
		opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(context.DeadlineExceeded).Err())
		sendErr := xerrors.Transport(io.EOF)
		observation.sendFailure.Store(observation.selected.Load().failureAtIO(sendErr))

		require.ErrorIs(t, observation.SnapshotFor(sendErr).Err, context.DeadlineExceeded)
	})
	t.Run("notification of earlier cancellation after failed send", func(t *testing.T) {
		observation := &RPCErrorObservation{}
		const method = streamWriteMethod
		pending, opts := observeTestRPC(t.Context(), observation, method, true)
		ctx, cancel := context.WithCancel(pending)
		handler := rpcCompletionStats{}
		attempt := handler.TagRPC(ctx, &stats.RPCTagInfo{FullMethodName: method})
		cancel()
		sendErr := xerrors.Transport(io.EOF)
		observation.sendFailure.Store(observation.selected.Load().failureAtIO(sendErr))
		err := status.FromContextError(context.Canceled).Err()
		handler.HandleRPC(attempt, &stats.End{Error: err})
		opts[0].(grpc.OnFinishCallOption).OnFinish(err)

		require.ErrorIs(t, observation.SnapshotFor(sendErr).Err, context.Canceled)
	})
	t.Run("local deadline after failed send", func(t *testing.T) {
		observation := &RPCErrorObservation{}
		_, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
		sendErr := xerrors.Transport(io.EOF)
		observation.sendFailure.Store(observation.selected.Load().failureAtIO(sendErr))
		opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(context.DeadlineExceeded).Err())

		require.NoError(t, observation.SnapshotFor(sendErr).Err)
	})
	t.Run("server status after failed send", func(t *testing.T) {
		observation := &RPCErrorObservation{}
		_, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
		sendErr := xerrors.Transport(io.EOF)
		observation.sendFailure.Store(observation.selected.Load().failureAtIO(sendErr))
		denied := status.Error(codes.PermissionDenied, "writer denied")
		opts[0].(grpc.OnFinishCallOption).OnFinish(denied)

		require.ErrorIs(t, observation.SnapshotFor(sendErr).Err, denied)
	})
}

func TestRPCErrorObservation_KeepsCancellationReturnedBySend(t *testing.T) {
	observation := &RPCErrorObservation{}
	observeTestRPC(t.Context(), observation, streamWriteMethod, true)
	sendErr := xerrors.Transport(context.Canceled)
	observation.sendFailure.Store(observation.selected.Load().failureAtIO(context.Canceled).withWrappedError(sendErr))

	require.ErrorIs(t, observation.SnapshotFor(sendErr).ContextCause, context.Canceled)
}

func TestRPCErrorObservation_AssociatesSnapshotWithFailingSend(t *testing.T) {
	observation := &RPCErrorObservation{}
	_, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
	sendErr := xerrors.Transport(io.EOF)
	failure := observation.selected.Load().failureAtIO(sendErr)
	observation.sendFailure.Store(failure.withWrappedError(fmt.Errorf("wrapped send: %w", sendErr)))
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(context.Canceled).Err())

	require.NoError(t, observation.SnapshotFor(sendErr).Err)
	require.ErrorIs(t, observation.SnapshotFor(xerrors.Transport(io.EOF)).Err, context.Canceled)
}

func TestRPCErrorObservation_KeepsReceiveEOFBeforeLocalCancellation(t *testing.T) {
	observation := &RPCErrorObservation{}
	_, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
	observation.receiveFailure.Store(observation.selected.Load().failureAtIO(io.EOF))
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(context.Canceled).Err())

	require.NoError(t, observation.SnapshotFor(xerrors.Transport(io.EOF)).Err)
	require.ErrorIs(t, observation.SnapshotFor(context.Canceled).Err, context.Canceled)
}

func TestRPCErrorObservation_KeepsServerStatusObservedWithLocalCancellation(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = streamWriteMethod
	ctx, cancel := context.WithCancel(t.Context())
	pending, opts := observeTestRPC(ctx, observation, method, true)
	handler := rpcCompletionStats{}
	attempt := handler.TagRPC(pending, &stats.RPCTagInfo{FullMethodName: method})
	serverErr := status.Error(codes.Canceled, "server cancelled the write session")
	handler.HandleRPC(attempt, &stats.OutHeader{})
	cancel()
	handler.HandleRPC(attempt, &stats.End{Error: serverErr})
	opts[0].(grpc.OnFinishCallOption).OnFinish(serverErr)

	require.ErrorIs(t, observation.Snapshot().Err, serverErr)
}

func TestRPCErrorObservation_DistinguishesTransportResetFromDeadlineStatus(t *testing.T) {
	for _, tc := range []struct {
		name         string
		withTrailers bool
		canonicalEnd bool
	}{
		{name: "reset on an expired deadline"},
		{name: "canonical finish before reading reset", canonicalEnd: true},
		{name: "server status with trailers", withTrailers: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			observation := &RPCErrorObservation{}
			pending, opts := observeTestRPC(t.Context(), observation, streamWriteMethod, true)
			handler := rpcCompletionStats{}
			// The transport can see an elapsed deadline before the context timer runs.
			ctx := handler.TagRPC(elapsedDeadlineContext{pending}, &stats.RPCTagInfo{FullMethodName: streamWriteMethod})
			handler.HandleRPC(ctx, &stats.OutHeader{})
			if tc.withTrailers {
				handler.HandleRPC(ctx, &stats.InTrailer{})
			}
			err := status.Error(codes.DeadlineExceeded, "stream terminated by RST_STREAM with error code: CANCEL")
			endErr := err
			if tc.canonicalEnd {
				endErr = status.FromContextError(context.DeadlineExceeded).Err()
			}
			handler.HandleRPC(ctx, &stats.End{Error: endErr, EndTime: time.Now()})
			opts[0].(grpc.OnFinishCallOption).OnFinish(endErr)

			observed := observation.selected.Load().failureAtIO(err).observed
			if tc.withTrailers {
				require.ErrorIs(t, observed.Err, err)
			} else {
				require.ErrorIs(t, observed.Err, context.DeadlineExceeded)
			}
			require.True(t, observed.MatchesTransportStatus(err))
		})
	}
}

func TestRPCStreamIO_UsesContentToIdentifyCopiedResponse(t *testing.T) {
	initResponse := func(sessionID string) *Ydb_Topic.StreamWriteMessage_FromServer {
		return &Ydb_Topic.StreamWriteMessage_FromServer{
			Status: Ydb.StatusIds_SUCCESS,
			ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_InitResponse{
				InitResponse: &Ydb_Topic.StreamWriteMessage_InitResponse{SessionId: sessionID},
			},
		}
	}
	returned := initResponse("selected session")
	probe := &rpcStreamIO{message: returned}
	first, selected := &rpcCompletion{}, &rpcCompletion{}
	for _, candidate := range []struct {
		sessionID string
		call      *rpcCompletion
	}{
		{sessionID: "discarded session", call: first},
		{sessionID: "selected session", call: selected},
	} {
		scratch := initResponse(candidate.sessionID)
		read := &rpcIOFailure{call: candidate.call, responseStatus: scratch.GetStatus()}
		read.rememberResponse(scratch)
		probe.record(read)
		proto.Reset(scratch)
	}
	read, matched := probe.received(returned, nil)
	require.True(t, matched)
	require.NotNil(t, read)
	require.Same(t, selected, read.call)
}

func TestRPCErrorObservation_ReportsEndAfterAResponse(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = streamWriteMethod
	pending, _ := observeTestRPC(t.Context(), observation, method, true)
	handler := rpcCompletionStats{}
	tag := &stats.RPCTagInfo{FullMethodName: method}
	ctx := handler.TagRPC(pending, tag)

	handler.HandleRPC(ctx, &stats.End{Error: status.Error(codes.Unavailable, "gRPC can retry this attempt")})
	require.NoError(t, observation.Snapshot().Err)

	ctx = handler.TagRPC(pending, tag)
	handler.HandleRPC(ctx, &stats.InPayload{
		Payload: &Ydb_Topic.StreamWriteMessage_FromServer{Status: Ydb.StatusIds_SUCCESS},
	})
	require.NoError(t, observation.Snapshot().Err)

	err := status.Error(codes.PermissionDenied, "established stream failed")
	handler.HandleRPC(ctx, &stats.End{Error: err})
	require.ErrorIs(t, observation.Snapshot().Err, err)
}

func TestRPCErrorObservation_KeepsServerStatusAfterContextCancellation(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	pending, opts := observeTestRPC(ctx, observation, method, false)
	handler := rpcCompletionStats{}
	tag := &stats.RPCTagInfo{FullMethodName: method}

	parentErr := status.FromContextError(context.Canceled).Err()
	handler.HandleRPC(handler.TagRPC(pending, tag), &stats.End{Error: parentErr})
	cancel()
	opts[0].(grpc.OnFinishCallOption).OnFinish(parentErr)

	require.ErrorIs(t, observation.Snapshot().Err, parentErr)
}

func TestRPCErrorObservation_FindsMethodDeadlineDuringRetryBackoff(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	pending, opts := observeTestRPC(t.Context(), observation, method, false)
	handler := rpcCompletionStats{}
	tag := &stats.RPCTagInfo{FullMethodName: method}

	expired, cancel := context.WithTimeout(pending, 0)
	defer cancel()
	handler.HandleRPC(handler.TagRPC(expired, tag), &stats.End{
		Error: status.Error(codes.Unavailable, "original call will retry"),
	})
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.Error(codes.DeadlineExceeded, "context deadline exceeded"))

	require.ErrorIs(t, observation.Snapshot().Err, context.DeadlineExceeded)
}

func TestRPCErrorObservation_UsesReturnedErrorWithIdenticalStatus(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	handler := rpcCompletionStats{}
	tag := &stats.RPCTagInfo{FullMethodName: method}

	// Both calls finish with the same code and description. Only the diagnostic
	// call's context was canceled when the status arrived.
	original, originalOptions, _ := observation.observeRPCCompletion(t.Context(), method, nil, false, nil)
	remoteError := status.FromContextError(context.Canceled).Err()
	handler.HandleRPC(handler.TagRPC(original, tag), &stats.End{Error: remoteError})
	originalOptions[0].(grpc.OnFinishCallOption).OnFinish(remoteError)

	diagnostic, diagnosticOptions, _ := observation.observeRPCCompletion(t.Context(), method, nil, false, nil)
	diagnostic, cancel := context.WithCancel(diagnostic)
	cancel()
	localError := status.FromContextError(context.Canceled).Err()
	handler.HandleRPC(handler.TagRPC(diagnostic, tag), &stats.End{Error: localError})
	diagnosticOptions[0].(grpc.OnFinishCallOption).OnFinish(localError)

	observation.selectCompletion(t.Context(), nil, nil, fmt.Errorf("interceptor: %w", remoteError))
	require.Same(t, remoteError, observation.Snapshot().Err)
	require.NoError(t, observation.Snapshot().ContextCause)
}

func TestRPCErrorObservation_KeepsReceiveStatusWhenLocalFinishRaces(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	observer := &RPCErrorObservation{}
	pending, opts := observeTestRPC(ctx, observer, streamWriteMethod, true)
	handler := rpcCompletionStats{}
	attempt := handler.TagRPC(pending, &stats.RPCTagInfo{FullMethodName: streamWriteMethod})
	remote := status.Error(codes.Canceled, "server cancelled the write session")
	handler.HandleRPC(attempt, &stats.End{Error: remote})
	cancel()
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(ctx.Err()).Err())
	got := observer.selected.Load().failureAtIO(remote).observed.Err
	require.ErrorIs(t, got, remote)
}

func TestRPCErrorObservation_ReportsReadyOperationBeforeTrailers(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	ctx, opts := observeTestRPC(t.Context(), observation, method, false)
	handler := rpcCompletionStats{}
	attempt := handler.TagRPC(ctx, &stats.RPCTagInfo{FullMethodName: method})
	// Cancel after a ready operation arrives, before gRPC reads the trailers.
	handler.HandleRPC(attempt, &stats.InPayload{Payload: &Ydb_Topic.DescribeTopicResponse{
		Operation: &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_UNAUTHORIZED},
	}})
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(context.Canceled).Err())

	require.True(t, xerrors.IsOperationError(observation.Snapshot().Err, Ydb.StatusIds_UNAUTHORIZED))
}

func TestRPCErrorObservation_ReportsReadyOperationWhenCancellationRacesPayload(t *testing.T) {
	observation := &RPCErrorObservation{}
	const method = "/TopicService/DescribeTopic"
	ctx, cancel := context.WithCancel(t.Context())
	pending, opts := observeTestRPC(ctx, observation, method, false)
	handler := rpcCompletionStats{}
	attempt := handler.TagRPC(pending, &stats.RPCTagInfo{FullMethodName: method})

	cancel()
	opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(context.Canceled).Err())
	handler.HandleRPC(attempt, &stats.InPayload{Payload: &Ydb_Topic.DescribeTopicResponse{
		Operation: &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_UNAUTHORIZED},
	}})

	require.True(t, xerrors.IsOperationError(observation.Snapshot().Err, Ydb.StatusIds_UNAUTHORIZED))
}

func TestRPCErrorObservation_KeepsServerStatusThroughWrappedReceive(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	o := &RPCErrorObservation{}
	pending, opts, call := o.observeRPCCompletion(ctx, streamWriteMethod, nil, true, nil)
	handler := rpcCompletionStats{}
	attempt := handler.TagRPC(pending, &stats.RPCTagInfo{FullMethodName: streamWriteMethod})
	remote := status.Error(codes.PermissionDenied, "server denied the write session")
	inner := callbackRecvStream{recv: func() error {
		handler.HandleRPC(attempt, &stats.End{Error: remote})
		cancel()
		opts[0].(grpc.OnFinishCallOption).OnFinish(status.FromContextError(ctx.Err()).Err())

		return remote
	}}
	call.opened.Store(true)
	wrapped := cancelStatusRecvStream{ClientStream: &observedClientStream{ClientStream: inner, completion: call}, ctx: ctx}
	client := o.selectStream(ctx, wrapped, nil)
	failure, err := o.receive(client, &Ydb_Topic.StreamWriteMessage_FromServer{})
	require.Equal(t, codes.Canceled, status.Code(err))
	sdkErr := xerrors.Transport(err)
	o.receiveFailure.Store(failure.withWrappedError(sdkErr))
	require.ErrorIs(t, o.SnapshotFor(sdkErr).Err, remote)
}

func TestRPCErrorObservation_RecognizesSecondaryStreamResetAfterDeadline(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()

	reset := status.New(codes.DeadlineExceeded, "stream terminated by RST_STREAM with error code: CANCEL")
	completion := &rpcCompletion{requestContext: t.Context()}
	completion.foreignContext.Store(&foreignStreamContext{ctx: elapsedDeadlineContext{ctx}, native: true})
	completion.observed.Store(&RPCError{Err: reset.Err(), transportStatus: reset})

	observed := completion.snapshotAtIO(reset.Err())
	require.ErrorIs(t, observed.Err, context.DeadlineExceeded)
	require.ErrorIs(t, observed.ContextCause, context.DeadlineExceeded)
	require.True(t, observed.MatchesTransportStatus(xerrors.Transport(reset.Err())))
}

func TestRPCErrorObservation_RecognizesMatchingLocalStatusUnderEOF(t *testing.T) {
	canceled := status.FromContextError(context.Canceled).Err()
	mixed := errors.Join(io.EOF, context.Canceled, canceled)
	failure := receiveWithoutStreamCompletion(nil, mixed)

	require.ErrorIs(t, failure.observed.Err, context.Canceled)
	require.ErrorIs(t, failure.observed.ContextCause, context.Canceled)
}

const streamWriteMethod = "/TopicService/StreamWrite"

type elapsedDeadlineContext struct {
	context.Context //nolint:containedctx
}

func (elapsedDeadlineContext) Deadline() (time.Time, bool) { return time.Unix(1, 0), true }

func observeTestRPC(
	ctx context.Context, observation *RPCErrorObservation, method string, stream bool,
) (context.Context, []grpc.CallOption) {
	ctx, opts, call := observation.observeRPCCompletion(ctx, method, nil, stream, nil)
	observation.selectCompletion(ctx, call, nil, nil)

	return ctx, opts
}

type callbackRecvStream struct {
	grpc.ClientStream

	recv func() error
}

func (s callbackRecvStream) RecvMsg(any) error { return s.recv() }

type cancelStatusRecvStream struct {
	grpc.ClientStream

	ctx context.Context //nolint:containedctx
}

func (s cancelStatusRecvStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if ctxErr := s.ctx.Err(); ctxErr != nil {
		return status.FromContextError(ctxErr).Err()
	}

	return err
}
