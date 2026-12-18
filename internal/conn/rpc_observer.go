package conn

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/operation"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

// RPCErrorObservation records the failure of the latest gRPC invocation of a call.
type RPCErrorObservation struct {
	grpc.EmptyCallOption

	latest atomic.Pointer[rpcCompletion]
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
	return e.transportStatus != nil && errors.Is(err, e.transportStatus.Err())
}

// Snapshot returns the operation, transport, or local context error observed so far.
func (o *RPCErrorObservation) Snapshot() RPCError {
	if call := o.latest.Load(); call != nil {
		if err := call.observed.Load(); err != nil {
			return *err
		}
	}

	return RPCError{}
}

func rpcObservation(opts []grpc.CallOption) *RPCErrorObservation {
	for _, opt := range opts {
		if observer, ok := opt.(*RPCErrorObservation); ok {
			return observer
		}
	}

	return nil
}

type rpcCompletionKey struct{}

type pendingRPCCompletion struct {
	method     string
	completion *rpcCompletion
}

type rpcCompletion struct {
	stream          bool
	receivedPayload atomic.Bool
	observed        atomic.Pointer[RPCError]
	attempt         atomic.Pointer[rpcAttemptEnd]
}

type rpcAttemptEnd struct {
	previous            *rpcAttemptEnd
	status              *status.Status
	contextErr          error
	contextCause        error
	currentContextError func() (err, cause error)
}

func (c *rpcCompletion) contextError(ctx context.Context, finalStatus *status.Status) (err, cause error) {
	latest := c.attempt.Load()
	// A canceled retry backoff can return the same code and description
	// as an earlier server attempt. Match the actual status instance even if
	// a callback has since made another call to the same method.
	for attempt := latest; attempt != nil; attempt = attempt.previous {
		if attempt.status == finalStatus {
			return attempt.contextErr, attempt.contextCause
		}
	}
	// A gRPC method deadline can expire during retry backoff without another stats.End event.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr, context.Cause(ctx)
	}
	for attempt := latest; attempt != nil; attempt = attempt.previous {
		if ctxErr, cause := attempt.currentContextError(); ctxErr != nil &&
			status.FromContextError(ctxErr).Code() == finalStatus.Code() {
			return ctxErr, cause
		}
	}

	return nil, nil
}

func observeRPCCompletion(
	ctx context.Context, method string, opts []grpc.CallOption, stream bool,
) (context.Context, []grpc.CallOption) {
	observation := rpcObservation(opts)
	if observation == nil {
		return ctx, opts
	}

	completion := &rpcCompletion{stream: stream}
	observation.latest.Store(completion)
	finish := grpc.OnFinish(func(err error) {
		observed := completion.observedError(ctx, err)
		if stream {
			completion.observed.CompareAndSwap(nil, observed)
		} else {
			// A unary interceptor can sequentially invoke the same RPC with these options.
			completion.observed.Store(observed)
		}
	})

	return context.WithValue(ctx, rpcCompletionKey{}, pendingRPCCompletion{method, completion}),
		slices.Concat([]grpc.CallOption{finish}, opts)
}

func (c *rpcCompletion) observedError(ctx context.Context, err error) *RPCError {
	if err == nil {
		return nil
	}
	observed := RPCError{Err: err}
	if finalStatus, ok := status.FromError(err); ok {
		observed.transportStatus = finalStatus
		if ctxErr, cause := c.contextError(ctx, finalStatus); ctxErr != nil &&
			status.FromContextError(ctxErr).Code() == finalStatus.Code() {
			observed.Err = ctxErr
			observed.ContextCause = cause
		}
	}

	return &observed
}

func observeStreamingRPC(
	ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	// gRPC has merged channel defaults and per-call options by this point.
	ctx, opts = observeRPCCompletion(ctx, method, opts, true)

	return streamer(ctx, desc, cc, method, opts...)
}

type rpcCompletionStats struct{}

func (rpcCompletionStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	switch pending := ctx.Value(rpcCompletionKey{}).(type) {
	case nil:
		return ctx
	case pendingRPCCompletion:
		if pending.method == info.FullMethodName {
			return context.WithValue(ctx, rpcCompletionKey{}, pending.completion)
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
	completion, _ := ctx.Value(rpcCompletionKey{}).(*rpcCompletion)
	if completion == nil {
		return
	}

	switch event := event.(type) {
	case *stats.End:
		// Record timing and the actual RPC context before user stats handlers run.
		attemptStatus, _ := status.FromError(event.Error)
		end := &rpcAttemptEnd{
			status:       attemptStatus,
			contextErr:   ctx.Err(),
			contextCause: context.Cause(ctx),
			currentContextError: func() (err, cause error) {
				return ctx.Err(), context.Cause(ctx)
			},
		}
		for {
			end.previous = completion.attempt.Load()
			if completion.attempt.CompareAndSwap(end.previous, end) {
				break
			}
		}
		if completion.receivedPayload.Load() {
			// A response commits the gRPC attempt. Publish its status before user callbacks.
			completion.observed.CompareAndSwap(nil, completion.observedError(ctx, event.Error))
		}
	case *stats.InPayload:
		if !completion.stream {
			return
		}
		completion.receivedPayload.Store(true)
		result, ok := event.Payload.(operation.Status)
		if !ok {
			return
		}
		if code := result.GetStatus(); code != Ydb.StatusIds_SUCCESS {
			completion.observed.CompareAndSwap(nil, &RPCError{Err: xerrors.Operation(xerrors.WithStatusCode(code))})
		}
	}
}
