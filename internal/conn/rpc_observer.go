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
	Err error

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

type rpcCompletion struct {
	observed atomic.Pointer[RPCError]
	attempt  atomic.Pointer[rpcAttemptEnd]
}

type rpcAttemptEnd struct {
	status            *status.Status
	contextErr        error
	currentContextErr func() error
}

func (c *rpcCompletion) contextError(ctx context.Context, finalStatus *status.Status) error {
	attempt := c.attempt.Load()
	if attempt == nil {
		return ctx.Err()
	}
	// A canceled retry backoff can return the same code and description
	// as an earlier server attempt. Match the actual status instance.
	if attempt.status == finalStatus {
		return attempt.contextErr
	}
	// A gRPC method deadline can expire during retry backoff without another stats.End event.
	if ctxErr := ctx.Err(); ctxErr != nil {
		return ctxErr
	}

	return attempt.currentContextErr()
}

func observeRPCCompletion(ctx context.Context, opts []grpc.CallOption) (context.Context, []grpc.CallOption) {
	observation := rpcObservation(opts)
	if observation == nil {
		if inherited, _ := ctx.Value(rpcCompletionKey{}).(*rpcCompletion); inherited != nil {
			// A callback can start a different RPC with the same context.
			ctx = context.WithValue(ctx, rpcCompletionKey{}, (*rpcCompletion)(nil))
		}

		return ctx, opts
	}

	completion := &rpcCompletion{}
	observation.latest.Store(completion)
	finish := grpc.OnFinish(func(err error) {
		if err == nil {
			return
		}
		observed := RPCError{Err: err}
		if finalStatus, ok := status.FromError(err); ok {
			observed.transportStatus = finalStatus
			if ctxErr := completion.contextError(ctx, finalStatus); ctxErr != nil &&
				status.FromContextError(ctxErr).Code() == finalStatus.Code() {
				observed.Err = ctxErr
			}
		}
		completion.observed.CompareAndSwap(nil, &observed)
	})

	// gRPC has merged channel defaults and per-call options by this point.
	return context.WithValue(ctx, rpcCompletionKey{}, completion), slices.Concat([]grpc.CallOption{finish}, opts)
}

func observeUnaryRPC(
	ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
	opts ...grpc.CallOption,
) error {
	ctx, opts = observeRPCCompletion(ctx, opts)

	return invoke(ctx, method, req, reply, cc, opts...)
}

func observeStreamingRPC(
	ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	ctx, opts = observeRPCCompletion(ctx, opts)

	return streamer(ctx, desc, cc, method, opts...)
}

type rpcCompletionStats struct{}

func (rpcCompletionStats) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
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
		completion.attempt.Store(&rpcAttemptEnd{
			status: attemptStatus, contextErr: ctx.Err(), currentContextErr: ctx.Err,
		})
	case *stats.InPayload:
		result, ok := event.Payload.(operation.Status)
		if !ok {
			return
		}
		if code := result.GetStatus(); code != Ydb.StatusIds_SUCCESS {
			completion.observed.CompareAndSwap(nil, &RPCError{Err: xerrors.Operation(xerrors.WithStatusCode(code))})
		}
	}
}
