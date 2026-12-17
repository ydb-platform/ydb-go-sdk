package conn

import (
	"context"
	"errors"
	"slices"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/stats"
)

type rpcErrorObserver struct {
	grpc.EmptyCallOption

	notify func(error)
}

// ObserveRPCError reports failures observed by the SDK for this RPC.
func ObserveRPCError(notify func(error)) grpc.CallOption {
	return rpcErrorObserver{notify: notify}
}

func rpcErrorCallback(opts []grpc.CallOption) func(error) {
	for _, opt := range opts {
		if observer, ok := opt.(rpcErrorObserver); ok {
			return observer.notify
		}
	}

	return nil
}

type rpcCompletionKey struct{}

type rpcCompletion struct {
	done         <-chan struct{}
	beforeCancel atomic.Pointer[error]
}

func observeRPCCompletion(ctx context.Context, opts []grpc.CallOption) (context.Context, []grpc.CallOption) {
	callback := rpcErrorCallback(opts)
	if callback == nil {
		if inherited, _ := ctx.Value(rpcCompletionKey{}).(*rpcCompletion); inherited != nil {
			// A callback can start a different RPC with the same context.
			ctx = context.WithValue(ctx, rpcCompletionKey{}, (*rpcCompletion)(nil))
		}

		return ctx, opts
	}

	completion := &rpcCompletion{done: ctx.Done()}
	finish := grpc.OnFinish(func(err error) {
		if err == nil {
			return
		}
		early := completion.beforeCancel.Load()
		if ctx.Err() == nil || (early != nil && errors.Is(*early, err)) {
			callback(err)
		}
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
	end, ok := event.(*stats.End)
	if !ok {
		return
	}
	completion, _ := ctx.Value(rpcCompletionKey{}).(*rpcCompletion)
	if completion == nil {
		return
	}

	// Record timing before user stats handlers run. OnFinish checks that this
	// status belongs to the final RPC, since gRPC can finish attempts during a retry.
	select {
	case <-completion.done:
		completion.beforeCancel.Store(nil)
	default:
		err := end.Error
		completion.beforeCancel.Store(&err)
	}
}
