package conn

import (
	"context"
	"fmt"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/stats"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/operation"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var errOperationNotReady = xerrors.Wrap(fmt.Errorf("operation is not ready yet"))

// Conn adapts a pooled gRPC channel for an endpoint's RPCs.
type Conn struct {
	// InFlight counts RPC reservations across all balancers sharing this channel.
	InFlight *atomic.Int64

	value    *connValue
	endpoint endpoint.Endpoint
	trace    *trace.Driver
}

func (c *Conn) Address() string {
	return c.endpoint.Address()
}

func (c *Conn) NodeID() uint32 {
	if c != nil {
		return c.endpoint.NodeID()
	}

	return 0
}

func (c *Conn) Endpoint() endpoint.Endpoint {
	if c != nil {
		return c.endpoint
	}

	return nil
}

func (c *Conn) State() state.State {
	cc := c.value.existingChannel()
	if cc == nil {
		if !c.inPool() {
			return state.Destroyed
		}

		return state.Offline
	}

	switch cc.GetState() {
	case connectivity.Ready:
		return state.Online
	case connectivity.Shutdown:
		return state.Destroyed
	default:
		return state.Offline
	}
}

func (c *Conn) acquireRPCChannel(
	ctx context.Context, operationName string, opts ...grpc.CallOption,
) (*grpc.ClientConn, error) {
	cc, err := c.getOrCreateChannel()
	if err == nil {
		return cc, nil
	}
	if !xerrors.Is(err, errPoolEntryReleased) {
		Ban(ctx, err)

		return nil, finishBeforeRPC(ctx, opts, err)
	}

	err = finishBeforeRPC(ctx, opts, status.Error(codes.Canceled, "gRPC channel is closed"))
	if !UseWrapping(ctx) || xerrors.IsContextError(err) {
		return nil, err
	}

	_, traceID, traceErr := meta.TraceID(ctx)
	if traceErr != nil {
		return nil, xerrors.WithStackTrace(traceErr)
	}

	return nil, beforeSendError(err, nil, traceID, operationName)
}

// The call never reaches gRPC, so run its per-call callbacks here.
func finishBeforeRPC(ctx context.Context, opts []grpc.CallOption, err error) error {
	if ctxErr := ctx.Err(); ctxErr != nil {
		err = status.FromContextError(ctxErr).Err()
	}
	for _, opt := range opts {
		if finish, ok := opt.(grpc.OnFinishCallOption); ok {
			finish.OnFinish(err)
		}
	}
	// An OnFinish callback may itself cancel the context.
	if ctxErr := ctx.Err(); ctxErr != nil && UseWrapping(ctx) {
		return xerrors.WithStackTrace(ctxErr)
	}

	return err
}

func beforeSendError(err, ctxErr error, traceID, operationName string) error {
	err = xerrors.Join(ctxErr, xerrors.Transport(err, xerrors.WithTraceID(traceID)))
	if !xerrors.IsNonRetryableTransportError(err) {
		err = xerrors.Retryable(err, xerrors.WithName(operationName))
	}

	return xerrors.WithStackTrace(err)
}

func replyWrapper(reply any) (opID string, issues []trace.Issue) {
	switch t := reply.(type) {
	case operation.Response:
		opID = t.GetOperation().GetId()
		for _, issue := range t.GetOperation().GetIssues() {
			issues = append(issues, issue)
		}
	case operation.Status:
		for _, issue := range t.GetIssues() {
			issues = append(issues, issue)
		}
	}

	return opID, issues
}

func rpcContextError(ctx context.Context, err error) error {
	if xerrors.IsContextError(err) {
		return err
	}
	if ctxErr := ctx.Err(); ctxErr != nil &&
		(status.Code(err) == codes.Canceled || status.Code(err) == codes.DeadlineExceeded) {
		return ctxErr
	}

	return nil
}

//nolint:funlen
func invoke(
	ctx context.Context,
	method string,
	req, reply any,
	cc grpc.ClientConnInterface,
	address string,
	nodeID uint32,
	opts ...grpc.CallOption,
) (
	opID string,
	issues []trace.Issue,
	_ error,
) {
	useWrapping := UseWrapping(ctx)

	ctx, traceID, err := meta.TraceID(ctx)
	if err != nil {
		return opID, issues, xerrors.WithStackTrace(err)
	}

	ctx, sentMark := markContext(ctx)

	observation := claimRPCObservation(ctx, opts, method, cc, reply)
	err = cc.Invoke(ctx, method, req, reply, opts...)
	if observation != nil {
		observation.selectCompletion(ctx, nil, reply, err)
	}
	if err != nil {
		if ctxErr := rpcContextError(ctx, err); ctxErr != nil {
			return opID, issues, xerrors.WithStackTrace(ctxErr)
		}

		if !useWrapping {
			return opID, issues, err
		}

		if sentMark.canRetry() {
			return opID, issues, beforeSendError(err, nil, traceID, "Invoke")
		}

		return opID, issues, xerrors.WithStackTrace(xerrors.Transport(err,
			xerrors.WithAddress(address),
			xerrors.WithNodeID(nodeID),
			xerrors.WithTraceID(traceID),
		))
	}

	opID, issues = replyWrapper(reply)

	if !useWrapping {
		return opID, issues, nil
	}

	var opStatus operation.Status
	switch t := reply.(type) {
	case operation.Response:
		op := t.GetOperation()
		if !op.GetReady() {
			return opID, issues, xerrors.WithStackTrace(errOperationNotReady)
		}
		opStatus = op
	case operation.Status:
		opStatus = t
	default:
		return opID, issues, nil
	}

	if opStatus.GetStatus() != Ydb.StatusIds_SUCCESS {
		return opID, issues, xerrors.WithStackTrace(
			xerrors.Operation(
				xerrors.FromOperation(opStatus),
				xerrors.WithAddress(address),
				xerrors.WithNodeID(nodeID),
				xerrors.WithTraceID(traceID),
			),
		)
	}

	return opID, issues, nil
}

func (c *Conn) Invoke(
	ctx context.Context,
	method string,
	req any,
	res any,
	opts ...grpc.CallOption,
) (err error) {
	var (
		opID   string
		issues []trace.Issue
		onDone = gtrace.DriverOnConnInvoke(
			c.trace, &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*Conn).Invoke"),
			c.Endpoint(), trace.Method(method),
		)
		md = metadata.MD{}
	)
	defer func() {
		meta.CallTrailerCallback(ctx, md)
		onDone(err, issues, opID, c.State(), md)
	}()

	cc, err := c.acquireRPCChannel(ctx, "Invoke", opts...)
	if err != nil {
		if ctxErr := rpcContextError(ctx, err); ctxErr != nil {
			return xerrors.WithStackTrace(ctxErr)
		}

		return err
	}

	opID, issues, err = invoke(
		ctx,
		method,
		req,
		res,
		cc,
		c.Address(),
		c.NodeID(),
		append(opts, grpc.Trailer(&md))...,
	)

	return err
}

func (c *Conn) NewStream(
	ctx context.Context,
	desc *grpc.StreamDesc,
	method string,
	opts ...grpc.CallOption,
) (_ grpc.ClientStream, finalErr error) {
	var (
		onDone = gtrace.DriverOnConnNewStream(
			c.trace, &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*Conn).NewStream"),
			c.Endpoint(), trace.Method(method),
		)
		useWrapping = UseWrapping(ctx)
	)

	defer func() {
		onDone(finalErr, c.State())
	}()

	ctx, traceID, err := meta.TraceID(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	ctx, sentMark := markContext(ctx)
	s := &grpcClientStream{
		parentConn: c,
		requestCtx: ctx,
		wrapping:   useWrapping,
		traceID:    traceID,
		sentMark:   sentMark,
	}

	opts = append(opts, grpc.OnFinish(s.finish))
	cc, err := c.acquireRPCChannel(ctx, "NewStream", opts...)
	if err != nil {
		return nil, err
	}

	s.observer = claimRPCObservation(ctx, opts, method, cc, nil)
	err = s.open(ctx, cc, desc, method, opts...)
	if err != nil {
		if !useWrapping {
			return nil, err
		}

		if ctxErr := rpcContextError(ctx, err); ctxErr != nil {
			return nil, xerrors.WithStackTrace(ctxErr)
		}

		if sentMark.canRetry() {
			return nil, beforeSendError(err, nil, traceID, "NewStream")
		}

		return nil, xerrors.WithStackTrace(xerrors.Transport(err,
			xerrors.WithAddress(c.Address()),
			xerrors.WithTraceID(traceID),
		))
	}

	return s, nil
}

var _ stats.Handler = statsHandler{}

type statsHandler struct {
	endpoint endpoint.Endpoint
	trace    *trace.Driver
}

func (statsHandler) TagRPC(ctx context.Context, _ *stats.RPCTagInfo) context.Context {
	return ctx
}

func (statsHandler) HandleRPC(ctx context.Context, rpcStats stats.RPCStats) {
	switch rpcStats.(type) {
	case *stats.Begin, *stats.End:
	default:
		getContextMark(ctx).markDirty()
	}
}

func (statsHandler) TagConn(ctx context.Context, _ *stats.ConnTagInfo) context.Context {
	return ctx
}

func (h statsHandler) HandleConn(ctx context.Context, event stats.ConnStats) {
	var previous, next state.State
	switch event.(type) {
	case *stats.ConnBegin:
		previous, next = state.Created, state.Online
	case *stats.ConnEnd:
		previous, next = state.Online, state.Destroyed
	default:
		return
	}

	gtrace.DriverOnConnStateChange(
		h.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.statsHandler.HandleConn"),
		h.endpoint, previous,
	)(next)
}

type ctxHandleRPCKey struct{}

var rpcKey = ctxHandleRPCKey{}

func markContext(ctx context.Context) (context.Context, *modificationMark) {
	mark := &modificationMark{}

	return context.WithValue(ctx, rpcKey, mark), mark
}

func getContextMark(ctx context.Context) *modificationMark {
	v := ctx.Value(rpcKey)
	if v == nil {
		return &modificationMark{}
	}

	val, ok := v.(*modificationMark)
	if !ok {
		panic(fmt.Sprintf("unsupported type conversion from %T to *modificationMark", val))
	}

	return val
}

type modificationMark struct {
	dirty atomic.Bool
}

func (m *modificationMark) canRetry() bool {
	return !m.dirty.Load()
}

func (m *modificationMark) markDirty() {
	m.dirty.Store(true)
}
