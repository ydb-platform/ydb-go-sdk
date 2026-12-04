package conn

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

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

var (
	// errOperationNotReady specified error when operation is not ready
	errOperationNotReady = xerrors.Wrap(fmt.Errorf("operation is not ready yet"))

	// errClosedConnection specified error when connection are closed early
	errClosedConnection = xerrors.Wrap(fmt.Errorf("connection closed early"))
)

type Conn interface {
	grpc.ClientConnInterface

	Endpoint() endpoint.Endpoint
	State() state.State
	InFlight() int64
	Unban(ctx context.Context)
	Ban(ctx context.Context)
}

type (
	connConfig interface {
		Trace() *trace.Driver
		DialTimeout() time.Duration
		GrpcDialOptions() []grpc.DialOption
	}
	grpcClientConnInterface interface {
		grpc.ClientConnInterface
		io.Closer

		GetState() connectivity.State
	}
	conn struct {
		config                  connConfig // ro access
		grpcConn                grpcClientConnInterface
		dialMu                  sync.Mutex
		lifetime                context.Context //nolint:containedctx
		cancel                  context.CancelFunc
		endpoint                endpoint.Endpoint // ro access
		mu                      sync.Mutex
		state                   state.State
		transports              int
		inFlight                atomic.Int64
		lastClusterAnnouncement atomic.Int64
	}
)

func (c *conn) Address() string {
	return c.endpoint.Address()
}

func (c *conn) NodeID() uint32 {
	if c != nil {
		return c.endpoint.NodeID()
	}

	return 0
}

func (c *conn) Endpoint() endpoint.Endpoint {
	if c != nil {
		return c.endpoint.Copy(
			endpoint.WithLastUpdated(time.Unix(c.lastClusterAnnouncement.Load(), 0)),
		)
	}

	return nil
}

func SetState(ctx context.Context, c Conn, s state.State) state.State {
	if cc, ok := c.(*conn); ok {
		cc.setState(ctx, s)
	}

	return s
}

func (c *conn) setState(ctx context.Context, s state.State) bool {
	return c.updateState(ctx, func() { c.state = s })
}

func (c *conn) updateState(ctx context.Context, update func()) bool {
	c.mu.Lock()
	previous := c.stateLocked()
	if previous == state.Destroyed {
		c.mu.Unlock()

		return false
	}
	update()
	next := c.stateLocked()
	c.mu.Unlock()

	if previous == next {
		return false
	}

	gtrace.DriverOnConnStateChange(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).updateState"),
		c.Endpoint(), previous,
	)(next)

	return true
}

func (c *conn) Unban(ctx context.Context) {
	onDone := gtrace.DriverOnConnAllow(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).Unban"),
		c.Endpoint(), c.State(),
	)
	c.setState(ctx, state.Offline)
	onDone(c.State())
}

func (c *conn) Ban(ctx context.Context) {
	c.setState(ctx, state.Banned)
}

func (c *conn) State() state.State {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.stateLocked()
}

func (c *conn) stateLocked() state.State {
	if c.state == state.Offline && c.transports > 0 {
		return state.Online
	}

	return c.state
}

func (c *conn) InFlight() int64 {
	return c.inFlight.Load()
}

func (c *conn) withLifetime(ctx context.Context) (context.Context, context.CancelFunc) {
	ctx, cancel := context.WithCancel(ctx)
	stop := context.AfterFunc(c.lifetime, cancel)

	return ctx, func() {
		stop()
		cancel()
	}
}

func (c *conn) realConn(ctx context.Context) (grpcClientConnInterface, error) {
	c.dialMu.Lock()
	defer c.dialMu.Unlock()

	if c.isClosed() {
		return nil, errClosedConnection
	}
	if c.grpcConn != nil {
		return c.grpcConn, nil
	}

	ctx, cancel := c.withLifetime(ctx)
	defer cancel()
	if timeout := c.config.DialTimeout(); timeout > 0 {
		var cancelTimeout context.CancelFunc
		ctx, cancelTimeout = context.WithTimeout(ctx, timeout)
		defer cancelTimeout()
	}

	dialOpts := append([]grpc.DialOption{}, c.config.GrpcDialOptions()...)
	dialOpts = append(dialOpts, grpc.WithStatsHandler(statsHandler{conn: c}))

	if overrideHost := c.endpoint.OverrideHost(); overrideHost != "" {
		dialOpts = append(dialOpts, grpc.WithAuthority(overrideHost))
	}
	dialOpts = append(dialOpts, grpc.WithChainStreamInterceptor(FallbackCodecStreamInterceptor))

	//nolint:staticcheck,nolintlint
	cc, err := grpc.DialContext(ctx, c.endpoint.Address(), dialOpts...)
	if err != nil {
		if xerrors.IsContextError(err) {
			return nil, err
		}

		return nil, xerrors.WithStackTrace(
			xerrors.Retryable(
				xerrors.Transport(err),
				xerrors.WithName(
					stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).realConn").String(),
				),
			),
		)
	}

	c.grpcConn = cc

	return cc, nil
}

func (c *conn) isClosed() bool {
	return c.State() == state.Destroyed
}

func (c *conn) Close(ctx context.Context) (err error) {
	if !c.setState(ctx, state.Destroyed) {
		return nil
	}

	if c.cancel != nil {
		c.cancel()
	}

	onDone := gtrace.DriverOnConnClose(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).Close"),
		c.Endpoint(),
	)
	defer func() { onDone(err) }()

	c.dialMu.Lock()
	cc := c.grpcConn
	c.dialMu.Unlock()
	if cc == nil {
		return nil
	}
	err = cc.Close()

	if !UseWrapping(ctx) {
		return err
	}

	return xerrors.WithStackTrace(xerrors.Transport(err,
		xerrors.WithAddress(c.Address()),
		xerrors.WithNodeID(c.NodeID()),
	))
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

	ctx, sentMark := markContext(meta.WithTraceID(ctx, traceID))

	err = cc.Invoke(ctx, method, req, reply, opts...)
	if err != nil {
		if ctxErr := rpcContextError(ctx, err); ctxErr != nil {
			return opID, issues, xerrors.WithStackTrace(ctxErr)
		}

		if !useWrapping {
			return opID, issues, err
		}

		if sentMark.canRetry() {
			return opID, issues, xerrors.WithStackTrace(xerrors.Retryable(
				xerrors.Transport(err,
					xerrors.WithTraceID(traceID),
				),
				xerrors.WithName("Invoke"),
			))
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

	switch t := reply.(type) {
	case operation.Response:
		switch {
		case !t.GetOperation().GetReady():
			return opID, issues, xerrors.WithStackTrace(errOperationNotReady)

		case t.GetOperation().GetStatus() != Ydb.StatusIds_SUCCESS:
			return opID, issues, xerrors.WithStackTrace(
				xerrors.Operation(
					xerrors.FromOperation(t.GetOperation()),
					xerrors.WithAddress(address),
					xerrors.WithNodeID(nodeID),
					xerrors.WithTraceID(traceID),
				),
			)
		}
	case operation.Status:
		if t.GetStatus() != Ydb.StatusIds_SUCCESS {
			return opID, issues, xerrors.WithStackTrace(
				xerrors.Operation(
					xerrors.FromOperation(t),
					xerrors.WithAddress(address),
					xerrors.WithNodeID(nodeID),
					xerrors.WithTraceID(traceID),
				),
			)
		}
	}

	return opID, issues, nil
}

func (c *conn) Invoke(
	ctx context.Context,
	method string,
	req any,
	res any,
	opts ...grpc.CallOption,
) (err error) {
	c.inFlight.Add(1)
	defer c.inFlight.Add(-1)

	var (
		opID   string
		issues []trace.Issue
		onDone = gtrace.DriverOnConnInvoke(
			c.config.Trace(), &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).Invoke"),
			c.Endpoint(), trace.Method(method),
		)
		md = metadata.MD{}
	)
	defer func() {
		meta.CallTrailerCallback(ctx, md)
		onDone(err, issues, opID, c.State(), md)
	}()

	cc, err := c.realConn(ctx)
	if err != nil {
		return xerrors.WithStackTrace(err)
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

//nolint:funlen
func (c *conn) NewStream(
	ctx context.Context,
	desc *grpc.StreamDesc,
	method string,
	opts ...grpc.CallOption,
) (_ grpc.ClientStream, finalErr error) {
	c.inFlight.Add(1)
	stopInFlight := sync.OnceFunc(func() { c.inFlight.Add(-1) })
	defer func() {
		if finalErr != nil {
			stopInFlight()
		}
	}()

	var (
		onDone = gtrace.DriverOnConnNewStream(
			c.config.Trace(), &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).NewStream"),
			c.Endpoint(), trace.Method(method),
		)
		useWrapping = UseWrapping(ctx)
	)

	defer func() {
		onDone(finalErr, c.State())
	}()

	cc, err := c.realConn(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	ctx, traceID, err := meta.TraceID(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	ctx, sentMark := markContext(meta.WithTraceID(ctx, traceID))

	s := &grpcClientStream{
		parentConn: c,
		requestCtx: ctx,
		wrapping:   useWrapping,
		traceID:    traceID,
		sentMark:   sentMark,
	}

	streamCtx, cancel := c.withLifetime(ctx)

	s.stream, err = cc.NewStream(streamCtx, desc, method, append(opts, grpc.OnFinish(func(err error) {
		cancel()
		stopInFlight()
		s.finish(err)
	}))...)
	if err != nil {
		cancel()
		if !useWrapping {
			return nil, err
		}

		if ctxErr := rpcContextError(ctx, err); ctxErr != nil {
			return nil, xerrors.WithStackTrace(ctxErr)
		}

		if sentMark.canRetry() {
			return nil, xerrors.WithStackTrace(xerrors.Retryable(
				xerrors.Transport(err,
					xerrors.WithTraceID(traceID),
				),
				xerrors.WithName("NewStream"),
			))
		}

		return nil, xerrors.WithStackTrace(xerrors.Transport(err,
			xerrors.WithAddress(c.Address()),
			xerrors.WithTraceID(traceID),
		))
	}

	return s, nil
}

func newConn(e endpoint.Endpoint, config connConfig) *conn {
	c := &conn{endpoint: e, config: config, state: state.Created}
	c.lifetime, c.cancel = context.WithCancel(context.Background())
	c.lastClusterAnnouncement.Store(time.Now().Unix())

	return c
}

var _ stats.Handler = statsHandler{}

type statsHandler struct{ conn *conn }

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
	c := h.conn
	c.updateState(ctx, func() {
		switch event.(type) {
		case *stats.ConnBegin:
			c.transports++
		case *stats.ConnEnd:
			c.transports--
		}
		if c.state == state.Created {
			c.state = state.Offline
		}
	})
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
