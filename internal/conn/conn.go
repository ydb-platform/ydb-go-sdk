package conn

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/jonboulle/clockwork"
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
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var (
	// errOperationNotReady specified error when operation is not ready
	errOperationNotReady = xerrors.Wrap(fmt.Errorf("operation is not ready yet"))

	errConnectionUnderShutdown = xerrors.Retryable(xerrors.Wrap(fmt.Errorf("connection under shutdown")))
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
		GrpcChannelShutdownTimeout() time.Duration
		GrpcDialOptions() []grpc.DialOption
	}
	grpcClientConnInterface interface {
		grpc.ClientConnInterface
		io.Closer

		GetState() connectivity.State
	}
	conn struct {
		config   connConfig
		endpoint endpoint.Endpoint
		usage    *usageTracker
		onClose  []func(*conn)

		stats struct {
			inFlight                atomic.Int64
			lastClusterAnnouncement atomic.Int64
		}

		mtx           sync.RWMutex
		state         state.State
		grpcConn      grpcClientConnInterface
		transportDone chan struct{}
		cancelDial    context.CancelFunc
		childStreams  *xcontext.CancelsGuard
		activeStreams int
		streamsDone   chan struct{}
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
			endpoint.WithLastUpdated(time.Unix(c.stats.lastClusterAnnouncement.Load(), 0)),
		)
	}

	return nil
}

func SetState(ctx context.Context, c Conn, s state.State) state.State {
	if cc, ok := c.(*conn); ok {
		return cc.setState(ctx, s)
	}

	return s
}

func (c *conn) setState(ctx context.Context, s state.State) state.State {
	c.mtx.Lock()
	previous := c.state
	if previous == s || (previous.IsClosing() && s != state.Destroyed) {
		c.mtx.Unlock()

		return previous
	}
	c.state = s
	c.mtx.Unlock()
	c.traceStateChange(ctx, previous, s)

	return s
}

func (c *conn) traceStateChange(ctx context.Context, previous, next state.State) {
	gtrace.DriverOnConnStateChange(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).traceStateChange"),
		c.Endpoint(), previous,
	)(next)
}

func (c *conn) unban(ctx context.Context) state.State {
	var newState state.State
	c.mtx.RLock()
	cc := c.grpcConn
	c.mtx.RUnlock()
	if isAvailable(cc) {
		newState = state.Online
	} else {
		newState = state.Offline
	}

	return c.setState(ctx, newState)
}

func (c *conn) Unban(ctx context.Context) {
	gtrace.DriverOnConnAllow(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).Unban"),
		c.Endpoint(), c.State(),
	)(c.unban(ctx))
}

func (c *conn) Ban(ctx context.Context) {
	c.setState(ctx, state.Banned)
}

func (c *conn) State() state.State {
	c.mtx.RLock()
	defer c.mtx.RUnlock()

	return c.state
}

func (c *conn) InFlight() int64 {
	return c.stats.inFlight.Load()
}

func (c *conn) realConn(ctx context.Context) (grpcClientConnInterface, error) {
	for {
		c.mtx.RLock()
		cc, closing, done := c.grpcConn, c.state.IsClosing(), c.transportDone
		c.mtx.RUnlock()
		if closing {
			return nil, xerrors.WithStackTrace(errConnectionUnderShutdown)
		}
		if cc != nil {
			return cc, nil
		}
		if done == nil {
			c.mtx.Lock()
			if !c.state.IsClosing() && c.grpcConn == nil && c.transportDone == nil {
				c.transportDone = make(chan struct{})
				c.mtx.Unlock()

				return c.dial(ctx)
			}
			c.mtx.Unlock()

			continue
		}

		select {
		case <-done:
		case <-ctx.Done():
			return nil, xerrors.WithStackTrace(ctx.Err())
		}
	}
}

func (c *conn) dial(ctx context.Context) (_ grpcClientConnInterface, err error) {
	dialing := true
	defer func() {
		if dialing {
			c.mtx.Lock()
			c.finishTransportLocked()
			c.mtx.Unlock()
		}
	}()
	onDone := gtrace.DriverOnConnDial(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).dial"),
		c.Endpoint(),
	)
	defer func() {
		onDone(err)
	}()

	cc, err := c.openTransport(ctx)
	c.mtx.Lock()
	previous := c.state
	if cc != nil && previous.IsClosing() {
		c.mtx.Unlock()
		_ = cc.Close()
		cc, err = nil, xerrors.WithStackTrace(errConnectionUnderShutdown)
		c.mtx.Lock()
	}
	if cc != nil {
		c.grpcConn = cc
		c.state = state.Online
	}
	c.finishTransportLocked()
	dialing = false
	c.mtx.Unlock()
	if cc != nil && previous != state.Online {
		c.traceStateChange(ctx, previous, state.Online)
	}

	return cc, err
}

func (c *conn) openTransport(ctx context.Context) (grpcClientConnInterface, error) {
	ctx, cancelDial := context.WithCancel(ctx)
	defer cancelDial()
	c.mtx.Lock()
	if c.state.IsClosing() {
		c.mtx.Unlock()

		return nil, xerrors.WithStackTrace(errConnectionUnderShutdown)
	}
	c.cancelDial = cancelDial
	c.mtx.Unlock()

	if dialTimeout := c.config.DialTimeout(); dialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = xcontext.WithTimeout(ctx, dialTimeout)
		defer cancel()
	}

	address := c.endpoint.Address()

	dialOpts := append([]grpc.DialOption{}, c.config.GrpcDialOptions()...)

	dialOpts = append(dialOpts, grpc.WithStatsHandler(statsHandler{}))

	if overrideHost := c.endpoint.OverrideHost(); overrideHost != "" {
		dialOpts = append(dialOpts, grpc.WithAuthority(overrideHost))
	}
	dialOpts = append(dialOpts, grpc.WithChainStreamInterceptor(FallbackCodecStreamInterceptor))

	//nolint:staticcheck,nolintlint
	cc, err := grpc.DialContext(ctx, address, dialOpts...)
	if err != nil {
		if xerrors.IsContextError(err) {
			return nil, xerrors.WithStackTrace(err)
		}

		return nil, xerrors.WithStackTrace(
			xerrors.Retryable(
				xerrors.Transport(err),
				xerrors.WithName(
					stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).openTransport").String(),
				),
			),
		)
	}

	return cc, nil
}

func isAvailable(raw grpcClientConnInterface) bool {
	return raw != nil && raw.GetState() == connectivity.Ready
}

func (c *conn) detachTransport() grpcClientConnInterface {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.state.IsClosing() || c.grpcConn == nil {
		return nil
	}
	cc := c.grpcConn
	c.grpcConn = nil
	c.transportDone = make(chan struct{})

	return cc
}

func (c *conn) closeDetachedTransport(ctx context.Context, cc grpcClientConnInterface) error {
	defer func() {
		c.mtx.Lock()
		previous := c.state
		if !previous.IsClosing() {
			c.state = state.Offline
		}
		c.finishTransportLocked()
		c.mtx.Unlock()
		if previous != state.Offline && !previous.IsClosing() {
			c.traceStateChange(ctx, previous, state.Offline)
		}
	}()

	return closeTransport(ctx, cc)
}

func (c *conn) finishTransportLocked() {
	c.cancelDial = nil
	close(c.transportDone)
	c.transportDone = nil
}

func closeTransport(ctx context.Context, cc grpcClientConnInterface) error {
	if cc == nil {
		return nil
	}

	err := cc.Close()
	if err == nil || !UseWrapping(ctx) {
		return err
	}

	return xerrors.WithStackTrace(err)
}

func (c *conn) Close(ctx context.Context) error {
	previous, streamsDone := c.startShutdown()
	if previous.IsClosing() {
		return nil
	}

	return c.finishShutdown(ctx, previous, streamsDone)
}

func (c *conn) startShutdown() (state.State, <-chan struct{}) {
	c.mtx.Lock()
	previous := c.state
	if previous.IsClosing() {
		c.mtx.Unlock()

		return previous, nil
	}
	c.state = state.UnderShutdown
	if c.activeStreams != 0 {
		c.streamsDone = make(chan struct{})
	}
	streamsDone, cancelDial := c.streamsDone, c.cancelDial
	c.mtx.Unlock()
	if cancelDial != nil {
		cancelDial()
	}

	return previous, streamsDone
}

func (c *conn) finishShutdown(ctx context.Context, previous state.State, streamsDone <-chan struct{}) (err error) {
	ctx, cancel := context.WithTimeout(ctx, c.config.GrpcChannelShutdownTimeout())
	defer cancel()

	if streamsDone != nil {
		select {
		case <-streamsDone:
		case <-ctx.Done():
			c.childStreams.Cancel()
		}
	}
	c.mtx.Lock()
	cc, transportDone := c.grpcConn, c.transportDone
	c.grpcConn = nil
	c.streamsDone = nil
	c.mtx.Unlock()
	if transportDone != nil {
		<-transportDone
	}

	c.traceStateChange(ctx, previous, state.UnderShutdown)
	onDone := gtrace.DriverOnConnClose(
		c.config.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).finishShutdown"),
		c.Endpoint(),
	)
	defer func() {
		c.setState(ctx, state.Destroyed)

		for _, onClose := range c.onClose {
			onClose(c)
		}

		onDone(err)
	}()

	err = closeTransport(ctx, cc)

	if !UseWrapping(ctx) {
		return err
	}

	return xerrors.WithStackTrace(xerrors.Transport(err,
		xerrors.WithAddress(c.Address()),
		xerrors.WithNodeID(c.NodeID()),
	))
}

func (c *conn) addChildStream(ctx context.Context) (context.Context, context.CancelFunc) {
	c.mtx.Lock()
	defer c.mtx.Unlock()
	if c.state.IsClosing() {
		return nil, nil
	}

	streamCtx, cancel := c.childStreams.WithCancel(ctx)
	c.activeStreams++
	active := true

	return streamCtx, func() {
		cancel()
		c.mtx.Lock()
		defer c.mtx.Unlock()
		if !active {
			return
		}
		active = false
		c.activeStreams--
		if c.activeStreams == 0 && c.streamsDone != nil {
			close(c.streamsDone)
			c.streamsDone = nil
		}
	}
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
		if xerrors.IsContextError(err) {
			return opID, issues, xerrors.WithStackTrace(err)
		}
		if ctxErr := ctx.Err(); ctxErr != nil &&
			(status.Code(err) == codes.Canceled || status.Code(err) == codes.DeadlineExceeded) {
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
	if c.State().IsClosing() {
		return xerrors.WithStackTrace(errConnectionUnderShutdown)
	}

	c.stats.inFlight.Add(1)
	defer c.stats.inFlight.Add(-1)

	stopUsage := c.startUsage()
	defer stopUsage()

	var (
		opID   string
		issues []trace.Issue
		onDone = gtrace.DriverOnConnInvoke(
			c.config.Trace(), &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*conn).Invoke"),
			c.Endpoint(), trace.Method(method),
		)
		cc grpcClientConnInterface
		md = metadata.MD{}
	)
	defer func() {
		meta.CallTrailerCallback(ctx, md)
		onDone(err, issues, opID, c.State(), md)
	}()

	cc, err = c.realConn(ctx)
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
	if c.State().IsClosing() {
		return nil, xerrors.WithStackTrace(errConnectionUnderShutdown)
	}

	c.stats.inFlight.Add(1)
	stopInFlight := sync.OnceFunc(func() { c.stats.inFlight.Add(-1) })
	defer func() {
		if finalErr != nil {
			stopInFlight()
		}
	}()

	stopUsage := c.startUsage()
	defer stopUsage()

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

	ctx, traceID, err := meta.TraceID(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	ctx, sentMark := markContext(meta.WithTraceID(ctx, traceID))

	grpcCtx, cancel := c.addChildStream(ctx)
	if cancel == nil {
		return nil, xerrors.WithStackTrace(errConnectionUnderShutdown)
	}
	defer func() {
		if finalErr != nil {
			cancel()
		}
	}()

	cc, err := c.realConn(grpcCtx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	s := &grpcClientStream{
		parentConn: c,
		requestCtx: ctx,
		grpcCancel: cancel,
		wrapping:   useWrapping,
		traceID:    traceID,
		sentMark:   sentMark,
	}

	s.stream, err = cc.NewStream(grpcCtx, desc, method, append(opts, grpc.OnFinish(func(err error) {
		stopInFlight()
		s.finish(err)
	}))...)
	if err != nil {
		if xerrors.IsContextError(err) {
			return nil, xerrors.WithStackTrace(err)
		}

		if !useWrapping {
			return nil, err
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

type option func(c *conn)

func withOnClose(onClose func(*conn)) option {
	return func(c *conn) {
		if onClose != nil {
			c.onClose = append(c.onClose, onClose)
		}
	}
}

func withUsageTracker(clock clockwork.Clock, enabled bool) option {
	return func(c *conn) {
		if enabled {
			c.usage = newUsageTracker(clock)
		}
	}
}

func newConn(e endpoint.Endpoint, config connConfig, opts ...option) *conn {
	c := &conn{
		endpoint:     e,
		config:       config,
		state:        state.Created,
		childStreams: xcontext.NewCancelsGuard(),
	}

	c.stats.lastClusterAnnouncement.Store(time.Now().Unix())

	for _, opt := range opts {
		if opt != nil {
			opt(c)
		}
	}

	return c
}

var _ stats.Handler = statsHandler{}

type statsHandler struct{}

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

func (statsHandler) HandleConn(context.Context, stats.ConnStats) {}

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
