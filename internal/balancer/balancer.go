package balancer

import (
	"context"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"

	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/credentials"
	internalDiscovery "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/repeater"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xresolver"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xslices"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var ErrNoEndpoints = xerrors.Wrap(xerrors.Retryable(fmt.Errorf("no endpoints"), xerrors.WithBackoff(backoff.TypeSlow)))

var (
	errBalancerClosed            = xerrors.Wrap(fmt.Errorf("internal ydb sdk balancer closed"))
	errPeriodicDiscoveryDisabled = xerrors.Wrap(fmt.Errorf(
		"periodic discovery must be enabled for non-single-connection balancer",
	))
)

type streamWrapper struct {
	grpc.ClientStream

	onErr func(error)
}

func (s *streamWrapper) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	s.onErr(err)

	return err
}

func (s *streamWrapper) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	s.onErr(err)

	return err
}

type Balancer struct {
	driverConfig      *config.Config
	policy            policy.Policy
	discoveryConfig   *discoveryConfig.Config
	pool              *conn.Pool
	discoveryRepeater repeater.Repeater

	address string
	cc      atomic.Pointer[grpc.ClientConn]

	discover        func(context.Context, *grpc.ClientConn) (endpoints []endpoint.Endpoint, location string, err error)
	localDCDetector func(ctx context.Context, endpoints []endpoint.Endpoint) (string, error)

	connectionsState atomic.Pointer[connectionsState]
	random           xrand.Rand
	lastDiscovered   []endpoint.Endpoint

	closeMu sync.Mutex
	closed  bool
}

func (b *Balancer) clusterDiscovery(ctx context.Context) (err error) {
	return retry.Retry(
		repeater.WithEvent(ctx, repeater.EventInit),
		func(childCtx context.Context) (err error) {
			if err = b.clusterDiscoveryAttemptWithDial(childCtx); err != nil {
				if credentials.IsAccessError(err) {
					return credentials.AccessError("cluster discovery failed", err,
						credentials.WithEndpoint(b.driverConfig.Endpoint()),
						credentials.WithDatabase(b.driverConfig.Database()),
						credentials.WithCredentials(b.driverConfig.Credentials()),
					)
				}
				// if got err but parent context is not done - mark error as retryable
				if ctx.Err() == nil && xerrors.IsTimeoutError(err) {
					return xerrors.WithStackTrace(xerrors.Retryable(err))
				}

				return xerrors.WithStackTrace(err)
			}

			return nil
		},
		retry.WithIdempotent(true),
		retry.WithTrace(b.driverConfig.TraceRetry()),
		retry.WithBudget(b.driverConfig.RetryBudget()),
	)
}

// discoveryConn returns connection to database endpoint for discovery call
func (b *Balancer) discoveryConn(ctx context.Context) (*grpc.ClientConn, error) {
	if cc := b.cc.Load(); cc != nil {
		if cc.GetState() == connectivity.Ready {
			return cc, nil
		}

		if b.cc.CompareAndSwap(cc, nil) {
			cc.Close()
		}
	}

	if dialTimeout := b.driverConfig.DialTimeout(); dialTimeout > 0 {
		var cancel context.CancelFunc
		ctx, cancel = xcontext.WithTimeout(ctx, dialTimeout)
		defer cancel()
	}

	//nolint:staticcheck,nolintlint
	cc, err := grpc.DialContext(ctx, b.address,
		append(
			b.driverConfig.GrpcDialOptions(),
			grpc.WithResolvers(
				xresolver.New("ydb", b.driverConfig.Trace()),
			),
			grpc.WithBlock(), //nolint:staticcheck,nolintlint
		)...,
	)
	if err != nil {
		return nil, xerrors.WithStackTrace(
			fmt.Errorf("failed to dial %q: %w", b.driverConfig.Endpoint(), err),
		)
	}

	if err := b.tryStoreDiscoveryConn(cc); err != nil {
		_ = cc.Close()

		return nil, xerrors.WithStackTrace(err)
	}

	return cc, nil
}

func (b *Balancer) tryStoreDiscoveryConn(cc *grpc.ClientConn) error {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	if b.closed {
		return xerrors.WithStackTrace(errBalancerClosed)
	}

	b.cc.Store(cc)

	return nil
}

func (b *Balancer) clusterDiscoveryAttemptWithDial(ctx context.Context) (finalErr error) {
	onDone := gtrace.DriverOnBalancerClusterDiscoveryAttempt(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID(
			"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).clusterDiscoveryAttemptWithDial",
		),
		b.address,
		b.driverConfig.Database(),
	)
	defer func() {
		onDone(finalErr)
	}()

	cc, err := b.discoveryConn(ctx)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	if err = b.clusterDiscoveryAttempt(ctx, cc); err != nil {
		return xerrors.WithStackTrace(err)
	}

	return nil
}

func (b *Balancer) clusterDiscoveryAttempt(ctx context.Context, cc *grpc.ClientConn) (finalErr error) {
	onDone := gtrace.DriverOnBalancerClusterDiscoveryAttempt(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID(
			"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).clusterDiscoveryAttempt",
		),
		b.address,
		b.driverConfig.Database(),
	)
	defer func() {
		onDone(finalErr)
	}()

	endpoints, location, err := b.discover(ctx, cc)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	if b.policy.DetectsNearestDC() {
		location, err = b.localDCDetector(ctx, endpoints)
		if err != nil {
			return xerrors.WithStackTrace(err)
		}
	}

	return b.applyDiscoveredEndpoints(ctx, endpoints, location)
}

func (b *Balancer) releaseConnections(ctx context.Context, connections []*balancerConn) {
	for _, cc := range connections {
		b.pool.Put(ctx, cc.Conn)
	}
}

func (b *Balancer) applyDiscoveredEndpoints(
	ctx context.Context,
	endpoints []endpoint.Endpoint,
	selfLocation string,
) error {
	onDone := gtrace.DriverOnBalancerUpdate(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID(
			"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).applyDiscoveredEndpoints"),
		b.policy.DetectsNearestDC(),
		b.driverConfig.Database(),
	)
	previous, next, err := b.publishDiscoveredEndpoints(endpoints, selfLocation)
	var added, dropped []endpoint.Endpoint
	if err != nil {
		b.releaseConnections(ctx, next)
	} else {
		previousConnections := previous.All()
		b.releaseConnections(ctx, previousConnections)
		for _, cc := range next {
			if old := previous.byKey(cc.Endpoint().Key()); old == nil || !old.banned.Load() {
				continue
			}
			gtrace.DriverOnConnAllow(
				b.driverConfig.Trace(), &ctx,
				stack.FunctionID(
					"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).applyDiscoveredEndpoints",
				),
				cc.Endpoint(), state.Banned,
			)(cc.State())
		}
		_, added, dropped = xslices.Diff(
			xslices.Transform(previousConnections, (*balancerConn).Endpoint),
			xslices.Transform(next, (*balancerConn).Endpoint),
			endpoint.Compare,
		)
	}

	onDone(
		xslices.Transform(endpoints, func(e endpoint.Endpoint) trace.EndpointInfo { return e }),
		xslices.Transform(added, func(e endpoint.Endpoint) trace.EndpointInfo { return e }),
		xslices.Transform(dropped, func(e endpoint.Endpoint) trace.EndpointInfo { return e }),
		selfLocation,
	)

	return err
}

func (b *Balancer) publishDiscoveredEndpoints(
	endpoints []endpoint.Endpoint,
	selfLocation string,
) (previous *connectionsState, next []*balancerConn, err error) {
	priorities := b.policy.Prioritize(policy.Info{SelfLocation: selfLocation}, endpoints)

	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	if b.closed {
		return nil, nil, xerrors.WithStackTrace(errBalancerClosed)
	}

	previous = b.connectionsState.Load()
	selectedEndpoints, selectedPriorities := selectActiveEndpoints(
		previous, endpoints, priorities, b.policy.MaxConnections(), b.random,
	)

	next = make([]*balancerConn, 0, len(selectedEndpoints))
	for _, e := range selectedEndpoints {
		cc, getErr := b.pool.Get(e)
		if getErr != nil {
			return previous, next, xerrors.WithStackTrace(getErr)
		}

		next = append(next, newBalancerConn(cc, previous.byKey(e.Key())))
	}

	if b.policy.MaxConnections() > 0 {
		b.lastDiscovered = append(b.lastDiscovered[:0], endpoints...)
	}
	b.connectionsState.Store(newConnectionsStateWithPriorities(next, selectedPriorities, nil))

	return previous, next, nil
}

func (b *Balancer) Close(ctx context.Context) (err error) {
	b.closeMu.Lock()
	if b.closed {
		b.closeMu.Unlock()

		return xerrors.WithStackTrace(errBalancerClosed)
	}

	b.closed = true
	b.lastDiscovered = nil

	oldState := b.connectionsState.Swap(nil)

	discoveryRepeater := b.discoveryRepeater
	b.discoveryRepeater = nil

	discoveryCC := b.cc.Swap(nil)

	b.closeMu.Unlock()

	onDone := gtrace.DriverOnBalancerClose(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).Close"),
	)
	defer func() {
		onDone(err)
	}()

	if discoveryRepeater != nil {
		discoveryRepeater.Stop()
	}

	b.releaseConnections(ctx, oldState.All())

	if discoveryCC != nil {
		_ = discoveryCC.Close()
	}

	return nil
}

func makeDiscoveryFunc(
	driverConfig *config.Config, discoveryConfig *discoveryConfig.Config,
) func(ctx context.Context, cc *grpc.ClientConn) (endpoints []endpoint.Endpoint, location string, err error) {
	return func(ctx context.Context, cc *grpc.ClientConn) (endpoints []endpoint.Endpoint, location string, err error) {
		ctx, traceID, err := meta.TraceID(ctx)
		if err != nil {
			return endpoints, location, xerrors.WithStackTrace(
				fmt.Errorf("failed to enrich context with meta, traceID %q: %w", traceID, err),
			)
		}

		ctx, err = driverConfig.Meta().DiscoveryContext(ctx)
		if err != nil {
			return endpoints, location, xerrors.WithStackTrace(
				fmt.Errorf("failed to enrich context with meta, traceID %q: %w", traceID, err),
			)
		}

		endpoints, location, err = internalDiscovery.Discover(ctx,
			Ydb_Discovery_V1.NewDiscoveryServiceClient(cc), discoveryConfig,
		)
		if err != nil {
			return endpoints, location, xerrors.WithStackTrace(
				fmt.Errorf("failed to discover database %q (address %q, traceID %q): %w",
					driverConfig.Database(), driverConfig.Endpoint(), traceID, err,
				),
			)
		}

		return endpoints, location, nil
	}
}

func New(ctx context.Context, driverConfig *config.Config, pool *conn.Pool, opts ...discoveryConfig.Option) (
	b *Balancer, finalErr error,
) {
	if ctx.Err() != nil {
		return nil, xerrors.WithStackTrace(ctx.Err())
	}

	policy := driverConfig.Balancer()

	onDone := gtrace.DriverOnBalancerInit(driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.New"),
		policy.String(),
	)
	defer func() {
		onDone(finalErr)
	}()

	b = &Balancer{
		driverConfig: driverConfig,
		policy:       policy,
		pool:         pool,
		address:      "ydb:///" + driverConfig.Endpoint(),
		discoveryConfig: discoveryConfig.New(append(opts,
			discoveryConfig.With(driverConfig.Common),
			discoveryConfig.WithEndpoint(driverConfig.Endpoint()),
			discoveryConfig.WithDatabase(driverConfig.Database()),
			discoveryConfig.WithSecure(driverConfig.Secure()),
			discoveryConfig.WithMeta(driverConfig.Meta()),
		)...),
		localDCDetector: detectLocalDC,
	}
	defer func(created *Balancer) {
		if finalErr != nil {
			_ = created.Close(context.WithoutCancel(ctx))
		}
	}(b)
	if policy.MaxConnections() > 0 {
		b.random = xrand.New(xrand.WithSeed(time.Now().UnixNano()))
	}

	b.discover = makeDiscoveryFunc(b.driverConfig, b.discoveryConfig)
	if !policy.SingleConnection() && b.discoveryConfig.Interval() <= 0 {
		return nil, xerrors.WithStackTrace(errPeriodicDiscoveryDisabled)
	}

	if policy.SingleConnection() {
		endpoints := []endpoint.Endpoint{endpoint.New(b.driverConfig.Endpoint())}
		if err := b.applyDiscoveredEndpoints(ctx, endpoints, ""); err != nil {
			return nil, err
		}
	} else if err := b.clusterDiscovery(ctx); err != nil {
		return nil, xerrors.WithStackTrace(err)
	} else {
		b.discoveryRepeater = repeater.New(xcontext.ValueOnly(ctx),
			b.discoveryConfig.Interval(), b.clusterDiscoveryAttemptWithDial,
			repeater.WithName("discovery"),
			repeater.WithTrace(b.driverConfig.Trace()),
		)
	}

	return b, nil
}

func (b *Balancer) Invoke(
	ctx context.Context,
	method string,
	args any,
	reply any,
	opts ...grpc.CallOption,
) error {
	return b.wrapCall(ctx, func(ctx context.Context, cc *balancerConn) error {
		cc.inFlight.Add(1)
		defer cc.inFlight.Add(-1)

		return cc.Invoke(ctx, method, args, reply, opts...)
	})
}

func (b *Balancer) NewStream(
	ctx context.Context,
	desc *grpc.StreamDesc,
	method string,
	opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	var stream grpc.ClientStream
	if err := b.wrapCall(ctx, func(ctx context.Context, cc *balancerConn) error {
		cc.inFlight.Add(1)
		finish := sync.OnceFunc(func() { cc.inFlight.Add(-1) })
		inner, err := cc.NewStream(ctx, desc, method, append(opts, grpc.OnFinish(func(error) {
			finish()
		}))...)
		if err != nil {
			finish()

			return err
		}
		stream = &streamWrapper{
			ClientStream: inner,
			onErr:        func(err error) { b.banOnError(ctx, cc, err) },
		}

		return nil
	}); err != nil {
		return nil, err
	}

	return stream, nil
}

func (b *Balancer) banOnError(ctx context.Context, cc *balancerConn, err error) {
	if err != nil && !xerrors.Is(err, io.EOF) &&
		IsBadConn(ctx, err, b.driverConfig.ExcludeGRPCCodesForPessimization()...) {
		b.ban(ctx, cc, err)
	}
}

func (b *Balancer) wrapCall(ctx context.Context, f func(ctx context.Context, cc *balancerConn) error) error {
	cc, err := b.nextConn(ctx)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	err = f(conn.WithBanCallback(ctx, func(cause error) { b.ban(ctx, cc, cause) }), cc)
	b.banOnError(ctx, cc, err)
	if err == nil || !conn.UseWrapping(ctx) {
		return err
	}
	if credentials.IsAccessError(err) {
		err = credentials.AccessError("no access", err,
			credentials.WithAddress(cc.Endpoint().String()),
			credentials.WithNodeID(cc.Endpoint().NodeID()),
			credentials.WithCredentials(b.driverConfig.Credentials()),
		)
	}

	return xerrors.WithStackTrace(err)
}

func (b *Balancer) connections() *connectionsState {
	return b.connectionsState.Load()
}

func (b *Balancer) forceDiscovery() {
	discoveryRepeater := b.currentDiscoveryRepeater()

	if discoveryRepeater != nil {
		discoveryRepeater.Force()
	}
}

func (b *Balancer) currentDiscoveryRepeater() repeater.Repeater {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	return b.discoveryRepeater
}

func (b *Balancer) nextConn(ctx context.Context) (c *balancerConn, err error) {
	onDone := gtrace.DriverOnBalancerChooseEndpoint(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).nextConn"),
	)
	defer func() {
		if err == nil {
			onDone(c.Endpoint(), nil)
		} else {
			onDone(nil, err)
		}
	}()

	if err = ctx.Err(); err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	state := b.connections()

	if state == nil {
		return nil, xerrors.WithStackTrace(errBalancerClosed)
	}

	if nodeID, ok := endpoint.ContextNodeID(ctx); ok {
		var handled bool
		c, handled, err = b.pinnedConnection(ctx, state, nodeID)
		if handled {
			return c, err
		}
	}
	c = state.elector.Next()
	if c == nil {
		return nil, xerrors.WithStackTrace(ErrNoEndpoints)
	}

	return c, nil
}

func (b *Balancer) pinnedConnection(
	ctx context.Context,
	current *connectionsState,
	nodeID uint32,
) (connection *balancerConn, handled bool, err error) {
	if connection := current.preferConnection(nodeID); connection != nil {
		return connection, true, nil
	}
	if b.policy.MaxConnections() > 0 {
		connection, err := b.tryAddPinnedConnection(nodeID)
		if err != nil {
			return nil, true, err
		}
		if connection != nil {
			return connection, true, nil
		}
	}
	if !endpoint.ContextFallback(ctx) {
		return nil, true, xerrors.WithStackTrace(
			fmt.Errorf("%w: pinned node %d is not available", ErrNoEndpoints, nodeID),
		)
	}

	return nil, false, nil
}

func (b *Balancer) ban(ctx context.Context, connection *balancerConn, cause error) {
	if b.policy.SingleConnection() {
		return
	}

	banned, forceDiscovery := b.markBanned(connection)
	if !banned {
		return
	}

	gtrace.DriverOnConnBan(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).ban"),
		connection.Endpoint(), connection.State(), cause,
	)(state.Banned)

	if forceDiscovery {
		b.forceDiscovery()
	}
}

func (b *Balancer) markBanned(connection *balancerConn) (banned, forceDiscovery bool) {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	current := b.connections()
	active := current.byKey(connection.Endpoint().Key())
	if active == nil || active.inFlight != connection.inFlight || active.banned.Swap(true) {
		return false, false
	}

	return true, current.elector.Refresh() || b.policy.MaxConnections() > 0
}

//nolint:nilnil // A pin can be unavailable without an acquisition error.
func (b *Balancer) tryAddPinnedConnection(nodeID uint32) (*balancerConn, error) {
	b.closeMu.Lock()
	defer b.closeMu.Unlock()

	current := b.connections()
	if b.closed || current == nil {
		return nil, nil
	}
	if current.connByNodeID[nodeID] != nil {
		return current.preferConnection(nodeID), nil
	}

	var discovered endpoint.Endpoint
	for _, candidate := range b.lastDiscovered {
		if candidate.NodeID() == nodeID {
			discovered = candidate

			break
		}
	}
	if discovered == nil {
		return nil, nil
	}

	cc, err := b.pool.Get(discovered)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}
	connection := newBalancerConn(cc, nil)

	connections := append(current.All(), connection)
	priorities := append([]policy.EndpointPriority(nil), current.elector.priorities...)
	priorities = append(priorities, policy.EndpointPriority{
		Key:      discovered.Key(),
		Excluded: true,
	})
	b.connectionsState.Store(newConnectionsStateWithPriorities(
		connections, priorities, current.elector.rand,
	))

	return connection, nil
}
