package balancer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"sync"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/connectivity"

	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/backoff"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/credentials"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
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
	driverConfig  *config.Config
	policy        policy.Policy
	pool          *conn.Pool
	stopDiscovery func()

	address string
	cc      *grpc.ClientConn

	discover        func(context.Context, *grpc.ClientConn, discovery.Hash) (discovery.Snapshot, error)
	localDCDetector func(ctx context.Context, endpoints []endpoint.Endpoint) (string, error)

	// An empty snapshot means the balancer is open with no endpoints. Nil means closed.
	connectionsState atomic.Pointer[connectionsState]
	random           xrand.Rand
	lastDiscovered   []endpoint.Endpoint
	lastPriorities   []policy.EndpointPriority

	// mu serializes snapshot publication, ban updates and shutdown.
	mu sync.Mutex
}

func (b *Balancer) clusterDiscovery(ctx context.Context, cfg *discoveryConfig.Config) error {
	schedule := &discoverySchedule{interval: cfg.Interval()}
	b.discover = func(ctx context.Context, cc *grpc.ClientConn, hash discovery.Hash) (discovery.Snapshot, error) {
		if hash.SupportsLongPolling() {
			schedule.nextPoll = cfg.Clock().Now().Add(minPollInterval)
		}

		return discovery.Discover(ctx, Ydb_Discovery_V1.NewDiscoveryServiceClient(cc), cfg, hash)
	}

	err := retry.Retry(
		discovery.WithEvent(ctx, discovery.EventInit),
		func(childCtx context.Context) (err error) {
			if schedule.hash, err = b.clusterDiscoveryAttemptWithDial(childCtx, nil); err != nil {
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
	if err != nil {
		return err
	}
	b.startDiscovery(cfg.Clock(), schedule)

	return nil
}

// discoveryConn returns connection to database endpoint for discovery call
func (b *Balancer) discoveryConn(ctx context.Context) (*grpc.ClientConn, error) {
	if b.cc != nil {
		if b.cc.GetState() == connectivity.Ready {
			return b.cc, nil
		}

		_ = b.cc.Close()
		b.cc = nil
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

	b.cc = cc

	return cc, nil
}

func (b *Balancer) clusterDiscoveryAttemptWithDial(
	ctx context.Context, hash discovery.Hash,
) (_ discovery.Hash, finalErr error) {
	onDone := gtrace.DriverOnBalancerClusterDiscoveryAttempt(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID(
			"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).clusterDiscoveryAttemptWithDial",
		),
		b.address,
		b.driverConfig.Database(),
	)
	defer func() {
		onDone(b.discoveryTraceError(ctx, finalErr))
	}()

	cc, err := b.discoveryConn(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return b.clusterDiscoveryAttempt(ctx, cc, hash)
}

func (b *Balancer) clusterDiscoveryAttempt(
	ctx context.Context, cc *grpc.ClientConn, hash discovery.Hash,
) (discovery.Hash, error) {
	ctx, traceID, err := meta.TraceID(ctx)
	if err == nil {
		ctx, err = b.driverConfig.Meta().DiscoveryContext(ctx)
	}
	if err != nil {
		return nil, xerrors.WithStackTrace(
			fmt.Errorf("failed to enrich context with meta, traceID %q: %w", traceID, err),
		)
	}

	if err := ctx.Err(); err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	snapshot, err := b.discover(ctx, cc, hash)
	if err != nil {
		if hash.SupportsLongPolling() && errors.Is(ctx.Err(), context.DeadlineExceeded) &&
			(errors.Is(err, context.DeadlineExceeded) || xerrors.IsTransportError(err, codes.DeadlineExceeded)) {
			b.clearBans(ctx)

			return hash, nil
		}

		return nil, xerrors.WithStackTrace(fmt.Errorf("failed to discover database %q (address %q, traceID %q): %w",
			b.driverConfig.Database(), b.driverConfig.Endpoint(), traceID, err,
		))
	}

	if b.policy.DetectsNearestDC() {
		snapshot.Location, err = b.localDCDetector(ctx, snapshot.Endpoints)
		if err != nil {
			return nil, xerrors.WithStackTrace(err)
		}
	}
	if err := b.applyDiscoveredEndpoints(ctx, snapshot.Endpoints, snapshot.Location); err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return snapshot.Hash, nil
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
	previous, next, err := b.publishDiscoveredEndpoints(endpoints, selfLocation)
	if err != nil {
		b.releaseConnections(ctx, next)

		return err
	}

	onDone := gtrace.DriverOnBalancerUpdate(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID(
			"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).applyDiscoveredEndpoints"),
		b.policy.DetectsNearestDC(),
		b.driverConfig.Database(),
	)
	previousConnections := previous.All()
	b.releaseConnections(ctx, previousConnections)
	for _, cc := range next {
		if old := previous.byKey(cc.Endpoint().Key()); old == nil || !old.banned.Load() {
			continue
		}
		b.traceAllow(ctx, cc)
	}
	_, added, dropped := xslices.Diff(
		xslices.Transform(previousConnections, (*balancerConn).Endpoint),
		xslices.Transform(next, (*balancerConn).Endpoint),
		endpoint.Compare,
	)

	onDone(
		xslices.Transform(endpoints, func(e endpoint.Endpoint) trace.EndpointInfo { return e }),
		xslices.Transform(added, func(e endpoint.Endpoint) trace.EndpointInfo { return e }),
		xslices.Transform(dropped, func(e endpoint.Endpoint) trace.EndpointInfo { return e }),
		selfLocation,
	)

	return nil
}

func (b *Balancer) clearBans(ctx context.Context) {
	var allowed []*balancerConn
	b.mu.Lock()
	current := b.connections()
	for _, cc := range current.All() {
		if cc.banned.Load() {
			cc.banned.Store(false)
			allowed = append(allowed, cc)
		}
	}
	if len(allowed) > 0 {
		if b.policy.MaxConnections() > 0 {
			b.restoreActiveSet(current)
		}
		current.Refresh()
	}
	b.mu.Unlock()

	for _, cc := range allowed {
		b.traceAllow(ctx, cc)
	}
}

func (b *Balancer) traceAllow(ctx context.Context, cc *balancerConn) {
	gtrace.DriverOnConnAllow(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).traceAllow"),
		cc.Endpoint(), state.Banned,
	)(cc.State())
}

func (b *Balancer) publishDiscoveredEndpoints(
	endpoints []endpoint.Endpoint,
	selfLocation string,
) (previous *connectionsState, next []*balancerConn, err error) {
	priorities := b.policy.Prioritize(policy.Info{SelfLocation: selfLocation}, endpoints)

	b.mu.Lock()
	defer b.mu.Unlock()

	previous = b.connections()
	if previous == nil {
		return nil, nil, xerrors.WithStackTrace(errBalancerClosed)
	}

	next, err = b.acquireDiscoveredConnections(previous, endpoints, priorities)
	if err != nil {
		return previous, next, xerrors.WithStackTrace(err)
	}

	if policy.LimitsActiveSet(b.policy) {
		b.lastDiscovered = append(b.lastDiscovered[:0], endpoints...)
		b.lastPriorities = priorities
	}
	b.connectionsState.Store(makeConnectionsState(next, nil))

	return previous, next, nil
}

func (b *Balancer) Close(ctx context.Context) (err error) {
	b.mu.Lock()
	oldState := b.connectionsState.Swap(nil)
	b.lastDiscovered = nil
	b.lastPriorities = nil
	b.mu.Unlock()

	if oldState == nil {
		return xerrors.WithStackTrace(errBalancerClosed)
	}

	onDone := gtrace.DriverOnBalancerClose(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).Close"),
	)
	defer func() {
		onDone(err)
	}()

	if b.stopDiscovery != nil {
		b.stopDiscovery()
	}

	b.releaseConnections(ctx, oldState.All())

	if b.cc != nil {
		_ = b.cc.Close()
		b.cc = nil
	}

	return nil
}

func newBalancer(driverConfig *config.Config, pool *conn.Pool) *Balancer {
	b := &Balancer{
		driverConfig:    driverConfig,
		policy:          driverConfig.Balancer(),
		pool:            pool,
		address:         "ydb:///" + driverConfig.Endpoint(),
		localDCDetector: detectLocalDC,
	}
	if b.policy.MaxConnections() > 0 {
		b.random = xrand.New(xrand.WithSeed(time.Now().UnixNano()))
	}

	b.connectionsState.Store(&connectionsState{})

	return b
}

func New(ctx context.Context, driverConfig *config.Config, pool *conn.Pool, opts ...discoveryConfig.Option) (
	b *Balancer, finalErr error,
) {
	if ctx.Err() != nil {
		return nil, xerrors.WithStackTrace(ctx.Err())
	}

	b = newBalancer(driverConfig, pool)

	onDone := gtrace.DriverOnBalancerInit(driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.New"),
		b.policy.String(),
	)
	defer func() {
		onDone(finalErr)
	}()

	defer func(created *Balancer) {
		if finalErr != nil {
			_ = created.Close(context.WithoutCancel(ctx))
		}
	}(b)

	cfg := discoveryConfig.New(append(opts,
		discoveryConfig.With(driverConfig.Common),
		discoveryConfig.WithEndpoint(driverConfig.Endpoint()),
		discoveryConfig.WithDatabase(driverConfig.Database()),
		discoveryConfig.WithSecure(driverConfig.Secure()),
		discoveryConfig.WithMeta(driverConfig.Meta()),
	)...)
	if !b.policy.SingleConnection() && cfg.Interval() <= 0 {
		return nil, xerrors.WithStackTrace(errPeriodicDiscoveryDisabled)
	}

	if b.policy.SingleConnection() {
		endpoints := []endpoint.Endpoint{endpoint.New(b.driverConfig.Endpoint())}
		if err := b.applyDiscoveredEndpoints(ctx, endpoints, ""); err != nil {
			return nil, err
		}
	} else if err := b.clusterDiscovery(ctx, cfg); err != nil {
		return nil, xerrors.WithStackTrace(err)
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
		defer cc.InFlight.Add(-1)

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
		finish := sync.OnceFunc(func() { cc.InFlight.Add(-1) })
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
	cc, err := b.acquireConn(ctx)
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

func (b *Balancer) acquireConn(ctx context.Context) (c *balancerConn, err error) {
	onDone := gtrace.DriverOnBalancerChooseEndpoint(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).acquireConn"),
	)
	defer func() {
		if err == nil {
			onDone(c.Endpoint(), nil)
		} else {
			onDone(nil, err)
		}
	}()

	// Discovery must see the reservation before deciding which channels to retain.
	if policy.LimitsActiveSet(b.policy) {
		b.mu.Lock()
		defer b.mu.Unlock()
	}

	c, err = b.selectConnection(ctx)
	if err != nil {
		return nil, err
	}
	c.InFlight.Add(1)

	return c, nil
}

func (b *Balancer) selectConnection(ctx context.Context) (*balancerConn, error) {
	if err := ctx.Err(); err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	state := b.connections()

	if state == nil {
		return nil, xerrors.WithStackTrace(errBalancerClosed)
	}

	if nodeID, ok := endpoint.ContextNodeID(ctx); ok {
		connection, err := b.pinnedConnection(state, nodeID)
		if connection != nil && !connection.banned.Load() {
			return connection, nil
		}
		if !endpoint.ContextFallback(ctx) {
			if err != nil {
				return nil, err
			}

			return nil, xerrors.WithStackTrace(fmt.Errorf("%w: pinned node %d is not available", ErrNoEndpoints, nodeID))
		}
	}
	c := state.Next()
	if c == nil {
		return nil, xerrors.WithStackTrace(ErrNoEndpoints)
	}

	return c, nil
}

func (b *Balancer) ban(ctx context.Context, connection *balancerConn, cause error) {
	if b.policy.SingleConnection() {
		return
	}

	if !b.markBanned(connection) {
		return
	}

	gtrace.DriverOnConnBan(
		b.driverConfig.Trace(), &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).ban"),
		connection.Endpoint(), connection.State(), cause,
	)(state.Banned)
}

func (b *Balancer) markBanned(connection *balancerConn) bool {
	b.mu.Lock()
	defer b.mu.Unlock()

	current := b.connections()
	active := current.byKey(connection.Endpoint().Key())
	if active == nil || active.first != connection.first || active.banned.Swap(true) {
		return false
	}
	if b.policy.MaxConnections() > 0 && !active.priority.Excluded {
		b.replaceBanned(current, active)
	} else {
		current.Refresh()
	}

	return true
}

//nolint:nilnil // A pin can be unavailable without an acquisition error.
func (b *Balancer) pinnedConnection(current *connectionsState, nodeID uint32) (*balancerConn, error) {
	if connection := current.connByNodeID[nodeID]; connection != nil || !policy.LimitsActiveSet(b.policy) {
		return connection, nil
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
	connection := newBalancerConn(cc, policy.EndpointPriority{
		Key:      discovered.Key(),
		Excluded: true,
	}, nil)
	connections := append(current.All(), connection)
	b.connectionsState.Store(makeConnectionsState(connections, current.rand))

	return connection, nil
}
