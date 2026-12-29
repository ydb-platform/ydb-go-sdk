package balancer

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"slices"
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
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/credentials"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xcontext"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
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
	driverConfig    *config.Config
	discoveryConfig *discoveryConfig.Config
	policy          policy.Policy
	pool            *conn.Pool
	stopDiscovery   func()

	address string
	cc      *grpc.ClientConn

	discover        func(context.Context, *grpc.ClientConn, discovery.Hash) (discovery.Snapshot, error)
	localDCDetector func(ctx context.Context, endpoints []endpoint.Endpoint) (string, error)

	// An empty snapshot means the balancer is open with no endpoints. Nil means closed.
	connectionsState atomic.Pointer[connectionsState]
	shuffle          func(int, func(int, int))
	inFlight         atomic.Int64 // Local to this balancer, even when drivers share a channel pool.

	// mu serializes discovery, resizing, penalty assignment and shutdown.
	mu         sync.Mutex
	penaltySeq uint64
	shrinkAt   time.Time
}

func (b *Balancer) clusterDiscovery(ctx context.Context) error {
	cfg := b.discoveryConfig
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
			b.tryResize()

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
	previous, next, err := b.publishDiscoveredEndpoints(ctx, endpoints, selfLocation)
	if err != nil {
		return err
	}

	tr := b.driverConfig.Trace()
	traceUpdate := tr.OnBalancerUpdate != nil
	onDone := gtrace.DriverOnBalancerUpdate(
		tr, &ctx,
		stack.FunctionID(
			"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer.(*Balancer).applyDiscoveredEndpoints"),
		b.policy.DetectsNearestDC(),
		b.driverConfig.Database(),
	)
	b.releaseConnections(ctx, previous.All())
	if traceUpdate {
		onDone(
			endpointInfos(endpoints),
			next.endpointsMissingFrom(previous),
			previous.endpointsMissingFrom(next),
			selfLocation,
		)
	}

	return nil
}

func endpointInfos(endpoints []endpoint.Endpoint) []trace.EndpointInfo {
	return xslices.Transform(endpoints, func(e endpoint.Endpoint) trace.EndpointInfo { return e })
}

func (s *connectionsState) endpointsMissingFrom(other *connectionsState) []trace.EndpointInfo {
	var changed []endpoint.Endpoint
	for key, cc := range s.connByKey {
		if other.byKey(key) == nil {
			changed = append(changed, cc.Endpoint())
		}
	}
	slices.SortFunc(changed, endpoint.Compare)

	return endpointInfos(changed)
}

// The published state owns the new references. The caller releases previous.
func (b *Balancer) publishDiscoveredEndpoints(
	ctx context.Context,
	endpoints []endpoint.Endpoint,
	selfLocation string,
) (previous, next *connectionsState, err error) {
	priorities := b.policy.Prioritize(policy.Info{SelfLocation: selfLocation}, endpoints)

	b.mu.Lock()
	previous = b.connections()
	if previous == nil {
		b.mu.Unlock()

		return nil, nil, xerrors.WithStackTrace(errBalancerClosed)
	}

	acquired := make([]*balancerConn, 0, len(endpoints))
	for i, e := range endpoints {
		cc, err := b.pool.Get(e)
		if err != nil {
			b.mu.Unlock()
			b.releaseConnections(ctx, acquired)

			return nil, nil, xerrors.WithStackTrace(err)
		}
		acquired = append(acquired, newBalancerConn(cc, priorities[i], previous.byKey(priorities[i].Key)))
	}
	next = b.makeConnectionsState(previous, acquired, b.discoveryConfig.Clock().Now())
	b.connectionsState.Store(next)
	b.mu.Unlock()

	return previous, next, nil
}

func (b *Balancer) Close(ctx context.Context) (err error) {
	b.mu.Lock()
	oldState := b.connectionsState.Swap(nil)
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

func newBalancer(driverConfig *config.Config, pool *conn.Pool, opts ...discoveryConfig.Option) *Balancer {
	cfg := discoveryConfig.New(append(opts,
		discoveryConfig.With(driverConfig.Common),
		discoveryConfig.WithEndpoint(driverConfig.Endpoint()),
		discoveryConfig.WithDatabase(driverConfig.Database()),
		discoveryConfig.WithSecure(driverConfig.Secure()),
		discoveryConfig.WithMeta(driverConfig.Meta()),
	)...)
	b := &Balancer{
		driverConfig:    driverConfig,
		discoveryConfig: cfg,
		policy:          driverConfig.Balancer(),
		pool:            pool,
		address:         "ydb:///" + driverConfig.Endpoint(),
		localDCDetector: detectLocalDC,
		shuffle:         rand.Shuffle,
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

	b = newBalancer(driverConfig, pool, opts...)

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

	if !b.policy.SingleConnection() && b.discoveryConfig.Interval() <= 0 {
		return nil, xerrors.WithStackTrace(errPeriodicDiscoveryDisabled)
	}

	if b.policy.SingleConnection() {
		endpoints := []endpoint.Endpoint{endpoint.New(b.driverConfig.Endpoint())}
		if err := b.applyDiscoveredEndpoints(ctx, endpoints, ""); err != nil {
			return nil, err
		}
	} else if err := b.clusterDiscovery(ctx); err != nil {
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
		defer b.releaseConn(cc)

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
		finish := sync.OnceFunc(func() { b.releaseConn(cc) })
		inner, err := cc.NewStream(ctx, desc, method, append(opts, grpc.OnFinish(func(error) {
			finish()
		}))...)
		if err != nil {
			finish()

			return err
		}
		stream = &streamWrapper{
			ClientStream: inner,
			onErr:        func(err error) { b.pessimizeOnError(ctx, cc, err) },
		}

		return nil
	}); err != nil {
		return nil, err
	}

	return stream, nil
}

func (b *Balancer) pessimizeOnError(ctx context.Context, cc *balancerConn, err error) {
	if err == nil || xerrors.Is(err, io.EOF) {
		return
	}
	if kind := penaltyForError(ctx, err, b.driverConfig.ExcludeGRPCCodesForPessimization()...); kind != noPenalty {
		b.penalize(cc, kind)
	}
}

func (b *Balancer) wrapCall(ctx context.Context, f func(ctx context.Context, cc *balancerConn) error) error {
	cc, pinned, err := b.acquireConn(ctx)
	if err != nil {
		return xerrors.WithStackTrace(err)
	}

	err = f(conn.WithPenaltyCallback(ctx, func(cause error) {
		if !errors.Is(cause, conn.ErrNodeShutdown) {
			b.penalize(cc, failurePenalty)
		} else if pinned != nil {
			b.penalize(pinned, shutdownPenalty)
		}
	}), cc)
	b.pessimizeOnError(ctx, cc, err)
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

func (b *Balancer) acquireConn(ctx context.Context) (c, pinned *balancerConn, err error) {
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

	c, pinned, err = b.selectConnection(ctx)
	if err != nil {
		return nil, nil, err
	}
	c.InFlight.Add(1)
	if load := b.inFlight.Add(1); load >= initialActive*growLoad {
		if s := b.connections(); s != nil && load >= int64(s.target)*growLoad && s.target < b.maxActive(s) {
			b.tryResize()
		}
	}

	return c, pinned, nil
}

func (b *Balancer) releaseConn(c *balancerConn) {
	c.InFlight.Add(-1)
	load := b.inFlight.Add(-1)
	if load < initialActive*shrinkLoad {
		return
	}
	// A burst between two discovery responses also restarts the quiet minute.
	if s := b.connections(); s != nil && load+1 == int64(s.target)*shrinkLoad {
		b.mu.Lock()
		defer b.mu.Unlock()

		b.shrinkAt = b.discoveryConfig.Clock().Now().Add(time.Minute)
	}
}

func (b *Balancer) selectConnection(ctx context.Context) (c, pinned *balancerConn, err error) {
	if err := ctx.Err(); err != nil {
		return nil, nil, xerrors.WithStackTrace(err)
	}

	state := b.connections()

	if state == nil {
		return nil, nil, xerrors.WithStackTrace(errBalancerClosed)
	}

	if nodeID, ok := endpoint.ContextNodeID(ctx); ok {
		pinned = state.connByNodeID[nodeID]
		fallback := endpoint.ContextFallback(ctx)
		if pinned != nil && (!fallback || pinned.acceptsPin(ctx, b.discoveryConfig.Clock())) {
			return pinned, pinned, nil
		}
		if !fallback {
			return nil, nil, xerrors.WithStackTrace(fmt.Errorf("%w: pinned node %d is not available", ErrNoEndpoints, nodeID))
		}
	}
	if !state.expires.IsZero() {
		now := b.discoveryConfig.Clock().Now()
		if !now.Before(state.expires) && b.mu.TryLock() {
			if state == b.connections() {
				state = b.refresh(state, now)
			}
			b.mu.Unlock()
		}
	}
	c = state.Next()
	if c == nil {
		return nil, nil, xerrors.WithStackTrace(ErrNoEndpoints)
	}

	return c, pinned, nil
}

func (b *Balancer) refresh(current *connectionsState, now time.Time) *connectionsState {
	next := *current
	b.selectActive(&next, now)
	b.connectionsState.Store(&next)

	return &next
}

func (b *Balancer) penalize(cc *balancerConn, kind penaltyKind) {
	if b.policy.SingleConnection() {
		return
	}
	b.mu.Lock()
	defer b.mu.Unlock()

	s := b.connections()
	current := s.byKey(cc.priority.Key)
	if current == nil || current.penalty != cc.penalty {
		return
	}
	now := b.discoveryConfig.Clock().Now()
	b.penaltySeq++
	previous := current.penalize(kind, now, b.penaltySeq)
	rotate := kind == previous && s.canRotate
	if (kind > previous || rotate) && slices.Contains(s.active, current) {
		b.refresh(s, now)
	}
}
