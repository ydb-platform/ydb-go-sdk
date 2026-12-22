package conn

import (
	"context"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"google.golang.org/grpc"
	"google.golang.org/grpc/resolver"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xresolver"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type (
	connValue struct {
		pool *Pool
		mu   sync.RWMutex

		cc       *grpc.ClientConn
		endpoint endpoint.Endpoint

		useCount int
		inFlight atomic.Int64
	}
	Pool struct {
		trace       *trace.Driver
		dialOptions []grpc.DialOption

		// Initialization takes connValue.mu before Pool.mu. Release Pool.mu
		// before locking an entry in Put or RemoveRef.
		mu     sync.Mutex
		usages int
		conns  map[endpoint.Key]*connValue
	}
)

var (
	ErrClosedPool        = xerrors.Wrap(fmt.Errorf("pool closed early"))
	errPoolEntryReleased = fmt.Errorf("pool entry released")
)

// Get takes a reference to the shared endpoint. The first RPC creates its
// gRPC channel. Call [Pool.Put] when the wrapper is no longer needed.
func (p *Pool) Get(e endpoint.Endpoint) (*Conn, error) {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conns == nil {
		return nil, xerrors.WithStackTrace(ErrClosedPool)
	}

	key := e.Key()
	value, ok := p.conns[key]
	if !ok {
		value = &connValue{pool: p}
		p.conns[key] = value
	}
	value.useCount++

	return &Conn{value: value, endpoint: e, trace: p.trace, InFlight: &value.inFlight}, nil
}

func (v *connValue) existingChannel() *grpc.ClientConn {
	v.mu.RLock()
	defer v.mu.RUnlock()

	return v.cc
}

func (c *Conn) inPool() bool {
	p := c.value.pool
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.conns[c.endpoint.Key()] == c.value
}

func (c *Conn) getOrCreateChannel() (*grpc.ClientConn, error) {
	v := c.value
	if cc := v.existingChannel(); cc != nil {
		return cc, nil
	}

	v.mu.Lock()
	defer v.mu.Unlock()

	if v.cc != nil {
		return v.cc, nil
	}
	if !c.inPool() {
		return nil, errPoolEntryReleased
	}

	cc, err := v.pool.newChannel(c.endpoint)
	if err != nil {
		return nil, err
	}
	v.cc, v.endpoint = cc, c.endpoint

	return cc, nil
}

func (p *Pool) newChannel(e endpoint.Endpoint) (*grpc.ClientConn, error) {
	options := slices.Concat(p.dialOptions, []grpc.DialOption{
		grpc.WithStatsHandler(statsHandler{endpoint: e, trace: p.trace}),
		grpc.WithChainStreamInterceptor(interceptPooledStream),
		// Derived drivers can add writer tracing while sharing existing channels.
		grpc.WithChainUnaryInterceptor(observeUnaryRPC),
	})
	if overrideHost := e.OverrideHost(); overrideHost != "" {
		options = append(options, grpc.WithAuthority(overrideHost))
	}

	cc, err := grpc.NewClient(channelTarget(e.Address()), options...)
	if err != nil {
		return nil, xerrors.WithStackTrace(fmt.Errorf("could not create gRPC channel for %q: %w", e.Address(), err))
	}

	return cc, nil
}

func channelTarget(address string) string {
	scheme, target, hasColon := strings.Cut(address, ":")
	if !hasColon || strings.HasPrefix(target, "//") || resolver.Get(strings.ToLower(scheme)) != nil {
		return address
	}

	// Retain the resolver default used by grpc.Dial for bare addresses.
	return resolver.GetDefaultScheme() + ":///" + address
}

// Put releases a reference to the channel. The last reference removes and
// closes the channel.
func (p *Pool) Put(ctx context.Context, c *Conn) {
	if c != nil && p.drop(c) {
		_ = p.closeChannel(ctx, c.value)
	}
}

func (p *Pool) drop(c *Conn) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	key := c.endpoint.Key()
	value, ok := p.conns[key]
	if !ok || value != c.value {
		return false
	}

	value.useCount--
	if value.useCount != 0 {
		return false
	}

	delete(p.conns, key)

	return true
}

func (p *Pool) AddRef(context.Context) error {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conns == nil {
		return xerrors.WithStackTrace(ErrClosedPool)
	}

	p.usages++

	return nil
}

func (p *Pool) RemoveRef(ctx context.Context) (finalErr error) {
	onDone := gtrace.DriverOnPoolRelease(p.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*Pool).RemoveRef"),
	)
	defer func() {
		onDone(finalErr)
	}()

	var issues []error
	for _, value := range p.release() {
		if err := p.closeChannel(ctx, value); err != nil && !xerrors.IsContextError(err) {
			issues = append(issues, err)
		}
	}

	if len(issues) > 0 {
		return xerrors.WithStackTrace(xerrors.NewWithIssues("connection pool close failed", issues...))
	}

	return nil
}

func (p *Pool) release() map[endpoint.Key]*connValue {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.conns == nil {
		return nil
	}

	p.usages--
	if p.usages > 0 {
		return nil
	}

	toClose := p.conns
	p.conns = nil

	return toClose
}

func (p *Pool) closeChannel(ctx context.Context, v *connValue) (err error) {
	v.mu.RLock()
	cc, e := v.cc, v.endpoint
	v.mu.RUnlock()

	if cc == nil {
		return nil
	}

	onDone := gtrace.DriverOnConnClose(
		p.trace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*Pool).closeChannel"),
		e,
	)
	defer func() { onDone(err) }()

	err = cc.Close()
	if err == nil || !UseWrapping(ctx) {
		return err
	}

	return xerrors.WithStackTrace(xerrors.Transport(err,
		xerrors.WithAddress(e.Address()),
		xerrors.WithNodeID(e.NodeID()),
	))
}

func NewPool(ctx context.Context, config Config) *Pool {
	driverTrace := config.Trace()
	onDone := gtrace.DriverOnPoolNew(driverTrace, &ctx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.NewPool"),
	)
	defer onDone()

	dialOptions := slices.Concat([]grpc.DialOption{
		grpc.WithStatsHandler(rpcCompletionStats{}),
		grpc.WithLocalDNSResolution(),
		grpc.WithResolvers(xresolver.New("", driverTrace)),
	}, config.GrpcDialOptions())
	if ttl := config.ConnectionTTL(); ttl > 0 {
		dialOptions = append(dialOptions, grpc.WithIdleTimeout(ttl))
	}

	return &Pool{
		usages:      1,
		trace:       driverTrace,
		dialOptions: dialOptions,
		conns:       make(map[endpoint.Key]*connValue),
	}
}
