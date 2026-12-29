package balancer

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/jonboulle/clockwork"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

type penaltyKind uint8

const (
	noPenalty penaltyKind = iota
	overloadPenalty
	failurePenalty
	shutdownPenalty
)

type penalty struct {
	kind  penaltyKind
	until time.Time
	seq   uint64
}

func (p *penalty) active(now time.Time) bool {
	return p != nil && now.Before(p.until)
}

type balancerConn struct {
	*conn.Conn

	priority policy.EndpointPriority
	penalty  *atomic.Pointer[penalty]
}

func newBalancerConn(cc *conn.Conn, priority policy.EndpointPriority, previous *balancerConn) *balancerConn {
	c := &balancerConn{Conn: cc, priority: priority}
	if previous != nil {
		c.penalty = previous.penalty
	} else {
		c.penalty = new(atomic.Pointer[penalty])
	}

	return c
}

func (c *balancerConn) penalize(kind penaltyKind, now time.Time, seq uint64) penaltyKind {
	previous := c.penaltyAt(now)
	if previous > kind {
		return previous
	}
	ttl := 5 * time.Second
	if kind == shutdownPenalty {
		ttl = time.Minute
	}
	c.penalty.Store(&penalty{kind: kind, until: now.Add(ttl), seq: seq})

	return previous
}

func (c *balancerConn) penaltyAt(now time.Time) penaltyKind {
	if p := c.penalty.Load(); p.active(now) {
		return p.kind
	}

	return noPenalty
}

func (c *balancerConn) acceptsPin(ctx context.Context, clock clockwork.Clock) bool {
	p := c.penalty.Load()

	return p == nil || !p.active(clock.Now()) || (p.kind == overloadPenalty &&
		ctx.Value(ctxSessionCreate{}) == nil && ctx.Value(ctxImplicitQuery{}) == nil)
}

type connectionsState struct {
	discovered   []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	eligible     []*balancerConn
	target       int
	active       []*balancerConn
	candidates   []*balancerConn
	expires      time.Time
	canRotate    bool
}

func (b *Balancer) makeConnectionsState(
	previous *connectionsState, connections []*balancerConn, now time.Time,
) *connectionsState {
	s := &connectionsState{
		discovered:   connections,
		connByKey:    make(map[endpoint.Key]*balancerConn, len(connections)),
		connByNodeID: make(map[uint32]*balancerConn, len(connections)),
		intN:         rand.IntN,
	}
	for _, discovered := range connections {
		key := discovered.priority.Key
		selected := discovered
		if old := s.connByKey[key]; old != nil && !old.priority.Excluded &&
			(discovered.priority.Excluded || old.priority.Priority < discovered.priority.Priority) {
			selected = old
		}
		s.connByKey[key] = selected
		// A node pin identifies a YDB process. All addresses advertised for its
		// NodeID reach that process, so we keep one address per NodeID.
		// This keeps pin lookup simple at the cost of failover between its ports.
		s.connByNodeID[key.NodeID] = selected
	}

	b.orderEndpoints(s, previous)
	s.target = initialActive
	if previous != nil {
		s.active = previous.active
		s.target = max(s.target, previous.target)
	}
	b.adjustTarget(s, now)
	b.selectActive(s, now)

	return s
}

// All returns a read-only view of the discovered connections.
func (s *connectionsState) All() []*balancerConn {
	if s == nil {
		return nil
	}

	return s.discovered
}

func (s *connectionsState) byKey(key endpoint.Key) *balancerConn {
	if s == nil {
		return nil
	}

	return s.connByKey[key]
}

func (s *connectionsState) Next() *balancerConn {
	candidates := s.candidates
	switch len(candidates) {
	case 0:
		return nil
	case 1:
		return candidates[0]
	}
	first := s.intN(len(candidates))
	second := s.intN(len(candidates) - 1)
	if second >= first {
		second++
	}
	connection := candidates[first]
	if other := candidates[second]; other.InFlight.Load() < connection.InFlight.Load() {
		connection = other
	}

	return connection
}
