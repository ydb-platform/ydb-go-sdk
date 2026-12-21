package balancer

import (
	"context"
	"math/rand/v2"
	"sync/atomic"
	"time"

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
	kind      penaltyKind
	succeeded bool
	until     time.Time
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

func (c *balancerConn) penalize(kind penaltyKind, now time.Time) penalty {
	p := penalty{kind: kind, until: now.Add(5 * time.Second)}
	if old := c.penalty.Load(); old.active(now) && old.kind > kind {
		p.kind, p.until = old.kind, old.until
	} else if kind == shutdownPenalty {
		p.until = now.Add(time.Minute)
	}
	if previous := c.penalty.Swap(&p); previous.active(now) {
		return *previous
	}

	return penalty{}
}

func (c *balancerConn) penaltyAt(now time.Time) penaltyKind {
	if p := c.penalty.Load(); p.active(now) {
		return p.kind
	}

	return noPenalty
}

func (c *balancerConn) acceptsPin(ctx context.Context) bool {
	kind := c.penaltyAt(time.Now())

	return kind == noPenalty || (kind == overloadPenalty &&
		ctx.Value(ctxSessionCreate{}) == nil && ctx.Value(ctxImplicitQuery{}) == nil)
}

type connectionsState struct {
	discovered   []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	eligible     []*balancerConn
	active       []*balancerConn
	candidates   []*balancerConn
	expires      time.Time
}

func (b *Balancer) makeConnectionsState(previous *connectionsState, connections []*balancerConn) *connectionsState {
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

	b.orderEndpoints(s)
	if previous != nil {
		s.active = previous.active
	}
	b.selectActive(s, time.Now(), 0)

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
	a, b := candidates[first], candidates[second]
	if b.InFlight.Load() < a.InFlight.Load() {
		return b
	}

	return a
}
