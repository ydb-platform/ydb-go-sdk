package balancer

import (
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
	kind  penaltyKind
	until time.Time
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

// penalize reports whether the penalty kind changed.
func (c *balancerConn) penalize(kind penaltyKind, now time.Time) bool {
	previous := c.penaltyAt(now)
	if previous > kind {
		return false
	}
	p := penalty{kind: kind, until: now.Add(5 * time.Second)}
	if kind == shutdownPenalty {
		p.until = now.Add(time.Minute)
	}
	c.penalty.Store(&p)

	return previous != kind
}

func (c *balancerConn) penaltyAt(now time.Time) penaltyKind {
	if p := c.penalty.Load(); p != nil && now.Before(p.until) {
		return p.kind
	}

	return noPenalty
}

type connectionsState struct {
	discovered   []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	eligible     []*balancerConn
	active       []*balancerConn
	candidates   []*balancerConn // Best healthy priority, or the full fallback group before applying the limit.
	roundRobin   *atomic.Uint64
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

	b.orderEndpoints(s, previous)
	b.selectActive(s, time.Now())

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
	if s.roundRobin != nil {
		return s.active[(s.roundRobin.Add(1)-1)%uint64(len(s.active))]
	}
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
