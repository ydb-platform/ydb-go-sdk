package balancer

import (
	"context"
	"errors"
	"math/rand/v2"
	"slices"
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

func (c *balancerConn) penalize(kind penaltyKind, now time.Time) {
	if c.penaltyAt(now) > kind {
		return
	}
	p := penalty{kind: kind, until: now.Add(5 * time.Second)}
	if kind == shutdownPenalty {
		p.until = now.Add(time.Minute)
	}
	c.penalty.Store(&p)
}

func (c *balancerConn) penaltyAt(now time.Time) penaltyKind {
	if p := c.penalty.Load(); p != nil && now.Before(p.until) {
		return p.kind
	}

	return noPenalty
}

func (c *balancerConn) acceptsPin(ctx context.Context) bool {
	kind := c.penaltyAt(time.Now())

	return kind == noPenalty || (kind == overloadPenalty &&
		ctx.Value(ctxSessionCreate{}) == nil && ctx.Value(ctxImplicitQuery{}) == nil)
}

type penalizedError struct {
	error

	penalty *atomic.Pointer[penalty]
}

func (e *penalizedError) Unwrap() error { return e.error }

type connectionsState struct {
	discovered   []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	eligible     []*balancerConn
	active       []*balancerConn
	candidates   []*balancerConn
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

	b.orderEndpoints(s)
	if previous != nil {
		s.active = previous.active
	}
	b.selectActive(s, time.Now(), nil)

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

// Only a retry can probe a worse tier while overloaded nodes still answer.
func (s *connectionsState) retryAfter(err error) *balancerConn {
	if err == nil || len(s.active) == 0 {
		return nil
	}
	now := time.Now()
	var previous *penalizedError
	if s.active[0].penaltyAt(now) == noPenalty || !errors.As(err, &previous) {
		return nil
	}
	i := slices.IndexFunc(s.eligible, func(cc *balancerConn) bool {
		return cc.penalty == previous.penalty
	})
	if i < 0 {
		return nil
	}
	for offset := 1; offset < len(s.eligible); offset++ {
		next := s.eligible[(i+offset)%len(s.eligible)]
		if next.penaltyAt(now) != shutdownPenalty {
			return next
		}
	}

	return nil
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
