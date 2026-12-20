package balancer

import (
	"cmp"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

type balancerConn struct {
	*conn.Conn

	priority policy.EndpointPriority
	penalty  *atomic.Pointer[errorPenalty]
}

const (
	maxErrorPenalty     = 25
	nodeShutdownPenalty = 100
)

type errorPenalty struct {
	load  int64
	until time.Time
}

func (p *errorPenalty) at(now time.Time) errorPenalty {
	if p != nil && now.Before(p.until) {
		return *p
	}

	return errorPenalty{}
}

func (c *balancerConn) addPenalty(now time.Time, duration time.Duration) {
	previous := c.penalty.Load().at(now)
	if previous.load == nodeShutdownPenalty && duration == conn.ErrorPenaltyDuration {
		return
	}
	load := min(previous.load+5, maxErrorPenalty)
	if duration == conn.NodeShutdownPenaltyDuration {
		load = nodeShutdownPenalty
	}
	c.penalty.Store(&errorPenalty{load: load, until: now.Add(duration)})
}

func (c *balancerConn) comparePriority(other *balancerConn, now time.Time) int {
	a, b := c.penalty.Load().at(now), other.penalty.Load().at(now)
	if a.load != 0 || b.load != 0 {
		return cmp.Compare(a.load, b.load)
	}

	return cmp.Compare(c.priority.Priority, other.priority.Priority)
}

func newBalancerConn(cc *conn.Conn, priority policy.EndpointPriority, previous *balancerConn) *balancerConn {
	var penalty *atomic.Pointer[errorPenalty]
	if previous != nil {
		penalty = previous.penalty
	} else {
		penalty = new(atomic.Pointer[errorPenalty])
	}

	return &balancerConn{Conn: cc, priority: priority, penalty: penalty}
}

type connectionsState struct {
	discovered   []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	snapshot     atomic.Pointer[electionSnapshot]
}

type electionSnapshot struct {
	expires       time.Time
	active        []*balancerConn
	rpcCandidates []*balancerConn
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

	b.refresh(s, previous, time.Now())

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

func (s *connectionsState) excluded(cc *balancerConn) bool {
	return cc.priority.Excluded || s.connByKey[cc.priority.Key] != cc
}

func (s *connectionsState) Next() *balancerConn {
	snapshot := s.snapshot.Load()
	if snapshot == nil || len(snapshot.rpcCandidates) == 0 {
		return nil
	}

	connectionCount := len(snapshot.rpcCandidates)
	if connectionCount == 1 {
		return snapshot.rpcCandidates[0]
	}
	first := s.intN(connectionCount)
	second := s.intN(connectionCount - 1)
	if second >= first {
		second++
	}
	connection := snapshot.rpcCandidates[first]
	if other := snapshot.rpcCandidates[second]; other.InFlight.Load() < connection.InFlight.Load() {
		connection = other
	}

	return connection
}

func (b *Balancer) refresh(s, previous *connectionsState, now time.Time) {
	active := b.selectActive(s, previous, now)
	snapshot := &electionSnapshot{active: active, rpcCandidates: make([]*balancerConn, 0, len(active))}
	for _, cc := range s.discovered {
		until := cc.penalty.Load().at(now).until
		if !until.IsZero() && (snapshot.expires.IsZero() || until.Before(snapshot.expires)) {
			snapshot.expires = until
		}
	}
	for _, cc := range active {
		if len(snapshot.rpcCandidates) == 0 {
			snapshot.rpcCandidates = append(snapshot.rpcCandidates, cc)

			continue
		}
		switch cc.comparePriority(snapshot.rpcCandidates[0], now) {
		case -1:
			snapshot.rpcCandidates = append(snapshot.rpcCandidates[:0], cc)
		case 0:
			snapshot.rpcCandidates = append(snapshot.rpcCandidates, cc)
		}
	}
	s.snapshot.Store(snapshot)
}
