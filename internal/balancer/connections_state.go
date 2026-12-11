package balancer

import (
	"math"
	"math/rand/v2"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

type balancerConn struct {
	*conn.Conn

	priority  policy.EndpointPriority
	banReason atomic.Uint32
	// The first wrapper identifies uninterrupted membership in this balancer.
	// Another driver can keep the channel alive after this balancer drops the node.
	first *conn.Conn
}

func newBalancerConn(cc *conn.Conn, priority policy.EndpointPriority, previous *balancerConn) *balancerConn {
	first := cc
	if previous != nil {
		first = previous.first
	}

	return &balancerConn{Conn: cc, priority: priority, first: first}
}

func (c *balancerConn) isBanned() bool {
	return banReason(c.banReason.Load()) != banNone
}

type connectionsState struct {
	discovered   []*balancerConn
	eligible     int
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	snapshot     atomic.Pointer[electionSnapshot]
}

type electionSnapshot struct {
	active        []*balancerConn
	rpcCandidates []*balancerConn
	activeTarget  int // Preserved across temporary endpoint shortages.
	nextGrowth    time.Time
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

	for _, cc := range s.connByKey {
		if !cc.priority.Excluded {
			s.eligible++
		}
	}

	next := electionSnapshot{activeTarget: initialActiveTarget}
	if previous != nil {
		if snapshot := previous.snapshot.Load(); snapshot != nil {
			next.activeTarget = max(next.activeTarget, snapshot.activeTarget)
			next.nextGrowth = snapshot.nextGrowth
		}
	}
	if cap := b.policy.MaxConnections(); cap > 0 {
		next.activeTarget = min(next.activeTarget, cap)
	}
	var ranks map[endpoint.Key]activeSelectionRank
	if s.eligible > next.activeTarget {
		ranks = discoveryRanks(previous)
	}
	candidates := b.selectCandidates(s, ranks, next.activeTarget)
	s.Refresh(next, candidates)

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

// Refresh publishes the best unbanned priority group from the active set,
// or the full candidate set when all candidates are banned.
func (s *connectionsState) Refresh(snapshot electionSnapshot, candidates []*balancerConn) {
	snapshot.active = candidates[:min(len(candidates), snapshot.activeTarget)]
	snapshot.rpcCandidates = make([]*balancerConn, 0, len(snapshot.active))
	minimumHealthyPriority := uint64(math.MaxUint64)
	for _, connection := range snapshot.active {
		if connection.isBanned() {
			continue
		}

		priority := connection.priority.Priority
		switch {
		case priority < minimumHealthyPriority:
			minimumHealthyPriority = priority
			snapshot.rpcCandidates = append(snapshot.rpcCandidates[:0], connection)
		case priority == minimumHealthyPriority:
			snapshot.rpcCandidates = append(snapshot.rpcCandidates, connection)
		}
	}
	if len(snapshot.rpcCandidates) == 0 {
		snapshot.rpcCandidates = candidates
	}
	s.snapshot.Store(&snapshot)
}
