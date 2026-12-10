package balancer

import (
	"math"
	"math/rand/v2"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

type balancerConn struct {
	*conn.Conn

	priority policy.EndpointPriority
	banned   atomic.Bool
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

type connectionsState struct {
	discovered   []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	snapshot     atomic.Pointer[electionSnapshot]
}

type electionSnapshot struct {
	// Without a limit, active includes all discovery entries, even excluded ones.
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
	limited := b.policy.MaxConnections() > 0
	for _, discovered := range connections {
		key := discovered.priority.Key
		selected := discovered
		// A limited set takes one slot per key, using its best eligible priority.
		if old := s.connByKey[key]; old != nil && !old.priority.Excluded &&
			(discovered.priority.Excluded || limited && old.priority.Priority < discovered.priority.Priority) {
			selected = old
		}
		s.connByKey[key] = selected
		// Several addresses can reach the same node. A pin uses the last one
		// in discovery order and does not try another address if it is banned.
		s.connByNodeID[key.NodeID] = selected
	}

	b.refreshActiveSet(s, b.discoveryRanks(previous))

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

// Refresh publishes the best unbanned priority group, or the banned group
// when all candidates are banned.
func (s *connectionsState) Refresh(active []*balancerConn) {
	snapshot := &electionSnapshot{
		active:        active,
		rpcCandidates: make([]*balancerConn, 0, len(active)),
	}
	banned := make([]*balancerConn, 0, len(active))
	minimumHealthyPriority := uint64(math.MaxUint64)
	for _, candidate := range active {
		priority := candidate.priority
		if priority.Excluded {
			continue
		}
		// Duplicate discovery entries share the same wrapper for election and bans.
		connection := s.connByKey[priority.Key]
		if connection.banned.Load() {
			banned = append(banned, connection)

			continue
		}

		switch {
		case priority.Priority < minimumHealthyPriority:
			minimumHealthyPriority = priority.Priority
			snapshot.rpcCandidates = append(snapshot.rpcCandidates[:0], connection)
		case priority.Priority == minimumHealthyPriority:
			snapshot.rpcCandidates = append(snapshot.rpcCandidates, connection)
		}
	}
	if len(snapshot.rpcCandidates) == 0 {
		snapshot.rpcCandidates = banned
	}
	s.snapshot.Store(snapshot)
}
