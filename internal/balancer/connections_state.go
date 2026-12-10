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
	connections  []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	intN         func(int) int
	snapshot     atomic.Pointer[electionSnapshot]
}

type electionSnapshot struct {
	active      []*balancerConn
	connections []*balancerConn
}

func (b *Balancer) makeConnectionsState(previous *connectionsState, connections []*balancerConn) *connectionsState {
	s := &connectionsState{
		connections:  connections,
		connByKey:    make(map[endpoint.Key]*balancerConn, len(connections)),
		connByNodeID: make(map[uint32]*balancerConn, len(connections)),
		intN:         rand.IntN,
	}
	limited := b.policy.MaxConnections() > 0
	for _, connection := range connections {
		key := connection.priority.Key
		// We expect one endpoint key per node ID in a discovery snapshot.
		// A limited set takes one slot per key, using its best eligible priority.
		if old := s.connByKey[key]; old != nil && !old.priority.Excluded &&
			(connection.priority.Excluded || limited && old.priority.Priority < connection.priority.Priority) {
			connection = old
		}
		s.connByKey[key] = connection
		s.connByNodeID[key.NodeID] = connection
	}

	b.refreshActiveSet(s, previous)

	return s
}

// All returns a read-only view of the discovered connections.
func (s *connectionsState) All() []*balancerConn {
	if s == nil {
		return nil
	}

	return s.connections
}

func (s *connectionsState) byKey(key endpoint.Key) *balancerConn {
	if s == nil {
		return nil
	}

	return s.connByKey[key]
}

func (s *connectionsState) Next() *balancerConn {
	snapshot := s.snapshot.Load()
	if snapshot == nil || len(snapshot.connections) == 0 {
		return nil
	}

	connectionCount := len(snapshot.connections)
	if connectionCount == 1 {
		return snapshot.connections[0]
	}
	first := s.intN(connectionCount)
	second := s.intN(connectionCount - 1)
	if second >= first {
		second++
	}
	connection := snapshot.connections[first]
	if other := snapshot.connections[second]; other.InFlight.Load() < connection.InFlight.Load() {
		connection = other
	}

	return connection
}

// Refresh publishes the best unbanned priority group, or the banned group
// when all candidates are banned.
func (s *connectionsState) Refresh(active []*balancerConn) {
	snapshot := &electionSnapshot{
		active:      active,
		connections: make([]*balancerConn, 0, len(active)),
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
			snapshot.connections = append(snapshot.connections[:0], connection)
		case priority.Priority == minimumHealthyPriority:
			snapshot.connections = append(snapshot.connections, connection)
		}
	}
	if len(snapshot.connections) == 0 {
		snapshot.connections = banned
	}
	s.snapshot.Store(snapshot)
}
