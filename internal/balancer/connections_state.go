package balancer

import (
	"math"
	"slices"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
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
	rand         xrand.Rand
	snapshot     atomic.Pointer[electionSnapshot]
}

type electionSnapshot struct {
	connections []*balancerConn
}

func makeConnectionsState(connections []*balancerConn, rand xrand.Rand) *connectionsState {
	if rand == nil {
		rand = xrand.New(xrand.WithLock())
	}
	s := &connectionsState{
		connections:  connections,
		connByKey:    make(map[endpoint.Key]*balancerConn, len(connections)),
		connByNodeID: make(map[uint32]*balancerConn, len(connections)),
		rand:         rand,
	}
	for _, connection := range connections {
		key := connection.priority.Key
		// We expect one endpoint key per node ID in a discovery snapshot.
		// If that key repeats, prefer the eligible entry over an excluded one.
		if old := s.connByKey[key]; old != nil && !old.priority.Excluded && connection.priority.Excluded {
			connection = old
		}
		s.connByKey[key] = connection
		s.connByNodeID[key.NodeID] = connection
	}
	s.Refresh()

	return s
}

// All returns a read-only view. Appending starts a new snapshot.
func (s *connectionsState) All() []*balancerConn {
	if s == nil {
		return nil
	}

	return slices.Clip(s.connections)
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
	first := s.rand.Int(connectionCount)
	second := s.rand.Int(connectionCount - 1)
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
func (s *connectionsState) Refresh() {
	snapshot := &electionSnapshot{
		connections: make([]*balancerConn, 0, len(s.connections)),
	}
	banned := make([]*balancerConn, 0, len(s.connections))
	minimumHealthyPriority := uint64(math.MaxUint64)
	for _, candidate := range s.connections {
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
