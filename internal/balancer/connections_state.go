package balancer

import (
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
	inFlight *atomic.Int64
}

func newBalancerConn(cc *conn.Conn, priority policy.EndpointPriority, previous *balancerConn) *balancerConn {
	if previous != nil {
		return &balancerConn{Conn: cc, priority: priority, inFlight: previous.inFlight}
	}

	return &balancerConn{Conn: cc, priority: priority, inFlight: new(atomic.Int64)}
}

type connectionsState struct {
	connections  []*balancerConn
	connByKey    map[endpoint.Key]*balancerConn
	connByNodeID map[uint32]*balancerConn
	rand         xrand.Rand
	snapshot     atomic.Pointer[electionSnapshot]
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
