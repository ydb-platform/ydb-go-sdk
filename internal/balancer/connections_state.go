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

	banned   atomic.Bool
	inFlight *atomic.Int64
}

func newBalancerConn(cc *conn.Conn, previous *balancerConn) *balancerConn {
	if previous != nil {
		return &balancerConn{Conn: cc, inFlight: previous.inFlight}
	}

	return &balancerConn{Conn: cc, inFlight: new(atomic.Int64)}
}

type connectionsState struct {
	connByNodeID map[uint32]*balancerConn
	elector      *endpointElector

	all []*balancerConn
}

func newConnectionsStateWithPriorities(
	connections []*balancerConn,
	priorities []policy.EndpointPriority,
	rand xrand.Rand,
) *connectionsState {
	connectionsByKey := make(map[endpoint.Key]*balancerConn, len(connections))
	for _, connection := range connections {
		connectionsByKey[connection.Endpoint().Key()] = connection
	}
	result := &connectionsState{
		connByNodeID: connsToNodeIDMap(connections),
		all:          append([]*balancerConn(nil), connections...),
	}
	result.elector = newEndpointElector(priorities, connectionsByKey, rand)

	return result
}

func (s *connectionsState) All() []*balancerConn {
	if s == nil {
		return nil
	}

	return slices.Clone(s.all)
}

func (s *connectionsState) byKey(key endpoint.Key) *balancerConn {
	if s == nil {
		return nil
	}

	return s.elector.connections[key]
}

func (s *connectionsState) preferConnection(nodeID uint32) *balancerConn {
	if connection := s.connByNodeID[nodeID]; connection != nil && !connection.banned.Load() {
		return connection
	}

	return nil
}

func connsToNodeIDMap(connections []*balancerConn) map[uint32]*balancerConn {
	if len(connections) == 0 {
		return nil
	}
	nodes := make(map[uint32]*balancerConn, len(connections))
	for _, connection := range connections {
		nodes[connection.Endpoint().NodeID()] = connection
	}

	return nodes
}
