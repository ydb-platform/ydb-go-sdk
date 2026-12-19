package balancer

import (
	"math"
	"math/rand/v2"
	"slices"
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
	active        []*balancerConn
	rpcCandidates []*balancerConn
	spares        []*balancerConn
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

	s.Refresh(b.selectActive(s, b.discoveryRanks(previous)))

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
	if len(snapshot.spares) > 0 {
		// A live stream can make a recovered node lose every load comparison.
		return snapshot.rpcCandidates[s.intN(connectionCount)]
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

func (s *connectionsState) advanceFallback(failed *balancerConn) {
	current := s.snapshot.Load()
	if len(current.spares) == 0 {
		return
	}
	i := slices.Index(current.rpcCandidates, failed)
	if i < 0 {
		return
	}

	next := *current
	next.rpcCandidates = slices.Clone(current.rpcCandidates)
	next.rpcCandidates[i] = current.spares[0]
	next.spares = append(current.spares[1:], failed)
	s.snapshot.Store(&next)
}

// Refresh publishes the best unbanned priority group.
func (s *connectionsState) Refresh(active []*balancerConn) {
	snapshot := &electionSnapshot{
		active:        active,
		rpcCandidates: make([]*balancerConn, 0, len(active)),
	}
	minimumHealthyPriority := uint64(math.MaxUint64)
	for _, connection := range active {
		if connection.banned.Load() {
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
		// An endpoint evicted from the active set may recover before discovery.
		for _, cc := range s.discovered {
			if !s.excluded(cc) {
				snapshot.rpcCandidates = append(snapshot.rpcCandidates, cc)
			}
		}
		if len(snapshot.rpcCandidates) > len(active) {
			start := s.intN(len(snapshot.rpcCandidates))
			candidates := slices.Concat(snapshot.rpcCandidates[start:], snapshot.rpcCandidates[:start])
			snapshot.rpcCandidates = candidates[:len(active)]
			snapshot.spares = candidates[len(active):]
		}
	}
	s.snapshot.Store(snapshot)
}
