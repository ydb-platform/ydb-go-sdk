package balancer

import (
	"math"
	"math/rand/v2"
	"slices"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

type balancerConn struct {
	*conn.Conn

	priority policy.EndpointPriority
	banned   atomic.Bool
	penalty  atomic.Pointer[errorPenalty]
	// The first wrapper identifies uninterrupted membership in this balancer.
	// Another driver can keep the channel alive after this balancer drops the node.
	first *conn.Conn
}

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

func (c *balancerConn) addPenalty(now time.Time) {
	c.penalty.Store(&errorPenalty{
		load:  min(c.penalty.Load().at(now).load+5, 25),
		until: now.Add(5 * time.Second),
	})
}

func (c *balancerConn) pickLoad() int64 {
	load := c.InFlight.Load()
	if p := c.penalty.Load(); p != nil {
		load += p.at(time.Now()).load
	}

	return load
}

func newBalancerConn(cc *conn.Conn, priority policy.EndpointPriority, previous *balancerConn) *balancerConn {
	c := &balancerConn{Conn: cc, priority: priority, first: cc}
	if previous != nil {
		c.first = previous.first
		c.penalty.Store(previous.penalty.Load())
	}

	return c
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
	first := snapshot.rpcCandidates[s.intN(connectionCount)]
	second := snapshot.rpcCandidates[s.intN(connectionCount)]
	if second.pickLoad() < first.pickLoad() {
		return second
	}

	return first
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

// Refresh publishes the best unbanned priority group, or the banned group
// when all candidates are banned.
func (s *connectionsState) Refresh(active, spares []*balancerConn) {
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
		snapshot.rpcCandidates = active
		snapshot.spares = spares
	}
	s.snapshot.Store(snapshot)
}
