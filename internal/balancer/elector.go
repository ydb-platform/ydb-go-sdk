package balancer

import (
	"math"
	"sync/atomic"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
)

type electionSnapshot struct {
	connections  []*balancerConn
	mostlyBanned bool
}

// endpointElector combines immutable policy priorities with connection health snapshots.
type endpointElector struct {
	priorities  []policy.EndpointPriority
	connections map[endpoint.Key]*balancerConn
	rand        xrand.Rand

	snapshot atomic.Pointer[electionSnapshot]
}

func newEndpointElector(
	priorities []policy.EndpointPriority,
	connections map[endpoint.Key]*balancerConn,
	rand xrand.Rand,
) *endpointElector {
	if rand == nil {
		rand = xrand.New(xrand.WithLock())
	}
	elector := &endpointElector{
		priorities:  append([]policy.EndpointPriority(nil), priorities...),
		connections: connections,
		rand:        rand,
	}
	elector.Refresh()

	return elector
}

func (e *endpointElector) Next() *balancerConn {
	snapshot := e.snapshot.Load()
	if snapshot == nil || len(snapshot.connections) == 0 {
		return nil
	}

	connectionCount := len(snapshot.connections)
	if connectionCount == 1 {
		return snapshot.connections[0]
	}
	first := e.rand.Int(connectionCount)
	second := e.rand.Int(connectionCount - 1)
	if second >= first {
		second++
	}
	connection := snapshot.connections[first]
	if other := snapshot.connections[second]; other.inFlight.Load() < connection.inFlight.Load() {
		connection = other
	}

	return connection
}

// Refresh publishes the best unbanned priority group, or the banned group
// when all candidates are banned. It reports when most candidates become banned.
func (e *endpointElector) Refresh() (forceDiscovery bool) {
	if e == nil {
		return false
	}

	snapshot := &electionSnapshot{
		connections: make([]*balancerConn, 0, len(e.priorities)),
	}
	banned := make([]*balancerConn, 0, len(e.priorities))
	minimumHealthyPriority := uint64(math.MaxUint64)
	var eligibleCount int
	for _, candidate := range e.priorities {
		if candidate.Excluded {
			continue
		}
		connection := e.connections[candidate.Key]
		if connection == nil {
			continue
		}
		eligibleCount++
		if connection.banned.Load() {
			banned = append(banned, connection)

			continue
		}

		switch {
		case candidate.Priority < minimumHealthyPriority:
			minimumHealthyPriority = candidate.Priority
			snapshot.connections = append(snapshot.connections[:0], connection)
		case candidate.Priority == minimumHealthyPriority:
			snapshot.connections = append(snapshot.connections, connection)
		}
	}
	if len(snapshot.connections) == 0 {
		snapshot.connections = banned
	}
	snapshot.mostlyBanned = len(banned) > eligibleCount/2

	previous := e.snapshot.Swap(snapshot)

	return snapshot.mostlyBanned && (previous == nil || !previous.mostlyBanned)
}
