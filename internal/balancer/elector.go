package balancer

import "math"

type electionSnapshot struct {
	connections  []*balancerConn
	mostlyBanned bool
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
	if other := snapshot.connections[second]; other.inFlight.Load() < connection.inFlight.Load() {
		connection = other
	}

	return connection
}

// Refresh publishes the best unbanned priority group, or the banned group
// when all candidates are banned. It reports when most candidates become banned.
func (s *connectionsState) Refresh() (forceDiscovery bool) {
	if s == nil {
		return false
	}

	snapshot := &electionSnapshot{
		connections: make([]*balancerConn, 0, len(s.connections)),
	}
	banned := make([]*balancerConn, 0, len(s.connections))
	minimumHealthyPriority := uint64(math.MaxUint64)
	var eligibleCount int
	for _, candidate := range s.connections {
		priority := candidate.priority
		if priority.Excluded {
			continue
		}
		// Duplicate discovery entries share the same wrapper for election and bans.
		connection := s.connByKey[priority.Key]
		eligibleCount++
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
	snapshot.mostlyBanned = len(banned) > eligibleCount/2

	previous := s.snapshot.Swap(snapshot)

	return snapshot.mostlyBanned && (previous == nil || !previous.mostlyBanned)
}
