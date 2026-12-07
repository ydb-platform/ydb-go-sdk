package balancer

import (
	"cmp"
	"errors"
	"slices"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
)

type activeEndpointCandidate struct {
	endpoint endpoint.Endpoint
	priority policy.EndpointPriority
	previous *balancerConn
	sticky   bool
	usable   bool
	inFlight bool
}

func (b *Balancer) acquireDiscoveredConnections(
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
) ([]*balancerConn, error) {
	limit := b.policy.MaxConnections()
	candidates := rankActiveEndpoints(previous, endpoints, priorities, limit, b.random)
	capacity := len(candidates)
	if limit > 0 {
		capacity = min(limit, capacity)
	}
	connections := make([]*balancerConn, 0, capacity)
	seen := make(map[endpoint.Key]bool)
	var activeCount int
	var activeErr error
	for _, candidate := range candidates {
		priority := candidate.priority
		if limit > 0 && seen[priority.Key] {
			continue
		}
		if limit > 0 && activeCount == limit {
			if !candidate.inFlight {
				continue
			}
			priority.Excluded = true
		}

		cc, err := b.pool.Get(candidate.endpoint)
		if err != nil {
			if errors.Is(err, conn.ErrClosedPool) {
				return connections, err
			}
			if !priority.Excluded && activeErr == nil {
				activeErr = err
			}

			continue
		}
		if limit > 0 {
			seen[priority.Key] = true
		}
		connections = append(connections, newBalancerConn(cc, priority, candidate.previous))
		if !priority.Excluded {
			activeCount++
		}
	}
	if activeCount == 0 && activeErr != nil {
		return connections, activeErr
	}

	return connections, nil
}

// Clearing bans can promote a displaced channel without opening or closing any channels.
func (b *Balancer) restoreActiveSet(current *connectionsState) {
	limit := b.policy.MaxConnections()
	candidates := rankActiveEndpoints(current, b.lastDiscovered, b.lastPriorities, limit, b.random)
	for _, cc := range current.All() {
		cc.priority.Excluded = true
	}
	for _, candidate := range candidates {
		cc := candidate.previous
		if cc == nil || candidate.priority.Excluded || !cc.priority.Excluded {
			continue
		}
		cc.priority = candidate.priority
		limit--
		if limit == 0 {
			return
		}
	}
}

// replaceBanned runs under closeMu, which protects priority changes and election refreshes.
// Keep the displaced channel for outstanding RPCs and its ban until discovery clears it.
func (b *Balancer) replaceBanned(current *connectionsState, banned *balancerConn) {
	candidates := rankActiveEndpoints(current, b.lastDiscovered, b.lastPriorities, b.policy.MaxConnections(), b.random)
	for _, candidate := range candidates {
		if candidate.priority.Excluded || !candidate.usable || candidate.sticky {
			continue
		}
		connections := current.All()
		if spare := candidate.previous; spare != nil {
			spare.priority = candidate.priority
		} else {
			cc, err := b.pool.Get(candidate.endpoint)
			if err != nil {
				continue
			}
			connections = append(connections, newBalancerConn(cc, candidate.priority, nil))
		}
		banned.priority.Excluded = true
		b.connectionsState.Store(makeConnectionsState(connections, current.rand))

		return
	}
	current.Refresh()
}

func rankActiveEndpoints(
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
	limit int, random xrand.Rand,
) []activeEndpointCandidate {
	candidates := make([]activeEndpointCandidate, 0, len(endpoints))
	for i, e := range endpoints {
		candidate := activeEndpointCandidate{
			endpoint: e,
			priority: priorities[i],
			previous: previous.byKey(priorities[i].Key),
			usable:   true,
		}
		if old := candidate.previous; old != nil {
			candidate.usable = !old.banned.Load()
			candidate.sticky = !old.priority.Excluded && candidate.usable
			candidate.inFlight = old.InFlight.Load() > 0
		}
		if candidate.priority.Excluded && !candidate.inFlight {
			continue
		}
		candidates = append(candidates, candidate)
	}
	if limit > 0 {
		random.Shuffle(len(candidates), func(i, j int) {
			candidates[i], candidates[j] = candidates[j], candidates[i]
		})
		slices.SortStableFunc(candidates, compareActiveEndpointCandidates)
	}

	return candidates
}

func compareActiveEndpointCandidates(lhs, rhs activeEndpointCandidate) int {
	if lhs.priority.Excluded != rhs.priority.Excluded {
		if lhs.priority.Excluded {
			return 1
		}

		return -1
	}
	// Discovery clears bans, so a past failure only breaks ties within a priority.
	if priorityComparison := cmp.Compare(lhs.priority.Priority, rhs.priority.Priority); priorityComparison != 0 {
		return priorityComparison
	}
	if lhs.usable != rhs.usable {
		if lhs.usable {
			return -1
		}

		return 1
	}
	if lhs.sticky != rhs.sticky {
		if lhs.sticky {
			return -1
		}

		return 1
	}

	return 0
}
