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
	sticky   bool
	usable   bool
	inFlight bool
}

type previousEndpointState struct {
	banned   bool
	sticky   bool
	inFlight bool
}

func (b *Balancer) acquireDiscoveredConnections(
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
) ([]*balancerConn, []policy.EndpointPriority, error) {
	limit := b.policy.MaxConnections()
	candidates := rankActiveEndpoints(previous, endpoints, priorities, limit, b.random)
	capacity := len(candidates)
	if limit > 0 {
		capacity = min(limit, capacity)
	}
	connections := make([]*balancerConn, 0, capacity)
	selectedPriorities := make([]policy.EndpointPriority, 0, capacity)
	var activeCount int
	var activeErr error
	for _, candidate := range candidates {
		priority := candidate.priority
		if limit > 0 && activeCount == limit {
			if !candidate.inFlight {
				continue
			}
			priority.Excluded = true
		}

		cc, err := b.pool.Get(candidate.endpoint)
		if err != nil {
			if errors.Is(err, conn.ErrClosedPool) {
				return connections, nil, err
			}
			if !priority.Excluded && activeErr == nil {
				activeErr = err
			}

			continue
		}
		connections = append(connections, newBalancerConn(cc, previous.byKey(priority.Key)))
		selectedPriorities = append(selectedPriorities, priority)
		if !priority.Excluded {
			activeCount++
		}
	}
	if activeCount == 0 && activeErr != nil {
		return connections, nil, activeErr
	}

	return connections, selectedPriorities, nil
}

func rankActiveEndpoints(
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
	limit int, random xrand.Rand,
) []activeEndpointCandidate {
	var previousStates map[endpoint.Key]previousEndpointState
	if limit > 0 {
		previousStates = collectPreviousEndpointStates(previous)
	}

	candidates := make([]activeEndpointCandidate, 0, len(endpoints))
	for i, candidate := range endpoints {
		priority := priorities[i]
		previousState := previousStates[priority.Key]
		if limit > 0 && priority.Excluded && !previousState.inFlight {
			continue
		}
		candidates = append(candidates, activeEndpointCandidate{
			endpoint: candidate,
			priority: priority,
			sticky:   previousState.sticky,
			usable:   !previousState.banned,
			inFlight: previousState.inFlight,
		})
	}
	if limit > 0 {
		random.Shuffle(len(candidates), func(i, j int) {
			candidates[i], candidates[j] = candidates[j], candidates[i]
		})
		slices.SortStableFunc(candidates, compareActiveEndpointCandidates)
	}

	return candidates
}

func collectPreviousEndpointStates(previous *connectionsState) map[endpoint.Key]previousEndpointState {
	if previous == nil {
		return nil
	}
	states := make(map[endpoint.Key]previousEndpointState, len(previous.all))
	for _, priority := range previous.elector.priorities {
		if connection := previous.byKey(priority.Key); connection != nil {
			banned := connection.banned.Load()
			states[priority.Key] = previousEndpointState{
				banned:   banned,
				sticky:   !priority.Excluded && !banned,
				inFlight: connection.inFlight.Load() > 0,
			}
		}
	}

	return states
}

func compareActiveEndpointCandidates(lhs, rhs activeEndpointCandidate) int {
	if lhs.priority.Excluded != rhs.priority.Excluded {
		if lhs.priority.Excluded {
			return 1
		}

		return -1
	}
	if lhs.usable != rhs.usable {
		if lhs.usable {
			return -1
		}

		return 1
	}
	if priorityComparison := cmp.Compare(lhs.priority.Priority, rhs.priority.Priority); priorityComparison != 0 {
		return priorityComparison
	}
	if lhs.sticky != rhs.sticky {
		if lhs.sticky {
			return -1
		}

		return 1
	}

	return 0
}
