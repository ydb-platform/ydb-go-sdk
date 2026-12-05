package balancer

import (
	"cmp"
	"slices"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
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

// selectActiveEndpoints applies the connection limit after policy priorities
// have been calculated and before connection wrappers are acquired from the
// pool. Existing usable endpoints are preferred within the same priority
// bucket. Known unusable endpoints are selected only when no usable endpoint
// can fill the remaining slots.
func selectActiveEndpoints(
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
	maxConnections int, random xrand.Rand,
) ([]endpoint.Endpoint, []policy.EndpointPriority) {
	if maxConnections <= 0 {
		return endpoints, priorities
	}
	previousStates := collectPreviousEndpointStates(previous)

	candidates := make([]activeEndpointCandidate, 0, len(endpoints))
	for i, candidate := range endpoints {
		priority := priorities[i]
		previousState := previousStates[candidate.Key()]
		if priority.Excluded && !previousState.inFlight {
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
	random.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	slices.SortStableFunc(candidates, compareActiveEndpointCandidates)

	selectedCount := min(maxConnections, len(candidates))
	selectedEndpoints := make([]endpoint.Endpoint, 0, selectedCount)
	selectedPriorities := make([]policy.EndpointPriority, 0, selectedCount)
	for i, candidate := range candidates {
		if i >= maxConnections || candidate.priority.Excluded {
			if !candidate.inFlight {
				continue
			}
			// Keep the channel for in-flight RPCs to a node still in discovery.
			candidate.priority.Excluded = true
		}
		selectedEndpoints = append(selectedEndpoints, candidate.endpoint)
		selectedPriorities = append(selectedPriorities, candidate.priority)
	}

	return selectedEndpoints, selectedPriorities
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
