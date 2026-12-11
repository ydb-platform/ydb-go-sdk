package balancer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func TestSelectActiveEndpointsUnlimited(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	connections := []*balancerConn{
		testBalancerConn(t, endpoints[0], false),
		testBalancerConn(t, endpoints[1], false),
	}
	connections[1].priority.Excluded = true

	for _, limit := range []int{0, -1} {
		b := &Balancer{policy: policy.WithMaxConnections(policy.Policy{}, limit)}
		snapshot := b.makeConnectionsState(nil, connections).snapshot.Load()
		require.Equal(t, connections, snapshot.active)
		require.Equal(t, connections[:1], snapshot.rpcCandidates)
	}
}

func TestSelectActiveEndpointsUsesPriorityBeforeStickiness(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	priorities := []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key()},
		{Key: endpoints[2].Key()},
		{Key: endpoints[3].Key(), Priority: 1},
	}
	previous := []*balancerConn{
		testBalancerConn(t, endpoints[1], false),
		testBalancerConn(t, endpoints[3], false),
	}
	previous[1].priority.Priority = 1

	selected, selectedPriorities := selectActiveEndpoints(
		t, makeConnectionsState(previous),
		endpoints, priorities, 3, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[0], endpoints[2]}, selected)
	require.Equal(t, []policy.EndpointPriority{priorities[1], priorities[0], priorities[2]}, selectedPriorities)
}

func TestSelectActiveEndpointsFillsFromFallbackPriority(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3)
	priorities := []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Priority: 1},
		{Key: endpoints[2].Key(), Priority: 1},
	}

	selected, selectedPriorities := selectActiveEndpoints(
		t, nil, endpoints, priorities, 2, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[0], endpoints[1]}, selected)
	require.Equal(t, []policy.EndpointPriority{priorities[0], priorities[1]}, selectedPriorities)
}

func TestSelectActiveEndpointsUsesBestDuplicatePriority(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	endpoints = append(endpoints, endpoints[0])
	priorities := activeSetPriorities(endpoints)
	priorities[1].Priority = 1
	priorities[2].Priority = 2

	selected, _ := selectActiveEndpoints(t, nil, endpoints, priorities, 1, noShuffle)
	require.Equal(t, endpoints[:1], selected)
}

func TestSelectActiveEndpointsReplacesBannedConnections(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	priorities := activeSetPriorities(endpoints)
	previous := []*balancerConn{
		testBalancerConn(t, endpoints[0], true),
		testBalancerConn(t, endpoints[1], false),
	}

	selected, _ := selectActiveEndpoints(
		t, makeConnectionsState(previous),
		endpoints, priorities, 2, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[2]}, selected)
}

func TestSelectActiveEndpointsUsesPriorityBeforePreviousBans(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3)
	priorities := []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key()},
		{Key: endpoints[2].Key(), Priority: 1},
	}
	previous := []*balancerConn{
		testBalancerConn(t, endpoints[0], true),
		testBalancerConn(t, endpoints[2], false),
	}
	previous[1].priority.Priority = 1

	selected, _ := selectActiveEndpoints(
		t, makeConnectionsState(previous),
		endpoints, priorities, 3, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[0], endpoints[2]}, selected)
}

func TestSelectActiveEndpointsExcludesIneligibleEndpoints(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	priorities := []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
	}
	previous := []*balancerConn{testBalancerConn(t, endpoints[0], false)}

	selected, selectedPriorities := selectActiveEndpoints(
		t, makeConnectionsState(previous),
		endpoints, priorities, 3, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[0]}, selected)
	require.Equal(t, []policy.EndpointPriority{priorities[0]}, selectedPriorities)
}

func TestSelectActiveEndpointsRandomizesNewCandidates(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3)

	selected, _ := selectActiveEndpoints(
		t, &connectionsState{}, endpoints, activeSetPriorities(endpoints), 2, reverseShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[2], endpoints[1]}, selected)
}

func TestActiveExcludedPinDoesNotConsumeSelectionSlot(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	priorities := activeSetPriorities(endpoints)
	priorities[1].Excluded = true
	pinned := testBalancerConn(t, endpoints[1], false)
	pinned.priority.Excluded = true
	pinned.InFlight.Add(1)
	previous := makeConnectionsState([]*balancerConn{pinned})

	for _, shuffle := range []func(int, func(int, int)){noShuffle, reverseShuffle} {
		selected, got := selectActiveEndpoints(t, previous, endpoints, priorities, 1, shuffle)
		require.Equal(t, endpoints[:1], selected)
		require.Equal(t, priorities[:1], got)
	}
}

func TestSelectActiveEndpointsDoesNotTreatPinnedOverflowAsSticky(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3)
	overflow := testBalancerConn(t, endpoints[0], false)
	active := testBalancerConn(t, endpoints[1], false)
	overflow.InFlight.Add(1)
	b := &Balancer{
		policy:  policy.WithMaxConnections(policy.Policy{}, 1),
		shuffle: reverseShuffle,
	}
	previous := b.makeConnectionsState(nil, []*balancerConn{overflow, active})
	require.Same(t, active, previous.Next())

	selected, _ := selectActiveEndpoints(
		t, previous,
		endpoints, activeSetPriorities(endpoints), 1, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1]}, selected)
}

func selectActiveEndpoints(
	t *testing.T,
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
	limit int,
	shuffle func(int, func(int, int)),
) ([]endpoint.Endpoint, []policy.EndpointPriority) {
	connections := make([]*balancerConn, 0, len(endpoints))
	for i, e := range endpoints {
		cc := testBalancerConn(t, e, false)
		cc.priority = priorities[i]
		connections = append(connections, cc)
	}
	b := &Balancer{policy: policy.WithMaxConnections(policy.Policy{}, limit), shuffle: shuffle}
	current := b.makeConnectionsState(previous, connections)
	var selected []endpoint.Endpoint
	var selectedPriorities []policy.EndpointPriority
	for _, cc := range current.snapshot.Load().active {
		selected = append(selected, cc.Endpoint())
		selectedPriorities = append(selectedPriorities, cc.priority)
	}

	return selected, selectedPriorities
}

func activeSetEndpoints(nodeIDs ...uint32) []endpoint.Endpoint {
	result := make([]endpoint.Endpoint, len(nodeIDs))
	for i, nodeID := range nodeIDs {
		result[i] = endpoint.New(string(rune('a'+i)), endpoint.WithID(nodeID))
	}

	return result
}

func activeSetPriorities(endpoints []endpoint.Endpoint) []policy.EndpointPriority {
	result := make([]policy.EndpointPriority, len(endpoints))
	for i, candidate := range endpoints {
		result[i] = policy.EndpointPriority{Key: candidate.Key()}
	}

	return result
}

func noShuffle(int, func(int, int)) {}

func reverseShuffle(n int, swap func(int, int)) {
	for i, j := 0, n-1; i < j; i, j = i+1, j-1 {
		swap(i, j)
	}
}
