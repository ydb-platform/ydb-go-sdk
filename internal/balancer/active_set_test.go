package balancer

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xrand"
)

func TestSelectActiveEndpointsUnlimited(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	priorities := []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
	}

	selected, selectedPriorities := selectActiveEndpoints(
		t, nil, endpoints, priorities, 0, nil,
	)
	require.Equal(t, endpoints, selected)
	require.Equal(t, priorities, selectedPriorities)

	selected, selectedPriorities = selectActiveEndpoints(
		t, nil, endpoints, priorities, -1, nil,
	)
	require.Equal(t, endpoints, selected)
	require.Equal(t, priorities, selectedPriorities)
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

	selected, selectedPriorities := selectActiveEndpoints(
		t, newConnectionsStateWithPriorities(previous, priorities, nil),
		endpoints, priorities, 3, noShuffleRand{},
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
		t, nil, endpoints, priorities, 2, noShuffleRand{},
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[0], endpoints[1]}, selected)
	require.Equal(t, []policy.EndpointPriority{priorities[0], priorities[1]}, selectedPriorities)
}

func TestSelectActiveEndpointsReplacesBannedConnections(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	priorities := activeSetPriorities(endpoints)
	previous := []*balancerConn{
		testBalancerConn(t, endpoints[0], true),
		testBalancerConn(t, endpoints[1], false),
	}

	selected, _ := selectActiveEndpoints(
		t, newConnectionsStateWithPriorities(previous, priorities, nil),
		endpoints, priorities, 2, noShuffleRand{},
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[2]}, selected)
}

func TestSelectActiveEndpointsUsesBannedConnectionsAsLastResort(t *testing.T) {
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

	selected, _ := selectActiveEndpoints(
		t, newConnectionsStateWithPriorities(previous, priorities, nil),
		endpoints, priorities, 3, noShuffleRand{},
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[2], endpoints[0]}, selected)
}

func TestSelectActiveEndpointsExcludesIneligibleEndpoints(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	priorities := []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
	}
	previous := []*balancerConn{testBalancerConn(t, endpoints[0], false)}

	selected, selectedPriorities := selectActiveEndpoints(
		t, newConnectionsStateWithPriorities(previous, priorities, nil),
		endpoints, priorities, 3, noShuffleRand{},
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[0]}, selected)
	require.Equal(t, []policy.EndpointPriority{priorities[0]}, selectedPriorities)
}

func TestSelectActiveEndpointsRandomizesNewCandidates(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3)

	selected, _ := selectActiveEndpoints(
		t, nil, endpoints, activeSetPriorities(endpoints), 2, reverseRand{},
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[2], endpoints[1]}, selected)
}

func TestActiveExcludedPinDoesNotConsumeSelectionSlot(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2)
	priorities := activeSetPriorities(endpoints)
	priorities[1].Excluded = true
	pinned := testBalancerConn(t, endpoints[1], false)
	pinned.inFlight.Add(1)
	previous := newConnectionsStateWithPriorities([]*balancerConn{pinned}, priorities[1:], nil)

	for _, random := range []xrand.Rand{noShuffleRand{}, reverseRand{}} {
		selected, got := selectActiveEndpoints(t, previous, endpoints, priorities, 1, random)
		require.Equal(t, endpoints, selected)
		require.Equal(t, priorities, got)
	}
}

func TestSelectActiveEndpointsDoesNotTreatPinnedOverflowAsSticky(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3)
	previous := []*balancerConn{
		testBalancerConn(t, endpoints[1], false),
		testBalancerConn(t, endpoints[0], false),
	}
	previousPriorities := []policy.EndpointPriority{
		{Key: endpoints[1].Key()},
		{Key: endpoints[0].Key(), Excluded: true},
	}

	selected, _ := selectActiveEndpoints(
		t, newConnectionsStateWithPriorities(previous, previousPriorities, nil),
		endpoints, activeSetPriorities(endpoints), 1, noShuffleRand{},
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1]}, selected)
}

func TestCompareActiveEndpointCandidatesPlacesUsableFirst(t *testing.T) {
	require.Positive(t, compareActiveEndpointCandidates(
		activeEndpointCandidate{usable: false},
		activeEndpointCandidate{usable: true},
	))
}

func selectActiveEndpoints(
	t *testing.T,
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
	limit int,
	random xrand.Rand,
) ([]endpoint.Endpoint, []policy.EndpointPriority) {
	ctx := t.Context()
	pool := conn.NewPool(ctx, config.New())
	t.Cleanup(func() { require.NoError(t, pool.RemoveRef(ctx)) })
	b := &Balancer{pool: pool, policy: policy.WithMaxConnections(policy.Policy{}, limit), random: random}
	connections, selectedPriorities, err := b.acquireDiscoveredConnections(previous, endpoints, priorities)
	require.NoError(t, err)
	selected := make([]endpoint.Endpoint, 0, len(connections))
	for _, connection := range connections {
		selected = append(selected, connection.Endpoint())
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

type noShuffleRand struct{}

func (noShuffleRand) Int64(int64) int64           { return 0 }
func (noShuffleRand) Int(int) int                 { return 0 }
func (noShuffleRand) Shuffle(int, func(int, int)) {}

type reverseRand struct{}

func (reverseRand) Int64(int64) int64 { return 0 }
func (reverseRand) Int(int) int       { return 0 }
func (reverseRand) Shuffle(n int, swap func(int, int)) {
	for i, j := 0, n-1; i < j; i, j = i+1, j-1 {
		swap(i, j)
	}
}
