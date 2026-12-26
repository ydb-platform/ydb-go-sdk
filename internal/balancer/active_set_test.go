package balancer

import (
	"slices"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func TestSelectActiveEndpointsUnlimited(t *testing.T) {
	preferred := endpoint.New("preferred", endpoint.WithID(1), endpoint.WithLocation("local"))
	duplicate := preferred.Copy(endpoint.WithLocation("remote"))
	fallback := endpoint.New("fallback", endpoint.WithID(2), endpoint.WithLocation("remote"))
	excluded := endpoint.New("excluded", endpoint.WithID(3), endpoint.WithLocation("excluded"))
	endpoints := []endpoint.Endpoint{preferred, duplicate, fallback, excluded}

	p := userBalancers.PreferLocations(userBalancers.RandomChoice(), "local", "remote")
	p = userBalancers.PreferNearestDCWithFallBack(p)

	ctx := t.Context()
	b := newTestBalancer(t, config.New(config.WithBalancer(p)))
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, endpoints, "local"))
	current := b.connections()
	all := current.All()
	require.Len(t, all, len(endpoints))
	for i, e := range endpoints {
		require.Same(t, e, all[i].Endpoint())
	}
	active := current.snapshot.Load().active
	require.Len(t, active, 2)
	require.Same(t, all[0], active[0])
	require.Same(t, all[2], active[1])
	require.Same(t, all[0], current.Next())

	require.True(t, b.markBanned(all[0]))
	require.Same(t, all[2], current.Next())
	require.Equal(t, []*balancerConn{all[2]}, current.snapshot.Load().active)

	b.clearBans(ctx)
	require.Same(t, all[0], current.Next())
	require.ElementsMatch(t, active, current.snapshot.Load().active)

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{fallback, excluded}, "local"))
	next := b.connections()
	require.Len(t, next.All(), 2)
	active = next.snapshot.Load().active
	require.Len(t, active, 1)
	require.Same(t, fallback, active[0].Endpoint())
	require.Same(t, active[0], next.Next())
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
		endpoints, priorities, 2, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[0]}, selected)
	require.Equal(t, []policy.EndpointPriority{priorities[1], priorities[0]}, selectedPriorities)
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
	endpoints := activeSetEndpoints(1, 2, 3)
	endpoints = append(endpoints, endpoints[0])
	priorities := activeSetPriorities(endpoints)
	priorities[0].Priority = 2
	priorities[1].Priority = 1
	priorities[2].Priority = 1

	selected, _ := selectActiveEndpoints(t, nil, endpoints, priorities, 2, noShuffle)
	require.Equal(t, endpoints[:2], selected)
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
		endpoints, priorities, 2, noShuffle,
	)

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[0]}, selected)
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
	endpoints := activeSetEndpoints(1, 2, 3)
	priorities := activeSetPriorities(endpoints)
	priorities[2].Excluded = true
	pinned := testBalancerConn(t, endpoints[2], false)
	pinned.priority.Excluded = true
	pinned.InFlight.Add(1)
	previous := makeConnectionsState([]*balancerConn{pinned})

	for _, shuffle := range []func([]*balancerConn){noShuffle, reverseShuffle} {
		selected, got := selectActiveEndpoints(t, previous, endpoints, priorities, 2, shuffle)
		require.ElementsMatch(t, endpoints[:2], selected)
		require.ElementsMatch(t, priorities[:2], got)
	}
}

func TestSelectActiveEndpointsDoesNotTreatPinnedOverflowAsSticky(t *testing.T) {
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	overflow := testBalancerConn(t, endpoints[0], false)
	first := testBalancerConn(t, endpoints[1], false)
	second := testBalancerConn(t, endpoints[2], false)
	overflow.InFlight.Add(1)
	b := &Balancer{
		policy:  policy.WithMaxConnections(policy.Policy{}, 2),
		shuffle: reverseShuffle,
	}
	previous := b.makeConnectionsState(nil, []*balancerConn{overflow, first, second})
	require.Equal(t, []*balancerConn{second, first}, previous.snapshot.Load().active)

	selected, _ := selectActiveEndpoints(
		t, previous,
		endpoints, activeSetPriorities(endpoints), 2, noShuffle,
	)

	require.Equal(t, endpoints[1:3], selected)
}

func TestAdaptiveConnectionsReusePeersAfterShrink(t *testing.T) {
	b := newTestBalancer(t, config.New())
	now := time.Now()
	b.now = func() time.Time { return now }
	endpoints := activeSetEndpoints(1, 2, 3, 4, 5, 6, 7, 8)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))
	b.maybeGrow(b.connections(), 50)
	peak := activeNodeIDs(b)
	require.Len(t, peak, 4)

	slices.Reverse(endpoints)
	for _, want := range []int{3, 2} {
		now = now.Add(time.Minute)
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))
		require.Len(t, activeNodeIDs(b), want)
	}

	now = now.Add(time.Second)
	b.maybeGrow(b.connections(), 50)
	require.ElementsMatch(t, peak, activeNodeIDs(b))
}

func TestMaybeGrowKeepsNewerSnapshot(t *testing.T) {
	b := newTestBalancer(t, config.New())
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), activeSetEndpoints(1, 2, 3, 4, 5), ""))
	current := b.connections()
	require.Len(t, current.snapshot.Load().active, 2)

	var published *electionSnapshot
	now := b.now
	b.now = func() time.Time {
		b.now = now
		// Publish a new snapshot while the outer attempt still holds the old one.
		b.maybeGrow(current, 50)
		published = current.snapshot.Load()

		return now()
	}

	b.maybeGrow(current, 50)
	require.NotNil(t, published)
	require.Len(t, published.active, 4)
	require.Same(t, published, current.snapshot.Load())
}

func selectActiveEndpoints(
	t *testing.T,
	previous *connectionsState,
	endpoints []endpoint.Endpoint,
	priorities []policy.EndpointPriority,
	limit int,
	shuffle func([]*balancerConn),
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

func noShuffle([]*balancerConn) {}

func reverseShuffle(candidates []*balancerConn) {
	slices.Reverse(candidates)
}
