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

func TestAdaptiveActiveSet(t *testing.T) {
	b, clock := newTestBalancerWithClock(t, config.New())
	nodes := activeSetEndpoints(1, 2, 3, 4, 5, 6)
	update := func() {
		t.Helper()
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	}
	update()
	initial := activeNodeIDs(b)
	require.Len(t, initial, 2)
	setLoad := holdRPCs(t, b)
	setLoad(49)
	require.Equal(t, initial, activeNodeIDs(b))
	setLoad(50)
	peak := activeNodeIDs(b)
	require.Len(t, peak, 4)
	require.Subset(t, peak, initial)

	slices.Reverse(nodes)
	setLoad(59)
	clock.Advance(time.Minute)
	update()
	require.Equal(t, peak, activeNodeIDs(b), "the first low sample starts the quiet minute")
	setLoad(60)
	clock.Advance(time.Minute)
	update()
	require.Equal(t, peak, activeNodeIDs(b))
	setLoad(59)
	clock.Advance(time.Minute)
	update()
	clock.Advance(59 * time.Second)
	update()
	require.Equal(t, peak, activeNodeIDs(b), "a sample at 15 RPCs per node resets the quiet minute")
	setLoad(60)
	setLoad(59)
	clock.Advance(time.Second)
	update()
	require.Len(t, activeNodeIDs(b), 3, "a spike between samples does not reset the quiet minute")
	setLoad(0)
	clock.Advance(time.Minute)
	update()
	require.Len(t, activeNodeIDs(b), 3, "59 RPCs were above the low threshold for three nodes")
	clock.Advance(time.Minute)
	update()
	require.Equal(t, initial, activeNodeIDs(b))
	setLoad(50)
	require.Equal(t, peak, activeNodeIDs(b))
	update()
	setLoad(99)
	require.Len(t, activeNodeIDs(b), 4)
	setLoad(100)
	require.Len(t, activeNodeIDs(b), 6)
	setLoad(50)
	clock.Advance(time.Minute)
	update()
	require.Len(t, activeNodeIDs(b), 5, "only discovery samples reset the quiet minute")
}

func TestAdaptiveActiveSetAfterSlowFailures(t *testing.T) {
	b, clock := newTestBalancerWithClock(t, config.New())
	b.shuffle = noShuffle
	nodes := activeSetEndpoints(1, 2, 3, 4)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))

	clock.Advance(6 * time.Second)
	b.penalize(b.connections().connByNodeID[1], failurePenalty)
	require.Equal(t, []uint32{2, 3}, activeNodeIDs(b))
	clock.Advance(6 * time.Second)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	b.penalize(b.connections().connByNodeID[2], failurePenalty)
	require.ElementsMatch(t, []uint32{3, 4}, activeNodeIDs(b))
}

func TestAdaptiveActiveSetAddsNewSpares(t *testing.T) {
	b, clock := newTestBalancerWithClock(t, config.New())
	nodes := activeSetEndpoints(1, 2, 3, 4, 5, 6)
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes[:4], ""))
	b.shuffle = reverseShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	require.ElementsMatch(t, []uint32{1, 2}, activeNodeIDs(b))

	setLoad := holdRPCs(t, b)
	setLoad(60)
	require.ElementsMatch(t, []uint32{1, 2, 5, 6}, activeNodeIDs(b))
	setLoad(0)
	slices.Reverse(nodes)
	for range 3 {
		clock.Advance(time.Minute)
		require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	}
	require.Len(t, activeNodeIDs(b), 2)
	setLoad(60)
	require.ElementsMatch(t, []uint32{1, 2, 5, 6}, activeNodeIDs(b))
}

func TestAdaptiveActiveSetWithLimit(t *testing.T) {
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 3)
	b, clock := newTestBalancerWithClock(t, config.New(config.WithBalancer(p)))
	b.shuffle = noShuffle
	nodes := activeSetEndpoints(1, 2, 3, 4, 5)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	require.Equal(t, []uint32{1, 2}, activeNodeIDs(b))

	setLoad := holdRPCs(t, b)
	setLoad(100)
	require.Equal(t, []uint32{1, 2, 3}, activeNodeIDs(b))
	b.penalize(b.connections().connByNodeID[1], failurePenalty)
	require.Equal(t, []uint32{2, 3, 4}, activeNodeIDs(b))
	clock.Advance(time.Minute)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), nodes, ""))
	require.Equal(t, []uint32{2, 3, 4}, activeNodeIDs(b))
}

func TestAdaptiveActiveSetDuringLongPoll(t *testing.T) {
	deadlines, opt := discoveryDeadlines()
	d := newDiscoveryTestWithNodes(t, time.Minute, "A", []uint32{1, 2, 3, 4}, opt)
	poll := d.next("A")
	setLoad := holdRPCs(t, d.balancer)
	setLoad(50)
	require.Len(t, activeNodeIDs(d.balancer), 4)
	setLoad(0)
	d.expire(poll, deadlines, time.Minute)
	poll = d.next("A")
	require.Len(t, activeNodeIDs(d.balancer), 4)
	d.expire(poll, deadlines, time.Minute)
	poll = d.next("A")
	require.Len(t, activeNodeIDs(d.balancer), 3)
	d.expire(poll, deadlines, time.Minute)
	d.next("A")
	require.Len(t, activeNodeIDs(d.balancer), 2)
}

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
	active := current.active
	require.Len(t, active, 2)
	require.Same(t, all[0], active[0])
	require.Same(t, all[2], active[1])
	require.Same(t, all[0], current.Next())

	b.penalize(all[0], failurePenalty)
	require.Same(t, all[2], b.connections().Next())
	require.Same(t, all[0], current.Next(), "the previous snapshot is immutable")
	b.refresh(b.connections(), all[0].penalty.Load().until, nil)
	require.Same(t, all[0], b.connections().Next())

	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{fallback, excluded}, "local"))
	next := b.connections()
	require.Len(t, next.All(), 2)
	active = next.active
	require.Len(t, active, 1)
	require.Same(t, fallback, active[0].Endpoint())
	require.Same(t, active[0], next.Next())
}

func TestSelectActiveEndpointsKeepsActiveSetAfterPenaltiesExpire(t *testing.T) {
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	b, clock := newTestBalancerWithClock(t, config.New(config.WithBalancer(p)))
	b.shuffle = noShuffle
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))

	nodes := b.connections().All()
	b.penalize(nodes[0], failurePenalty)
	b.penalize(nodes[1], failurePenalty)
	require.ElementsMatch(t, []uint32{3, 4}, activeNodeIDs(b))

	clock.Advance(5 * time.Second)
	_, err := b.nextConn(t.Context())
	require.NoError(t, err)
	require.ElementsMatch(t, []uint32{3, 4}, activeNodeIDs(b))

	b.penalize(nodes[2], failurePenalty)
	active := activeNodeIDs(b)
	require.Len(t, active, 2)
	require.Contains(t, active, uint32(4))
	require.NotContains(t, active, uint32(3))
	require.NotEqual(t, active[0], active[1])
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
	endpoints := activeSetEndpoints(1, 2, 3)
	endpoints = append(endpoints, endpoints[0])
	priorities := activeSetPriorities(endpoints)
	priorities[0].Priority = 2
	priorities[1].Priority = 1
	priorities[2].Priority = 1

	selected, _ := selectActiveEndpoints(t, nil, endpoints, priorities, 2, noShuffle)
	require.Equal(t, endpoints[:2], selected)
}

func TestSelectActiveEndpointsReplacesPenalizedConnections(t *testing.T) {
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

func TestSelectActiveEndpointsPrefersHealthyFallback(t *testing.T) {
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

	require.Equal(t, []endpoint.Endpoint{endpoints[1], endpoints[2]}, selected)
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

	for _, shuffle := range []func(int, func(int, int)){noShuffle, reverseShuffle} {
		selected, got := selectActiveEndpoints(t, previous, endpoints, priorities, 2, shuffle)
		require.ElementsMatch(t, endpoints[:2], selected)
		require.ElementsMatch(t, priorities[:2], got)
	}
}

func TestSelectActiveEndpointsDoesNotTreatPinnedOverflowAsSticky(t *testing.T) {
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	b, clock := newTestBalancerWithClock(t, config.New(config.WithBalancer(p)))
	b.shuffle = noShuffle
	endpoints := activeSetEndpoints(1, 2, 3, 4)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))
	b.penalize(b.connections().connByNodeID[1], failurePenalty)
	require.Equal(t, []uint32{2, 3}, activeNodeIDs(b))

	pin := endpoint.WithNodeID(t.Context(), 1, endpoint.WithFallback(false))
	overflow, _, err := b.acquireConn(pin)
	require.NoError(t, err)
	defer b.releaseConn(overflow)

	clock.Advance(5 * time.Second)
	require.NoError(t, b.applyDiscoveredEndpoints(t.Context(), endpoints, ""))
	require.EqualValues(t, 1, b.connections().connByNodeID[1].InFlight.Load())
	require.Equal(t, []uint32{2, 3}, activeNodeIDs(b))
}

func holdRPCs(t *testing.T, b *Balancer) func(int) {
	var held []*balancerConn
	setLoad := func(n int) {
		t.Helper()
		for len(held) < n {
			cc, _, err := b.acquireConn(t.Context())
			require.NoError(t, err)
			held = append(held, cc)
		}
		for _, cc := range held[n:] {
			b.releaseConn(cc)
		}
		held = held[:n]
	}
	t.Cleanup(func() { setLoad(0) })

	return setLoad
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
		if old := previous.byKey(e.Key()); old != nil {
			cc.penalty = old.penalty
		}
		cc.priority = priorities[i]
		connections = append(connections, cc)
	}
	b := &Balancer{policy: policy.WithMaxConnections(policy.Policy{}, limit), shuffle: shuffle}
	current := b.makeConnectionsState(previous, connections, time.Now())
	current.target = limit
	b.selectActive(current, time.Now())
	var selected []endpoint.Endpoint
	var selectedPriorities []policy.EndpointPriority
	for _, cc := range current.active {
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
