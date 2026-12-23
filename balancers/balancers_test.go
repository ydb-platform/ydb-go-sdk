package balancers

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/balancer/policy"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func TestPreferNearestDC(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("1", endpoint.WithLocation("1")),
		endpoint.New("2", endpoint.WithLocation("2")),
		endpoint.New("3", endpoint.WithLocation("2")),
	}
	p := PreferNearestDC(RandomChoice())
	priorities := p.Prioritize(policy.Info{SelfLocation: "2"}, endpoints)

	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key(), Excluded: true},
		{Key: endpoints[1].Key()},
		{Key: endpoints[2].Key()},
	}, priorities)
	require.True(t, p.DetectsNearestDC())
}

func TestPreferPrimaryPile(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("primary", endpoint.WithMetadata(endpoint.Metadata{
			BridgePileState: endpoint.PileStatePrimary,
		})),
		endpoint.New("synchronized", endpoint.WithMetadata(endpoint.Metadata{
			BridgePileState: endpoint.PileStateSynchronized,
		})),
		endpoint.New("unknown"),
	}

	strict := PreferPrimaryPile(RandomChoice()).Prioritize(policy.Info{}, endpoints)
	fallback := PreferPrimaryPileWithFallback(RandomChoice()).Prioritize(policy.Info{}, endpoints)

	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
		{Key: endpoints[2].Key(), Excluded: true},
	}, strict)
	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Priority: 1},
		{Key: endpoints[2].Key(), Priority: 1},
	}, fallback)
}

func TestPreferPrimaryPileComposesWithNearestDC(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("primary-local", endpoint.WithLocation("local"), endpoint.WithMetadata(endpoint.Metadata{
			BridgePileState: endpoint.PileStatePrimary,
		})),
		endpoint.New("primary-remote", endpoint.WithLocation("remote"), endpoint.WithMetadata(endpoint.Metadata{
			BridgePileState: endpoint.PileStatePrimary,
		})),
		endpoint.New("secondary-local", endpoint.WithLocation("local")),
		endpoint.New("secondary-remote", endpoint.WithLocation("remote")),
	}
	p := PreferPrimaryPileWithFallback(PreferNearestDCWithFallBack(RandomChoice()))

	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Priority: 1},
		{Key: endpoints[2].Key(), Priority: 2},
		{Key: endpoints[3].Key(), Priority: 3},
	}, p.Prioritize(policy.Info{SelfLocation: "local"}, endpoints))
}

func TestPreferLocations(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("1", endpoint.WithLocation("zero")),
		endpoint.New("2", endpoint.WithLocation("one")),
		endpoint.New("3", endpoint.WithLocation("two")),
	}
	p := PreferLocations(RandomChoice(), "two", "zero")
	priorities := p.Prioritize(policy.Info{}, endpoints)

	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
		{Key: endpoints[2].Key()},
	}, priorities)
	require.Equal(t, "Priority{Preferences=[Locations{TWO,ZERO}]}", p.String())
}

func TestNestedPreferencesPreservePublicConstructorOrder(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("local-even", endpoint.WithID(2), endpoint.WithLocation("local")),
		endpoint.New("local-odd", endpoint.WithID(1), endpoint.WithLocation("local")),
		endpoint.New("remote-even", endpoint.WithID(4), endpoint.WithLocation("remote")),
		endpoint.New("remote-odd", endpoint.WithID(3), endpoint.WithLocation("remote")),
	}
	p := PreferNearestDCWithFallBack(PreferWithFallback(RandomChoice(), func(candidate Endpoint) bool {
		return candidate.NodeID()%2 == 0
	}))
	priorities := p.Prioritize(policy.Info{SelfLocation: "local"}, endpoints)

	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Priority: 1},
		{Key: endpoints[2].Key(), Priority: 2},
		{Key: endpoints[3].Key(), Priority: 3},
	}, priorities)
}

func TestPreferenceAliases(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("local", endpoint.WithID(1), endpoint.WithLocation("a")),
		endpoint.New("remote", endpoint.WithID(2), endpoint.WithLocation("b")),
	}
	info := policy.Info{SelfLocation: "a"}

	requireSamePolicySemantics(t, info, endpoints, PreferNearestDC(RandomChoice()), PreferLocalDC(RandomChoice()))
	requireSamePolicySemantics(t,
		info, endpoints,
		PreferNearestDCWithFallBack(RandomChoice()),
		PreferLocalDCWithFallBack(RandomChoice()),
	)
}

func TestStrictAndFallbackPreferencesDiffer(t *testing.T) {
	filter := func(candidate Endpoint) bool {
		return candidate.Location() == "a"
	}
	endpoints := []endpoint.Endpoint{
		endpoint.New("preferred", endpoint.WithLocation("a")),
		endpoint.New("other", endpoint.WithLocation("b")),
	}
	tests := []struct {
		name     string
		strict   policy.Policy
		fallback policy.Policy
	}{
		{
			name:     "nearest DC",
			strict:   PreferNearestDC(RandomChoice()),
			fallback: PreferNearestDCWithFallBack(RandomChoice()),
		},
		{
			name:     "locations",
			strict:   PreferLocations(RandomChoice(), "a"),
			fallback: PreferLocationsWithFallback(RandomChoice(), "a"),
		},
		{
			name:     "custom",
			strict:   Prefer(RandomChoice(), filter),
			fallback: PreferWithFallback(RandomChoice(), filter),
		},
		{
			name:     "primary pile",
			strict:   PreferPrimaryPile(RandomChoice()),
			fallback: PreferPrimaryPileWithFallback(RandomChoice()),
		},
	}

	for _, test := range tests {
		t.Run(test.name, func(t *testing.T) {
			strict := test.strict.Prioritize(policy.Info{SelfLocation: "a"}, endpoints)
			fallback := test.fallback.Prioritize(policy.Info{SelfLocation: "a"}, endpoints)

			require.Equal(t, policy.EndpointPriority{Key: endpoints[1].Key(), Excluded: true}, strict[1])
			require.Equal(t, policy.EndpointPriority{Key: endpoints[1].Key(), Priority: 1}, fallback[1])
		})
	}
}

func TestPreferLocationsRejectsEmptyList(t *testing.T) {
	require.Panics(t, func() {
		PreferLocations(RandomChoice())
	})
	require.Panics(t, func() {
		PreferLocationsWithFallback(RandomChoice())
	})
}

func TestCustomPrefer(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("1", endpoint.WithID(1)),
		endpoint.New("2", endpoint.WithID(2)),
	}
	p := Prefer(RandomChoice(), func(candidate Endpoint) bool {
		return candidate.NodeID()%2 == 0
	})
	priorities := p.Prioritize(policy.Info{}, endpoints)

	require.Equal(t, []policy.EndpointPriority{
		{Key: endpoints[0].Key(), Excluded: true},
		{Key: endpoints[1].Key()},
	}, priorities)
	require.Contains(t, p.String(), "Custom")
}

func TestBasicPolicies(t *testing.T) {
	require.Equal(t, RandomChoice(), RoundRobin())
	require.Equal(t, RandomChoice(), Default())
	require.True(t, SingleConn().SingleConnection())
}

func TestWithMaxConnections(t *testing.T) {
	base := PreferNearestDCWithFallBack(RandomChoice())
	limited := WithMaxConnections(base, 9)

	require.Zero(t, base.MaxConnections())
	require.Equal(t, 9, limited.MaxConnections())
	require.Equal(t,
		"Priority{MaxConnections=9,Preferences=[LocalDC(AllowFallback)]}",
		limited.String(),
	)
	require.Equal(t, base.Prioritize(policy.Info{SelfLocation: "local"}, []endpoint.Endpoint{
		endpoint.New("local", endpoint.WithLocation("local")),
		endpoint.New("remote", endpoint.WithLocation("remote")),
	}), limited.Prioritize(policy.Info{SelfLocation: "local"}, []endpoint.Endpoint{
		endpoint.New("local", endpoint.WithLocation("local")),
		endpoint.New("remote", endpoint.WithLocation("remote")),
	}))
	for _, limit := range []int{-1, 0, 1} {
		require.Panics(t, func() { WithMaxConnections(base, limit) })
	}
	require.Equal(t, 2, WithMaxConnections(base, 2).MaxConnections())
}

func requireSamePolicySemantics(
	t *testing.T,
	info policy.Info,
	endpoints []endpoint.Endpoint,
	expected policy.Policy,
	actual policy.Policy,
) {
	t.Helper()
	require.Equal(t, expected.String(), actual.String())
	require.Equal(t, expected.SingleConnection(), actual.SingleConnection())
	require.Equal(t, expected.DetectsNearestDC(), actual.DetectsNearestDC())
	require.Equal(t, expected.Prioritize(info, endpoints), actual.Prioritize(info, endpoints))
}
