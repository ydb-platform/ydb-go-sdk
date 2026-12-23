package policy

import (
	"math"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func TestPolicy(t *testing.T) {
	endpoints := policyEndpoints("local", "remote")

	t.Run("default", func(t *testing.T) {
		policy := Policy{}

		require.Equal(t, "Priority", policy.String())
		require.False(t, policy.SingleConnection())
		require.False(t, policy.DetectsNearestDC())
		require.Equal(t, []EndpointPriority{
			{Key: endpoints[0].Key()},
			{Key: endpoints[1].Key()},
		}, policy.Prioritize(Info{}, endpoints))
	})

	t.Run("single connection", func(t *testing.T) {
		policy := SingleConn()

		require.Equal(t, "SingleConn", policy.String())
		require.True(t, policy.SingleConnection())
		require.False(t, policy.DetectsNearestDC())
		require.Zero(t, policy.MaxConnections())
	})

	t.Run("max connections", func(t *testing.T) {
		policy := WithMaxConnections(Policy{}, 9)

		require.Equal(t, "Priority{MaxConnections=9}", policy.String())
		require.Equal(t, 9, policy.MaxConnections())
	})

	t.Run("nearest DC", func(t *testing.T) {
		policy := PreferNearestDC(Policy{}, "LocalDC", locationMatch("local"))

		require.Equal(t, "Priority{Preferences=[LocalDC]}", policy.String())
		require.False(t, policy.SingleConnection())
		require.True(t, policy.DetectsNearestDC())
	})

	t.Run("nearest DC with fallback", func(t *testing.T) {
		policy := PreferNearestDCWithFallback(Policy{}, "LocalDC", locationMatch("local"))

		require.Equal(t, "Priority{Preferences=[LocalDC(AllowFallback)]}", policy.String())
		require.False(t, policy.SingleConnection())
		require.True(t, policy.DetectsNearestDC())
		require.Equal(t, []EndpointPriority{
			{Key: endpoints[0].Key()},
			{Key: endpoints[1].Key(), Priority: 1},
		}, policy.Prioritize(Info{}, endpoints))
	})

	t.Run("preference preserves mode", func(t *testing.T) {
		policy := PreferNearestDC(SingleConn(), "LocalDC", locationMatch("local"))

		require.Equal(t, "SingleConn{Preferences=[LocalDC]}", policy.String())
		require.True(t, policy.SingleConnection())
		require.True(t, policy.DetectsNearestDC())
	})
}

func TestPolicyIsImmutable(t *testing.T) {
	base := Prefer(Policy{}, "LocalDC", locationMatch("local"))
	limited := WithMaxConnections(base, 9)
	composed := Prefer(limited, "RemoteDC", locationMatch("remote"))

	require.Equal(t, "Priority{Preferences=[LocalDC]}", base.String())
	require.Zero(t, base.MaxConnections())
	require.Equal(t, "Priority{MaxConnections=9,Preferences=[LocalDC]}", limited.String())
	require.Equal(t, 9, limited.MaxConnections())
	require.Equal(t, "Priority{MaxConnections=9,Preferences=[RemoteDC,LocalDC]}", composed.String())
}

func TestPolicyMaxConnections(t *testing.T) {
	require.NoError(t, Validate(Policy{}))
	require.NoError(t, Validate(SingleConn()))
	invalid := WithMaxConnections(SingleConn(), 0)
	require.ErrorIs(t, Validate(invalid), errInvalidLimit)
	require.Equal(t, "SingleConn{MaxConnections=0}", invalid.String())
	valid := WithMaxConnections(invalid, 2)
	require.NoError(t, Validate(valid))
	require.Equal(t, "SingleConn{MaxConnections=2}", valid.String())
	unlimited := WithMaxConnections(valid, -1)
	require.NoError(t, Validate(unlimited))
	require.Equal(t, SingleConn(), unlimited)
	require.Equal(t, 2, valid.MaxConnections())
}

func TestApplyPreference(t *testing.T) {
	endpoints := policyEndpoints("local", "remote", "remote")
	priorities := Policy{}.Prioritize(Info{}, endpoints)

	applyPreference(Info{}, endpoints, priorities, preference{
		name:  "LocalDC",
		match: locationMatch("local"),
	}, 0)

	require.Equal(t, []EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
		{Key: endpoints[2].Key(), Excluded: true},
	}, priorities)
}

func TestApplyPreferenceWithFallback(t *testing.T) {
	endpoints := policyEndpoints("local", "remote")
	priorities := Policy{}.Prioritize(Info{}, endpoints)

	applyPreference(Info{}, endpoints, priorities, preference{
		name:          "LocalDC",
		match:         locationMatch("local"),
		allowFallback: true,
	}, 1)

	require.Equal(t, []EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Priority: 2},
	}, priorities)
}

func TestApplyPreferenceKeepsSingleBucketWhenAllEndpointsMatchEqually(t *testing.T) {
	endpoints := policyEndpoints("local", "local")
	priorities := Policy{}.Prioritize(Info{}, endpoints)

	applyPreference(Info{}, endpoints, priorities, preference{
		name:  "LocalDC",
		match: locationMatch("local"),
	}, 0)

	require.Equal(t, []EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key()},
	}, priorities)
}

func TestPolicyPrioritizeComposesPreferencesOutermostFirst(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("local-even", endpoint.WithID(2), endpoint.WithLocation("local")),
		endpoint.New("local-odd", endpoint.WithID(1), endpoint.WithLocation("local")),
		endpoint.New("remote-even", endpoint.WithID(4), endpoint.WithLocation("remote")),
		endpoint.New("remote-odd", endpoint.WithID(3), endpoint.WithLocation("remote")),
	}
	evenNodeID := func(_ Info, candidate endpoint.Info) bool {
		return candidate.NodeID()%2 == 0
	}
	policy := PreferWithFallback(
		PreferWithFallback(Policy{}, "EvenNodeID", evenNodeID),
		"LocalDC", locationMatch("local"),
	)

	require.Equal(t, "Priority{Preferences=[LocalDC(AllowFallback),EvenNodeID(AllowFallback)]}", policy.String())
	require.Equal(t, []EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Priority: 1},
		{Key: endpoints[2].Key(), Priority: 2},
		{Key: endpoints[3].Key(), Priority: 3},
	}, policy.Prioritize(Info{}, endpoints))
}

func TestPolicyPrioritizeExclusionStopsPipelineForEndpoint(t *testing.T) {
	endpoints := []endpoint.Endpoint{
		endpoint.New("local-even", endpoint.WithID(2), endpoint.WithLocation("local")),
		endpoint.New("local-odd", endpoint.WithID(1), endpoint.WithLocation("local")),
		endpoint.New("remote-even", endpoint.WithID(4), endpoint.WithLocation("remote")),
		endpoint.New("remote-odd", endpoint.WithID(3), endpoint.WithLocation("remote")),
	}
	evenNodeID := func(_ Info, candidate endpoint.Info) bool {
		return candidate.NodeID()%2 == 0
	}
	policy := PreferWithFallback(
		Prefer(Policy{}, "EvenNodeID", evenNodeID),
		"LocalDC", locationMatch("local"),
	)

	require.Equal(t, []EndpointPriority{
		{Key: endpoints[0].Key()},
		{Key: endpoints[1].Key(), Excluded: true},
		{Key: endpoints[2].Key(), Priority: 2},
		{Key: endpoints[3].Key(), Excluded: true},
	}, policy.Prioritize(Info{}, endpoints))
}

func TestPolicyPrioritizeEmptyEndpoints(t *testing.T) {
	policy := Prefer(Policy{}, "LocalDC", locationMatch("local"))

	require.Empty(t, policy.Prioritize(Info{}, nil))
}

func TestPolicyPrioritySaturatesInsteadOfOverflowing(t *testing.T) {
	endpoints := []endpoint.Endpoint{endpoint.New("candidate")}
	p := Policy{}
	for range 64 {
		p = PreferWithFallback(p, "match", func(Info, endpoint.Info) bool { return true })
	}
	p = PreferWithFallback(p, "outer-miss", func(Info, endpoint.Info) bool { return false })

	priorities := p.Prioritize(Info{}, endpoints)

	require.Equal(t, uint64(math.MaxUint64), priorities[0].Priority)
}

func policyEndpoints(locations ...string) []endpoint.Endpoint {
	result := make([]endpoint.Endpoint, len(locations))
	for i, location := range locations {
		result[i] = endpoint.New(location, endpoint.WithID(uint32(i+1)), endpoint.WithLocation(location))
	}

	return result
}

func locationMatch(location string) func(Info, endpoint.Info) bool {
	return func(_ Info, candidate endpoint.Info) bool {
		return candidate.Location() == location
	}
}
