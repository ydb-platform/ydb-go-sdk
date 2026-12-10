package endpoint

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestCompareDiscoveryKeys(t *testing.T) {
	a := New("node:2135", WithID(1), WithSslTargetNameOverride("a"))
	b := New("node:2135", WithID(2), WithSslTargetNameOverride("a"))

	require.Less(t, Compare(b, New("other:2135", WithID(1))), 0)
	require.Less(t, Compare(a, b), 0)
	require.Greater(t, Compare(b, a), 0)
	require.Less(t, Compare(a, a.Copy(WithSslTargetNameOverride("b"))), 0)
	require.Zero(t, Compare(a, a.Copy(WithLocation("other"))))
}
