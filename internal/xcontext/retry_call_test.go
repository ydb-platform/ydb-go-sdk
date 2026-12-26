package xcontext

import (
	"testing"

	"github.com/stretchr/testify/require"
)

func TestUnavailableNodes(t *testing.T) {
	ctx := t.Context()
	require.Same(t, ctx, WithUnavailableNodes(ctx, nil), "the first attempt needs no extra context")
	retry := WithUnavailableNodes(ctx, []uint32{1, 2})
	require.Equal(t, []uint32{1, 2}, UnavailableNodes(retry))
	require.Empty(t, UnavailableNodes(ctx))
}
