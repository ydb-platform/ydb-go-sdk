package discovery

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestEventContext(t *testing.T) {
	ctx := context.Background()
	require.Equal(t, EventUnknown, EventType(ctx))
	require.Equal(t, EventForce, EventType(WithEvent(ctx, EventForce)))
}
