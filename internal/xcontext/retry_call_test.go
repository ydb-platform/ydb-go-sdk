package xcontext

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
)

func TestPreviousErrorIsLocalToAttempt(t *testing.T) {
	ctx := t.Context()
	require.Same(t, ctx, WithPreviousError(ctx, nil))
	outer := WithPreviousError(ctx, context.DeadlineExceeded)
	inner := WithPreviousError(outer, nil)
	require.ErrorIs(t, PreviousError(inner), context.DeadlineExceeded)
	inner = WithPreviousError(inner, context.Canceled)
	require.ErrorIs(t, PreviousError(inner), context.Canceled)
	require.ErrorIs(t, PreviousError(outer), context.DeadlineExceeded)
	require.NoError(t, PreviousError(ctx))
}
