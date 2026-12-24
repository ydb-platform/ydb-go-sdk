//go:build !go1.25

package topiclistenerinternal

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestListenerCloseWaitsForWorkerSessionEnd(t *testing.T) {
	listener, releaseReport := listenerWithPendingWorkerSessionEnd(t)
	ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
	require.ErrorIs(t, listener.Close(ctx, ErrUserCloseTopic), context.DeadlineExceeded)
	releaseReport()
	require.NoError(t, listener.Close(t.Context(), ErrUserCloseTopic))
}
