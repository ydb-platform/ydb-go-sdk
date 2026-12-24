//go:build go1.25

package topiclistenerinternal

import (
	"context"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestListenerCloseWaitsForWorkerSessionEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener, releaseReport := listenerWithPendingWorkerSessionEnd(t)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()

		closed := make(chan error, 1)
		go func() { closed <- listener.Close(ctx, ErrUserCloseTopic) }()
		synctest.Wait()
		require.Empty(t, closed, "Close returned while the session end was still being reported")

		cancel()
		require.ErrorIs(t, <-closed, context.Canceled)

		releaseReport()
		require.NoError(t, listener.Close(t.Context(), ErrUserCloseTopic))
	})
}
