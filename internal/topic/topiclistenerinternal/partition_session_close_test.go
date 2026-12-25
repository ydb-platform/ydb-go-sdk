//go:build go1.25

package topiclistenerinternal

import (
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"
)

func TestListenerCloseCanFinishWhileWorkerReportsSessionEnd(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		listener, deltas, releaseReport := listenerWithPendingWorkerSessionEnd(t)
		defer releaseReport()
		require.Equal(t, 1, <-deltas)

		closed := make(chan error, 1)
		go func() { closed <- listener.Close(t.Context(), ErrUserCloseTopic) }()
		synctest.Wait()
		require.Len(t, closed, 1, "Close should finish while an individual session end is still being reported")
		require.NoError(t, <-closed)
		require.Empty(t, deltas)

		releaseReport()
		synctest.Wait()
		require.Len(t, deltas, 1)
		require.Equal(t, -1, <-deltas)
	})
}
