//go:build go1.25

package topicreaderinternal

import (
	"context"
	"errors"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderReconnectorCloseBoundsWaitForTerminalCleanup(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		terminalErr := errors.New("reader stopped")
		cleanupStarted := make(chan struct{})
		finishCleanup := make(chan struct{})
		stream := NewMockbatchedStreamReader(gomock.NewController(t))
		stream.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).DoAndReturn(func(context.Context, error) error {
			close(cleanupStarted)
			<-finishCleanup

			return nil
		})
		reader := &readerReconnector{streamVal: stream, tracer: &trace.Topic{}}
		reader.initChannelsAndClock()
		reader.background.Start("terminal reader error", func(ctx context.Context) {
			_, _ = reader.tryClose(ctx, terminalErr)
		})
		xtest.Receive(t, cleanupStarted, "reader cleanup started by worker")

		waitCtx, cancel := context.WithTimeout(ctx, time.Second)
		defer cancel()
		closed := make(chan error, 1)
		go func() { closed <- reader.CloseWithError(waitCtx, errReaderClosed) }()
		synctest.Wait()
		returnedEarly := len(closed)
		<-waitCtx.Done()
		synctest.Wait()
		returnedAtDeadline := len(closed)
		close(finishCleanup)

		require.Zero(t, returnedEarly, "Close waits for the worker's cleanup")
		require.Equal(t, 1, returnedAtDeadline, "Close returns at the deadline while cleanup continues")
		require.ErrorIs(t, xtest.Receive(t, closed, "close deadline"), context.DeadlineExceeded)
		require.NoError(t, reader.CloseWithError(ctx, errReaderClosed))
		require.NoError(t, reader.CloseWithError(waitCtx, errReaderClosed))
		require.ErrorIs(t, reader.WaitInit(ctx), terminalErr)
	})
}
