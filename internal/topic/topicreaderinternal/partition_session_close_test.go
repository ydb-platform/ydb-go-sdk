//go:build go1.25

package topicreaderinternal

import (
	"context"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestReaderCloseWaitsForLateReplacementStream(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tracer := &trace.Topic{}
		oldStream, _ := newSessionMetricTestStream(t, &trace.Topic{})
		replacement, report := newStreamWithPausedSessionEnd(t, tracer)
		defer report.resume()
		connecting, connectionCanceled, returnStream := make(chan struct{}), make(chan struct{}), make(chan struct{})
		deliver := sync.OnceFunc(func() { close(returnStream) })
		defer deliver()
		r := &readerReconnector{
			streamVal: oldStream,
			initDone:  true,
			tracer:    tracer,
			readerConnect: func(ctx context.Context) (batchedStreamReader, error) {
				close(connecting)
				select {
				case <-ctx.Done():
					close(connectionCanceled)
				case <-t.Context().Done():
					return nil, t.Context().Err()
				}
				<-returnStream

				return replacement, nil
			},
			connectTimeout: value.InfiniteDuration,
		}
		r.initChannelsAndClock()
		r.background.Start("reconnector", r.reconnectionLoop)
		r.reconnectFromBadStream <- newReconnectRequest(oldStream, nil)
		xtest.WaitChannelClosed(t, connecting)

		reader := &Reader{reader: r}
		canceled, cancel := context.WithCancel(t.Context())
		cancel()
		require.ErrorIs(t, reader.Close(canceled), context.Canceled)
		xtest.WaitChannelClosed(t, connectionCanceled)

		deliver()
		xtest.WaitChannelClosed(t, report.started)
		require.ErrorIs(t, replacement.ctx.Err(), context.Canceled)

		// A successful Close waits for the late replacement's final session counts.
		ctx := xtest.ContextWithCommonTimeout(t.Context(), t)
		require.ErrorIs(t, reader.Close(ctx), context.DeadlineExceeded)
		report.resume()
		require.NoError(t, reader.Close(t.Context()))
	})
}
