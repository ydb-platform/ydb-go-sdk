package topicreaderinternal

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestReaderCloseDiscardsLateReplacementStream(t *testing.T) {
	oldStream, oldTransport := newStoppedPartitionSessionTestReader(t, &trace.Topic{})
	oldTransport.EXPECT().CloseSend()
	replacement, replacementTransport := newStoppedPartitionSessionTestReader(t, &trace.Topic{})
	transportClosed := false
	replacementTransport.EXPECT().CloseSend().DoAndReturn(func() error {
		transportClosed = true

		return nil
	})

	connecting, returnStream := make(chan struct{}), make(chan struct{})
	deliver := sync.OnceFunc(func() { close(returnStream) })
	defer deliver()
	r := &readerReconnector{
		streamVal: oldStream,
		initDone:  true,
		tracer:    &trace.Topic{},
		readerConnect: func(context.Context) (batchedStreamReader, error) {
			close(connecting)
			<-returnStream

			return replacement, nil
		},
		connectTimeout: value.InfiniteDuration,
	}
	r.initChannelsAndClock()
	r.background.Start("reconnector", r.reconnectionLoop)
	r.reconnectFromBadStream <- newReconnectRequest(oldStream, nil)
	xtest.WaitChannelClosed(t, connecting)
	connectionDone := r.streamConnectionInProgress

	reader := &Reader{reader: r}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()
	require.ErrorIs(t, reader.Close(canceled), context.Canceled)

	deliver()
	xtest.WaitChannelClosed(t, connectionDone)
	assert.True(t, r.streamVal == oldStream, "late replacement was installed after Close")
	assert.ErrorIs(t, replacement.ctx.Err(), context.Canceled)
	assert.True(t, transportClosed, "late replacement transport was not closed")
}

func newStoppedPartitionSessionTestReader(t *testing.T, tracer *trace.Topic) (
	*topicStreamReaderImpl, *MockRawTopicReaderStream,
) {
	t.Helper()
	rawStream := NewMockRawTopicReaderStream(gomock.NewController(t))
	cfg := newTopicStreamReaderConfig()
	cfg.BaseContext = t.Context()
	cfg.Trace = tracer
	stream := newTopicStreamReaderStopped(nil, 1, rawStream, cfg)
	t.Cleanup(func() { _ = stream.CloseWithError(context.Background(), errReaderClosed) })

	return stream, rawStream
}
