package topicreaderinternal

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamReaderReportsPartitionSessionEnds(t *testing.T) {
	for _, graceful := range []bool{true, false} {
		t.Run(map[bool]string{true: "graceful", false: "forced"}[graceful], func(t *testing.T) {
			deltas := make(chan trace.TopicReaderPartitionSessionsInfo, 4)
			reader, stream := newStoppedPartitionSessionTestReader(t, &trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					deltas <- info
				},
			})
			stream.EXPECT().CloseSend()

			const stopped, kept partitionSessionID = 1, 2
			require.NoError(t, reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
				PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: stopped, Path: "/stopped"},
			}))
			require.NoError(t, reader.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
				PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: kept, Path: "/kept"},
			}))
			require.Len(t, deltas, 2, "starts are reported synchronously")
			require.Equal(t, trace.TopicReaderPartitionSessionsInfo{Topic: "/stopped", Delta: 1}, <-deltas)
			require.Equal(t, trace.TopicReaderPartitionSessionsInfo{Topic: "/kept", Delta: 1}, <-deltas)

			stoppedSession, err := reader.sessionController.Get(stopped)
			require.NoError(t, err)
			stop := &rawtopicreader.StopPartitionSessionRequest{PartitionSessionID: stopped, Graceful: graceful}
			require.NoError(t, reader.onStopPartitionSessionRequest(stop))
			if graceful {
				require.NoError(t, stoppedSession.Context().Err(), "a graceful stop leaves the session live until local close")
				stream.EXPECT().Send(&rawtopicreader.StopPartitionSessionResponse{PartitionSessionID: stopped}).
					DoAndReturn(func(rawtopicreader.ClientMessage) error {
						require.ErrorIs(t, stoppedSession.Context().Err(), context.Canceled, "the session closes before acknowledgement")

						return nil
					})
			} else {
				require.ErrorIs(t, stoppedSession.Context().Err(), context.Canceled, "a forced stop closes the session on receipt")
			}
			require.NoError(t, reader.onStopPartitionSessionRequestFromBuffer(stop))
			require.Equal(t, trace.TopicReaderPartitionSessionsInfo{Topic: "/stopped", Delta: -1},
				xtest.Receive(t, deltas, "stopped session end"))

			require.NoError(t, reader.CloseWithError(t.Context(), errReaderClosed))
			require.Equal(t, trace.TopicReaderPartitionSessionsInfo{Topic: "/kept", Delta: -1},
				xtest.Receive(t, deltas, "stream shutdown ends the remaining session"))
		})
	}
}

func TestReaderReconnectDoesNotWaitForSessionEnd(t *testing.T) {
	reporting, resume, reported := make(chan struct{}), make(chan struct{}), make(chan struct{})
	unblock := sync.OnceFunc(func() { close(resume) })
	defer unblock()
	tracer := &trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			if info.Delta < 0 {
				close(reporting)
				<-resume
				close(reported)
			}
		},
	}
	oldStream, oldTransport := newStoppedPartitionSessionTestReader(t, tracer)
	oldTransport.EXPECT().CloseSend()
	require.NoError(t, oldStream.onStartPartitionSessionRequest(&rawtopicreader.StartPartitionSessionRequest{
		PartitionSession: rawtopicreader.PartitionSession{PartitionSessionID: 1, Path: "/test"},
	}))

	replacement, replacementTransport := newStoppedPartitionSessionTestReader(t, &trace.Topic{})
	replacementTransport.EXPECT().CloseSend()
	r := &readerReconnector{
		streamVal: oldStream,
		initDone:  true,
		tracer:    tracer,
		readerConnect: func(context.Context) (batchedStreamReader, error) {
			return replacement, nil
		},
		connectTimeout: value.InfiniteDuration,
	}
	r.initChannelsAndClock()
	t.Cleanup(func() { _ = r.CloseWithError(context.Background(), errReaderClosed) })

	reconnected := make(chan error, 1)
	go func() { reconnected <- r.reconnect(t.Context(), errReconnect, oldStream) }()
	xtest.WaitChannelClosed(t, reporting)
	require.NoError(t, xtest.Receive(t, reconnected, "reconnect while the old session end is reporting"))
	require.Same(t, replacement, r.streamVal)

	unblock()
	xtest.WaitChannelClosed(t, reported)
}
