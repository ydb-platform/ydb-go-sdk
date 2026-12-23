package topicreadercommon

import (
	"context"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestPartitionSessionStorageReportsEachActiveSessionOnce(t *testing.T) {
	reader := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "orders"}
	delta := func(topic string, delta int) trace.TopicReaderPartitionSessionsInfo {
		return trace.TopicReaderPartitionSessionsInfo{Reader: reader, Topic: topic, Delta: delta}
	}
	var storage PartitionSessionStorage
	storage.TrackActive(&trace.Topic{}, reader)
	require.Nil(t, storage.active, "a stream without a session hook should skip the index")

	var updates []trace.TopicReaderPartitionSessionsInfo
	storage.TrackActive(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			updates = append(updates, info)
		},
	}, reader)
	take := func() []trace.TopicReaderPartitionSessionsInfo {
		deltas := updates
		updates = nil

		return deltas
	}
	sessions := make([]*PartitionSession, 0, 6)
	for i, topic := range []string{"topic", "topic", "other", "topic", "topic", "topic"} {
		id := rawtopicreader.PartitionSessionID(i)
		sessions = append(sessions, NewPartitionSession(t.Context(), topic, int64(i), 1, "", id, int64(i), 0))
	}
	graceful, forced, other, late := sessions[0], sessions[1], sessions[2], sessions[5]

	for _, session := range sessions[:5] {
		require.NoError(t, storage.Add(session))
	}
	require.Error(t, storage.Add(graceful))
	require.Equal(t, []trace.TopicReaderPartitionSessionsInfo{
		delta("topic", 1), delta("topic", 1), delta("other", 1), delta("topic", 1), delta("topic", 1),
	}, take())

	graceful.Close()
	graceful.Close()
	_, err := storage.Remove(graceful.StreamPartitionSessionID)
	require.NoError(t, err)
	require.Equal(t, []trace.TopicReaderPartitionSessionsInfo{delta("topic", -1)}, take())

	forced.Close()
	for range 2 {
		_, err = storage.Remove(forced.StreamPartitionSessionID)
		require.NoError(t, err)
	}
	require.Equal(t, []trace.TopicReaderPartitionSessionsInfo{delta("topic", -1)}, take())

	releaseActiveIndex(&storage)
	require.ElementsMatch(t, []trace.TopicReaderPartitionSessionsInfo{
		delta("topic", -2), delta("other", -1),
	}, take())
	active := other.active.Load()
	require.True(t, active == nil || active.tracer == nil, "a retained session must release the tracer")

	other.Close()
	releaseActiveIndex(&storage)
	require.NoError(t, storage.Add(late))
	late.Close()
	require.Empty(t, take(), "a released stream reports nothing more")
	require.Len(t, storage.GetAll(), 6, "release leaves protocol lookups intact")
}

func TestPartitionSessionCloseAndReleaseReportOnce(t *testing.T) {
	for _, tc := range []struct {
		name         string
		releaseFirst bool
	}{
		{name: "session closes first"},
		{name: "stream closes first", releaseFirst: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reportingEnd, resume := make(chan struct{}), make(chan struct{})
			signalEnd := sync.OnceFunc(func() { close(reportingEnd) })
			resumeEnd := sync.OnceFunc(func() { close(resume) })
			defer resumeEnd()
			updates := make(chan int, 3)
			var storage PartitionSessionStorage
			storage.TrackActive(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					updates <- info.Delta
					if info.Delta < 0 {
						signalEnd()
						<-resume
					}
				},
			}, trace.TopicReaderInfo{})
			session := NewPartitionSession(t.Context(), "topic", 0, 1, "", 0, 0, 0)
			require.NoError(t, storage.Add(session))

			first, second := session.Close, func() { releaseActiveIndex(&storage) }
			if tc.releaseFirst {
				first, second = second, first
			}
			firstDone := make(chan struct{})
			go func() {
				first()
				close(firstDone)
			}()
			xtest.WaitChannelClosed(t, reportingEnd)

			secondDone := make(chan struct{})
			go func() {
				second()
				close(secondDone)
			}()
			xtest.WaitChannelClosed(t, secondDone)

			waitCtx, cancel := context.WithCancel(t.Context())
			cancel()
			require.ErrorIs(t, storage.WaitForSessionUpdates(waitCtx), context.Canceled)
			resumeEnd()
			xtest.WaitChannelClosed(t, firstDone)
			require.NoError(t, storage.WaitForSessionUpdates(waitCtx))
			require.Len(t, updates, 2)
			require.Equal(t, []int{1, -1}, []int{<-updates, <-updates})
		})
	}
}

func TestPartitionSessionEndDuringStartPublication(t *testing.T) {
	for _, tc := range []struct {
		name          string
		end           func(*PartitionSessionStorage, *PartitionSession)
		stopsTracking bool
	}{
		{
			name: "session close",
			end:  func(_ *PartitionSessionStorage, session *PartitionSession) { session.Close() },
		},
		{
			name:          "stream close",
			end:           func(storage *PartitionSessionStorage, _ *PartitionSession) { releaseActiveIndex(storage) },
			stopsTracking: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started, resume := make(chan struct{}), make(chan struct{})
			resumeStart := sync.OnceFunc(func() { close(resume) })
			defer resumeStart()
			updates := make(chan int, 3)
			sessionEndContext := make(chan error, 1)
			session := NewPartitionSession(t.Context(), "topic", 0, 1, "", 0, 0, 0)
			var storage PartitionSessionStorage
			storage.TrackActive(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					if info.Delta > 0 {
						close(started)
						<-resume
					} else {
						sessionEndContext <- session.Context().Err()
					}
					updates <- info.Delta
				},
			}, trace.TopicReaderInfo{})
			added := make(chan error, 1)
			go func() { added <- storage.Add(session) }()
			xtest.WaitChannelClosed(t, started)

			lookedUp := make(chan error, 1)
			go func() {
				_, err := storage.Get(session.StreamPartitionSessionID)
				lookedUp <- err
			}()
			require.NoError(t, xtest.Receive(t, lookedUp, "protocol lookup during metric publication"))

			ended := make(chan struct{})
			go func() {
				tc.end(&storage, session)
				close(ended)
			}()
			xtest.WaitChannelClosed(t, ended)
			require.Len(t, updates, 0, "ending a session must not publish before its start")
			waitCtx, cancel := context.WithCancel(t.Context())
			cancel()
			if tc.stopsTracking {
				require.ErrorIs(t, storage.WaitForSessionUpdates(waitCtx), context.Canceled)
			}

			resumeStart()
			require.NoError(t, xtest.Receive(t, added, "session added"))
			require.Len(t, updates, 2)
			require.Equal(t, []int{1, -1}, []int{<-updates, <-updates})
			require.ErrorIs(t, xtest.Receive(t, sessionEndContext, "session context at end reporting"), context.Canceled)
			if tc.stopsTracking {
				require.NoError(t, storage.WaitForSessionUpdates(waitCtx))
			}
		})
	}
}

func releaseActiveIndex(storage *PartitionSessionStorage) {
	if report := storage.DetachActiveIndex(); report != nil {
		report()
	}
}
