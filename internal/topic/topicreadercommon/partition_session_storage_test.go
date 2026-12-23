package topicreadercommon

import (
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type sessionDeltas struct {
	m      sync.Mutex
	events []trace.TopicReaderPartitionSessionsInfo
}

func (d *sessionDeltas) track(storage *PartitionSessionStorage, reader trace.TopicReaderInfo) {
	storage.TrackActive(&trace.Topic{
		OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
			d.m.Lock()
			defer d.m.Unlock()
			d.events = append(d.events, info)
		},
	}, reader)
}

func (d *sessionDeltas) take() []trace.TopicReaderPartitionSessionsInfo {
	d.m.Lock()
	defer d.m.Unlock()
	events := d.events
	d.events = nil

	return events
}

func TestPartitionSessionStorageReportsEachActiveSessionOnce(t *testing.T) {
	reader := trace.TopicReaderInfo{Consumer: "consumer", ReaderName: "orders"}
	delta := func(topic string, delta int) trace.TopicReaderPartitionSessionsInfo {
		return trace.TopicReaderPartitionSessionsInfo{Reader: reader, Topic: topic, Delta: delta}
	}
	var storage PartitionSessionStorage
	var deltas sessionDeltas
	deltas.track(&storage, reader)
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
	}, deltas.take())

	graceful.Close()
	graceful.Close()
	_, err := storage.Remove(graceful.StreamPartitionSessionID)
	require.NoError(t, err)
	require.Equal(t, []trace.TopicReaderPartitionSessionsInfo{delta("topic", -1)}, deltas.take())

	forced.Close()
	for range 2 {
		_, err = storage.Remove(forced.StreamPartitionSessionID)
		require.NoError(t, err)
	}
	require.Equal(t, []trace.TopicReaderPartitionSessionsInfo{delta("topic", -1)}, deltas.take())

	storage.ReleaseActiveIndex()
	require.ElementsMatch(t, []trace.TopicReaderPartitionSessionsInfo{
		delta("topic", -2), delta("other", -1),
	}, deltas.take())

	other.Close()
	storage.ReleaseActiveIndex()
	require.NoError(t, storage.Add(late))
	late.Close()
	require.Empty(t, deltas.take(), "a released stream reports nothing more")
	require.Len(t, storage.GetAll(), 6, "release leaves protocol lookups intact")
}

func TestPartitionSessionCloseAndReleaseReportOnce(t *testing.T) {
	for i := range 32 {
		var storage PartitionSessionStorage
		var deltas sessionDeltas
		deltas.track(&storage, trace.TopicReaderInfo{})
		session := NewPartitionSession(t.Context(), "topic", 0, 1, "", 0, 0, 0)
		require.NoError(t, storage.Add(session))

		closed := make(chan struct{})
		go func() {
			defer close(closed)
			session.Close()
		}()
		storage.ReleaseActiveIndex()
		<-closed

		sum := 0
		for _, event := range deltas.take() {
			sum += event.Delta
		}
		require.Zero(t, sum, "iteration %d", i)
	}
}

func TestPartitionSessionEndDuringStartPublication(t *testing.T) {
	for _, tc := range []struct {
		name string
		end  func(*PartitionSessionStorage, *PartitionSession)
	}{
		{"session close", func(_ *PartitionSessionStorage, session *PartitionSession) { session.Close() }},
		{"stream close", func(storage *PartitionSessionStorage, _ *PartitionSession) { storage.ReleaseActiveIndex() }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			started, resume := make(chan struct{}), make(chan struct{})
			resumeStart := sync.OnceFunc(func() { close(resume) })
			defer resumeStart()
			updates := make(chan int, 3)
			var storage PartitionSessionStorage
			storage.TrackActive(&trace.Topic{
				OnReaderPartitionSessionsChanged: func(info trace.TopicReaderPartitionSessionsInfo) {
					if info.Delta > 0 {
						close(started)
						<-resume
					}
					updates <- info.Delta
				},
			}, trace.TopicReaderInfo{})
			session := NewPartitionSession(t.Context(), "topic", 0, 1, "", 0, 0, 0)
			added := make(chan error, 1)
			go func() { added <- storage.Add(session) }()
			xtest.WaitChannelClosed(t, started)

			ended := make(chan struct{})
			go func() {
				tc.end(&storage, session)
				close(ended)
			}()
			xtest.WaitChannelClosed(t, ended)
			require.Len(t, updates, 0, "ending a session must not publish before its start")

			resumeStart()
			require.NoError(t, xtest.Receive(t, added, "session added"))
			require.Len(t, updates, 2)
			require.Equal(t, []int{1, -1}, []int{<-updates, <-updates})
		})
	}
}
