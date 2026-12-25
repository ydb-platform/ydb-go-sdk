package topicreadercommon

import (
	"context"
	"fmt"
	"sync"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

const (
	compactionIntervalTime    = time.Hour
	compactionIntervalRemoves = 10000
)

type PartitionSessionStorage struct {
	m sync.RWMutex

	sessions map[rawtopicreader.PartitionSessionID]*sessionInfo
	// active is nil unless OnReaderPartitionSessionsChanged is set.
	active *activeSessions

	removeIndex              int
	lastCompactedTime        time.Time
	lastCompactedRemoveIndex int
}

func (c *PartitionSessionStorage) initNeedLock() {
	if c.sessions == nil {
		c.sessions = make(map[rawtopicreader.PartitionSessionID]*sessionInfo)
		c.lastCompactedTime = time.Now()
	}
}

// NewPartitionSessionStorage creates session storage with tracking when the tracer has a session hook.
func NewPartitionSessionStorage(tracer *trace.Topic, reader trace.TopicReaderInfo) PartitionSessionStorage {
	if tracer == nil || tracer.OnReaderPartitionSessionsChanged == nil {
		return PartitionSessionStorage{}
	}

	return PartitionSessionStorage{
		active: &activeSessions{
			report: func(topic string, delta int) {
				gtrace.TopicOnReaderPartitionSessionsChanged(tracer, reader, topic, delta)
			},
			counts:              make(map[string]int),
			finalCountsReported: make(chan struct{}),
		},
	}
}

// StopSessionTracking stops accepting changes to the count. It reports whether
// ReportStoppedSessions needs to publish any remaining counts.
func (c *PartitionSessionStorage) StopSessionTracking() bool {
	return c != nil && c.active != nil && c.active.stop()
}

// ReportStoppedSessions reports the counts frozen by StopSessionTracking.
// The stream calls it outside its locks.
func (c *PartitionSessionStorage) ReportStoppedSessions() {
	if c != nil && c.active != nil {
		c.active.reportSessionEnds()
	}
}

// WaitForFinalSessionCounts waits for the stream's final per-topic deltas.
func (c *PartitionSessionStorage) WaitForFinalSessionCounts(ctx context.Context) error {
	if c.active == nil {
		return nil
	}

	reported := c.active.finalCountsReported
	select {
	case <-reported:
		return nil
	default:
	}
	select {
	case <-reported:
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

func (c *PartitionSessionStorage) Add(session *PartitionSession) error {
	active := c.active
	var report func(string, int)
	var err error

	c.m.Lock()
	c.initNeedLock()
	if _, ok := c.sessions[session.StreamPartitionSessionID]; ok {
		err = xerrors.WithStackTrace(fmt.Errorf("session id already existed: %v", session.StreamPartitionSessionID))
	} else {
		c.sessions[session.StreamPartitionSessionID] = &sessionInfo{Session: session}
		if active != nil {
			report = active.start(session)
		}
	}
	c.m.Unlock()

	if report != nil {
		active.reportStart(report, session)
	}

	return err
}

func (c *PartitionSessionStorage) Get(id rawtopicreader.PartitionSessionID) (*PartitionSession, error) {
	c.m.RLock()
	defer c.m.RUnlock()

	c.initNeedLock()

	partitionInfo, has := c.sessions[id]
	if !has || partitionInfo.Session == nil {
		return nil, xerrors.WithStackTrace(fmt.Errorf("ydb: read undefined partition session with id: %v", id))
	}

	return partitionInfo.Session, nil
}

func (c *PartitionSessionStorage) GetAll() []*PartitionSession {
	c.m.Lock()
	defer c.m.Unlock()

	res := make([]*PartitionSession, 0, len(c.sessions))
	for _, s := range c.sessions {
		res = append(res, s.Session)
	}

	return res
}

func (c *PartitionSessionStorage) Remove(id rawtopicreader.PartitionSessionID) (*PartitionSession, error) {
	now := time.Now()
	c.m.Lock()
	defer c.m.Unlock()

	c.initNeedLock()

	c.removeIndex++
	if partitionInfo, ok := c.sessions[id]; ok {
		partitionInfo.RemoveTime = now

		return partitionInfo.Session, nil
	}

	c.compactionNeedLock(now)

	return nil, xerrors.WithStackTrace(fmt.Errorf("ydb: delete undefined partition session with id: %v", id))
}

func (c *PartitionSessionStorage) compactionNeedLock(now time.Time) {
	if !c.isNeedCompactionNeedLock(now) {
		return
	}
	c.doCompactionNeedLock(now)
}

func (c *PartitionSessionStorage) isNeedCompactionNeedLock(now time.Time) bool {
	return c.removeIndex-c.lastCompactedRemoveIndex < compactionIntervalRemoves &&
		now.Sub(c.lastCompactedTime) < compactionIntervalTime
}

func (c *PartitionSessionStorage) doCompactionNeedLock(now time.Time) {
	newSessions := make(map[rawtopicreader.PartitionSessionID]*sessionInfo, len(c.sessions))
	for sessionID, info := range c.sessions {
		if info.IsGarbage(c.removeIndex, now) {
			continue
		}
		newSessions[sessionID] = info
	}
	c.sessions = newSessions
}

// activeSessions counts the active sessions of one stream per topic. A session points only here,
// so a retained message does not keep the storage of its stream alive.
type activeSessions struct {
	m                   sync.Mutex
	report              func(string, int) // cleared when the stream takes the final counts
	counts              map[string]int
	stopping            bool
	finalCountsReported chan struct{}
}

func (a *activeSessions) start(session *PartitionSession) func(string, int) {
	a.m.Lock()
	defer a.m.Unlock()

	if a.stopping {
		return nil
	}
	session.tracking.owner.Store(a)

	return a.report
}

func (a *activeSessions) reportStart(report func(string, int), session *PartitionSession) {
	report(session.Topic, 1)
	a.m.Lock()
	counted := !a.stopping && session.tracking.owner.Load() == a
	if counted {
		session.tracking.counted = true
		a.counts[session.Topic]++
	}
	a.m.Unlock()
	if !counted {
		report(session.Topic, -1)
	}
}

func (a *activeSessions) drop(session *PartitionSession) {
	if !session.tracking.owner.CompareAndSwap(a, nil) {
		return
	}
	a.m.Lock()
	report := a.report
	counted := !a.stopping && session.tracking.counted
	if counted {
		a.counts[session.Topic]--
		if a.counts[session.Topic] == 0 {
			delete(a.counts, session.Topic)
		}
	}
	a.m.Unlock()

	if counted {
		report(session.Topic, -1)
	}
}

func (a *activeSessions) stop() bool {
	a.m.Lock()
	defer a.m.Unlock()

	if a.stopping {
		return false
	}
	a.stopping = true
	if len(a.counts) != 0 {
		return true
	}
	a.counts, a.report = nil, nil
	close(a.finalCountsReported)

	return false
}

func (a *activeSessions) reportSessionEnds() {
	counts, report := a.takeStoppedSessions()
	if report == nil {
		return
	}
	defer close(a.finalCountsReported)
	for topic, count := range counts {
		report(topic, -count)
	}
}

func (a *activeSessions) takeStoppedSessions() (map[string]int, func(string, int)) {
	a.m.Lock()
	defer a.m.Unlock()

	if !a.stopping || a.report == nil {
		return nil, nil
	}
	counts, report := a.counts, a.report
	a.counts, a.report = nil, nil

	return counts, report
}

type sessionInfo struct {
	RemoveTime   time.Time
	RemovedIndex int
	Session      *PartitionSession
}

func (si *sessionInfo) IsGarbage(removeIndexNow int, timeNow time.Time) bool {
	return removeIndexNow-si.RemovedIndex >= compactionIntervalRemoves ||
		timeNow.Sub(si.RemoveTime) >= compactionIntervalTime
}
