package topicreadercommon

import (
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

// TrackActive reports active sessions to OnReaderPartitionSessionsChanged. Call it before the storage is shared.
func (c *PartitionSessionStorage) TrackActive(tracer *trace.Topic, reader trace.TopicReaderInfo) {
	c.active = &activeSessions{tracer: tracer, reader: reader, counts: make(map[string]int)}
}

// ReleaseActiveIndex reports the sessions that are still active as ended and stops tracking.
func (c *PartitionSessionStorage) ReleaseActiveIndex() {
	if c.active != nil {
		c.active.release()
	}
}

func (c *PartitionSessionStorage) Add(session *PartitionSession) error {
	tracer, err := c.add(session)
	if tracer != nil {
		c.active.reportStart(tracer, session)
	}

	return err
}

func (c *PartitionSessionStorage) add(session *PartitionSession) (*trace.Topic, error) {
	c.m.Lock()
	defer c.m.Unlock()

	c.initNeedLock()

	if _, ok := c.sessions[session.StreamPartitionSessionID]; ok {
		return nil, xerrors.WithStackTrace(fmt.Errorf("session id already existed: %v", session.StreamPartitionSessionID))
	}
	c.sessions[session.StreamPartitionSessionID] = &sessionInfo{Session: session}

	var tracer *trace.Topic
	if c.active != nil {
		tracer = c.active.track(session)
	}

	return tracer, nil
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
	reader trace.TopicReaderInfo

	m      sync.Mutex
	tracer *trace.Topic // nil after release
	counts map[string]int
}

func (a *activeSessions) track(session *PartitionSession) *trace.Topic {
	a.m.Lock()
	defer a.m.Unlock()

	if a.tracer == nil {
		return nil
	}
	session.active.Store(a)

	return a.tracer
}

func (a *activeSessions) reportStart(tracer *trace.Topic, session *PartitionSession) {
	a.report(tracer, session.Topic, 1)
	if !a.countStart(session) {
		// If shutdown won during publication, it left this start for us to balance.
		a.report(tracer, session.Topic, -1)
	}
}

func (a *activeSessions) countStart(session *PartitionSession) bool {
	a.m.Lock()
	defer a.m.Unlock()

	if a.tracer == nil || session.active.Load() != a {
		return false
	}
	session.activeCounted = true
	a.counts[session.Topic]++

	return true
}

func (a *activeSessions) drop(session *PartitionSession) {
	if !session.active.CompareAndSwap(a, nil) {
		return
	}
	a.m.Lock()
	tracer := a.tracer
	counted := tracer != nil && session.activeCounted
	if counted {
		a.counts[session.Topic]--
		if a.counts[session.Topic] == 0 {
			delete(a.counts, session.Topic)
		}
	}
	a.m.Unlock()

	if counted {
		a.report(tracer, session.Topic, -1)
	}
}

func (a *activeSessions) release() {
	a.m.Lock()
	counts, tracer := a.counts, a.tracer
	a.counts, a.tracer = nil, nil
	a.m.Unlock()

	for topic, count := range counts {
		a.report(tracer, topic, -count)
	}
}

func (a *activeSessions) report(tracer *trace.Topic, topic string, delta int) {
	gtrace.TopicOnReaderPartitionSessionsChanged(tracer, a.reader, topic, delta)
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
