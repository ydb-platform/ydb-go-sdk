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
	active, err := c.add(session)
	if active {
		c.active.reportStart(session)
	}

	return err
}

func (c *PartitionSessionStorage) add(session *PartitionSession) (active bool, _ error) {
	c.m.Lock()
	defer c.m.Unlock()

	c.initNeedLock()

	if _, ok := c.sessions[session.StreamPartitionSessionID]; ok {
		return false, xerrors.WithStackTrace(fmt.Errorf("session id already existed: %v", session.StreamPartitionSessionID))
	}
	c.sessions[session.StreamPartitionSessionID] = &sessionInfo{Session: session}

	return c.active != nil && c.active.track(session), nil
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
	tracer *trace.Topic
	reader trace.TopicReaderInfo

	m        sync.Mutex
	counts   map[string]int
	released bool
}

func (a *activeSessions) track(session *PartitionSession) bool {
	a.m.Lock()
	defer a.m.Unlock()

	if a.released {
		return false
	}
	session.active.Store(a)

	return true
}

func (a *activeSessions) reportStart(session *PartitionSession) {
	a.report(session.Topic, 1)

	a.m.Lock()
	if !a.released && session.active.Load() == a {
		session.activeCounted = true
		a.counts[session.Topic]++
		a.m.Unlock()

		return
	}
	a.m.Unlock()

	// If shutdown won during publication, it left this start for us to balance.
	a.report(session.Topic, -1)
}

func (a *activeSessions) drop(session *PartitionSession) {
	if !session.active.CompareAndSwap(a, nil) {
		return
	}
	a.m.Lock()
	counted := !a.released && session.activeCounted
	if counted {
		a.counts[session.Topic]--
		if a.counts[session.Topic] == 0 {
			delete(a.counts, session.Topic)
		}
	}
	a.m.Unlock()

	if counted {
		a.report(session.Topic, -1)
	}
}

func (a *activeSessions) release() {
	a.m.Lock()
	counts := a.counts
	a.counts, a.released = nil, true
	a.m.Unlock()

	for topic, count := range counts {
		a.report(topic, -count)
	}
}

func (a *activeSessions) report(topic string, delta int) {
	gtrace.TopicOnReaderPartitionSessionsChanged(a.tracer, a.reader, topic, delta)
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
