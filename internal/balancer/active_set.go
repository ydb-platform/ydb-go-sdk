package balancer

import (
	"cmp"
	"slices"
	"time"
)

const (
	initialActive = 2
	growLoad      = 25
	shrinkLoad    = 15
)

func (b *Balancer) orderEndpoints(s, previous *connectionsState) {
	// Keep the order of spare nodes so repeated peaks reuse the same channels.
	if previous != nil {
		for _, old := range previous.eligible {
			if cc := s.byKey(old.priority.Key); cc != nil && !cc.priority.Excluded {
				s.eligible = append(s.eligible, cc)
			}
		}
	}
	retained := len(s.eligible)
	for _, cc := range s.discovered {
		if cc.priority.Excluded || s.byKey(cc.priority.Key) != cc {
			continue
		}
		if old := previous.byKey(cc.priority.Key); old == nil || old.priority.Excluded {
			s.eligible = append(s.eligible, cc)
		}
	}
	if added := s.eligible[retained:]; len(added) > 1 && len(s.eligible) > initialActive {
		b.shuffle(len(added), func(i, j int) {
			added[i], added[j] = added[j], added[i]
		})
	}
	slices.SortStableFunc(s.eligible, func(a, b *balancerConn) int {
		return cmp.Compare(a.priority.Priority, b.priority.Priority)
	})
}

func (b *Balancer) maxActive(s *connectionsState) int {
	limit := b.policy.MaxConnections()
	if limit > 0 {
		return min(limit, len(s.eligible))
	}

	return len(s.eligible)
}

func (b *Balancer) growthTarget(s *connectionsState, load int64) int {
	limit := b.maxActive(s)
	if load < int64(s.target)*growLoad || s.target >= limit {
		return s.target
	}

	return min(limit, s.target+max(2, s.target/4))
}

func (s *connectionsState) lowLoad(load int64) bool {
	return s.target > initialActive && load < int64(s.target)*shrinkLoad
}

func (b *Balancer) sampleLoad(s *connectionsState, now time.Time) {
	load := b.inFlight.Load()
	if !s.lowLoad(load) {
		b.shrinkAt = time.Time{}
		s.target = b.growthTarget(s, load)

		return
	}
	if !b.shrinkAt.IsZero() {
		if now.Before(b.shrinkAt) {
			return
		}
		s.target -= max(1, s.target/4)
	}
	b.shrinkAt = now.Add(time.Minute)
	if !s.lowLoad(load) {
		b.shrinkAt = time.Time{}
	}
}

func (b *Balancer) resize(discovery bool) {
	if discovery {
		b.mu.Lock()
	} else if !b.mu.TryLock() {
		return
	}
	defer b.mu.Unlock()
	current := b.connections()
	if current == nil {
		return
	}
	now := b.discoveryConfig.Clock().Now()
	next := *current
	if discovery {
		b.sampleLoad(&next, now)
	} else {
		next.target = b.growthTarget(current, b.inFlight.Load())
	}
	if next.target != current.target {
		b.selectActive(&next, now)
		b.connectionsState.Store(&next)
	}
}

func (b *Balancer) selectActive(s *connectionsState, now time.Time) {
	limit := b.maxActive(s)
	s.expires = time.Time{}
	best := shutdownPenalty
	for _, cc := range s.eligible {
		p := cc.penalty.Load()
		if !p.active(now) {
			best = noPenalty

			continue
		}
		best = min(best, p.kind)
		if s.expires.IsZero() || p.until.Before(s.expires) {
			s.expires = p.until
		}
	}

	s.candidates = nil
	s.canRotate = false
	if best == noPenalty || limit == 0 {
		s.active = s.healthyNodes(now, min(s.target, limit))
		for i, cc := range s.active {
			if cc.priority.Priority != s.active[0].priority.Priority {
				break
			}
			s.candidates = s.active[:i+1]
		}

		return
	}

	s.active = make([]*balancerConn, 0, min(len(s.eligible), 2*limit))
	for batch := range slices.Chunk(s.eligible, limit) {
		for _, cc := range batch {
			if cc.penaltyAt(now) == best {
				s.active = append(s.active, cc)
			}
		}
		if len(s.active) <= limit {
			continue
		}
		// Several penalties can have the same expiry within one clock tick.
		slices.SortFunc(s.active, func(a, b *balancerConn) int {
			return cmp.Compare(a.penalty.Load().seq, b.penalty.Load().seq)
		})
		s.active = s.active[:limit]
		s.canRotate = true
	}
	s.candidates = s.active
}

// Keep healthy active nodes before filling vacancies at the same priority.
func (s *connectionsState) healthyNodes(now time.Time, limit int) []*balancerConn {
	var previous map[*balancerConn]bool
	if limit < len(s.eligible) && len(s.active) != 0 {
		previous = make(map[*balancerConn]bool, len(s.active))
		for _, cc := range s.active {
			previous[s.byKey(cc.priority.Key)] = true
		}
	}

	active := make([]*balancerConn, 0, limit)
	var spare []*balancerConn
	for i, cc := range s.eligible {
		if cc.penaltyAt(now) == noPenalty {
			if previous == nil || previous[cc] {
				active = append(active, cc)
			} else if len(spare) < limit {
				spare = append(spare, cc)
			}
		}
		if i+1 == len(s.eligible) || s.eligible[i+1].priority.Priority != cc.priority.Priority {
			active = append(active, spare[:min(len(spare), limit-len(active))]...)
			spare = spare[:0]
		}
		if len(active) == limit {
			break
		}
	}

	return active
}
