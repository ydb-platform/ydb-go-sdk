package balancer

import (
	"cmp"
	"slices"
	"time"
)

func (b *Balancer) orderEndpoints(s *connectionsState) {
	for _, cc := range s.discovered {
		if !cc.priority.Excluded && s.byKey(cc.priority.Key) == cc {
			s.eligible = append(s.eligible, cc)
		}
	}
	if b.policy.MaxConnections() > 0 {
		b.shuffle(len(s.eligible), func(i, j int) {
			s.eligible[i], s.eligible[j] = s.eligible[j], s.eligible[i]
		})
	}
	slices.SortStableFunc(s.eligible, func(a, b *balancerConn) int {
		return cmp.Compare(a.priority.Priority, b.priority.Priority)
	})
}

func (b *Balancer) selectActive(s *connectionsState, now time.Time) {
	limit := b.policy.MaxConnections()
	if limit <= 0 || limit > len(s.eligible) {
		limit = len(s.eligible)
	}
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
		s.active = s.healthyNodes(now, limit)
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
