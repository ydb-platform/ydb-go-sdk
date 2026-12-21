package balancer

import (
	"cmp"
	"slices"
	"sync/atomic"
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

func (s *connectionsState) fullRotation(now time.Time) bool {
	if len(s.active) == len(s.eligible) {
		return true
	}
	available := 0
	for _, cc := range s.eligible {
		if cc.penaltyAt(now) != shutdownPenalty {
			available++
		}
	}

	return len(s.active) == available
}

func (b *Balancer) selectActive(s *connectionsState, now time.Time, failed *balancerConn) {
	limit := b.policy.MaxConnections()
	if limit <= 0 || limit > len(s.eligible) {
		limit = len(s.eligible)
	}
	s.expires = time.Time{}
	best := shutdownPenalty
	for _, cc := range s.eligible {
		p := cc.penalty.Load()
		if p == nil || !now.Before(p.until) {
			best = noPenalty

			continue
		}
		best = min(best, p.kind)
		if s.expires.IsZero() || p.until.Before(s.expires) {
			s.expires = p.until
		}
	}

	s.candidates = nil
	if best == noPenalty || limit == 0 {
		s.active = s.healthyNodes(now, limit)
		s.roundRobin = nil
		for i, cc := range s.active {
			if cc.priority.Priority != s.active[0].priority.Priority {
				break
			}
			s.candidates = s.active[:i+1]
		}

		return
	}

	// After another failure, rotate through both overloaded and failed nodes.
	// Use shutting-down nodes only if all eligible nodes are shutting down.
	start := 0
	if s.roundRobin != nil && failed != nil {
		start = slices.Index(s.eligible, failed) + 1
		best = max(best, failurePenalty)
	}
	s.active = make([]*balancerConn, 0, limit)
	s.roundRobin = new(atomic.Uint64)
	for i := range s.eligible {
		cc := s.eligible[(start+i)%len(s.eligible)]
		if cc.penaltyAt(now) <= best {
			s.active = append(s.active, cc)
			if len(s.active) == limit {
				break
			}
		}
	}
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
