package balancer

import (
	"cmp"
	"slices"
	"sync/atomic"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

// Order once per discovery. Among equal priorities keep the previous active nodes first.
func (b *Balancer) orderEndpoints(s, previous *connectionsState) {
	for _, cc := range s.discovered {
		if !cc.priority.Excluded && s.byKey(cc.priority.Key) == cc {
			s.eligible = append(s.eligible, cc)
		}
	}
	var ranks map[endpoint.Key]int
	if b.policy.MaxConnections() > 0 {
		if previous != nil {
			ranks = make(map[endpoint.Key]int, len(previous.active))
			for _, cc := range previous.active {
				ranks[cc.priority.Key] = -1
			}
		}
		b.shuffle(len(s.eligible), func(i, j int) {
			s.eligible[i], s.eligible[j] = s.eligible[j], s.eligible[i]
		})
	}
	slices.SortStableFunc(s.eligible, func(a, b *balancerConn) int {
		if order := cmp.Compare(a.priority.Priority, b.priority.Priority); order != 0 {
			return order
		}

		return cmp.Compare(ranks[a.priority.Key], ranks[b.priority.Key])
	})
}

func (b *Balancer) activeLimit(s *connectionsState) int {
	if limit := b.policy.MaxConnections(); limit > 0 {
		return min(limit, len(s.eligible))
	}

	return len(s.eligible)
}

func (b *Balancer) selectActive(s *connectionsState, now time.Time) {
	limit := b.activeLimit(s)
	s.active = make([]*balancerConn, 0, limit)
	s.expires = time.Time{}
	s.candidates = nil
	s.roundRobin = nil
	for _, cc := range s.eligible {
		if p := cc.penalty.Load(); p != nil && now.Before(p.until) {
			if s.expires.IsZero() || p.until.Before(s.expires) {
				s.expires = p.until
			}

			continue
		}
		s.active = append(s.active, cc)
		if cc.priority.Priority == s.active[0].priority.Priority {
			s.candidates = s.active
		}
		if len(s.active) == limit {
			// A recovered peer need not displace a healthy node of the same priority.
			if cc.priority.Priority == s.eligible[0].priority.Priority {
				s.expires = time.Time{}
			}

			break
		}
	}
	if len(s.active) > 0 || len(s.eligible) == 0 {
		return
	}

	// Prefer overloaded nodes until another error opens the rotation to all eligible nodes.
	s.roundRobin = new(atomic.Uint64)
	for _, cc := range s.eligible {
		if cc.penaltyAt(now) == overloadPenalty {
			s.active = append(s.active, cc)
			if len(s.active) == limit {
				break
			}
		}
	}
	if len(s.active) == 0 {
		s.active = s.eligible[:limit]
	}
}
