package balancer

import (
	"cmp"
	"slices"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func (b *Balancer) refreshActiveSet(current, previous *connectionsState) {
	active := current.connections
	if limit := b.policy.MaxConnections(); limit > 0 {
		active = b.selectActive(current, previous, limit)
	}
	current.Refresh(active)
}

func (b *Balancer) selectActive(current, previous *connectionsState, limit int) []*balancerConn {
	// Within a priority, keep active nodes ahead of new ones. Discovery clears
	// bans, but previously banned nodes are the last choice among peers.
	preference := make(map[endpoint.Key]int)
	if len(previous.All()) > 0 {
		for _, cc := range previous.snapshot.Load().active {
			if !cc.priority.Excluded {
				preference[cc.priority.Key] = -1
			}
		}
		if previous != current {
			for key, cc := range previous.connByKey {
				if cc.banned.Load() {
					preference[key] = 1
				}
			}
		}
	}

	candidates := make([]*balancerConn, 0, len(current.connections))
	for _, cc := range current.connections {
		if !cc.priority.Excluded && current.byKey(cc.priority.Key) == cc {
			candidates = append(candidates, cc)
		}
	}
	b.random.Shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	slices.SortStableFunc(candidates, func(a, b *balancerConn) int {
		if a.banned.Load() != b.banned.Load() {
			if a.banned.Load() {
				return 1
			}

			return -1
		}
		// Keep the last active nodes as a fallback when all candidates are banned.
		if !a.banned.Load() && a.priority.Priority != b.priority.Priority {
			return cmp.Compare(a.priority.Priority, b.priority.Priority)
		}

		return cmp.Compare(preference[a.priority.Key], preference[b.priority.Key])
	})

	return candidates[:min(limit, len(candidates))]
}
