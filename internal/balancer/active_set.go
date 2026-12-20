package balancer

import (
	"cmp"
	"slices"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func (b *Balancer) selectActive(current, previous *connectionsState, now time.Time) []*balancerConn {
	limit := b.policy.MaxConnections()
	if limit <= 0 && current == previous {
		return current.snapshot.Load().active
	}
	candidates := current.discovered
	if limit > 0 || slices.ContainsFunc(candidates, current.excluded) {
		// Discovery owns a pool reference for every entry in the original slice.
		candidates = slices.DeleteFunc(slices.Clone(candidates), current.excluded)
	}
	if limit <= 0 {
		return candidates
	}
	var ranks map[endpoint.Key]int
	if len(previous.All()) > 0 {
		active := previous.snapshot.Load().active
		ranks = make(map[endpoint.Key]int, len(active))
		for _, cc := range active {
			ranks[cc.priority.Key] = -1
		}
	}
	b.shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	slices.SortStableFunc(candidates, func(a, b *balancerConn) int {
		if order := a.comparePriority(b, now); order != 0 {
			return order
		}
		if order := a.penalty.Load().at(now).until.Compare(b.penalty.Load().at(now).until); order != 0 {
			return order
		}

		return cmp.Compare(ranks[a.priority.Key], ranks[b.priority.Key])
	})

	return candidates[:min(limit, len(candidates))]
}
