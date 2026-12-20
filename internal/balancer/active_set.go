package balancer

import (
	"cmp"
	"slices"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

type activeSelectionRank int

const (
	newCandidateRank     activeSelectionRank = 0
	previouslyActiveRank activeSelectionRank = newCandidateRank - 1
	previouslyBannedRank activeSelectionRank = newCandidateRank + 1
)

func (b *Balancer) activeRanks(state *connectionsState) map[endpoint.Key]activeSelectionRank {
	if b.policy.MaxConnections() <= 0 || len(state.All()) == 0 {
		return nil
	}
	snapshot := state.snapshot.Load()
	ranks := make(map[endpoint.Key]activeSelectionRank, len(snapshot.active))
	for _, cc := range snapshot.active {
		ranks[cc.priority.Key] = previouslyActiveRank
	}

	return ranks
}

func (b *Balancer) discoveryRanks(previous *connectionsState) map[endpoint.Key]activeSelectionRank {
	ranks := b.activeRanks(previous)
	if ranks == nil {
		return nil
	}
	// Discovery clears bans. Previously banned nodes rank last among peers.
	for key, cc := range previous.connByKey {
		if cc.banned.Load() {
			ranks[key] = previouslyBannedRank
		}
	}

	return ranks
}

func (b *Balancer) refreshActiveSet(current *connectionsState) {
	active := current.snapshot.Load().active
	var spares []*balancerConn
	if b.policy.MaxConnections() > 0 {
		active, spares = b.selectActive(current, b.activeRanks(current))
	}
	current.Refresh(active, spares)
}

func (b *Balancer) selectActive(
	current *connectionsState,
	ranks map[endpoint.Key]activeSelectionRank,
) (active, spares []*balancerConn) {
	limit := b.policy.MaxConnections()
	candidates := current.discovered
	if limit > 0 || slices.ContainsFunc(candidates, current.excluded) {
		// Discovery owns a pool reference for every entry in the original slice.
		candidates = slices.DeleteFunc(slices.Clone(candidates), current.excluded)
	}
	if limit <= 0 {
		return candidates, nil
	}
	b.shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	now := time.Now()
	slices.SortStableFunc(candidates, func(a, b *balancerConn) int {
		aBanned, bBanned := a.banned.Load(), b.banned.Load()
		if aBanned != bBanned {
			if aBanned {
				return 1
			}

			return -1
		}
		// Keep the last active nodes as a fallback when all candidates are banned.
		if !aBanned {
			if a.priority.Priority != b.priority.Priority {
				return cmp.Compare(a.priority.Priority, b.priority.Priority)
			}
			if order := a.penalty.Load().at(now).until.Compare(b.penalty.Load().at(now).until); order != 0 {
				return order
			}
		}

		return cmp.Compare(ranks[a.priority.Key], ranks[b.priority.Key])
	})

	limit = min(limit, len(candidates))

	return candidates[:limit], candidates[limit:]
}
