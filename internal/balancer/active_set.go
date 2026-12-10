package balancer

import (
	"cmp"
	"slices"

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
		if !cc.priority.Excluded {
			ranks[cc.priority.Key] = previouslyActiveRank
		}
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

func (b *Balancer) refreshActiveSet(current *connectionsState, ranks map[endpoint.Key]activeSelectionRank) {
	active := current.discovered
	if limit := b.policy.MaxConnections(); limit > 0 {
		active = b.selectActive(current, ranks, limit)
	}
	current.Refresh(active)
}

func (b *Balancer) selectActive(
	current *connectionsState,
	ranks map[endpoint.Key]activeSelectionRank,
	limit int,
) []*balancerConn {
	candidates := make([]*balancerConn, 0, len(current.discovered))
	for _, cc := range current.discovered {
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

		return cmp.Compare(ranks[a.priority.Key], ranks[b.priority.Key])
	})

	return candidates[:min(limit, len(candidates))]
}
