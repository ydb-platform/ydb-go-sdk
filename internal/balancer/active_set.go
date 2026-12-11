package balancer

import (
	"cmp"
	"slices"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

const (
	initialActiveTarget = 2
	activeLoadPerConn   = 25
	activeGrowthDelay   = time.Second
)

type activeSelectionRank int

const (
	newCandidateRank     activeSelectionRank = 0
	previouslyActiveRank activeSelectionRank = newCandidateRank - 1
	previouslyBannedRank activeSelectionRank = newCandidateRank + 1
)

func activeRanks(state *connectionsState) map[endpoint.Key]activeSelectionRank {
	if len(state.All()) == 0 {
		return nil
	}
	snapshot := state.snapshot.Load()
	ranks := make(map[endpoint.Key]activeSelectionRank, len(snapshot.active))
	for _, cc := range snapshot.active {
		ranks[cc.priority.Key] = previouslyActiveRank
	}

	return ranks
}

func discoveryRanks(previous *connectionsState) map[endpoint.Key]activeSelectionRank {
	ranks := activeRanks(previous)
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
	next := *current.snapshot.Load()
	if len(next.active) < current.eligible {
		next.active = b.selectActive(current, activeRanks(current), next.activeTarget)
	}
	current.Refresh(next)
}

func (b *Balancer) maybeGrow(current *connectionsState, load int64) {
	snapshot := current.snapshot.Load()
	if load <= int64(snapshot.activeTarget)*activeLoadPerConn {
		return
	}
	limit := current.eligible
	if cap := b.policy.MaxConnections(); cap > 0 {
		limit = min(limit, cap)
	}
	if snapshot.activeTarget >= limit || b.now().Before(snapshot.nextGrowth) || !b.mu.TryLock() {
		return
	}
	defer b.mu.Unlock()

	if b.connections() != current || current.snapshot.Load() != snapshot {
		return
	}
	target := snapshot.activeTarget
	step := max(2, (3*target+9)/10)
	target += min(step, limit-target)
	active := b.selectActive(current, activeRanks(current), target)
	current.Refresh(electionSnapshot{
		active:       active,
		activeTarget: target,
		nextGrowth:   b.now().Add(activeGrowthDelay),
	})
}

func (b *Balancer) selectActive(
	current *connectionsState,
	ranks map[endpoint.Key]activeSelectionRank,
	target int,
) []*balancerConn {
	candidates := current.discovered
	if len(candidates) != current.eligible || current.eligible > target {
		// Discovery owns a pool reference for every entry in the original slice.
		candidates = slices.DeleteFunc(slices.Clone(candidates), current.excluded)
	}
	if len(candidates) <= target {
		return candidates
	}
	b.shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	slices.SortStableFunc(candidates, func(a, b *balancerConn) int {
		aBanned, bBanned := a.banned.Load(), b.banned.Load()
		if aBanned != bBanned {
			if aBanned {
				return 1
			}

			return -1
		}
		// Keep the last active nodes as a fallback when all candidates are banned.
		if !aBanned && a.priority.Priority != b.priority.Priority {
			return cmp.Compare(a.priority.Priority, b.priority.Priority)
		}

		return cmp.Compare(ranks[a.priority.Key], ranks[b.priority.Key])
	})

	return candidates[:target]
}
