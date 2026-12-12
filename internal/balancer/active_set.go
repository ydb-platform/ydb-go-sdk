package balancer

import (
	"cmp"
	"slices"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

// Start with a pair so P2C has a choice. Use Spanner's scale-up threshold and let
// gRPC's idle timeout close unused transports. See https://docs.cloud.google.com/spanner/docs/sessions#go
const (
	initialActiveTarget = 2
	activeLoadPerConn   = 25
	activeGrowthDelay   = time.Second // Give new endpoints time to take traffic from the burst.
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
	next.active = b.selectActive(current, activeRanks(current), next.activeTarget)
	current.Refresh(next)
}

func (b *Balancer) replaceBanned(current *connectionsState, index int) {
	next := *current.snapshot.Load()
	active := slices.Delete(slices.Clone(next.active), index, index+1)
	// A set below target already contains every healthy eligible endpoint.
	if len(next.active) == next.activeTarget && len(next.active) < current.eligible {
		if spare := current.bestSpare(); spare != nil {
			active = append(active, spare)
		}
	}
	next.active = active
	current.Refresh(next)
}

func (s *connectionsState) bestSpare() *balancerConn {
	ranks := activeRanks(s)
	var best *balancerConn
	peers := 0
	for _, cc := range s.discovered {
		if cc.banned.Load() || s.excluded(cc) || ranks[cc.priority.Key] == previouslyActiveRank {
			continue
		}
		switch {
		case best == nil || cc.priority.Priority < best.priority.Priority:
			best, peers = cc, 1
		case cc.priority.Priority == best.priority.Priority:
			peers++
			// Reservoir sampling gives each peer an equal chance without storing them all.
			if s.intN(peers) == peers-1 {
				best = cc
			}
		}
	}

	return best
}

func (b *Balancer) capActiveTarget(target int) int {
	if limit := b.policy.MaxConnections(); limit > 0 {
		return min(target, limit)
	}

	return target
}

func (b *Balancer) maybeGrow(current *connectionsState, load int64) {
	snapshot := current.snapshot.Load()
	if load < int64(snapshot.activeTarget)*activeLoadPerConn {
		return
	}
	limit := b.capActiveTarget(current.eligible)
	if snapshot.activeTarget >= limit || b.now().Before(snapshot.nextGrowth) || !b.mu.TryLock() {
		return
	}
	defer b.mu.Unlock()

	if b.connections() != current || current.snapshot.Load() != snapshot {
		return
	}
	target := snapshot.activeTarget
	// The two-endpoint floor helps small sets catch up with bursts. Spanner uses this step size as a cap.
	// https://github.com/googleapis/google-cloud-go/blob/spanner/v1.96.1/spanner/dynamic_channel_pool.go#L649-L663
	step := max(2, (3*target+9)/10)
	target += min(step, limit-target)
	current.Refresh(electionSnapshot{
		active:       b.selectActive(current, activeRanks(current), target),
		activeTarget: target,
		nextGrowth:   b.now().Add(activeGrowthDelay),
	})
}

func (b *Balancer) selectActive(
	current *connectionsState,
	ranks map[endpoint.Key]activeSelectionRank,
	target int,
) []*balancerConn {
	candidates := make([]*balancerConn, 0, current.eligible)
	for _, cc := range current.discovered {
		if !current.excluded(cc) && !cc.banned.Load() {
			candidates = append(candidates, cc)
		}
	}
	if len(candidates) <= target {
		return candidates
	}
	b.shuffle(len(candidates), func(i, j int) {
		candidates[i], candidates[j] = candidates[j], candidates[i]
	})
	slices.SortStableFunc(candidates, func(a, b *balancerConn) int {
		if a.priority.Priority != b.priority.Priority {
			return cmp.Compare(a.priority.Priority, b.priority.Priority)
		}

		return cmp.Compare(ranks[a.priority.Key], ranks[b.priority.Key])
	})

	return candidates[:target]
}
