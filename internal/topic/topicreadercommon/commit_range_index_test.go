package topicreadercommon

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

func TestCommitRangeIndexAggregatesDuplicateEnds(t *testing.T) {
	const distinct = 127
	var pending *commitRangeNode
	var totals [distinct]int64
	for i := range 5 * distinct {
		end := i * 17 % distinct
		count := int64(i%7 + 1)
		pending = pending.add(rawtopiccommon.Offset(end), count)
		totals[end] += count
	}
	require.Equal(t, distinct, countCommitRangeNodes(pending))
	for end, want := range totals {
		var got int64
		pending, got = pending.removeThrough(rawtopiccommon.Offset(end))
		require.Equal(t, want, got)
	}
	require.Nil(t, pending)
}

func TestCommitRangeIndexCumulativeAndStaleAcks(t *testing.T) {
	var pending *commitRangeNode
	for end := 1; end <= 127; end++ {
		pending = pending.add(rawtopiccommon.Offset(end), int64(end))
	}
	var covered int64
	pending, covered = pending.removeThrough(64)
	require.EqualValues(t, 64*65/2, covered)
	pending, covered = pending.removeThrough(64)
	require.Zero(t, covered)
	pending, covered = pending.removeThrough(12)
	require.Zero(t, covered)
	pending, covered = pending.removeThrough(127)
	require.EqualValues(t, 127*128/2-64*65/2, covered)
	require.Nil(t, pending)
}

func countCommitRangeNodes(n *commitRangeNode) int {
	if n == nil {
		return 0
	}

	return 1 + countCommitRangeNodes(n.left) + countCommitRangeNodes(n.right)
}
