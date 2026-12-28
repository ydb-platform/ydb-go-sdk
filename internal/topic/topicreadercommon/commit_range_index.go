package topicreadercommon

import (
	"math/rand/v2"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
)

// An end-keyed treap holds one node per distinct exclusive end. The subtree
// sums let a cumulative ACK discard a covered prefix by walking one search path.
type commitRangeNode struct {
	left, right *commitRangeNode
	end         rawtopiccommon.Offset
	count, sum  int64
	priority    uint64
}

func (n *commitRangeNode) subtreeSum() int64 {
	if n == nil {
		return 0
	}

	return n.sum
}

func (n *commitRangeNode) updateSum() {
	n.sum = n.count + n.left.subtreeSum() + n.right.subtreeSum()
}

func (n *commitRangeNode) add(end rawtopiccommon.Offset, count int64) *commitRangeNode {
	if n == nil {
		return &commitRangeNode{end: end, count: count, sum: count, priority: rand.Uint64()}
	}
	switch {
	case end < n.end:
		n.left = n.left.add(end, count)
		if left := n.left; left.priority > n.priority {
			n.left, left.right = left.right, n
			n.updateSum()
			n = left
		}
	case end > n.end:
		n.right = n.right.add(end, count)
		if right := n.right; right.priority > n.priority {
			n.right, right.left = right.left, n
			n.updateSum()
			n = right
		}
	default:
		n.count += count
	}
	n.updateSum()

	return n
}

func (n *commitRangeNode) removeThrough(end rawtopiccommon.Offset) (*commitRangeNode, int64) {
	if n == nil {
		return nil, 0
	}
	if n.end <= end {
		right, covered := n.right.removeThrough(end)

		return right, covered + n.count + n.left.subtreeSum()
	}
	var covered int64
	n.left, covered = n.left.removeThrough(end)
	n.updateSum()

	return n, covered
}
