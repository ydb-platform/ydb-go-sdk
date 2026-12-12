package xcontext

import "context"

type (
	markRetryCallKey    struct{}
	unavailableNodesKey struct{}
)

func WithUnavailableNodes(ctx context.Context, nodes []uint32) context.Context {
	if len(nodes) == 0 {
		return ctx
	}

	return context.WithValue(ctx, unavailableNodesKey{}, nodes)
}

func UnavailableNodes(ctx context.Context) []uint32 {
	nodes, _ := ctx.Value(unavailableNodesKey{}).([]uint32)

	return nodes
}

func MarkRetryCall(ctx context.Context) context.Context {
	return context.WithValue(ctx, markRetryCallKey{}, true)
}

func IsNestedCall(ctx context.Context) bool {
	if _, has := ctx.Value(markRetryCallKey{}).(bool); has {
		return true
	}

	return false
}
