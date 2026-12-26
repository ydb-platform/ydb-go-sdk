package conn

import "context"

type (
	ctxNoWrappingKey struct{}
	ctxPenalty       struct{}
	onPenalty        func(cause error)
)

func WithoutWrapping(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxNoWrappingKey{}, true)
}

func UseWrapping(ctx context.Context) bool {
	b, ok := ctx.Value(ctxNoWrappingKey{}).(bool)

	return !ok || !b
}

func WithPenaltyCallback(ctx context.Context, callback func(cause error)) context.Context {
	if callback == nil {
		return ctx
	}

	return context.WithValue(ctx, ctxPenalty{}, onPenalty(callback))
}

func Penalize(ctx context.Context, cause error) {
	if onPenalty, ok := ctx.Value(ctxPenalty{}).(onPenalty); ok {
		onPenalty(cause)
	}
}
