package conn

import (
	"context"
	"time"
)

type (
	ctxNoWrappingKey struct{}
	ctxPenalty       struct{}
)

func WithoutWrapping(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxNoWrappingKey{}, true)
}

func UseWrapping(ctx context.Context) bool {
	b, ok := ctx.Value(ctxNoWrappingKey{}).(bool)

	return !ok || !b
}

func WithPenaltyCallback(ctx context.Context, callback func(time.Duration)) context.Context {
	if callback == nil {
		return ctx
	}

	return context.WithValue(ctx, ctxPenalty{}, callback)
}

func Penalize(ctx context.Context, duration time.Duration) {
	if penalize, ok := ctx.Value(ctxPenalty{}).(func(time.Duration)); ok {
		penalize(duration)
	}
}
