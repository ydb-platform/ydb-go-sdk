package xcontext

import "context"

type (
	markRetryCallKey struct{}
	previousErrorKey struct{}
)

func WithPreviousError(ctx context.Context, err error) context.Context {
	if err == nil {
		return ctx
	}

	return context.WithValue(ctx, previousErrorKey{}, err)
}

func PreviousError(ctx context.Context) error {
	err, _ := ctx.Value(previousErrorKey{}).(error)

	return err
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
