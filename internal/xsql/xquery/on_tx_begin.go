package xquery

import (
	"context"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
)

type ctxOnTxBeginKey struct{}

func WithOnTxBegin(ctx context.Context, onBegin func(tx.Identifier)) context.Context {
	return context.WithValue(ctx, ctxOnTxBeginKey{}, onBegin)
}

func onTxBeginFromContext(ctx context.Context) func(tx.Identifier) {
	onBegin, _ := ctx.Value(ctxOnTxBeginKey{}).(func(tx.Identifier))

	return onBegin
}
