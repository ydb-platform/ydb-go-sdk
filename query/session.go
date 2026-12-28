package query

import (
	"context"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/node"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stats"
)

type (
	SessionInfo interface {
		node.ID

		ID() string
		Status() string
	}
	Session interface {
		SessionInfo
		Executor
		ArrowExecutor

		// Begin starts a transaction with the given settings. To use an [Isolation], see [Begin].
		Begin(ctx context.Context, txSettings TransactionSettings) (Transaction, error)
	}
	Stats = stats.QueryStats
)
