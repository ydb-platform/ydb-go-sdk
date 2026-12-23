package query_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

func TestBegin(t *testing.T) {
	s := &isolationSession{}
	_, err := query.Begin(t.Context(), s, query.SnapshotRW)
	require.ErrorIs(t, err, context.Canceled)
	require.Equal(t, query.TxSettings(query.WithSnapshotReadWrite()), s.settings)
}

type isolationSession struct {
	query.Session

	settings query.TransactionSettings
}

func (s *isolationSession) Begin(_ context.Context, settings query.TransactionSettings) (query.Transaction, error) {
	s.settings = settings

	return nil, context.Canceled
}
