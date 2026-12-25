package query_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

func TestBegin(t *testing.T) {
	for _, tt := range []struct {
		level query.Isolation
		mode  query.TransactionOption
	}{
		{nil, query.WithSerializableReadWrite()},
		{query.SerializableRW, query.WithSerializableReadWrite()},
		{query.StrictSerializableRW, query.WithStrictSerializableReadWrite()},
		{query.SnapshotRO, query.WithSnapshotReadOnly()},
		{query.SnapshotRW, query.WithSnapshotReadWrite()},
		{query.OnlineRO, query.WithOnlineReadOnly()},
		{query.OnlineROWithInconsistentReads, query.WithOnlineReadOnly(query.WithInconsistentReads())},
		{query.StaleRO, query.WithStaleReadOnly()},
	} {
		s := &isolationSession{}
		_, err := query.Begin(t.Context(), s, tt.level)
		require.ErrorIs(t, err, context.Canceled)
		want := query.TxSettings(tt.mode).ToYdbQuerySettings()
		got := s.settings.ToYdbQuerySettings()
		require.True(t, proto.Equal(want, got), "expected %v, got %v", want, got)
	}
}

type isolationSession struct {
	query.Session

	settings query.TransactionSettings
}

func (s *isolationSession) Begin(_ context.Context, settings query.TransactionSettings) (query.Transaction, error) {
	s.settings = settings

	return nil, context.Canceled
}
