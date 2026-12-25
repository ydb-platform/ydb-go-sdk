package query_test

import (
	"context"
	"reflect"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/query"
)

func TestIsolationTypes(t *testing.T) {
	seen := make(map[reflect.Type]bool)
	for _, level := range []any{
		&query.SerializableRW, &query.StrictSerializableRW, &query.SnapshotRO, &query.SnapshotRW,
		&query.OnlineRO, &query.OnlineROWithInconsistentReads, &query.StaleRO,
	} {
		typ := reflect.TypeOf(level).Elem()
		require.NotEqual(t, reflect.Interface, typ.Kind(), "expected a concrete isolation type, got %v", typ)
		require.False(t, seen[typ], "duplicate isolation type %v", typ)
		seen[typ] = true
	}
}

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
