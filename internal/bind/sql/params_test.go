package sql

import (
	stdsql "database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/bind"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/types"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
)

func TestEmbeddedSQLNull(t *testing.T) {
	params, err := bind.Params(Null[string]{}, Null[string]{stdsql.Null[string]{V: "hello", Valid: true}})
	require.NoError(t, err)
	require.Len(t, params, 2)
	require.Equal(t, value.NullValue(types.Text), params[0].Value())
	require.Equal(t, value.OptionalValue(value.TextValue("hello")), params[1].Value())
}

type Null[T any] struct{ stdsql.Null[T] }
