package test

import (
	"database/sql"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
)

// TestExecNilValuerPointer verifies that a nil pointer to a type with the Value
// method on the value receiver is bound as NULL instead of causing a panic.
func TestExecNilValuerPointer(t *testing.T) {
	mockSrv := mock.Server(t)

	nativeDriver, err := ydb.Open(t.Context(), mockSrv.ConnString(), ydb.WithAnonymousCredentials())
	require.NoError(t, err)

	t.Cleanup(func() {
		_ = nativeDriver.Close(t.Context())
	})

	for _, tc := range []struct {
		name            string
		useQueryService bool
	}{
		{name: "QueryService", useQueryService: true},
		{name: "TableService", useQueryService: false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			connector, err := ydb.Connector(nativeDriver,
				ydb.WithQueryService(tc.useQueryService),
				ydb.WithAutoDeclare(),
			)
			require.NoError(t, err)

			t.Cleanup(func() {
				_ = connector.Close()
			})

			db := sql.OpenDB(connector)

			t.Cleanup(func() {
				_ = db.Close()
			})

			var name *sql.NullString

			_, err = db.ExecContext(t.Context(), `UPSERT INTO t (name) VALUES ($name)`, sql.Named("name", name))
			require.NoError(t, err)
		})
	}
}
