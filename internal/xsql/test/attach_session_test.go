package test

import (
	"context"
	"database/sql"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
)

func TestSilentAttachSessionRespectsRequestContext(t *testing.T) {
	attached := make(chan struct{}, 1)
	finished := make(chan struct{}, 1)
	server := mock.Server(t, mock.WithAttachSession(func(ctx context.Context) error {
		attached <- struct{}{}
		<-ctx.Done()
		finished <- struct{}{}

		return ctx.Err()
	}))
	db := openQueryServiceDB(t, openDriver(t, server.ConnString()))

	for _, tt := range []struct {
		name    string
		context func(context.Context) (context.Context, context.CancelFunc)
		want    error
	}{
		{
			name: "deadline",
			context: func(ctx context.Context) (context.Context, context.CancelFunc) {
				return context.WithTimeout(ctx, 300*time.Millisecond)
			},
			want: context.DeadlineExceeded,
		},
		{
			name: "cancel",
			context: func(ctx context.Context) (context.Context, context.CancelFunc) {
				ctx, cancel := context.WithCancel(ctx)
				time.AfterFunc(300*time.Millisecond, cancel)

				return ctx, cancel
			},
			want: context.Canceled,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			ctx, cancel := tt.context(t.Context())
			defer cancel()
			result := make(chan error, 1)
			go func() {
				_, err := db.ExecContext(ctx, "SELECT 42")
				result <- err
			}()

			select {
			case <-attached:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "the attach stream was not started")
			}
			<-ctx.Done()
			select {
			case err := <-result:
				require.ErrorIs(t, err, tt.want)
			case <-time.After(200 * time.Millisecond):
				require.FailNow(t, "the request outlived its context")
			}
			select {
			case <-finished:
			case <-time.After(5 * time.Second):
				require.FailNow(t, "the attach stream was not canceled")
			}
		})
	}
}

func TestSlowAttachSessionIsNotLimitedByCreateTimeout(t *testing.T) {
	const attachDelay = 600 * time.Millisecond // the default session creation timeout is 500ms

	for _, tt := range []struct {
		name string
		exec func(t *testing.T, driver *ydb.Driver) func(context.Context) error
	}{
		{
			name: "database/sql",
			exec: func(t *testing.T, driver *ydb.Driver) func(context.Context) error {
				t.Helper()
				db := openQueryServiceDB(t, driver)

				return func(ctx context.Context) error {
					_, err := db.ExecContext(ctx, "SELECT 42")

					return err
				}
			},
		},
		{
			name: "query client",
			exec: func(_ *testing.T, driver *ydb.Driver) func(context.Context) error {
				return func(ctx context.Context) error {
					return driver.Query().Exec(ctx, "SELECT 42")
				}
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			server := mock.Server(t, mock.WithAttachSession(func(context.Context) error {
				time.Sleep(attachDelay)

				return nil
			}))
			exec := tt.exec(t, openDriver(t, server.ConnString()))

			ctx, cancel := context.WithTimeout(t.Context(), 5*time.Second)
			defer cancel()
			require.NoError(t, exec(ctx))
			cancel()
			require.NoError(t, exec(t.Context()))
			require.Equal(t, uint64(1), server.CreateQuerySessionCalls())
		})
	}
}

func openDriver(t *testing.T, connString string) *ydb.Driver {
	t.Helper()

	driver, err := ydb.Open(t.Context(), connString, ydb.WithAnonymousCredentials())
	require.NoError(t, err)
	t.Cleanup(func() { _ = driver.Close(context.Background()) })

	return driver
}

func openQueryServiceDB(t *testing.T, driver *ydb.Driver) *sql.DB {
	t.Helper()

	connector, err := ydb.Connector(driver, ydb.WithQueryService(true))
	require.NoError(t, err)
	db := sql.OpenDB(connector)
	t.Cleanup(func() { _ = db.Close() })

	return db
}
