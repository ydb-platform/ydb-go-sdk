package ydb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/dsn"
)

func TestWithConnectionStringKeepsStaticCredentials(t *testing.T) {
	for _, tt := range []struct {
		name string
		opts []Option
		exp  *dsn.UserInfo
	}{
		{
			name: "static credentials before connection string without user info",
			opts: []Option{
				WithStaticCredentials("user", "password"),
				WithConnectionString("grpc://localhost:2136/local"),
			},
			exp: &dsn.UserInfo{User: "user", Password: "password"},
		},
		{
			name: "static credentials after connection string without user info",
			opts: []Option{
				WithConnectionString("grpc://localhost:2136/local"),
				WithStaticCredentials("user", "password"),
			},
			exp: &dsn.UserInfo{User: "user", Password: "password"},
		},
		{
			name: "login and password before connection string without user info",
			opts: []Option{
				WithStaticCredentialsLogin("user"),
				WithStaticCredentialsPassword("password"),
				WithConnectionString("grpc://localhost:2136/local"),
			},
			exp: &dsn.UserInfo{User: "user", Password: "password"},
		},
		{
			name: "connection string with user info replaces static credentials",
			opts: []Option{
				WithStaticCredentials("user", "password"),
				WithConnectionString("grpc://dsn_user:dsn_password@localhost:2136/local"),
			},
			exp: &dsn.UserInfo{User: "dsn_user", Password: "dsn_password"},
		},
		{
			name: "connection string without user info only",
			opts: []Option{
				WithConnectionString("grpc://localhost:2136/local"),
			},
			exp: nil,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			d, err := driverFromOptions(t.Context(), tt.opts...)
			require.NoError(t, err)
			require.Equal(t, tt.exp, d.userInfo)
		})
	}
}
