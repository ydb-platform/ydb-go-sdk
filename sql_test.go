package ydb

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsql"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsql/xtable"
)

func TestWithDefaultQueryMode(t *testing.T) {
	newConnector := func(t *testing.T, opts ...xsql.Option) *xsql.Connector {
		c := &xsql.Connector{}
		for _, opt := range opts {
			require.NoError(t, opt.Apply(c))
		}

		return c
	}
	for _, tt := range []struct {
		name string
		mode QueryMode
		exp  []xsql.Option
	}{
		{
			name: "data",
			mode: DataQueryMode,
			exp: []xsql.Option{
				xsql.WithQueryService(false),
				xsql.WithDefaultQueryMode(xtable.DataQueryMode),
			},
		},
		{
			name: "scan",
			mode: ScanQueryMode,
			exp: []xsql.Option{
				xsql.WithQueryService(false),
				xsql.WithDefaultQueryMode(xtable.ScanQueryMode),
			},
		},
		{
			name: "scheme",
			mode: SchemeQueryMode,
			exp: []xsql.Option{
				xsql.WithQueryService(false),
				xsql.WithDefaultQueryMode(xtable.SchemeQueryMode),
			},
		},
		{
			name: "scripting",
			mode: ScriptingQueryMode,
			exp: []xsql.Option{
				xsql.WithQueryService(false),
				xsql.WithDefaultQueryMode(xtable.ScriptingQueryMode),
			},
		},
		{
			name: "query",
			mode: QueryExecuteQueryMode,
			exp: []xsql.Option{
				xsql.WithQueryService(true),
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			exp := newConnector(t, tt.exp...)
			act := newConnector(t, WithDefaultQueryMode(tt.mode))
			require.Equal(t, xtable.New(nil, nil, exp.TableOpts...), xtable.New(nil, nil, act.TableOpts...))
			exp.TableOpts = nil
			act.TableOpts = nil
			require.Equal(t, exp, act)
		})
	}
}

func TestWithDisableUnsafeExecRetry(t *testing.T) {
	var want, got xsql.Connector
	require.NoError(t, xsql.WithDisableUnsafeExecRetry().Apply(&want))
	require.NoError(t, WithDisableUnsafeExecRetry().Apply(&got))
	require.Equal(t, &want, &got)
}
