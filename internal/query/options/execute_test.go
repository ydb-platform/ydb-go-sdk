package options

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/grpc"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/params"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/arrow"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stats"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
)

type txMock func() *tx.Control

func (f txMock) txControl() *tx.Control {
	if f == nil {
		return tx.NewControl(tx.WithTxID(""))
	}

	return f()
}

func TestExecuteSettings(t *testing.T) {
	for _, tt := range []struct {
		name     string
		tx       txMock
		txOpts   []Execute
		settings executeSettings
	}{
		{
			name: "WithTxID",
			tx: func() *tx.Control {
				return tx.NewControl(tx.WithTxID("test"))
			},
			settings: executeSettings{
				execMode:  ExecModeExecute,
				statsMode: StatsModeNone,
				txControl: tx.NewControl(tx.WithTxID("test")),
				syntax:    SyntaxYQL,
				params:    &params.Params{},
			},
		},
		{
			name: "WithStats",
			txOpts: []Execute{
				WithStatsMode(StatsModeFull, nil),
			},
			settings: executeSettings{
				execMode:  ExecModeExecute,
				statsMode: StatsModeFull,
				txControl: tx.NewControl(tx.WithTxID("")),
				syntax:    SyntaxYQL,
				params:    &params.Params{},
			},
		},
		{
			name: "WithExecMode",
			txOpts: []Execute{
				WithExecMode(ExecModeExplain),
			},
			settings: executeSettings{
				execMode:  ExecModeExplain,
				statsMode: StatsModeNone,
				txControl: tx.NewControl(tx.WithTxID("")),
				syntax:    SyntaxYQL,
				params:    &params.Params{},
			},
		},
		{
			name: "WithSyntax",
			txOpts: []Execute{
				WithSyntax(SyntaxPostgreSQL),
			},
			settings: executeSettings{
				execMode:  ExecModeExecute,
				statsMode: StatsModeNone,
				txControl: tx.NewControl(tx.WithTxID("")),
				syntax:    SyntaxPostgreSQL,
				params:    &params.Params{},
			},
		},
		{
			name: "WithGrpcOptions",
			txOpts: []Execute{
				WithCallOptions(grpc.CallContentSubtype("test")),
			},
			settings: executeSettings{
				execMode:  ExecModeExecute,
				statsMode: StatsModeNone,
				txControl: tx.NewControl(tx.WithTxID("")),
				syntax:    SyntaxYQL,
				params:    &params.Params{},
				callOptions: []grpc.CallOption{
					grpc.CallContentSubtype("test"),
				},
			},
		},
		{
			name: "WithParams",
			txOpts: []Execute{
				WithParameters(
					params.Builder{}.Param("$a").Text("A").Build(),
				),
			},
			settings: executeSettings{
				execMode:  ExecModeExecute,
				statsMode: StatsModeNone,
				txControl: tx.NewControl(tx.WithTxID("")),
				syntax:    SyntaxYQL,
				params:    params.Builder{}.Param("$a").Text("A").Build(),
			},
		},
		{
			name: "WithCommitTx",
			txOpts: []Execute{
				WithCommit(),
			},
			settings: executeSettings{
				execMode:  ExecModeExecute,
				statsMode: StatsModeNone,
				txControl: tx.NewControl(tx.WithTxID(""), tx.CommitTx()),
				syntax:    SyntaxYQL,
				params:    &params.Params{},
			},
		},
		{
			name: "WithResourcePool",
			txOpts: []Execute{
				WithResourcePool("test-pool-id"),
			},
			settings: executeSettings{
				execMode:     ExecModeExecute,
				statsMode:    StatsModeNone,
				txControl:    tx.NewControl(tx.WithTxID("")),
				syntax:       SyntaxYQL,
				params:       &params.Params{},
				resourcePool: "test-pool-id",
			},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			settings := ExecuteSettings(
				append(
					[]Execute{WithTxControl(tt.tx.txControl())},
					tt.txOpts...,
				)...,
			)
			require.Equal(t, tt.settings.Syntax(), settings.Syntax())
			require.Equal(t, tt.settings.ExecMode(), settings.ExecMode())
			require.Equal(t, tt.settings.StatsMode(), settings.StatsMode())
			require.Equal(t, tt.settings.ResourcePool(), settings.ResourcePool())
			require.Equal(t,
				tt.settings.TxControl().ToYdbQueryTransactionControl().String(),
				settings.TxControl().ToYdbQueryTransactionControl().String(),
			)
			require.Equal(t, must(tt.settings.Params().ToYDB()), must(settings.Params().ToYDB()))
			require.Equal(t, tt.settings.CallOptions(), settings.CallOptions())
		})
	}
}

func TestWithCommitWithoutTxControl(t *testing.T) {
	var settings *executeSettings
	require.NotPanics(t, func() {
		settings = ExecuteSettings(WithCommit())
	})
	require.Nil(t, settings.TxControl().ToYdbQueryTransactionControl())
}

func must[T any](v T, err error) T {
	if err != nil {
		panic(err)
	}

	return v
}

func TestResponsePartLimitSizeBytes(t *testing.T) {
	settings := ExecuteSettings(
		WithTxControl(tx.NewControl(tx.WithTxID(""))),
		WithResponsePartLimitSizeBytes(1024),
	)
	require.Equal(t, int64(1024), settings.ResponsePartLimitSizeBytes())
}

func TestResponsePartPrefetch(t *testing.T) {
	def := ExecuteSettings(WithTxControl(tx.NewControl(tx.WithTxID(""))))
	require.Equal(t, 0, def.ResponsePartPrefetch())

	off := ExecuteSettings(
		WithTxControl(tx.NewControl(tx.WithTxID(""))),
		WithResponsePartPrefetch(0),
	)
	require.Equal(t, 0, off.ResponsePartPrefetch())

	custom := ExecuteSettings(
		WithTxControl(tx.NewControl(tx.WithTxID(""))),
		WithResponsePartPrefetch(5),
	)
	require.Equal(t, 5, custom.ResponsePartPrefetch())

	neg := ExecuteSettings(
		WithTxControl(tx.NewControl(tx.WithTxID(""))),
		WithResponsePartPrefetch(-1),
	)
	require.Equal(t, 0, neg.ResponsePartPrefetch())
}

func TestLabel(t *testing.T) {
	settings := defaultExecuteSettings()
	require.Equal(t, "undefined", settings.Label())
}

func TestStatsModeApplyWithCallback(t *testing.T) {
	called := false
	callback := func(stats.QueryStats) {
		called = true
	}
	settings := ExecuteSettings(
		WithTxControl(tx.NewControl(tx.WithTxID(""))),
		WithStatsMode(StatsModeBasic, callback),
	)
	require.Equal(t, StatsModeBasic, settings.StatsMode())
	require.NotNil(t, settings.StatsCallback())
	// Verify callback works
	settings.StatsCallback()(nil)
	require.True(t, called)
}

func TestRetryOpts(t *testing.T) {
	settings := defaultExecuteSettings()
	require.Nil(t, settings.RetryOpts())
}

func TestStatsCallback(t *testing.T) {
	settings := defaultExecuteSettings()
	require.Nil(t, settings.StatsCallback())
}

func TestStatsMode(t *testing.T) {
	t.Run("StatsModeNone", func(t *testing.T) {
		settings := ExecuteSettings(
			WithTxControl(tx.NewControl(tx.WithTxID(""))),
			StatsModeNone,
		)
		require.Equal(t, StatsModeNone, settings.StatsMode())
	})

	t.Run("StatsModeBasic", func(t *testing.T) {
		settings := ExecuteSettings(
			WithTxControl(tx.NewControl(tx.WithTxID(""))),
			StatsModeBasic,
		)
		require.Equal(t, StatsModeBasic, settings.StatsMode())
	})
}

func TestThisOptionIsNotForExecuteOnTx(t *testing.T) {
	txCtrl := (*txControlOption)(tx.NewControl(tx.WithTxID("test")))
	// Should not panic
	txCtrl.thisOptionIsNotForExecuteOnTx()
}

func TestWithResultFormatArrow(t *testing.T) {
	called := false
	decoder := arrow.Decoder(func(context.Context, []arrow.Column, io.Reader) ([]arrow.Batch, error) {
		called = true

		return nil, nil
	})
	require.Nil(t, ExecuteSettings().ArrowDecoder())
	decode := ExecuteSettings(WithResultFormatArrow(decoder)).ArrowDecoder()
	require.NotNil(t, decode)
	_, err := decode(t.Context(), nil, nil)
	require.NoError(t, err)
	require.True(t, called)
	require.Nil(t, ExecuteSettings(WithResultFormatArrow(decoder), WithResultFormatArrow(nil)).ArrowDecoder())
}

func TestRepeatedTxOptionsUseComparedSettings(t *testing.T) {
	mode := &Ydb_Query.OnlineModeSettings{}
	shared := func(allow bool) tx.SettingsOption {
		return sharedOnlineMode{mode: mode, allow: allow}
	}
	control := func(opt tx.SettingsOption) Execute {
		return WithTxControl(tx.NewControl(tx.BeginTx(opt), tx.CommitTx()))
	}
	settings := func(opt tx.SettingsOption) DoTxOption {
		return WithTxSettings(tx.NewSettings(opt))
	}
	for _, allow := range []bool{false, true} {
		a, b := shared(allow), shared(!allow)
		require.True(t, ExecuteSettings(control(a), control(b)).HasTxConflict())
		require.True(t, ParseDoTxOpts(nil, settings(a), settings(b)).HasTxConflict())
	}

	online := tx.WithOnlineReadOnly()
	exec := ExecuteSettings(control(shared(false)), control(online))
	doTx := ParseDoTxOpts(nil, settings(shared(false)), settings(online))
	require.False(t, exec.HasTxConflict())
	require.False(t, doTx.HasTxConflict())
	require.PanicsWithValue(t, "query transaction settings cannot be used with Table Service", func() {
		doTx.TxSettings().ToYdbTableSettings()
	})
	require.True(t, ParseDoTxOpts(nil, settings(online), settings(shared(true)), settings(online)).HasTxConflict())

	mode.AllowInconsistentReads = true
	for range 2 {
		req := exec.TxControl().ToYdbQueryTransactionControl()
		require.NotNil(t, req.GetBeginTx().GetOnlineReadOnly())
		require.False(t, req.GetBeginTx().GetOnlineReadOnly().GetAllowInconsistentReads())
		require.True(t, req.GetCommitTx())
		req.GetBeginTx().TxMode = nil
		req.CommitTx = false

		begin := doTx.TxSettings().ToYdbQuerySettings()
		require.NotNil(t, begin.GetOnlineReadOnly())
		require.False(t, begin.GetOnlineReadOnly().GetAllowInconsistentReads())
		begin.TxMode = nil
	}
}

type sharedOnlineMode struct {
	tx.SettingsOption

	mode  *Ydb_Query.OnlineModeSettings
	allow bool
}

func (opt sharedOnlineMode) ApplyQueryTxSettingsOption(settings *Ydb_Query.TransactionSettings) {
	opt.mode.AllowInconsistentReads = opt.allow
	settings.TxMode = &Ydb_Query.TransactionSettings_OnlineReadOnly{OnlineReadOnly: opt.mode}
}
