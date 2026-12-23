package query

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/pool"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/options"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
	"github.com/ydb-platform/ydb-go-sdk/v3/query"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestValidateTxControl(t *testing.T) {
	t.Run("NoUserProvidedTxControl", func(t *testing.T) {
		// Default tx control should not trigger error
		settings := options.ExecuteSettings()
		err := validateTxControl(settings)
		require.NoError(t, err)
	})

	t.Run("UserProvidedTxControlWithCommit", func(t *testing.T) {
		// User provided TxControl with CommitTx should not trigger error
		settings := options.ExecuteSettings(
			options.WithTxControl(
				tx.NewControl(
					tx.BeginTx(tx.WithSerializableReadWrite()),
					tx.CommitTx(),
				),
			),
		)
		err := validateTxControl(settings)
		require.NoError(t, err)
	})

	t.Run("UserProvidedTxControlWithoutCommit", func(t *testing.T) {
		// User provided TxControl without CommitTx should trigger error
		settings := options.ExecuteSettings(
			options.WithTxControl(
				tx.NewControl(
					tx.BeginTx(tx.WithSerializableReadWrite()),
				),
			),
		)
		err := validateTxControl(settings)
		require.Error(t, err)
		require.ErrorIs(t, err, query.ErrTxControlWithoutCommit)
	})

	t.Run("UserProvidedTxControlWithTxID", func(t *testing.T) {
		// User provided TxControl with TxID (not BeginTx) should not trigger error
		settings := options.ExecuteSettings(
			options.WithTxControl(
				tx.NewControl(
					tx.WithTxID("some-tx-id"),
				),
			),
		)
		err := validateTxControl(settings)
		require.NoError(t, err)
	})

	t.Run("NilTxControl", func(t *testing.T) {
		// Nil TxControl should not trigger error
		settings := options.ExecuteSettings(
			options.WithTxControl(nil),
		)
		err := validateTxControl(settings)
		require.NoError(t, err)
	})
}

func TestClientExecWithInvalidTxControl(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)

	c := testClient(t, client)
	defer func() {
		_ = c.Close(ctx)
	}()

	// Try to exec with TxControl that has BeginTx but no CommitTx
	err := c.Exec(ctx, "INSERT INTO t ...",
		options.WithTxControl(
			tx.NewControl(
				tx.BeginTx(tx.WithSerializableReadWrite()),
			),
		),
	)
	require.Error(t, err)
	require.ErrorIs(t, err, query.ErrTxControlWithoutCommit)
}

func TestClientQueryWithInvalidTxControl(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)

	c := testClient(t, client)
	defer func() {
		_ = c.Close(ctx)
	}()

	// Try to query with TxControl that has BeginTx but no CommitTx
	_, err := c.Query(ctx, "SELECT * FROM t",
		options.WithTxControl(
			tx.NewControl(
				tx.BeginTx(tx.WithSerializableReadWrite()),
			),
		),
	)
	require.Error(t, err)
	require.ErrorIs(t, err, query.ErrTxControlWithoutCommit)
}

func TestClientQueryResultSetWithInvalidTxControl(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)

	c := testClient(t, client)
	defer func() {
		_ = c.Close(ctx)
	}()

	// Try to query with TxControl that has BeginTx but no CommitTx
	_, err := c.QueryResultSet(ctx, "SELECT * FROM t",
		options.WithTxControl(
			tx.NewControl(
				tx.BeginTx(tx.WithSerializableReadWrite()),
			),
		),
	)
	require.Error(t, err)
	require.ErrorIs(t, err, query.ErrTxControlWithoutCommit)
}

func TestClientQueryRowWithInvalidTxControl(t *testing.T) {
	ctx := t.Context()
	ctrl := gomock.NewController(t)
	client := NewMockQueryServiceClient(ctrl)

	c := testClient(t, client)
	defer func() {
		_ = c.Close(ctx)
	}()

	// Try to query with TxControl that has BeginTx but no CommitTx
	_, err := c.QueryRow(ctx, "SELECT * FROM t",
		options.WithTxControl(
			tx.NewControl(
				tx.BeginTx(tx.WithSerializableReadWrite()),
			),
		),
	)
	require.Error(t, err)
	require.ErrorIs(t, err, query.ErrTxControlWithoutCommit)
}

func TestConflictingTxControls(t *testing.T) {
	rpc := NewMockQueryServiceClient(gomock.NewController(t))
	s := newTestSessionWithClient("s", rpc, false)
	s.trace.OnSessionExec = func(trace.QuerySessionExecStartInfo) func(trace.QuerySessionExecDoneInfo) {
		t.Fatal("unexpected session trace before validation")

		return nil
	}
	c := testClient(t, rpc)
	defer func() { _ = c.Close(t.Context()) }()

	snapshot := query.WithTxControl(query.SnapshotReadOnlyTxControl())
	implicit := query.WithTxControl(query.ImplicitTxControl())
	id := query.WithTxControl(query.TxControl(query.WithTxID("a")))
	for _, opts := range [][]query.ExecuteOption{
		{snapshot, implicit},
		{implicit, snapshot},
		{id, snapshot},
		{snapshot, id},
		{implicit, query.WithTxControl(new(query.TransactionControl))},
		{query.WithTxControl(new(query.TransactionControl)), implicit},
		{id, query.WithTxControl(query.TxControl(query.WithTxID("b")))},
		{id, query.WithTxControl(query.TxControl(query.WithTxID("a"), query.CommitTx()))},
		{snapshot, query.WithTxControl(query.SnapshotReadWriteTxControl(query.CommitTx())), snapshot},
		{
			query.WithTxControl(query.OnlineReadOnlyTxControl()),
			query.WithTxControl(query.OnlineReadOnlyTxControl(query.WithInconsistentReads())),
		},
	} {
		require.ErrorIs(t, s.Exec(t.Context(), "SELECT 1", opts...), errConflictingTxOptions)
		_, err := s.QueryArrow(t.Context(), "SELECT 1", opts...)
		require.ErrorIs(t, err, errConflictingTxOptions)
		_, err = c.ExecuteScript(t.Context(), "SELECT 1", time.Hour, opts...)
		require.ErrorIs(t, err, errConflictingTxOptions)
	}
}

func TestScriptIgnoresSingleTxControl(t *testing.T) {
	rpc := NewMockQueryServiceClient(gomock.NewController(t))
	c := testClient(t, rpc)
	defer func() { _ = c.Close(t.Context()) }()

	mode := &Ydb_Query.OnlineModeSettings{}
	control := query.TxControl(query.BeginTx(testOnlineMode{mode: mode, allow: true}))
	stop := errors.New("script reached RPC")
	rpc.EXPECT().ExecuteScript(gomock.Any(), gomock.Any()).Return(nil, stop)
	_, err := c.ExecuteScript(t.Context(), "SELECT 1", time.Hour, query.WithTxControl(control))
	require.ErrorIs(t, err, stop)
	require.False(t, mode.GetAllowInconsistentReads())
}

func TestConflictingDoTxSettings(t *testing.T) {
	c := testClient(t, NewMockQueryServiceClient(gomock.NewController(t)))
	defer func() { _ = c.Close(t.Context()) }()

	var done bool
	tr := query.WithTrace(&trace.Query{
		OnDoTx: func(info trace.QueryDoTxStartInfo) func(trace.QueryDoTxDoneInfo) {
			require.Equal(t, "conflict", info.Label)

			return func(info trace.QueryDoTxDoneInfo) {
				require.Zero(t, info.Attempts)
				require.ErrorIs(t, info.Error, errConflictingTxOptions)
				done = true
			}
		},
	})
	ro := query.WithTxSettings(query.TxSettings(query.WithSnapshotReadOnly()))
	rw := query.WithTxSettings(query.TxSettings(query.WithSerializableReadWrite()))
	for _, opts := range [][]query.DoTxOption{{ro, rw, ro}, {rw, ro}, {query.WithTxSettings(nil), ro}} {
		done = false
		err := c.DoTx(t.Context(), func(context.Context, query.TxActor) error {
			t.Fatal("unexpected callback")

			return nil
		}, append(opts, query.WithLabel("conflict"), tr)...)
		require.ErrorIs(t, err, errConflictingTxOptions)
		require.True(t, done)
	}
}

func TestTransactionExecuteWithWrappedTxControl(t *testing.T) {
	type wrapped struct{ query.ExecuteOption }

	transaction := &Transaction{
		LazyID: tx.ID("open"),
		s:      newTestSessionWithClient("s", NewMockQueryServiceClient(gomock.NewController(t)), false),
	}
	for _, control := range []*query.TransactionControl{
		query.TxControl(query.WithTxID("other"), query.CommitTx()),
		nil,
	} {
		err := transaction.Exec(t.Context(), "SELECT 1", wrapped{query.WithTxControl(control)})
		require.ErrorIs(t, err, query.ErrOptionNotForTxExecute)
	}

	lazy := &Transaction{
		s:          newTestSession("s"),
		txSettings: query.TxSettings(query.WithSerializableReadWrite()),
	}
	settings, err := lazy.executeSettings(wrapped{query.WithTxControl(query.SerializableReadWriteTxControl())})
	require.NoError(t, err)
	control := settings.TxControl().ToYdbQueryTransactionControl()
	require.NotNil(t, control.GetBeginTx().GetSerializableReadWrite())
	require.False(t, control.GetCommitTx())
}

func TestTransactionExecuteSettingsWithSharedOnlineMode(t *testing.T) {
	for _, allow := range []bool{false, true} {
		mode := &Ydb_Query.OnlineModeSettings{}
		transaction := &Transaction{
			s:          newTestSession("s"),
			txSettings: query.TxSettings(testOnlineMode{mode: mode, allow: allow}),
		}
		control := query.TxControl(query.BeginTx(testOnlineMode{mode: mode, allow: !allow}))
		_, err := transaction.executeSettings(query.WithTxControl(control))
		require.ErrorIs(t, err, query.ErrOptionNotForTxExecute)
	}
}

func TestRepeatedTxControlCommit(t *testing.T) {
	control := query.TxControl(query.WithTxID("a"))
	first := query.WithTxControl(control)
	secondControl := query.TxControl(query.WithTxID("a"))
	second := query.WithTxControl(secondControl)
	commit := query.WithCommit()
	for _, tt := range []struct {
		opts []query.ExecuteOption
		want bool
	}{
		{[]query.ExecuteOption{commit, first}, false},
		{[]query.ExecuteOption{first, commit}, true},
		{[]query.ExecuteOption{first, commit, second}, false},
		{[]query.ExecuteOption{first, commit, first}, true},
		{[]query.ExecuteOption{first, second, commit}, true},
		{[]query.ExecuteOption{first, commit, second, commit, first}, true},
		{[]query.ExecuteOption{first}, false},
		{[]query.ExecuteOption{second}, false},
	} {
		settings := options.ExecuteSettings(tt.opts...)
		require.NoError(t, validateTxControl(settings))
		req, _, err := executeQueryRequest("s", "SELECT 1", settings, options.ResultSetsTypeOrdered)
		require.NoError(t, err)
		require.Equal(t, "a", req.GetTxControl().GetTxId())
		require.Equal(t, tt.want, req.GetTxControl().GetCommitTx())
		require.False(t, control.Commit())
		require.False(t, secondControl.Commit())
	}
}

type testOnlineMode struct {
	query.TransactionOption

	mode  *Ydb_Query.OnlineModeSettings
	allow bool
}

func (opt testOnlineMode) ApplyQueryTxSettingsOption(settings *Ydb_Query.TransactionSettings) {
	opt.mode.AllowInconsistentReads = opt.allow
	settings.TxMode = &Ydb_Query.TransactionSettings_OnlineReadOnly{OnlineReadOnly: opt.mode}
}

func testClient(_ *testing.T, client *MockQueryServiceClient) *Client {
	return &Client{
		config: config.New(),
		client: client,
		explicitSessionPool: &mockSessionPool{
			withFunc: func(ctx context.Context, f func(ctx context.Context, s *Session) error) error {
				return f(ctx, newTestSession("s-1"))
			},
		},
		implicitSessionPool: &mockSessionPool{
			withFunc: func(ctx context.Context, f func(ctx context.Context, s *Session) error) error {
				return f(ctx, newTestSession("s-2"))
			},
		},
		closed: xsync.NewValue(&closeState{
			cancels: make(map[uint64]context.CancelFunc),
		}),
	}
}

type mockSessionPool struct {
	withFunc func(ctx context.Context, f func(ctx context.Context, s *Session) error) error
}

func (m *mockSessionPool) Close(ctx context.Context) error {
	return nil
}

func (m *mockSessionPool) With(ctx context.Context,
	f func(ctx context.Context, s *Session) error,
	opts ...retry.Option,
) error {
	if m.withFunc != nil {
		return m.withFunc(ctx, f)
	}

	return nil
}

func (m *mockSessionPool) Stats() pool.Stats {
	return pool.Stats{}
}
