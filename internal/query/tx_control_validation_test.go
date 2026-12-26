package query

import (
	"context"
	"errors"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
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
	for _, opts := range [][]query.ExecuteOption{{id, query.SerializableRW}, {query.SerializableRW, id}} {
		require.ErrorIs(t, s.Exec(t.Context(), "SELECT 1", opts...), errConflictingTxOptions)
	}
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

func TestClientExecAndQueryRejectConflictingTxControls(t *testing.T) {
	c := testClient(t, nil)
	defer func() { _ = c.Close(t.Context()) }()
	pool := &mockSessionPool{withFunc: func(context.Context, func(context.Context, *Session) error) error {
		t.Fatal("unexpected session pool call before validation")

		return nil
	}}
	c.explicitSessionPool, c.implicitSessionPool = pool, pool

	applications := 0
	opts := func() []query.ExecuteOption {
		mode := &testTxMode{TransactionOption: query.WithSerializableReadWrite()}
		mode.after = func() {
			applications++
			mode.TransactionOption = query.WithSnapshotReadOnly()
		}

		return []query.ExecuteOption{
			query.WithTxControl(query.TxControl(query.BeginTx(query.WithSnapshotReadOnly()))),
			query.WithTxControl(query.TxControl(query.BeginTx(mode))),
		}
	}
	require.ErrorIs(t, c.Exec(t.Context(), "SELECT 1", opts()...), errConflictingTxOptions)
	require.Equal(t, 1, applications)
	_, err := c.Query(t.Context(), "SELECT 1", opts()...)
	require.ErrorIs(t, err, errConflictingTxOptions)
	require.Equal(t, 2, applications)
}

func TestQueryArrowRequiresCommitForBeginTx(t *testing.T) {
	rpc := NewMockQueryServiceClient(gomock.NewController(t))
	s := newTestSessionWithClient("s", rpc, false)
	begin := query.WithTxControl(query.SerializableReadWriteTxControl())
	_, err := s.QueryArrow(t.Context(), "SELECT 1", begin)
	require.ErrorIs(t, err, query.ErrTxControlWithoutCommit)

	stop := errors.New("query reached RPC")
	rpc.EXPECT().ExecuteQuery(gomock.Any(), gomock.Cond(func(v any) bool {
		control := v.(*Ydb_Query.ExecuteQueryRequest).GetTxControl()

		return control.GetBeginTx().GetSerializableReadWrite() != nil && control.GetCommitTx()
	})).Return(nil, stop)

	_, err = s.QueryArrow(t.Context(), "SELECT 1", begin, query.WithCommit())
	require.ErrorIs(t, err, stop)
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
	for _, opts := range [][]query.DoTxOption{
		{ro, rw, ro},
		{rw, ro},
		{query.WithTxSettings(nil), ro},
		{rw, query.SnapshotRO},
		{query.SnapshotRO, rw},
	} {
		done = false
		err := c.DoTx(t.Context(), func(context.Context, query.TxActor) error {
			t.Fatal("unexpected callback")

			return nil
		}, append(opts, query.WithLabel("conflict"), tr)...)
		require.ErrorIs(t, err, errConflictingTxOptions)
		require.True(t, done)
	}
}

func TestEquivalentIsolationOptions(t *testing.T) {
	control := query.WithTxControl(query.SnapshotReadOnlyTxControl())
	settings := query.WithTxSettings(query.TxSettings(query.WithSnapshotReadOnly()))
	require.NoError(t, validateTxControl(options.ExecuteSettings(control, query.SnapshotRO)))
	require.NoError(t, validateTxControl(options.ExecuteSettings(query.SnapshotRO, control)))
	require.False(t, options.ParseDoTxOpts(nil, settings, query.SnapshotRO).HasTxConflict())
	require.False(t, options.ParseDoTxOpts(nil, query.SnapshotRO, settings).HasTxConflict())
}

func TestClientDoTxWithRepeatedEquivalentTxSettings(t *testing.T) {
	c := testClient(t, nil)
	defer func() { _ = c.Close(t.Context()) }()

	sentinel := errors.New("sentinel")
	err := c.DoTx(t.Context(), func(context.Context, query.TxActor) error {
		return sentinel
	},
		query.WithLazyTx(true),
		query.WithTxSettings(query.TxSettings(query.WithSerializableReadWrite())),
		query.WithTxSettings(query.TxSettings(query.WithSerializableReadWrite())),
	)
	require.ErrorIs(t, err, sentinel)
}

func TestTransactionUsesSettingsFromBegin(t *testing.T) {
	for _, open := range []string{"Begin", "UnLazy", "Exec"} {
		t.Run(open, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			rpc := NewMockQueryServiceClient(ctrl)
			meta := &Ydb_Query.TransactionMeta{Id: "open"}
			if open == "Exec" {
				stream := newExecuteQueryStreamMock(ctrl)
				stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{
					Status: Ydb.StatusIds_SUCCESS,
					TxMeta: meta,
				}, nil)
				stream.EXPECT().Recv().Return(nil, io.EOF)
				rpc.EXPECT().ExecuteQuery(gomock.Any(), gomock.Cond(func(v any) bool {
					return v.(*Ydb_Query.ExecuteQueryRequest).GetTxControl().GetBeginTx().GetSerializableReadWrite() != nil
				})).Return(stream, nil)
			} else {
				rpc.EXPECT().BeginTransaction(gomock.Any(), gomock.Cond(func(v any) bool {
					return v.(*Ydb_Query.BeginTransactionRequest).GetTxSettings().GetSerializableReadWrite() != nil
				})).Return(&Ydb_Query.BeginTransactionResponse{TxMeta: meta}, nil)
			}

			s := newTestSessionWithClient("s", rpc, open != "Begin")
			s.allowMatchingTxControl = true
			mode := &testTxMode{TransactionOption: query.WithSerializableReadWrite()}
			next := query.WithSnapshotReadOnly()
			applications := 0
			mode.after = func() {
				applications++
				mode.TransactionOption, next = next, mode.TransactionOption
			}
			tr, err := s.Begin(t.Context(), query.TxSettings(mode))
			require.NoError(t, err)
			require.Equal(t, 1, applications)

			switch open {
			case "Exec":
				require.NoError(t, tr.Exec(t.Context(), "SELECT 1"))
			case "UnLazy":
				require.NoError(t, tr.(*Transaction).UnLazy(t.Context()))
			}
			require.Equal(t, "open", tr.ID())

			ro := query.WithTxControl(query.TxControl(query.BeginTx(query.WithSnapshotReadOnly())))
			require.ErrorIs(t, tr.Exec(t.Context(), "SELECT 1", ro, ro), query.ErrOptionNotForTxExecute)
			require.Equal(t, 1, applications)
		})
	}
}

func TestTransactionRejectsTxControlByDefault(t *testing.T) {
	type wrapped struct{ query.ExecuteOption }
	mode := &testTxMode{
		TransactionOption: query.WithSerializableReadWrite(),
		after:             func() { t.Fatal("unexpected evaluation of transaction settings") },
	}
	match := query.WithTxControl(query.SerializableReadWriteTxControl())
	for _, id := range []string{tx.LazyTxID, "open"} {
		tr := &Transaction{
			LazyID:     tx.ID(id),
			s:          newTestSessionWithClient("s", NewMockQueryServiceClient(gomock.NewController(t)), false),
			txSettings: query.TxSettings(query.WithSerializableReadWrite()),
		}
		for _, opts := range [][]query.ExecuteOption{
			{match},
			{wrapped{match}},
			{match, query.WithCommit()},
			{query.WithCommit(), match},
			{query.WithTxControl(nil)},
			{query.WithTxControl(query.ImplicitTxControl())},
			{query.WithTxControl(query.TxControl(query.WithTxID(id)))},
			{query.WithTxControl(query.TxControl(query.BeginTx(mode)))},
		} {
			err := tr.Exec(t.Context(), "SELECT 1", opts...)
			require.ErrorIs(t, err, query.ErrOptionNotForTxExecute)
			require.ErrorContains(t, err, "remove WithTxControl or the isolation level")
			require.ErrorContains(t, err, "query.AllowMatchingTxControlInTx()")
			require.Equal(t, id, tr.ID())
		}
	}
}

func TestTransactionExecuteWithWrappedTxControl(t *testing.T) {
	type wrapped struct{ query.ExecuteOption }
	type noTx struct {
		query.ExecuteOption
		options.ExecuteNoTx
	}

	transaction := &Transaction{
		LazyID:     tx.ID("open"),
		s:          newTestSessionWithClient("s", NewMockQueryServiceClient(gomock.NewController(t)), false),
		txSettings: query.TxSettings(query.WithSerializableReadWrite()),
	}
	transaction.s.allowMatchingTxControl = true
	begin := query.WithTxControl(query.SerializableReadWriteTxControl())
	current := query.WithTxControl(query.TxControl(query.WithTxID(transaction.ID())))
	_, err := transaction.executeSettings(nil, current)
	require.ErrorIs(t, err, errNilOption)
	for _, opts := range [][]query.ExecuteOption{
		{begin, wrapped{current}},
		{noTx{ExecuteOption: begin}},
		{current, nil},
		{wrapped{current}},
		{wrapped{query.WithTxControl(query.TxControl(query.WithTxID("other"), query.CommitTx()))}},
		{wrapped{query.WithTxControl(nil)}},
	} {
		require.ErrorIs(t, transaction.Exec(t.Context(), "SELECT 1", opts...), query.ErrOptionNotForTxExecute)
	}

	lazy := &Transaction{s: transaction.s, txSettings: transaction.txSettings}
	commit := query.WithCommit()
	for _, tt := range []struct {
		opts       []query.ExecuteOption
		wantCommit bool
	}{
		{[]query.ExecuteOption{wrapped{begin}}, false},
		{[]query.ExecuteOption{begin, wrapped{begin}}, false},
		{[]query.ExecuteOption{commit, begin, wrapped{begin}}, true},
		{[]query.ExecuteOption{wrapped{begin}, begin, commit}, true},
	} {
		settings, err := transaction.executeSettings(tt.opts...)
		require.NoError(t, err)
		req, _, err := executeQueryRequest("s", "SELECT 1", settings, options.ResultSetsTypeOrdered)
		require.NoError(t, err)
		require.Equal(t, transaction.ID(), req.GetTxControl().GetTxId())
		require.Equal(t, tt.wantCommit, req.GetTxControl().GetCommitTx())

		settings, err = lazy.executeSettings(tt.opts...)
		require.NoError(t, err)
		control := settings.TxControl().ToYdbQueryTransactionControl()
		require.NotNil(t, control.GetBeginTx().GetSerializableReadWrite())
		require.Equal(t, tt.wantCommit, control.GetCommitTx())
		require.Equal(t, tt.wantCommit, settings.TxControl().Commit())
	}
}

func TestTransactionExecuteSettingsWithSharedOnlineMode(t *testing.T) {
	for _, allow := range []bool{false, true} {
		mode := &Ydb_Query.OnlineModeSettings{}
		settings := query.TxSettings(testOnlineMode{mode: mode, allow: allow})
		s := newTestSessionWithClient("s", NewMockQueryServiceClient(gomock.NewController(t)), true)
		s.allowMatchingTxControl = true
		tr, err := s.Begin(t.Context(), settings)
		require.NoError(t, err)

		mode.AllowInconsistentReads = !allow
		control := query.TxControl(query.BeginTx(testOnlineMode{mode: mode, allow: !allow}))
		require.ErrorIs(t, tr.Exec(t.Context(), "SELECT 1", query.WithTxControl(control)), query.ErrOptionNotForTxExecute)

		begin := query.TxControl(query.BeginTx(settings...))
		require.False(t, begin.Equal(control))
	}
}

func TestLazyTransactionUsesCheckedCommitFlag(t *testing.T) {
	for _, mutateAt := range []string{"OnTxExec", "ApplyQueryTxSettingsOption"} {
		t.Run(mutateAt, func(t *testing.T) {
			ctrl := gomock.NewController(t)
			client := NewMockQueryServiceClient(ctrl)
			stream := newExecuteQueryStreamMock(ctrl)
			stream.EXPECT().Recv().Return(&Ydb_Query.ExecuteQueryResponsePart{Status: Ydb.StatusIds_SUCCESS}, nil)
			stream.EXPECT().Recv().Return(nil, io.EOF)
			var sent *Ydb_Query.TransactionControl
			client.EXPECT().ExecuteQuery(gomock.Any(), gomock.Cond(func(v any) bool {
				sent = v.(*Ydb_Query.ExecuteQueryRequest).GetTxControl()

				return true
			})).Return(stream, nil)

			s := newTestSessionWithClient("s", client, true)
			s.allowMatchingTxControl = true
			tr := &Transaction{s: s, txSettings: query.TxSettings(query.WithSerializableReadWrite())}
			mode := &testTxMode{TransactionOption: query.WithSerializableReadWrite()}
			control := query.TxControl(query.BeginTx(mode))
			mutate := func() { *control = *query.SnapshotReadOnlyTxControl() }
			if mutateAt == "ApplyQueryTxSettingsOption" {
				mode.after = mutate
			}
			s.trace.OnTxExec = func(info trace.QueryTxExecStartInfo) func(trace.QueryTxExecDoneInfo) {
				require.False(t, info.WithCommit)
				if mutateAt == "OnTxExec" {
					mutate()
				}

				return nil
			}
			var beforeCommit bool
			tr.OnBeforeCommit(func(context.Context) error {
				beforeCommit = true

				return nil
			})

			require.NoError(t, tr.Exec(t.Context(), "SELECT 1", query.WithTxControl(control)))
			require.True(t, control.Commit())
			require.NotNil(t, sent.GetBeginTx().GetSerializableReadWrite())
			require.False(t, sent.GetCommitTx())
			require.False(t, beforeCommit)
			require.False(t, tr.completed)
		})
	}
}

func TestBeginTxRequiresCommitRegardlessOfMode(t *testing.T) {
	type wrapped struct{ query.TransactionOption }
	begin := func(opts ...query.TransactionOption) query.ExecuteOption {
		return query.WithTxControl(query.TxControl(query.BeginTx(opts...)))
	}

	ro := query.WithSnapshotReadOnly()
	a, b := begin(ro), begin(query.WithSerializableReadWrite(), ro)
	require.ErrorIs(t, validateTxControl(options.ExecuteSettings(begin())), query.ErrTxControlWithoutCommit)
	for _, opts := range [][]query.ExecuteOption{{b}, {a, b}, {b, a}} {
		require.ErrorIs(t, validateTxControl(options.ExecuteSettings(opts...)), query.ErrTxControlWithoutCommit)
		settings := options.ExecuteSettings(append(opts, query.WithCommit())...)
		require.NoError(t, validateTxControl(settings))
		req, _, err := executeQueryRequest("s", "SELECT 1", settings, options.ResultSetsTypeOrdered)
		require.NoError(t, err)
		require.NotNil(t, req.GetTxControl().GetBeginTx().GetSnapshotReadOnly())
		require.True(t, req.GetTxControl().GetCommitTx())
	}

	for _, mode := range []query.TransactionOption{
		ro, query.WithStaleReadOnly(), query.WithOnlineReadOnly(),
		query.WithSerializableReadWrite(), query.WithStrictSerializableReadWrite(), query.WithSnapshotReadWrite(),
		testReadCommittedReadWrite{},
	} {
		a, b := begin(mode), begin(wrapped{mode})
		for _, opts := range [][]query.ExecuteOption{{a}, {b}, {a, b}, {b, a}} {
			require.ErrorIs(t, validateTxControl(options.ExecuteSettings(opts...)), query.ErrTxControlWithoutCommit)
			settings := options.ExecuteSettings(append(opts, query.WithCommit())...)
			require.NoError(t, validateTxControl(settings))
			require.True(t, settings.TxControl().ToYdbQueryTransactionControl().GetCommitTx())
		}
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

	settings := options.ExecuteSettings(first, second)
	*secondControl = *query.TxControl(query.WithTxID("a"), query.CommitTx())
	require.False(t, settings.TxControl().Commit())
	require.False(t, settings.TxControl().ToYdbQueryTransactionControl().GetCommitTx())
}

func TestRepeatedTxOptionsUseComparedSettings(t *testing.T) {
	mode := &Ydb_Query.OnlineModeSettings{}
	shared := func(allow bool) query.TransactionOption {
		return testOnlineMode{mode: mode, allow: allow}
	}
	control := func(opt query.TransactionOption) query.ExecuteOption {
		return query.WithTxControl(query.TxControl(query.BeginTx(opt), query.CommitTx()))
	}
	settings := func(opt query.TransactionOption) options.DoTxOption {
		return query.WithTxSettings(query.TxSettings(opt))
	}
	for _, allow := range []bool{false, true} {
		a, b := shared(allow), shared(!allow)
		require.True(t, options.ExecuteSettings(control(a), control(b)).HasTxConflict())
		require.True(t, options.ParseDoTxOpts(nil, settings(a), settings(b)).HasTxConflict())
	}

	last := &testOnlineMode{mode: &Ydb_Query.OnlineModeSettings{}}
	exec := options.ExecuteSettings(control(shared(false)), control(last))
	doTx := options.ParseDoTxOpts(nil, settings(shared(false)), settings(last))
	require.False(t, exec.HasTxConflict())
	require.False(t, doTx.HasTxConflict())

	online := query.WithOnlineReadOnly()
	require.True(t, options.ParseDoTxOpts(nil, settings(online), settings(shared(true)), settings(online)).HasTxConflict())

	mode.AllowInconsistentReads = true
	last.allow = true
	last.mode.AllowInconsistentReads = true
	for range 2 {
		req, _, err := executeQueryRequest("s", "SELECT 1", exec, options.ResultSetsTypeOrdered)
		require.NoError(t, err)
		txControl := req.GetTxControl()
		require.NotNil(t, txControl.GetBeginTx().GetOnlineReadOnly())
		require.False(t, txControl.GetBeginTx().GetOnlineReadOnly().GetAllowInconsistentReads())
		require.True(t, txControl.GetCommitTx())
		txControl.GetBeginTx().GetOnlineReadOnly().AllowInconsistentReads = true
		txControl.GetBeginTx().TxMode = nil
		txControl.CommitTx = false

		begin := doTx.TxSettings().ToYdbQuerySettings()
		require.NotNil(t, begin.GetOnlineReadOnly())
		require.False(t, begin.GetOnlineReadOnly().GetAllowInconsistentReads())
		begin.GetOnlineReadOnly().AllowInconsistentReads = true
		begin.TxMode = nil
	}
}

type testTxMode struct {
	query.TransactionOption

	after func()
}

func (opt *testTxMode) ApplyQueryTxSettingsOption(settings *Ydb_Query.TransactionSettings) {
	opt.TransactionOption.ApplyQueryTxSettingsOption(settings)
	if opt.after != nil {
		opt.after()
	}
}

type testReadCommittedReadWrite struct {
	query.TransactionOption
}

func (testReadCommittedReadWrite) ApplyQueryTxSettingsOption(settings *Ydb_Query.TransactionSettings) {
	settings.TxMode = &Ydb_Query.TransactionSettings_ReadCommittedReadWrite{
		ReadCommittedReadWrite: &Ydb_Query.ReadCommittedRWModeSettings{},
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
