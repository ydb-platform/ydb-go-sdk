package options

import (
	"slices"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"google.golang.org/grpc"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/params"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/arrow"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/querytimestamp"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stats"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

var (
	_ Execute = callOptionsOption(nil)
	_ Execute = (*txCommitOption)(nil)
	_ Execute = parametersOption{}
	_ Execute = (*txControlOption)(nil)
	_ Execute = syntaxOption(0)
	_ Execute = statsModeOption{}
	_ Execute = execModeOption(0)
	_ Execute = responsePartPrefetch(0)
	_ Execute = nopOption{}
)

type (
	Syntax    Ydb_Query.Syntax
	ExecMode  Ydb_Query.ExecMode
	StatsMode Ydb_Query.StatsMode

	TxControl struct {
		control  *tx.Control
		snapshot *Ydb_Query.TransactionControl
	}

	// executeSettings is a holder for execute settings
	executeSettings struct {
		syntax                  Syntax
		params                  params.Parameters
		execMode                ExecMode
		statsMode               StatsMode
		resourcePool            string
		statsCallback           func(queryStats stats.QueryStats)
		commitTimestampCallback func(*querytimestamp.VirtualTimestamp)
		callOptions             []grpc.CallOption
		txControl               *tx.Control
		txControlSet            bool
		txConflict              bool
		rejectIsolation         bool
		isolationRejected       bool
		commitControls          []*tx.Control
		snapshot                *Ydb_Query.TransactionControl
		retryOptions            []retry.Option
		issueCallback           func(issues []*Ydb_Issue.IssueMessage)
		responsePartLimitBytes  int64
		label                   string
		// responsePartPrefetch is how many stream parts to read ahead of the
		// consumer (0 disables prefetch and is the default).
		responsePartPrefetch int
		arrowDecoder         arrow.Decoder
	}

	// Execute is an interface for execute method options
	Execute interface {
		applyExecuteOption(s *executeSettings)
	}

	ExecuteNoTx interface {
		thisOptionIsNotForExecuteOnTx()
	}

	// execute options
	callOptionsOption []grpc.CallOption
	txCommitOption    struct{}
	resourcePool      string
	parametersOption  struct {
		params params.Parameters
	}
	txControlOption tx.Control
	syntaxOption    = Syntax
	statsModeOption struct {
		mode     StatsMode
		callback func(stats.QueryStats)
	}
	execModeOption         = ExecMode
	responsePartLimitBytes int64
	issuesOption           struct {
		callback func([]*Ydb_Issue.IssueMessage)
	}
	commitTimestampOption func(*querytimestamp.VirtualTimestamp)
	responsePartPrefetch  int
	nopOption             struct{}
)

func (poolID resourcePool) applyExecuteOption(s *executeSettings) {
	s.resourcePool = string(poolID)
}

func (s *executeSettings) RetryOpts() []retry.Option {
	return s.retryOptions
}

func (s *executeSettings) IssuesOpts() func([]*Ydb_Issue.IssueMessage) {
	return s.issueCallback
}

func (s *executeSettings) StatsCallback() func(stats.QueryStats) {
	return s.statsCallback
}

func (s *executeSettings) CommitTimestampCallback() func(*querytimestamp.VirtualTimestamp) {
	return s.commitTimestampCallback
}

func (callback commitTimestampOption) applyExecuteOption(s *executeSettings) {
	s.commitTimestampCallback = callback
}

func WithCommitTimestamp(callback func(*querytimestamp.VirtualTimestamp)) Execute {
	return commitTimestampOption(callback)
}

func (t txCommitOption) applyExecuteOption(s *executeSettings) {
	// WithCommit belongs to this control, even if a later control has the same transaction ID.
	s.commitControls = append(s.commitControls, s.txControl)
}

func (txControl *txControlOption) applyExecuteOption(s *executeSettings) {
	control := (*tx.Control)(txControl)
	if s.txControlSet && !s.txConflict {
		s.compareTxControl(s.txControl, control)
	}
	s.txControl = control
	s.txControlSet = true
}

func (s *executeSettings) compareTxControl(first, next *tx.Control) {
	if s.snapshot == nil {
		s.snapshot = proto.CloneOf(first.ToYdbQueryTransactionControl())
	}
	s.txConflict = !proto.Equal(s.snapshot, next.ToYdbQueryTransactionControl())
}

func (syntax Syntax) applyExecuteOption(s *executeSettings) {
	s.syntax = syntax
}

const (
	SyntaxYQL = Syntax(Ydb_Query.Syntax_SYNTAX_YQL_V1)
	// Keep the legacy enum mapping for public API compatibility.
	SyntaxPostgreSQL = Syntax(Ydb_Query.Syntax_SYNTAX_PG) //nolint:staticcheck
)

func (opt parametersOption) applyExecuteOption(s *executeSettings) {
	s.params = opt.params
}

func (opts callOptionsOption) applyExecuteOption(s *executeSettings) {
	s.callOptions = append(s.callOptions, opts...)
}

func (mode StatsMode) applyExecuteOption(s *executeSettings) {
	s.statsMode = mode
}

func (mode ExecMode) applyExecuteOption(s *executeSettings) {
	s.execMode = mode
}

func (opts issuesOption) applyExecuteOption(s *executeSettings) {
	s.issueCallback = opts.callback
}

func (n responsePartPrefetch) applyExecuteOption(s *executeSettings) {
	s.responsePartPrefetch = int(n)
}

const (
	ExecModeParse    = ExecMode(Ydb_Query.ExecMode_EXEC_MODE_PARSE)
	ExecModeValidate = ExecMode(Ydb_Query.ExecMode_EXEC_MODE_VALIDATE)
	ExecModeExplain  = ExecMode(Ydb_Query.ExecMode_EXEC_MODE_EXPLAIN)
	ExecModeExecute  = ExecMode(Ydb_Query.ExecMode_EXEC_MODE_EXECUTE)
)

const (
	StatsModeBasic   = StatsMode(Ydb_Query.StatsMode_STATS_MODE_BASIC)
	StatsModeNone    = StatsMode(Ydb_Query.StatsMode_STATS_MODE_NONE)
	StatsModeFull    = StatsMode(Ydb_Query.StatsMode_STATS_MODE_FULL)
	StatsModeProfile = StatsMode(Ydb_Query.StatsMode_STATS_MODE_PROFILE)
)

func defaultExecuteSettings() executeSettings {
	return executeSettings{
		syntax:    SyntaxYQL,
		execMode:  ExecModeExecute,
		statsMode: StatsModeNone,
		txControl: tx.DefaultTxControl(),
		params:    &params.Params{},
		label:     defaultLabel,
	}
}

func ExecuteSettings(opts ...Execute) *executeSettings {
	settings := defaultExecuteSettings()

	for _, opt := range opts {
		if opt != nil {
			opt.applyExecuteOption(&settings)
		}
	}

	settings.finishTxControl(slices.Contains(settings.commitControls, settings.txControl))

	return &settings
}

func ExecuteScriptSettings(opts ...Execute) (*executeSettings, bool) {
	settings := defaultExecuteSettings()
	for _, opt := range opts {
		if opt != nil && !settings.applyWithoutIsolation(opt) {
			return nil, false
		}
	}

	return &settings, true
}

func (s *executeSettings) applyWithoutIsolation(opt Execute) bool {
	if _, ok := opt.(Isolation); ok {
		return false
	}
	s.rejectIsolation = true
	opt.applyExecuteOption(s)

	return !s.isolationRejected
}

func (s *executeSettings) ApplyTxOption(opt Execute, begin tx.Settings, allowMatching bool) bool {
	if !s.applyWithoutIsolation(opt) {
		return false
	}
	if s.txControlSet && s.snapshot == nil {
		if !allowMatching {
			return false
		}
		s.compareTxControl(tx.NewControl(tx.BeginTx(begin...)), s.txControl)
	}

	return !s.txConflict
}

func (s *executeSettings) BindTx(id string, begin tx.Settings) {
	if id != tx.LazyTxID {
		s.txControl = tx.NewControl(tx.WithTxID(id))
		s.snapshot = nil
	} else if s.snapshot == nil {
		s.txControl = tx.NewControl(tx.BeginTx(begin...))
	}
	s.finishTxControl(len(s.commitControls) > 0)
}

func (s *executeSettings) finishTxControl(commit bool) {
	if s.snapshot != nil {
		s.snapshot.CommitTx = s.snapshot.GetCommitTx() || commit
		s.txControl = nil
	} else if commit && s.txControl != nil {
		s.txControl = tx.WithCommit(s.txControl)
	}
}

func (s *executeSettings) TxControl() TxControl {
	return TxControl{control: s.txControl, snapshot: s.snapshot}
}

func (c TxControl) Commit() bool {
	if c.snapshot != nil {
		return c.snapshot.GetCommitTx()
	}

	return c.control.Commit()
}

func (c TxControl) IsBeginTxWithoutCommit() bool {
	if c.snapshot == nil {
		return c.control.IsBeginTxWithoutCommit()
	}
	switch c.snapshot.GetBeginTx().GetTxMode().(type) {
	case *Ydb_Query.TransactionSettings_SerializableReadWrite,
		*Ydb_Query.TransactionSettings_StrictSerializableReadWrite,
		*Ydb_Query.TransactionSettings_SnapshotReadWrite,
		*Ydb_Query.TransactionSettings_ReadCommittedReadWrite:
		return !c.Commit()
	default:
		return false
	}
}

func (c TxControl) ToYdbQueryTransactionControl() *Ydb_Query.TransactionControl {
	if c.snapshot == nil {
		return c.control.ToYdbQueryTransactionControl()
	}

	return proto.CloneOf(c.snapshot)
}

func (s *executeSettings) CallOptions() []grpc.CallOption {
	return s.callOptions
}

func (s *executeSettings) Syntax() Syntax {
	return s.syntax
}

func (s *executeSettings) ExecMode() ExecMode {
	return s.execMode
}

func (s *executeSettings) StatsMode() StatsMode {
	return s.statsMode
}

func (s *executeSettings) ResourcePool() string {
	return s.resourcePool
}

func (s *executeSettings) Params() params.Parameters {
	return s.params
}

func (s *executeSettings) ResponsePartLimitSizeBytes() int64 {
	return s.responsePartLimitBytes
}

func (s *executeSettings) Label() string {
	return s.label
}

func (s *executeSettings) ResponsePartPrefetch() int {
	return s.responsePartPrefetch
}

func (s *executeSettings) HasTxConflict() bool {
	return s.txConflict
}

type arrowOption struct {
	decoder arrow.Decoder
}

func (opt arrowOption) applyExecuteOption(s *executeSettings) {
	s.arrowDecoder = opt.decoder
}

func WithResultFormatArrow(decoder arrow.Decoder) Execute {
	return arrowOption{decoder: decoder}
}

func (s *executeSettings) ArrowDecoder() arrow.Decoder {
	return s.arrowDecoder
}

func WithParameters(params params.Parameters) parametersOption {
	return parametersOption{
		params: params,
	}
}

var (
	_ Execute = ExecMode(0)
	_ Execute = StatsMode(0)
	_ Execute = ExecMode(0)
	_ Execute = StatsMode(0)
	_ Execute = txCommitOption{}
	_ Execute = (*txControlOption)(nil)
	_ Execute = resourcePool("")
)

func WithCommit() txCommitOption {
	return txCommitOption{}
}

func WithResourcePool(id string) resourcePool {
	return resourcePool(id)
}

func WithExecMode(mode ExecMode) execModeOption {
	return mode
}

func WithResponsePartLimitSizeBytes(size int64) responsePartLimitBytes {
	return responsePartLimitBytes(size)
}

// WithResponsePartPrefetch sets how many ExecuteQuery response parts the client
// reads ahead of the application on the wire. Values greater than zero enable
// an internal buffer and a background reader so that gRPC Recv can overlap with
// work between consumer reads. Zero disables prefetch (the default).
func WithResponsePartPrefetch(parts int) responsePartPrefetch {
	if parts <= 0 {
		parts = 0
	}

	return responsePartPrefetch(parts)
}

func (size responsePartLimitBytes) applyExecuteOption(s *executeSettings) {
	s.responsePartLimitBytes = int64(size)
}

func WithSyntax(syntax Syntax) syntaxOption {
	return syntax
}

func (opt statsModeOption) applyExecuteOption(s *executeSettings) {
	s.statsMode = opt.mode
	s.statsCallback = opt.callback
}

func WithStatsMode(mode StatsMode, callback func(stats.QueryStats)) statsModeOption {
	return statsModeOption{
		mode:     mode,
		callback: callback,
	}
}

func WithIssuesHandler(callback func(issues []*Ydb_Issue.IssueMessage)) issuesOption {
	return issuesOption{
		callback: callback,
	}
}

func WithCallOptions(opts ...grpc.CallOption) callOptionsOption {
	return opts
}

func Nop() nopOption {
	return nopOption{}
}

func (nopOption) applyExecuteOption(*executeSettings) {}

func WithTxControl(txControl *tx.Control) *txControlOption {
	return (*txControlOption)(txControl)
}
