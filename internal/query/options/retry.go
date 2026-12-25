package options

import (
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Query"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Table"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry/budget"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var (
	_ DoOption = RetryOptionsOption(nil)
	_ DoOption = TraceOption{}

	_ DoTxOption = RetryOptionsOption(nil)
	_ DoTxOption = TraceOption{}
	_ DoTxOption = doTxSettingsOption{}
	_ DoTxOption = lazyTxOption{}
)

type (
	DoOption interface {
		applyDoOption(s *doSettings)
	}

	doSettings struct {
		retryOpts []retry.Option
		trace     *trace.Query
		callTrace *trace.Query
		label     string
	}

	DoTxOption interface {
		applyDoTxOption(o *doTxSettings)
	}

	doTxSettings struct {
		doSettings

		txSettings    tx.Settings
		txSettingsSet bool
		txConflict    bool
		lazyTx        *bool
	}

	RetryOptionsOption []retry.Option
	lazyTxOption       struct {
		lazyTx bool
	}
	TraceOption struct {
		t *trace.Query
	}
	doTxSettingsOption struct {
		txSettings tx.Settings
	}
)

type LabelOption string

func (label LabelOption) applyDoOption(s *doSettings) {
	s.label = string(label)
	RetryOptionsOption{retry.WithLabel(s.label)}.applyDoOption(s)
}

func (label LabelOption) applyDoTxOption(s *doTxSettings) {
	s.label = string(label)
	RetryOptionsOption{retry.WithLabel(s.label)}.applyDoTxOption(s)
}

func (label LabelOption) applyExecuteOption(s *executeSettings) {
	s.label = string(label)
}

func (opts RetryOptionsOption) applyExecuteOption(s *executeSettings) {
	s.retryOptions = append(s.retryOptions, opts...)
}

func (s *doSettings) Trace() *trace.Query {
	return s.trace
}

func (s *doSettings) CallTrace() *trace.Query {
	return s.callTrace
}

func (s *doSettings) RetryOpts() []retry.Option {
	return s.retryOpts
}

func (s *doSettings) Label() string {
	return s.label
}

func (s *doTxSettings) TxSettings() tx.Settings {
	return s.txSettings
}

func (s *doTxSettings) LazyTx() *bool {
	return s.lazyTx
}

func (opt TraceOption) applyDoOption(s *doSettings) {
	s.trace = gtrace.Compose(s.trace, opt.t)
	s.callTrace = gtrace.Compose(s.callTrace, opt.t)
}

func (opt TraceOption) applyDoTxOption(s *doTxSettings) {
	opt.applyDoOption(&s.doSettings)
}

func (opts RetryOptionsOption) applyDoOption(s *doSettings) {
	s.retryOpts = append(s.retryOpts, opts...)
}

func (opts RetryOptionsOption) applyDoTxOption(s *doTxSettings) {
	opts.applyDoOption(&s.doSettings)
}

func (opt doTxSettingsOption) applyDoTxOption(opts *doTxSettings) {
	if !opts.txSettingsSet {
		opts.txSettings = opt.txSettings
		opts.txSettingsSet = true

		return
	}
	if opts.txConflict {
		return
	}

	settings := proto.CloneOf(opts.txSettings.ToYdbQuerySettings())
	if !proto.Equal(settings, opt.txSettings.ToYdbQuerySettings()) {
		opts.txConflict = true

		return
	}
	opts.txSettings = tx.NewSettings(settingsSnapshot{settings})
}

type settingsSnapshot struct {
	*Ydb_Query.TransactionSettings
}

func SnapshotTxSettings(settings tx.Settings) tx.Settings {
	return tx.NewSettings(settingsSnapshot{proto.CloneOf(settings.ToYdbQuerySettings())})
}

func (s settingsSnapshot) ApplyQueryTxSettingsOption(settings *Ydb_Query.TransactionSettings) {
	proto.Merge(settings, s.TransactionSettings)
}

func (settingsSnapshot) ApplyTableTxSettingsOption(*Ydb_Table.TransactionSettings) {
	panic("query transaction settings cannot be used with Table Service")
}

func (s *doTxSettings) HasTxConflict() bool {
	return s.txConflict
}

func (opt lazyTxOption) applyDoTxOption(opts *doTxSettings) {
	opts.lazyTx = &opt.lazyTx
}

func WithTxSettings(txSettings tx.Settings) doTxSettingsOption {
	return doTxSettingsOption{txSettings: txSettings}
}

func WithLazyTx(lazyTx bool) lazyTxOption {
	return lazyTxOption{lazyTx: lazyTx}
}

func WithIdempotent(bb ...bool) RetryOptionsOption {
	idempotent := true
	switch len(bb) {
	case 0:
	case 1:
		idempotent = bb[0]
	default:
		panic("only one bool arg allowed")
	}

	return []retry.Option{retry.WithIdempotent(idempotent)}
}

func WithLabel(lbl string) LabelOption {
	return LabelOption(lbl)
}

func WithTrace(t *trace.Query) TraceOption {
	return TraceOption{t: t}
}

func WithRetryBudget(b budget.Budget) RetryOptionsOption {
	return []retry.Option{retry.WithBudget(b)}
}

func ParseDoOpts(t *trace.Query, opts ...DoOption) (s *doSettings) {
	s = &doSettings{
		trace: t,
		label: defaultLabel,
	}

	for _, opt := range opts {
		if opt != nil {
			opt.applyDoOption(s)
		}
	}

	return s
}

func ParseDoTxOpts(t *trace.Query, opts ...DoTxOption) (s *doTxSettings) {
	s = &doTxSettings{
		txSettings: tx.NewSettings(tx.WithDefaultTxMode()),
		doSettings: doSettings{
			trace: t,
		},
	}

	for _, opt := range opts {
		if opt != nil {
			opt.applyDoTxOption(s)
		}
	}

	return s
}
