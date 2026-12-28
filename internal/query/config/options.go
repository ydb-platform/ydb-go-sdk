package config

import (
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/arrow"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/querytimestamp"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type Option func(*Config)

func WithDatabase(database string) Option {
	return func(c *Config) {
		c.databaseIdentity = querytimestamp.NewIdentity(database)
	}
}

func WithProtoWireDecoding(enabled bool) Option {
	return func(c *Config) {
		c.protoWireDecoding = enabled
	}
}

func WithDefaultResultFormatArrow(decoder arrow.Decoder) Option {
	return func(c *Config) {
		c.defaultArrowDecoder = decoder
	}
}

// With applies common configuration params
func With(config config.Common) Option {
	return func(c *Config) {
		c.Common = config
	}
}

// WithTrace appends table trace to early defined traces
func WithTrace(t *trace.Query) Option {
	return func(c *Config) {
		var opts []gtrace.QueryComposeOption
		if cb := c.PanicCallback(); cb != nil {
			opts = append(opts, gtrace.WithQueryPanicCallback(cb))
		}
		c.trace = gtrace.Compose(c.trace, t, opts...)
	}
}

// WithPoolLimit defines upper bound of pooled sessions.
// If poolLimit is less than or equal to zero then the
// DefaultPoolMaxSize variable is used as a poolLimit.
func WithPoolLimit(size int) Option {
	return func(c *Config) {
		if size > 0 {
			c.poolLimit = size
		}
	}
}

func WithPoolName(name string) Option {
	return func(c *Config) {
		c.poolName = name
	}
}

// WithSessionPoolSessionUsageLimit set pool session max usage:
// - if argument type is uint64 - WithSessionPoolSessionUsageLimit limits max usage count of pool session
// - if argument type is time.Duration - WithSessionPoolSessionUsageLimit limits max time to live of pool session
func WithSessionPoolSessionUsageLimit[T interface{ uint64 | time.Duration }](limit T) Option {
	return func(c *Config) {
		switch v := any(limit).(type) {
		case uint64:
			c.poolSessionUsageLimit = v
		case time.Duration:
			c.poolSessionUsageTTL = v
		}
	}
}

// WithSessionCreateTimeout limits maximum time spent on Create session request
// If sessionCreateTimeout is less than or equal to zero then no used timeout on create session request
func WithSessionCreateTimeout(createSessionTimeout time.Duration) Option {
	return func(c *Config) {
		c.sessionCreateTimeout = max(createSessionTimeout, 0)
	}
}

// WithSessionDeleteTimeout limits maximum time spent on Delete request
// If sessionDeleteTimeout is less than or equal to zero then the DefaultSessionDeleteTimeout is used.
func WithSessionDeleteTimeout(deleteTimeout time.Duration) Option {
	return func(c *Config) {
		if deleteTimeout > 0 {
			c.sessionDeleteTimeout = deleteTimeout
		}
	}
}

// WithSessionIdleTimeToLive limits maximum time to live of idle session
// If idleTimeToLive is less than or equal to zero then sessions will not be closed by idle
func WithSessionIdleTimeToLive(idleTimeToLive time.Duration) Option {
	return func(c *Config) {
		if idleTimeToLive > 0 {
			c.sessionIddleTimeToLive = idleTimeToLive
		}
	}
}

func AllowImplicitSessions() Option {
	return func(c *Config) {
		c.allowImplicitSessions = true
	}
}

func AllowMatchingTxControlInTx() Option {
	return func(c *Config) {
		c.allowMatchingTxControl = true
	}
}

func WithLazyTx(lazyTx bool) Option {
	return func(c *Config) {
		c.lazyTx = lazyTx
	}
}

func WithDefaultIdempotent(idempotent bool) Option {
	return func(c *Config) {
		c.defaultIdempotent = idempotent
	}
}

func WithDisableSessionBalancer() Option {
	return func(c *Config) {
		c.SetDisableSessionBalancer()
	}
}

// WithSessionPoolWarmUpSessions sets the number of sessions to pre-create in the explicit session pool
// at client initialization.
// If poolWarmUpSize is less than or equal to zero, pool warm-up is disabled.
func WithSessionPoolWarmUpSessions(poolWarmUpSize int) Option {
	return func(c *Config) {
		c.poolWarmUpSize = poolWarmUpSize
	}
}
