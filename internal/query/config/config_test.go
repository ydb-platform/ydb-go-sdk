package config

import (
	"context"
	"io"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/query/arrow"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestNew(t *testing.T) {
	t.Run("DefaultConfig", func(t *testing.T) {
		cfg := New()
		require.NotNil(t, cfg)
		require.Equal(t, DefaultPoolMaxSize, cfg.PoolLimit())
		require.Empty(t, cfg.PoolName())
		require.Equal(t, DefaultSessionCreateTimeout, cfg.SessionCreateTimeout())
		require.Equal(t, DefaultSessionDeleteTimeout, cfg.SessionDeleteTimeout())
		require.NotNil(t, cfg.Trace())
		require.False(t, cfg.AllowImplicitSessions())
		require.False(t, cfg.AllowMatchingTxControlInTx())
		require.Equal(t, uint64(0), cfg.PoolSessionUsageLimit())
		require.Equal(t, time.Duration(0), cfg.PoolSessionUsageTTL())
		require.Equal(t, time.Duration(0), cfg.SessionIdleTimeToLive())
		require.False(t, cfg.LazyTx())
		require.False(t, cfg.DefaultIdempotent())
		require.Equal(t, 0, cfg.PoolWarmUpSize())
	})

	t.Run("WithPoolLimit", func(t *testing.T) {
		cfg := New(WithPoolLimit(100))
		require.Equal(t, 100, cfg.PoolLimit())
	})

	t.Run("WithPoolName", func(t *testing.T) {
		cfg := New(WithPoolName("/local"))
		require.Equal(t, "/local", cfg.PoolName())
	})

	t.Run("DatabaseIdentity", func(t *testing.T) {
		option := WithDatabase("/local")
		first := New(option)
		second := New(option)
		require.NotNil(t, first.DatabaseIdentity())
		require.NotSame(t, first.DatabaseIdentity(), second.DatabaseIdentity())
	})

	t.Run("WithPoolLimitZero", func(t *testing.T) {
		cfg := New(WithPoolLimit(0))
		require.Equal(t, DefaultPoolMaxSize, cfg.PoolLimit())
	})

	t.Run("WithPoolLimitNegative", func(t *testing.T) {
		cfg := New(WithPoolLimit(-1))
		require.Equal(t, DefaultPoolMaxSize, cfg.PoolLimit())
	})

	t.Run("WithSessionPoolSessionUsageLimit-Uint64", func(t *testing.T) {
		cfg := New(WithSessionPoolSessionUsageLimit(uint64(50)))
		require.Equal(t, uint64(50), cfg.PoolSessionUsageLimit())
	})

	t.Run("WithSessionPoolSessionUsageLimit-Duration", func(t *testing.T) {
		cfg := New(WithSessionPoolSessionUsageLimit(5 * time.Minute))
		require.Equal(t, 5*time.Minute, cfg.PoolSessionUsageTTL())
	})

	t.Run("WithSessionCreateTimeout", func(t *testing.T) {
		cfg := New(WithSessionCreateTimeout(2 * time.Second))
		require.Equal(t, 2*time.Second, cfg.SessionCreateTimeout())
	})

	t.Run("WithSessionCreateTimeoutZero", func(t *testing.T) {
		cfg := New(WithSessionCreateTimeout(0))
		require.Equal(t, time.Duration(0), cfg.SessionCreateTimeout())
	})

	t.Run("WithSessionDeleteTimeout", func(t *testing.T) {
		cfg := New(WithSessionDeleteTimeout(1 * time.Second))
		require.Equal(t, 1*time.Second, cfg.SessionDeleteTimeout())
	})

	t.Run("WithSessionDeleteTimeoutZero", func(t *testing.T) {
		cfg := New(WithSessionDeleteTimeout(0))
		require.Equal(t, DefaultSessionDeleteTimeout, cfg.SessionDeleteTimeout())
	})

	t.Run("WithSessionIdleTimeToLive", func(t *testing.T) {
		cfg := New(WithSessionIdleTimeToLive(10 * time.Minute))
		require.Equal(t, 10*time.Minute, cfg.SessionIdleTimeToLive())
	})

	t.Run("WithSessionIdleTimeToLiveZero", func(t *testing.T) {
		cfg := New(WithSessionIdleTimeToLive(0))
		require.Equal(t, time.Duration(0), cfg.SessionIdleTimeToLive())
	})

	t.Run("AllowImplicitSessions", func(t *testing.T) {
		cfg := New(AllowImplicitSessions())
		require.True(t, cfg.AllowImplicitSessions())
	})

	t.Run("AllowMatchingTxControlInTx", func(t *testing.T) {
		require.True(t, New(AllowMatchingTxControlInTx()).AllowMatchingTxControlInTx())
	})

	t.Run("WithLazyTx", func(t *testing.T) {
		cfg := New(WithLazyTx(true))
		require.True(t, cfg.LazyTx())
	})

	t.Run("WithDefaultIdempotent", func(t *testing.T) {
		cfg := New(WithDefaultIdempotent(true))
		require.True(t, cfg.DefaultIdempotent())
	})

	t.Run("WithTrace", func(t *testing.T) {
		tr := &trace.Query{
			OnSessionCreate: func(info trace.QuerySessionCreateStartInfo) func(info trace.QuerySessionCreateDoneInfo) {
				return func(info trace.QuerySessionCreateDoneInfo) {}
			},
		}
		cfg := New(WithTrace(tr))
		require.NotNil(t, cfg.Trace())
	})

	t.Run("NilOption", func(t *testing.T) {
		cfg := New(nil)
		require.NotNil(t, cfg)
	})

	t.Run("MultipleOptions", func(t *testing.T) {
		cfg := New(
			WithPoolLimit(200),
			WithSessionCreateTimeout(3*time.Second),
			WithSessionDeleteTimeout(2*time.Second),
			AllowImplicitSessions(),
			WithLazyTx(true),
		)
		require.Equal(t, 200, cfg.PoolLimit())
		require.Equal(t, 3*time.Second, cfg.SessionCreateTimeout())
		require.Equal(t, 2*time.Second, cfg.SessionDeleteTimeout())
		require.True(t, cfg.AllowImplicitSessions())
		require.True(t, cfg.LazyTx())
	})
}

func TestWithSessionPoolWarmUpSessions(t *testing.T) {
	t.Run("explicit value", func(t *testing.T) {
		cfg := New(WithSessionPoolWarmUpSessions(20))
		require.Equal(t, 20, cfg.PoolWarmUpSize())
	})

	t.Run("zero disables warm-up", func(t *testing.T) {
		cfg := New(WithSessionPoolWarmUpSessions(0))
		require.Equal(t, 0, cfg.PoolWarmUpSize())
	})

	t.Run("negative disables warm-up", func(t *testing.T) {
		cfg := New(WithSessionPoolWarmUpSessions(-1))
		require.Equal(t, 0, cfg.PoolWarmUpSize())
	})
}

func TestDefaults(t *testing.T) {
	cfg := defaults()
	require.NotNil(t, cfg)
	require.Equal(t, DefaultPoolMaxSize, cfg.poolLimit)
	require.Equal(t, DefaultSessionCreateTimeout, cfg.sessionCreateTimeout)
	require.Equal(t, DefaultSessionDeleteTimeout, cfg.sessionDeleteTimeout)
	require.NotNil(t, cfg.trace)
	require.Equal(t, 0, cfg.poolWarmUpSize)
}

func TestWithDefaultResultFormatArrow(t *testing.T) {
	called := false
	decoder := arrow.Decoder(func(context.Context, []arrow.Column, io.Reader) ([]arrow.Batch, error) {
		called = true

		return nil, nil
	})
	require.Nil(t, New().DefaultArrowDecoder())
	decode := New(WithDefaultResultFormatArrow(decoder)).DefaultArrowDecoder()
	require.NotNil(t, decode)
	_, err := decode(t.Context(), nil, nil)
	require.NoError(t, err)
	require.True(t, called)
	require.Nil(t, New(WithDefaultResultFormatArrow(decoder), WithDefaultResultFormatArrow(nil)).DefaultArrowDecoder())
}
