package topic

import (
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type Config struct {
	config.Common

	Trace              *trace.Topic
	MaxGrpcMessageSize int
}

type Option func(c *Config)

// With applies the driver's common configuration.
func With(common config.Common) Option {
	return func(c *Config) {
		c.Common = common
	}
}

func PublicWithTrace(t trace.Topic) Option { //nolint:gocritic
	return func(c *Config) {
		var opts []gtrace.TopicComposeOption
		if cb := c.PanicCallback(); cb != nil {
			opts = append(opts, gtrace.WithTopicPanicCallback(cb))
		}
		c.Trace = gtrace.Compose(c.Trace, &t, opts...)
	}
}

func PublicWithOperationTimeout(operationTimeout time.Duration) Option {
	return func(c *Config) {
		config.SetOperationTimeout(&c.Common, operationTimeout)
	}
}

func PublicWithOperationCancelAfter(operationCancelAfter time.Duration) Option {
	return func(c *Config) {
		config.SetOperationCancelAfter(&c.Common, operationCancelAfter)
	}
}

func WithGrpcMessageSize(sizeBytes int) Option {
	return func(c *Config) {
		c.MaxGrpcMessageSize = sizeBytes
	}
}
