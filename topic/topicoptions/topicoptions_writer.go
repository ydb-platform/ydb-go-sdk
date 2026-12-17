package topicoptions

import (
	"context"
	"time"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopiccommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmultiwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwritercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicwriterinternal"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/value"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

// WriterOption options for a topic writer
type WriterOption = topicwriterinternal.PublicWriterOption

// WithWriterName sets the writer.name metric attribute in single-writer mode, including for transactional writers.
// [WithWriteToManyPartitions] disables writer counters, so the name has no effect in multiwriter mode.
// An empty name defaults to "default". Use a small set of stable names because each name produces its own series.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
func WithWriterName(name string) WriterOption {
	return func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.WriterName = name
	}
}

// WriteSessionMetadata set key-value metadata for write session.
// The metadata will allow for messages of the session in topic reader.
type WriteSessionMetadata map[string]string

// CreateEncoderFunc for create message decoders
type CreateEncoderFunc = topicwritercommon.PublicCreateEncoderFunc

// ResettableWriter is able to reset a nested writer between uses.
type ResetableWriter = topicwritercommon.PublicResetableWriter

// WithWriterAddEncoder add custom codec implementation to writer.
// It allows to set custom codecs implementations for custom and internal codecs.
//
// If CreateEncoderFunc returns a writer implementing ResetableWriter, then the compression objects
// will be reused for this codec. This will reduce the load on the GC.
// Reusing the returned option across writers also shares their compression objects.
// Idle objects may be discarded during garbage collection, as with sync.Pool.
// Separate calls to WithWriterAddEncoder keep their pools independent.
func WithWriterAddEncoder(codec topictypes.Codec, f CreateEncoderFunc) WriterOption {
	return topicwriterinternal.WithAddEncoder(rawtopiccommon.Codec(codec), f)
}

// WithWriterCheckRetryErrorFunction can override default error retry policy
// use CheckErrorRetryDecisionDefault for use default behavior for the error
// callback func must be fast and deterministic: always result same result for same error - it can be called
// few times for every error
func WithWriterCheckRetryErrorFunction(callback CheckErrorRetryFunction) WriterOption {
	return func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.RetrySettings.CheckError = callback
	}
}

// WithWriterCompressorCount set max count of goroutine for compress messages
// must be more zero
//
// panic if num <= 0
func WithWriterCompressorCount(num int) WriterOption {
	return topicwriterinternal.WithCompressorCount(num)
}

// WithWriterMaxQueueLen set max len of queue for wait ack
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
func WithWriterMaxQueueLen(num int) WriterOption {
	return topicwriterinternal.WithMaxQueueLen(num)
}

// WithWriterErrOnQueueFull configures topic writer Write behavior when the internal
// message queue is full.
//
// When enable is false (default), the call blocks until queue space becomes
// available or the call context is cancelled. This preserves the pre-existing
// behavior.
//
// When enable is true, the call returns with ErrQueueLimitExceed
// (see package topic/topicwriter) immediately, without blocking. This is useful for
// preventing unbounded memory growth (OOM) when
// messages are produced faster than the writer can flush them to the server, for
// example during connection problems or when the consumer is slow. In this mode the
// caller is responsible for implementing back-pressure (e.g. dropping messages,
// logging, retrying with its own budget).
//
// Note: when the queue is completely empty, the implementation may still accept
// a single request larger than the queue size (soft limit), in order not to
// break large batches on otherwise idle writers. Later calls may fail with the same
// ErrQueueLimitExceed as soon
// as the queue is non-full but cannot fit the new batch.
func WithWriterErrOnQueueFull(enable bool) WriterOption {
	return topicwriterinternal.WithErrOnQueueFull(enable)
}

// WithWriterMessageMaxBytesSize set max body size of one message in bytes.
// Writer will return error in message will be more than the size.
func WithWriterMessageMaxBytesSize(size int) WriterOption {
	return func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.MaxMessageSize = size
	}
}

// WithWriteSessionMeta
//
// Deprecated: was experimental and not actual now.
// Use WithWriterSessionMeta instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func WithWriteSessionMeta(meta map[string]string) WriterOption {
	return WithWriterSessionMeta(meta)
}

// WithWriterSessionMeta set writer's session metadata
func WithWriterSessionMeta(meta map[string]string) WriterOption {
	return topicwriterinternal.WithSessionMeta(meta)
}

// WithProducerID
//
// Deprecated: was experimental and not actual now.
// Use WithWriterProducerID instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func WithProducerID(producerID string) WriterOption {
	return WithWriterProducerID(producerID)
}

// WithWriterProducerID set producer for write session
func WithWriterProducerID(producerID string) WriterOption {
	return topicwriterinternal.WithProducerID(producerID)
}

// WithPartitionID
//
// Deprecated: was experimental and not actual now.
// Use WithWriterPartitionID instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
//
// See [WithWriterPartitionID] for important usage limitations.
func WithPartitionID(partitionID int64) WriterOption {
	return WithWriterPartitionID(partitionID)
}

// WithWriterPartitionID pins all writes in the session to a single partition ID.
//
// Avoid this option on topics with automatic partitioning (auto-split). After a split
// the pinned partition may become inactive; the server can then respond with OVERLOADED,
// which the SDK treats as retryable, so the writer may retry indefinitely and appear
// stuck.
func WithWriterPartitionID(partitionID int64) WriterOption {
	return topicwriterinternal.WithPartitioning(topicwriterinternal.NewPartitioningWithPartitionID(partitionID))
}

// WithWriterDirectWrite enables direct writes from the SDK to the YDB node that
// hosts the target partition, bypassing the topic proxy. When the partition is
// known the writer resolves the hosting node via DescribeTopic(IncludeLocation=true)
// and binds the gRPC stream to it.
//
// The partition can be pinned by the caller via [WithWriterPartitionID], in which
// case the very first connect already goes direct. Without a pinned partition
// the first connect goes through the proxy as usual; the partition the server
// assigns in the InitResponse is captured, the stream is torn down, and the
// next reconnect binds to the partition's node. User Write calls are parked on
// the SDK side until the rebound session is ready, so messages never leak to
// the proxy node.
//
// On any session failure the next reconnect re-resolves the partition and hosting
// node from scratch (proxy probe when the partition is not pinned, then
// DescribeTopic). This handles topics with auto-partitioning (split / merge
// invalidates the old partition) and node migrations the SDK can't detect on
// its own. A user-pinned partition ID stays in writer options; only location
// and generation are refreshed on each connect.
//
// Transient lookup errors (UNAVAILABLE, OVERLOADED, etc.) are retried by the
// existing writer reconnect loop. Terminal errors (BAD_REQUEST, SCHEME_ERROR,
// missing partition) stop the writer.
//
// Direct write requires either [WithWriterPartitionID] or a producer ID
// (including the auto-generated one when [WithProducerID] was not set).
//
// Every node that hosts a partition of the topic must be reachable from the client.
// If a write is routed to an unreachable node, the SDK may retry indefinitely and
// appear stuck. When only a subset of cluster nodes is accessible (for example,
// through a single proxy endpoint), do not enable this option.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
func WithWriterDirectWrite(enable bool) WriterOption {
	return topicwriterinternal.WithDirectWrite(enable)
}

// WithSyncWrite
//
// Deprecated: was experimental and not actual now.
// Use WithWriterWaitServerAck instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func WithSyncWrite(sync bool) WriterOption {
	return WithWriterWaitServerAck(sync)
}

// WithWriterWaitServerAck - when enabled every Write call wait ack from server for all messages from the call
// disabled by default. Make writer much slower, use only if you really need it.
func WithWriterWaitServerAck(wait bool) WriterOption {
	return topicwriterinternal.WithWaitAckOnWrite(wait)
}

type (
	// WithOnWriterConnectedInfo present information, received from server
	//
	// Deprecated: was experimental and not actual now.
	// Will be removed after Oct 2024.
	// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
	WithOnWriterConnectedInfo = topicwriterinternal.PublicWithOnWriterConnectedInfo

	// OnWriterInitResponseCallback
	//
	// Deprecated: was experimental and not actual now.
	// Will be removed after Oct 2024.
	// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
	OnWriterInitResponseCallback = topicwriterinternal.PublicOnWriterInitResponseCallback
)

// WithOnWriterFirstConnected set callback f, which will called once - after first successfully init topic writer stream
//
// Deprecated: was experimental and not actual now.
// Use Writer.WaitInit function instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func WithOnWriterFirstConnected(f OnWriterInitResponseCallback) WriterOption {
	return func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.OnWriterInitResponseCallback = f
	}
}

// WithCodec
//
// Deprecated: was experimental and not actual now.
// Use WithWriterCodec instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func WithCodec(codec topictypes.Codec) WriterOption {
	return WithWriterCodec(codec)
}

// WithWriterCodec disable codec auto select and force set codec for the write session
func WithWriterCodec(codec topictypes.Codec) WriterOption {
	return topicwriterinternal.WithCodec(rawtopiccommon.Codec(codec))
}

// WithCodecAutoSelect
//
// Deprecated: was experimental and not actual now.
// Use WithWriterCodecAutoSelect instead.
// Will be removed after Oct 2024.
// Read about versioning policy: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#deprecated
func WithCodecAutoSelect() WriterOption {
	return topicwriterinternal.WithAutoCodec()
}

// WithWriterCodecAutoSelect - auto select best codec for messages stream
// enabled by default
// if option enabled - send a batch of messages for every allowed codec (for prevent delayed bad codec accident)
// then from time to time measure all codecs and select codec with the smallest result messages size
func WithWriterCodecAutoSelect() WriterOption {
	return topicwriterinternal.WithAutoCodec()
}

// WithWriterSetAutoSeqNo set messages SeqNo by SDK
// enabled by default
// if enabled - Message.SeqNo field must be zero
func WithWriterSetAutoSeqNo(val bool) WriterOption {
	return topicwriterinternal.WithAutoSetSeqNo(val)
}

// WithWriterSetAutoCreatedAt set messages CreatedAt by SDK
// enabled by default
// if enabled - Message.CreatedAt field must be zero
func WithWriterSetAutoCreatedAt(val bool) WriterOption {
	return topicwriterinternal.WithAutosetCreatedTime(val)
}

// WithWriterConnectTimeout sets the timeout for one attempt to connect and initialize a writer stream.
// The timeout stops after initialization and does not limit the lifetime of an established stream.
//
// Zero inherits the Topic client's operation timeout, falling back to one minute when that timeout is zero.
// A negative timeout disables this limit, including an inherited operation timeout.
//
// This option does not limit the total time spent reconnecting; use [WithWriterStartTimeout] for that.
func WithWriterConnectTimeout(timeout time.Duration) WriterOption {
	if timeout < 0 {
		timeout = value.InfiniteDuration
	}

	return topicwriterinternal.WithConnectTimeout(timeout)
}

// WithWriterStartTimeout mean timeout for connect to writer stream and work some time without errors
func WithWriterStartTimeout(timeout time.Duration) WriterOption {
	return topicwriterinternal.WithStartTimeout(timeout)
}

// WithWriterTrace installs synchronous trace hooks for the writer.
// To request shutdown from a hook, signal the goroutine that owns the writer and return.
// Calling Close inside the hook can block while Close waits for the hook to finish.
func WithWriterTrace(t trace.Topic) WriterOption { //nolint:gocritic
	return topicwriterinternal.WithTrace(&t)
}

// WithWriterUpdateTokenInterval set time interval between send auth token to the server
func WithWriterUpdateTokenInterval(interval time.Duration) WriterOption {
	return topicwriterinternal.WithTokenUpdateInterval(interval)
}

// WithWriterLogContext allows providing a context.Context instance which will be used
// in log/topic events.
func WithWriterLogContext(ctx context.Context) WriterOption {
	return func(cfg *topicwriterinternal.WriterReconnectorConfig) {
		cfg.LogContext = ctx
	}
}

// WithWriteToManyPartitions sets configuration for writing to multiple partitions.
// Writers using this option omit message, byte, acknowledgement, and session error counters in both
// ordinary and transactional mode. [WithWriterName] has no effect in this mode.
//
// Experimental: https://github.com/ydb-platform/ydb-go-sdk/blob/master/VERSIONING.md#experimental
func WithWriteToManyPartitions(opts ...MultiWriterOption) WriterOption {
	return func(writerCfg *topicwriterinternal.WriterReconnectorConfig) {
		multiWriterCfg := &topicmultiwriter.MultiWriterConfig{}
		for _, opt := range opts {
			opt(multiWriterCfg)
		}
		writerCfg.MultiWriterConfig = multiWriterCfg
	}
}
