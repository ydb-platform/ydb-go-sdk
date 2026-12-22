package metrics

import (
	"context"
	"errors"
	"net"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/stats"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
)

func TestTopicWriterIgnoresLocalGRPCDeadlineWhileWaitingForTransport(t *testing.T) {
	t.Parallel()

	testTopicWriterTransportTimeout(t, -1, func(context.Context) error {
		return errors.New("test endpoint is disconnected")
	}, func(t *testing.T, err error) {
		t.Helper()
		require.True(t, ydb.IsTransportError(err, grpcCodes.DeadlineExceeded), "WaitInit returned %v", err)
	}, grpc.WithDefaultCallOptions(grpc.WaitForReady(true)), grpc.WithDefaultServiceConfig(`{
		"methodConfig": [{"name": [{"service": "Ydb.Topic.V1.TopicService"}], "timeout": "0.2s"}]
	}`))
}

func TestTopicWriterIgnoresLocalConnectTimeoutWhileWaitingForTransport(t *testing.T) {
	t.Parallel()

	testTopicWriterTransportTimeout(t, 200*time.Millisecond, func(ctx context.Context) error {
		<-ctx.Done()

		return ctx.Err()
	}, func(t *testing.T, err error) {
		t.Helper()
		require.ErrorIs(t, err, context.Canceled)
	})
}

func testTopicWriterTransportTimeout(
	t *testing.T,
	connectTimeout time.Duration,
	dialError func(context.Context) error,
	checkWaitInitError func(*testing.T, error),
	grpcOptions ...grpc.DialOption,
) {
	t.Helper()
	for _, writerMode := range []struct {
		name, method string
		direct       bool
	}{
		{name: "regular", method: Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName},
		{name: "direct", method: Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName, direct: true},
	} {
		t.Run(writerMode.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			var dialing atomic.Bool
			rpcStats := &writerTransportStats{method: writerMode.method}
			options := append([]grpc.DialOption{
				grpc.WithStatsHandler(rpcStats),
				grpc.WithContextDialer(func(ctx context.Context, _ string) (net.Conn, error) {
					dialing.Store(true)

					return nil, dialError(ctx)
				}),
			}, grpcOptions...)
			db, registry := openTopicWriterMetrics(ctx, t, &topicWriterTestServer{},
				ydb.WithBalancer(balancers.SingleConn()), ydb.With(config.WithGrpcOptions(options...)),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(connectTimeout),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(writerMode.direct),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			checkWaitInitError(t, writer.WaitInit(ctx))
			require.True(t, dialing.Load(), "gRPC did not try to connect")
			require.True(t, rpcStats.attempted.Load(), "gRPC did not attempt %s", writerMode.method)
			require.False(t, rpcStats.sent.Load(), "gRPC sent RPC headers before timing out")
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

type writerTransportStats struct {
	writerRPCStats

	method    string
	attempted atomic.Bool
	sent      atomic.Bool
}

func (s *writerTransportStats) TagRPC(ctx context.Context, info *stats.RPCTagInfo) context.Context {
	if info.FullMethodName == s.method {
		s.attempted.Store(true)
	}

	return ctx
}

func (s *writerTransportStats) HandleRPC(_ context.Context, event stats.RPCStats) {
	if _, ok := event.(*stats.OutHeader); ok {
		s.sent.Store(true)
	}
}
