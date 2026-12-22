package metrics

import (
	"context"
	"fmt"
	"io"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/metadata"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicWriterIgnoresLocalGRPCTimeoutOnSecondaryChannel(t *testing.T) {
	t.Parallel()

	for _, tc := range []struct {
		name, timeout string
		direct        bool
		waitForInit   bool
	}{
		{name: "StreamWrite before stream opens", timeout: "0s"},
		{name: "DescribeTopic before call starts", timeout: "0s", direct: true},
		{name: "StreamWrite waiting for init", timeout: "0.5s", waitForInit: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			t.Parallel()
			ctx := t.Context()
			initReceived := make(chan struct{})
			release := make(chan struct{})
			defer close(release)
			server := &blockedTopicInitServer{received: initReceived, release: release}
			db, registry := openTopicWriterMetricsOnSecondaryChannel(t, server, nil,
				grpc.WithDefaultServiceConfig(fmt.Sprintf(`{
					"methodConfig": [{"name": [{"service": "Ydb.Topic.V1.TopicService"}], "timeout": %q}]
				}`, tc.timeout)),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(-1),
				topicoptions.WithWriterDirectWrite(tc.direct), topicoptions.WithWriterPartitionID(0),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			err = writer.WaitInit(ctx)
			require.True(t, ydb.IsTransportError(err, grpcCodes.DeadlineExceeded), "WaitInit returned %v", err)
			if tc.waitForInit {
				select {
				case <-initReceived:
				default:
					t.Fatal("StreamWrite expired before the server received the writer init request")
				}
			}
			require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
		})
	}
}

func TestTopicWriterKeepsServerDeadlineWithTrailersOnSecondaryChannel(t *testing.T) {
	t.Parallel()

	db, registry := openTopicWriterMetricsOnSecondaryChannel(t, &topicInitDeadlineWithTrailers{}, nil,
		topicWriterGRPCTimeout("0.5s"),
		grpc.WithStatsHandler(writerRPCStats{onEnd: func(ctx context.Context, err error) {
			if grpcStatus.Code(err) == grpcCodes.DeadlineExceeded {
				<-ctx.Done()
			}
		}}),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterConnectTimeout(-1),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(t.Context()), grpcStatus.FromContextError(context.DeadlineExceeded).Err())
	requireOnlyWriterSessionError(t, registry, db, "DeadlineExceeded", "transport_error")
}

func TestTopicWriterIgnoresSecondaryDeadlineAfterSuccessfulInit(t *testing.T) {
	t.Parallel()

	ctx := t.Context()
	var firstRead atomic.Bool
	expired := make(chan struct{})
	unblock := make(chan struct{})
	defer close(unblock)
	db, registry := openTopicWriterMetricsOnSecondaryChannel(t, &topicWriterTestServer{},
		[]ydb.Option{ydb.WithTraceDriver(trace.Driver{
			OnConnStreamFinish: func(info trace.DriverConnStreamFinishInfo) {
				if grpcStatus.Code(info.Error) == grpcCodes.DeadlineExceeded {
					close(expired)
				}
			},
			OnConnStreamRecvMsg: func(trace.DriverConnStreamRecvMsgStartInfo) func(trace.DriverConnStreamRecvMsgDoneInfo) {
				if firstRead.Swap(true) {
					<-unblock
				}

				return nil
			},
		})},
		topicWriterGRPCTimeout("0.5s"),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1), topicoptions.WithWriterWaitServerAck(true))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	require.NoError(t, writer.WaitInit(ctx))

	xtest.WaitChannelClosed(t, expired)
	require.ErrorIs(t, writer.Write(ctx, topicwriter.Message{Data: strings.NewReader("message")}), io.EOF)
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

type topicInitDeadlineWithTrailers struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*topicInitDeadlineWithTrailers) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	stream.SetTrailer(metadata.Pairs("rejected", "yes"))

	return grpcStatus.FromContextError(context.DeadlineExceeded).Err()
}

type blockedTopicInitServer struct {
	topicWriterTestServer

	received chan<- struct{}
	release  <-chan struct{}
}

func (s *blockedTopicInitServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	close(s.received)
	<-s.release

	return nil
}

func openTopicWriterMetricsOnSecondaryChannel(
	t *testing.T, server Ydb_Topic_V1.TopicServiceServer, driverOptions []ydb.Option, opts ...grpc.DialOption,
) (*ydb.Driver, *recordingRegistry) {
	t.Helper()
	var secondary *grpc.ClientConn
	driverOptions = append(driverOptions, ydb.With(config.WithGrpcOptions(
		grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method == Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				cc = secondary
			}

			stream, err := streamer(ctx, desc, cc, method, opts...)
			if err != nil || method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return stream, err
			}

			return topicStreamWithContext{ClientStream: stream, ctx: ctx}, nil
		}),
		grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method == Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				cc = secondary
			}

			return invoke(ctx, method, req, reply, cc, opts...)
		}),
	)))
	db, registry := openTopicWriterMetrics(t.Context(), t, server, driverOptions...)
	var err error
	secondary, err = grpc.NewClient(db.Endpoint(), append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = secondary.Close() })

	// Establish the transport before the timeout starts running on a topic method.
	_, err = Ydb_Discovery_V1.NewDiscoveryServiceClient(secondary).ListEndpoints(
		t.Context(), &Ydb_Discovery.ListEndpointsRequest{Database: db.Name()},
	)
	require.NoError(t, err)

	return db, registry
}
