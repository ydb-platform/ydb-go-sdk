package topiclistenerinternal_test

import (
	"bytes"
	"context"
	"runtime/pprof"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topiclistener"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestBlockedCreditObserverAcrossReconnects(t *testing.T) {
	for _, kind := range []string{"listener", "reader"} {
		t.Run(kind, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(t.Context(), 30*time.Second)
			defer cancel()
			server := &failAfterCreditServer{grants: make(chan struct{}), fail: make(chan struct{}), stop: make(chan struct{})}
			release := make(chan struct{})
			unblock := sync.OnceFunc(func() { close(release) })
			defer unblock()
			var inFlight atomic.Int32
			started := make(chan struct{})
			first := sync.OnceFunc(func() { close(started) })
			observe := func(trace.TopicReaderCreditBalanceChangedInfo) {
				inFlight.Add(1)
				defer inFlight.Add(-1)
				first()
				<-release
			}
			db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(fixenv.New(t), server),
				ydb.WithTraceTopic(trace.Topic{OnReaderCreditBalanceChanged: observe, OnListenerCreditBalanceChanged: observe}))
			require.NoError(t, err)
			defer db.Close(context.Background())
			var closeReader func(context.Context) error
			selectors := topicoptions.ReadTopic("topic")
			if kind == "reader" {
				r, err := db.Topic().StartReader("consumer", selectors)
				require.NoError(t, err)
				readDone := make(chan struct{})
				go func() {
					defer close(readDone)
					_, _ = r.ReadMessage(ctx)
				}()
				closeReader = func(ctx context.Context) error {
					select {
					case <-readDone:
						return r.Close(ctx)
					case <-ctx.Done():
						return ctx.Err()
					}
				}
			} else {
				l, err := db.Topic().StartListener("consumer", topiclistener.BaseHandler{}, selectors)
				require.NoError(t, err)
				closeReader = l.Close
			}
			defer func() {
				unblock()
				close(server.stop)
				require.NoError(t, closeReader(ctx))
			}()
			select {
			case <-started:
			case <-ctx.Done():
				t.Fatal("first observer did not start")
			}
			var firstWorkers int
			for i := 0; i <= 20; i++ {
				select {
				case <-server.grants:
				case <-ctx.Done():
					t.Fatalf("stream %d did not grant credit", i)
				}
				if i == 0 {
					firstWorkers = observerWorkers(t)
				}
				if i < 20 {
					server.fail <- struct{}{}
				}
			}
			assert.Equal(t, firstWorkers, observerWorkers(t), "reconnect started additional observer workers")
			require.EqualValues(t, 1, inFlight.Load())
		})
	}
}

func observerWorkers(t *testing.T) int {
	t.Helper()
	var stacks bytes.Buffer
	require.NoError(t, pprof.Lookup("goroutine").WriteTo(&stacks, 2))

	const creator = "\ncreated by github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon."

	return bytes.Count(stacks.Bytes(), []byte(creator))
}

type failAfterCreditServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	grants chan struct{}
	fail   chan struct{}
	stop   chan struct{}
}

func (s *failAfterCreditServer) StreamRead(stream Ydb_Topic_V1.TopicService_StreamReadServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if err := stream.Send(&Ydb_Topic.StreamReadMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamReadMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamReadMessage_InitResponse{SessionId: "session"},
		},
	}); err != nil {
		return err
	}
	req, err := stream.Recv()
	if err != nil {
		return err
	}
	if req.GetReadRequest().GetBytesSize() <= 0 {
		return status.Error(codes.InvalidArgument, "expected credit grant")
	}
	select {
	case s.grants <- struct{}{}:
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
	select {
	case <-s.fail:
		return status.Error(codes.Unavailable, "stream interrupted after credit grant")
	case <-s.stop:
		return status.Error(codes.PermissionDenied, "test finished")
	case <-stream.Context().Done():
		return stream.Context().Err()
	}
}
