package topicmock_test

import (
	"bytes"
	"context"
	"errors"
	"sync"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/tx"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topictypes"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicwriter"
)

func TestStartTransactionalWriterSplitsRequestsByGrpcMaxMessageSize(t *testing.T) {
	const (
		maxMessageSize = 1024 * 1024
		payloadSize    = maxMessageSize * 6 / 10
	)

	e := fixenv.New(t)
	ctx, cancel := context.WithTimeout(sf.Context(e), 5*time.Second)
	defer cancel()

	mock := &topicTxWriteSizeRecorder{}
	db, err := ydb.Open(ctx, topicmock.GrpcMockTopicConnString(e, mock), ydb.WithGrpcMaxMessageSize(maxMessageSize))
	require.NoError(t, err)
	defer func() { _ = db.Close(context.Background()) }()

	writer, err := db.Topic().StartTransactionalWriter(topicTxStub{LazyID: tx.ID("tx-id")}, "test",
		topicoptions.WithWriterCodec(topictypes.CodecRaw),
		topicoptions.WithWriterWaitServerAck(true),
	)
	require.NoError(t, err)

	// two messages fit into the limit one by one, but not together
	payload := bytes.Repeat([]byte{'a'}, payloadSize)
	err = writer.Write(ctx,
		topicwriter.Message{Data: bytes.NewReader(payload)},
		topicwriter.Message{Data: bytes.NewReader(payload)},
	)
	require.NoError(t, err)

	sizes := mock.RequestSizes()
	require.Len(t, sizes, 2)
	for _, size := range sizes {
		require.LessOrEqual(t, size, maxMessageSize)
	}
}

// topicTxStub is a transaction which is never committed.
type topicTxStub struct {
	tx.LazyID
}

func (topicTxStub) UnLazy(context.Context) error { return nil }

func (topicTxStub) SessionID() string { return "session-id" }

func (topicTxStub) NodeID() uint32 { return 1 }

func (topicTxStub) OnBeforeCommit(tx.OnTransactionBeforeCommit) {}

func (topicTxStub) OnCompleted(tx.OnTransactionCompletedFunc) {}

func (topicTxStub) Rollback(context.Context) error { return nil }

// topicTxWriteSizeRecorder acks every write request and remembers its wire size.
type topicTxWriteSizeRecorder struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	mu    sync.Mutex
	sizes []int
}

func (s *topicTxWriteSizeRecorder) RequestSizes() []int {
	s.mu.Lock()
	defer s.mu.Unlock()

	return append([]int(nil), s.sizes...)
}

func (s *topicTxWriteSizeRecorder) StreamWrite(server Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	initMsg, err := server.Recv()
	if err != nil {
		return err
	}
	if initMsg.GetInitRequest() == nil {
		return errors.New("first message must be init message")
	}

	err = server.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
		Status: Ydb.StatusIds_SUCCESS,
		ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_InitResponse{
			InitResponse: &Ydb_Topic.StreamWriteMessage_InitResponse{SessionId: "test"},
		},
	})
	if err != nil {
		return err
	}

	for {
		msg, err := server.Recv()
		if err != nil {
			return err
		}

		req := msg.GetWriteRequest()
		if req == nil {
			continue
		}

		s.mu.Lock()
		s.sizes = append(s.sizes, proto.Size(msg))
		s.mu.Unlock()

		acks := make([]*Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck, 0, len(req.GetMessages()))
		for _, m := range req.GetMessages() {
			acks = append(acks, &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck{
				SeqNo: m.GetSeqNo(),
				MessageWriteStatus: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_WrittenInTx_{
					WrittenInTx: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteAck_WrittenInTx{},
				},
			})
		}

		err = server.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
			Status: Ydb.StatusIds_SUCCESS,
			ServerMessage: &Ydb_Topic.StreamWriteMessage_FromServer_WriteResponse{
				WriteResponse: &Ydb_Topic.StreamWriteMessage_WriteResponse{
					Acks:            acks,
					WriteStatistics: &Ydb_Topic.StreamWriteMessage_WriteResponse_WriteStatistics{},
				},
			},
		})
		if err != nil {
			return err
		}
	}
}
