package rawtopicwriter

import (
	"context"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestMatchesWriterRequestKeepsMessageIdentity(t *testing.T) {
	original := &Ydb_Topic.StreamWriteMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamWriteMessage_FromClient_WriteRequest{
			WriteRequest: &Ydb_Topic.StreamWriteMessage_WriteRequest{
				Messages: []*Ydb_Topic.StreamWriteMessage_WriteRequest_MessageData{{
					SeqNo: 1, Data: []byte("event"),
					MetadataItems: []*Ydb_Topic.MetadataItem{{Key: "source", Value: []byte("app")}},
				}},
			},
		},
	}
	forwarded := proto.CloneOf(original)
	message := forwarded.GetWriteRequest().GetMessages()[0]
	message.MetadataItems = append([]*Ydb_Topic.MetadataItem{{
		Key: "trace", Value: []byte("sdk"),
	}}, message.GetMetadataItems()...)
	require.True(t, MatchesWriterRequest(t.Context(), original, forwarded), "metadata was added before the original items")

	message.MetadataItems[1].Value = []byte("another source")
	require.False(t, MatchesWriterRequest(t.Context(), original, forwarded), "original metadata changed")
	message.MetadataItems[1].Value = []byte("app")
	message.Data = []byte("another event")
	require.False(t, MatchesWriterRequest(t.Context(), original, forwarded), "message data changed")
}

func TestStreamWriterSendInitReportsCancellationObservedOnSendFailure(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	writer := StreamWriter{
		Stream: initSendStream{send: func() error {
			cancel()

			return io.EOF
		}},
		Tracer:     &trace.Topic{},
		LogContext: &ctx,
	}

	canceled, err := writer.SendInit(ctx, &InitRequest{Path: "orders"})
	require.True(t, canceled)
	require.ErrorIs(t, err, io.EOF)
}

func TestStreamWriterSendInitKeepsFailureWhenTraceCancelsContext(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	writer := StreamWriter{
		Stream: initSendStream{send: func() error { return io.EOF }},
		Tracer: &trace.Topic{
			OnWriterSentGRPCMessage: func(trace.TopicWriterSentGRPCMessageInfo) { cancel() },
		},
		LogContext: &ctx,
	}

	canceled, err := writer.SendInit(ctx, &InitRequest{Path: "orders"})
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, err, io.EOF)
	require.False(t, canceled)
}

type initSendStream struct {
	GrpcStream

	send func() error
}

func (s initSendStream) Send(*Ydb_Topic.StreamWriteMessage_FromClient) error {
	return s.send()
}
