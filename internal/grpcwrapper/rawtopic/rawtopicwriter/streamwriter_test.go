package rawtopicwriter

import (
	"context"
	"errors"
	"io"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"

	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestStreamWriterSendInitMarksCancellationObservedOnSendFailure(t *testing.T) {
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

	err := writer.SendInit(ctx, &InitRequest{Path: "orders"})
	var canceled *InitSendCanceledError
	require.ErrorAs(t, err, &canceled)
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

	err := writer.SendInit(ctx, &InitRequest{Path: "orders"})
	require.ErrorIs(t, ctx.Err(), context.Canceled)
	require.ErrorIs(t, err, io.EOF)
	var canceled *InitSendCanceledError
	require.False(t, errors.As(err, &canceled))
}

type initSendStream struct {
	GrpcStream

	send func() error
}

func (s initSendStream) Send(*Ydb_Topic.StreamWriteMessage_FromClient) error {
	return s.send()
}
