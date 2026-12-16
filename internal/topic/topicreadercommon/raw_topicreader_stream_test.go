package topicreadercommon

import (
	"testing"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreadermock"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestReceivedBytesUsePositiveReadResponseSizes(t *testing.T) {
	raw := rawtopicreadermock.NewMockTopicReaderStreamInterface(gomock.NewController(t))
	var sizes []int
	tracer := &trace.Topic{OnReaderReceivedBytes: func(info trace.TopicReaderReceivedBytesInfo) {
		sizes = append(sizes, info.BytesSize)
	}}
	stream := NewSyncedStream(raw, tracer, trace.TopicReaderInfo{})
	for _, msg := range []rawtopicreader.ServerMessage{
		&rawtopicreader.InitResponse{}, &rawtopicreader.ReadResponse{},
		&rawtopicreader.ReadResponse{BytesSize: -1}, &rawtopicreader.ReadResponse{BytesSize: 123},
	} {
		raw.EXPECT().Recv().Return(msg, nil)
		got, err := stream.Recv()
		require.NoError(t, err)
		require.Same(t, msg, got)
	}
	require.Equal(t, []int{123}, sizes)
}
