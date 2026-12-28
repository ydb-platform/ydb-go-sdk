package topicreadercommon

import (
	"errors"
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
	stream := NewSyncedStream(raw, tracer, trace.TopicReaderInfo{}, nil)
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

func TestReadCreditTracksSuccessfulTrafficPerStream(t *testing.T) {
	raw := rawtopicreadermock.NewMockTopicReaderStreamInterface(gomock.NewController(t))
	var balance int64
	var oldValue, nextValue int64
	oldGauge := NewStreamGauge(func(value int64) { balance += value - oldValue; oldValue = value })
	nextGauge := NewStreamGauge(func(value int64) { balance += value - nextValue; nextValue = value })
	old := NewSyncedStream(raw, nil, trace.TopicReaderInfo{}, oldGauge)
	next := NewSyncedStream(raw, nil, trace.TopicReaderInfo{}, nextGauge)
	send := func(stream *SyncedStream, msg rawtopicreader.ClientMessage, err error) {
		t.Helper()
		raw.EXPECT().Send(msg).Return(err)
		require.ErrorIs(t, stream.Send(msg), err)
	}
	recv := func(msg rawtopicreader.ServerMessage, err error) {
		t.Helper()
		raw.EXPECT().Recv().Return(msg, err)
		_, gotErr := old.Recv()
		require.ErrorIs(t, gotErr, err)
	}
	failed := errors.New("I/O failed")
	send(old, &rawtopicreader.ReadRequest{BytesSize: 10}, failed)
	send(old, &rawtopicreader.UpdateTokenRequest{}, nil)
	send(old, &rawtopicreader.ReadRequest{BytesSize: -2}, nil)
	recv(&rawtopicreader.ReadResponse{BytesSize: 20}, failed)
	recv(&rawtopicreader.ReadResponse{BytesSize: -3}, nil)
	recv(&rawtopicreader.InitResponse{}, nil)
	require.Zero(t, balance)

	send(old, &rawtopicreader.ReadRequest{BytesSize: 8}, nil)
	recv(&rawtopicreader.ReadResponse{BytesSize: 13}, nil)
	require.EqualValues(t, -5, balance)
	send(next, &rawtopicreader.ReadRequest{BytesSize: 11}, nil)
	oldGauge.Close()
	recv(&rawtopicreader.ReadResponse{BytesSize: 4}, nil)
	send(old, &rawtopicreader.ReadRequest{BytesSize: 99}, nil)
	oldGauge.Close()
	require.EqualValues(t, 11, balance)
	nextGauge.Close()
	require.Zero(t, balance)
}
