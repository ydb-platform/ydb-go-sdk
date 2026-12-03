package topicreadercommon

import (
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
)

type RawTopicReaderStream interface {
	Recv() (rawtopicreader.ServerMessage, error)
	Send(msg rawtopicreader.ClientMessage) error
	CloseSend() error
}

var _ RawTopicReaderStream = &SyncedStream{}

type SyncedStream struct {
	m             sync.Mutex
	stream        RawTopicReaderStream
	receivedBytes func(int)
}

func NewSyncedStream(stream RawTopicReaderStream, receivedBytes func(int)) *SyncedStream {
	return &SyncedStream{
		stream:        stream,
		receivedBytes: receivedBytes,
	}
}

func (s *SyncedStream) Recv() (rawtopicreader.ServerMessage, error) {
	msg, err := s.stream.Recv()
	if s.receivedBytes != nil && err == nil {
		if response, ok := msg.(*rawtopicreader.ReadResponse); ok && response.BytesSize > 0 {
			s.receivedBytes(response.BytesSize)
		}
	}

	return msg, err
}

func (s *SyncedStream) Send(msg rawtopicreader.ClientMessage) error {
	s.m.Lock()
	defer s.m.Unlock()

	return s.stream.Send(msg)
}

func (s *SyncedStream) CloseSend() error {
	s.m.Lock()
	defer s.m.Unlock()

	return s.stream.CloseSend()
}
