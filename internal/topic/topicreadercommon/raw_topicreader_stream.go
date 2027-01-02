package topicreadercommon

import (
	"context"
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

type RawTopicReaderStream interface {
	Recv() (rawtopicreader.ServerMessage, error)
	Send(msg rawtopicreader.ClientMessage) error
	CloseSend() error
}

var _ RawTopicReaderStream = &SyncedStream{}

type SyncedStream struct {
	m      sync.Mutex
	stream RawTopicReaderStream
	tracer *trace.Topic
	reader trace.TopicReaderInfo
}

func NewSyncedStream(stream RawTopicReaderStream, tracer *trace.Topic, reader trace.TopicReaderInfo) *SyncedStream {
	return &SyncedStream{
		stream: stream,
		tracer: tracer,
		reader: reader,
	}
}

func (s *SyncedStream) Recv() (rawtopicreader.ServerMessage, error) {
	msg, err := s.stream.Recv()
	if s.tracer.OnReaderReceivedBytes != nil && err == nil {
		if response, ok := msg.(*rawtopicreader.ReadResponse); ok && response.BytesSize > 0 {
			gtrace.TopicOnReaderReceivedBytes(s.tracer, s.reader, response.BytesSize)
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

// CloseWithCancel half-closes the stream before canceling Recv. If Send
// is still in progress, cancel it first so it can release the lock.
func (s *SyncedStream) CloseWithCancel(cancel context.CancelFunc) error {
	if !s.m.TryLock() {
		cancel()

		return s.CloseSend()
	}
	defer s.m.Unlock()
	defer cancel()

	return s.stream.CloseSend()
}
