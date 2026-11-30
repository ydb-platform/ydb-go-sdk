package topicreadercommon

import (
	"sync"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/grpcwrapper/rawtopic/rawtopicreader"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xsync"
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
	creditBalance *StreamGauge
}

func NewSyncedStream(stream RawTopicReaderStream, receivedBytes func(int), creditBalance *StreamGauge) *SyncedStream {
	return &SyncedStream{
		stream:        stream,
		receivedBytes: receivedBytes,
		creditBalance: creditBalance,
	}
}

func (s *SyncedStream) Recv() (rawtopicreader.ServerMessage, error) {
	msg, err := s.stream.Recv()
	if err == nil && (s.receivedBytes != nil || s.creditBalance != nil) {
		if response, ok := msg.(*rawtopicreader.ReadResponse); ok && response.BytesSize > 0 {
			s.creditBalance.Add(-int64(response.BytesSize))
			if s.receivedBytes != nil {
				s.receivedBytes(response.BytesSize)
			}
		}
	}

	return msg, err
}

func (s *SyncedStream) Send(msg rawtopicreader.ClientMessage) error {
	err := xsync.WithLock(&s.m, func() error { return s.stream.Send(msg) })
	if err == nil && s.creditBalance != nil {
		if request, ok := msg.(*rawtopicreader.ReadRequest); ok && request.BytesSize > 0 {
			s.creditBalance.Add(int64(request.BytesSize))
		}
	}

	return err
}

func (s *SyncedStream) CloseSend() error {
	s.m.Lock()
	defer s.m.Unlock()

	return s.stream.CloseSend()
}
