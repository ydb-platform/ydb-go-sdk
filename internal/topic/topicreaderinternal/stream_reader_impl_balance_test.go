package topicreaderinternal

import (
	"context"
	"testing"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func BenchmarkReaderBalanceWithoutObservers(b *testing.B) {
	reader := topicStreamReaderImpl{cfg: newTopicStreamReaderConfig()}
	reader.cfg.Trace = gtrace.ComposeReader(&trace.Topic{}, &trace.Topic{})
	b.ReportAllocs()
	for b.Loop() {
		reader.reserveLocalBuffer(1)
		reader.releaseLocalBuffer(1)
		reader.changeCreditBalance(1024)
		reader.changeCreditBalance(-1024)
	}
}

func BenchmarkReaderCreditWithObserver(b *testing.B) {
	reader := topicStreamReaderImpl{cfg: newTopicStreamReaderConfig(), ctx: context.Background()}
	reader.cfg.Trace.OnReaderCreditBalanceChanged = func(trace.TopicReaderCreditBalanceChangedInfo) {}
	startTestStreamTrace(&reader)
	defer reader.traceQueue.Close()
	b.ReportAllocs()
	for b.Loop() {
		reader.changeCreditBalance(1)
	}
}

func startTestStreamTrace(r *topicStreamReaderImpl) {
	r.startTrace(topicreadercommon.StreamTrace(r.cfg.Trace, r.cfg.ReaderInfo))
}
