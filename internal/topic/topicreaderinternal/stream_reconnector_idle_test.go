//go:build go1.25

package topicreaderinternal

import (
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/require"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicreadercommon"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestTopicReaderReconnectorStartsNewRetryBudgetAfterIdle(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ctx := t.Context()
		controller := gomock.NewController(t)
		first := NewMockbatchedStreamReader(controller)
		replacement := NewMockbatchedStreamReader(controller)
		want := &topicreadercommon.PublicBatch{Messages: []*topicreadercommon.PublicMessage{{}}}
		failure := xerrors.Transport(status.Error(codes.Unavailable, "stream lost after idle period"))
		first.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(nil, failure).AnyTimes()
		first.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil)
		replacement.EXPECT().ReadMessageBatch(ctx, ReadMessageBatchOptions{}).Return(want, nil).AnyTimes()
		replacement.EXPECT().CloseWithError(gomock.Any(), gomock.Any()).Return(nil).AnyTimes()
		connect := readerConnectFuncMock(
			readerConnectFuncAnswer{stream: first},
			readerConnectFuncAnswer{stream: replacement},
		)
		reader := newReaderReconnector(ctx, 1, connect, time.Second,
			topic.RetrySettings{StartTimeout: time.Second}, &trace.Topic{})
		require.NoError(t, reader.WaitInit(ctx))
		synctest.Wait()

		// In the synctest clock the initial session remains idle well beyond its retry budget.
		time.Sleep(time.Minute)
		got, err := reader.ReadMessageBatch(ctx, ReadMessageBatchOptions{})
		require.NoError(t, reader.CloseWithError(ctx, errReaderClosed))
		require.NoError(t, err, "a failure after idle gets a fresh retry budget")
		require.Same(t, want, got)
	})
}
