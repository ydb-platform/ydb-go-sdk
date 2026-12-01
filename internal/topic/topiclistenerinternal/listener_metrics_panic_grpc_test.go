package topiclistenerinternal_test

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/rekby/fixenv"
	"github.com/rekby/fixenv/sf"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/topic/topicmock"
	"github.com/ydb-platform/ydb-go-sdk/v3/metrics"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topiclistener"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

var errMetricPanic = errors.New("registry counter failed")

func TestTopicListenerMetricPanicReachesPanicCallback(t *testing.T) {
	e := fixenv.New(t)
	panics := make(chan any, 1)
	db, err := ydb.Open(sf.Context(e), topicmock.GrpcMockTopicConnString(e, &deniedTopicServer{}),
		ydb.WithPanicCallback(func(p any) {
			select {
			case panics <- p:
			default:
			}
		}),
		metrics.WithTraces(panickingSessionErrors{}),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = db.Close(context.Background()) })

	listener, err := db.Topic().StartListener("test-consumer", &topiclistener.BaseHandler{},
		topicoptions.ReadTopic("test-topic"),
		topicoptions.WithListenerCheckRetryErrorFunction(
			func(topicoptions.CheckErrorRetryArgs) topicoptions.CheckErrorRetryResult {
				return topicoptions.CheckErrorRetryDecisionStop
			},
		),
	)
	if err == nil {
		t.Cleanup(func() { _ = listener.Close(context.Background()) })
	}
	require.Equal(t, errMetricPanic, xtest.Receive(t, panics, "session error metric panic"))
}

type deniedTopicServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer
}

func (*deniedTopicServer) StreamRead(Ydb_Topic_V1.TopicService_StreamReadServer) error {
	return grpcStatus.Error(grpcCodes.PermissionDenied, "access denied")
}

type panickingSessionErrors struct{}

func (panickingSessionErrors) Details() trace.Details { return trace.TopicListenerStreamEvents }

func (c panickingSessionErrors) WithSystem(string) metrics.Config { return c }

func (panickingSessionErrors) CounterVec(string, ...string) metrics.CounterVec {
	return panickingCounter{}
}

func (panickingSessionErrors) GaugeVec(string, ...string) metrics.GaugeVec { return noopGauge{} }

func (panickingSessionErrors) TimerVec(string, ...string) metrics.TimerVec { return noopTimer{} }

func (panickingSessionErrors) HistogramVec(string, []float64, ...string) metrics.HistogramVec {
	return noopHistogram{}
}

type panickingCounter struct{}

func (c panickingCounter) With(map[string]string) metrics.Counter { return c }

func (panickingCounter) Inc() { panic(errMetricPanic) }

type noopGauge struct{}

func (g noopGauge) With(map[string]string) metrics.Gauge { return g }

func (noopGauge) Add(float64) {}

func (noopGauge) Set(float64) {}

type noopTimer struct{}

func (r noopTimer) With(map[string]string) metrics.Timer { return r }

func (noopTimer) Record(time.Duration) {}

type noopHistogram struct{}

func (h noopHistogram) With(map[string]string) metrics.Histogram { return h }

func (noopHistogram) Record(float64) {}
