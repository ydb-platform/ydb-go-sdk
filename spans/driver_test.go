package spans

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"google.golang.org/grpc/metadata"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func BenchmarkTraceparent(b *testing.B) {
	b.ReportAllocs()
	parent := &idSpan{traceID: "8e3790822789a6917883e08d0eeb783e", spanID: "729d847ca290963e"}
	for b.Loop() {
		tp, ok := traceparent(parent)
		require.True(b, ok)
		require.Equal(b, "00-8e3790822789a6917883e08d0eeb783e-729d847ca290963e-01", tp)
	}
}

func TestTraceparent(t *testing.T) {
	const (
		traceID = "8e3790822789a6917883e08d0eeb783e"
		spanID  = "729d847ca290963e"
	)
	for _, tt := range []struct {
		name   string
		parent Span
		want   string
		wantOk bool
	}{
		{
			name:   "sampled",
			parent: &sampledIDSpan{idSpan: idSpan{traceID: traceID, spanID: spanID}, sampled: true},
			want:   "00-" + traceID + "-" + spanID + "-01",
			wantOk: true,
		},
		{
			name:   "not sampled",
			parent: &sampledIDSpan{idSpan: idSpan{traceID: traceID, spanID: spanID}, sampled: false},
			want:   "00-" + traceID + "-" + spanID + "-00",
			wantOk: true,
		},
		{
			name:   "without IsSampled",
			parent: &idSpan{traceID: traceID, spanID: spanID},
			want:   "00-" + traceID + "-" + spanID + "-01",
			wantOk: true,
		},
		{
			name:   "invalid span ID",
			parent: &idSpan{traceID: traceID, spanID: spanID, invalidID: true},
		},
		{
			name:   "invalid trace ID",
			parent: &idSpan{traceID: traceID, spanID: spanID, invalidTraceID: true},
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			got, ok := traceparent(tt.parent)
			require.Equal(t, tt.wantOk, ok)
			require.Equal(t, tt.want, got)
		})
	}
}

func TestDriverTraceparentSampledFlag(t *testing.T) {
	const (
		traceID = "8e3790822789a6917883e08d0eeb783e"
		spanID  = "729d847ca290963e"
	)
	for _, tt := range []struct {
		name   string
		parent Span
		want   []string
	}{
		{
			name:   "sampled",
			parent: &sampledIDSpan{idSpan: idSpan{traceID: traceID, spanID: spanID}, sampled: true},
			want:   []string{"00-" + traceID + "-" + spanID + "-01"},
		},
		{
			name:   "not sampled",
			parent: &sampledIDSpan{idSpan: idSpan{traceID: traceID, spanID: spanID}, sampled: false},
			want:   []string{"00-" + traceID + "-" + spanID + "-00"},
		},
		{
			name:   "Span without IsSampled",
			parent: &idSpan{traceID: traceID, spanID: spanID},
			want:   []string{"00-" + traceID + "-" + spanID + "-01"},
		},
		{
			name:   "Span with invalid ID",
			parent: &idSpan{traceID: traceID, spanID: spanID, invalidID: true},
			want:   nil,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			adapter := &spanAdapter{span: tt.parent}

			t.Run("Invoke", func(t *testing.T) {
				ctx := t.Context()
				driver(adapter).OnConnInvoke(trace.DriverConnInvokeStartInfo{Context: &ctx, Endpoint: fakeEndpoint{}})(
					trace.DriverConnInvokeDoneInfo{},
				)
				md, _ := metadata.FromOutgoingContext(ctx)
				require.Equal(t, tt.want, md.Get("traceparent"))
			})

			t.Run("NewStream", func(t *testing.T) {
				ctx := t.Context()
				driver(adapter).OnConnNewStream(trace.DriverConnNewStreamStartInfo{Context: &ctx, Endpoint: fakeEndpoint{}})(
					trace.DriverConnNewStreamDoneInfo{},
				)
				md, _ := metadata.FromOutgoingContext(ctx)
				require.Equal(t, tt.want, md.Get("traceparent"))
			})
		})
	}
}

func TestDriverRPCTracing(t *testing.T) {
	adapter := &rpcAdapter{}
	d := driver(adapter)
	ctx := t.Context()
	d.OnConnInvoke(trace.DriverConnInvokeStartInfo{Context: &ctx, Endpoint: fakeEndpoint{}})(
		trace.DriverConnInvokeDoneInfo{Issues: []trace.Issue{&Ydb_Issue.IssueMessage{Message: "warning"}}},
	)
	require.Contains(t, adapter.parent.logs, "conn.Invoke issues")
	require.Equal(t, int64(42), adapter.parent.attr(AttrYDBNodeID))

	adapter = &rpcAdapter{}
	outer := &recordedSpan{}
	ctx = withClientSpan(t.Context(), outer)
	node := endpoint.New("node", endpoint.WithID(7))
	done := driver(adapter).OnConnNewStream(trace.DriverConnNewStreamStartInfo{Context: &ctx, Endpoint: node})
	done(trace.DriverConnNewStreamDoneInfo{})
	for _, span := range []*recordedSpan{outer, &adapter.parent} {
		require.Equal(t, "node", span.attr(AttrNetworkPeerAddress))
		require.Equal(t, int64(7), span.attr(AttrYDBNodeID))
	}
}

type rpcAdapter struct {
	recordingAdapter

	parent recordedSpan
}

func (a *rpcAdapter) SpanFromContext(context.Context) Span { return &a.parent }

type spanAdapter struct {
	recordingAdapter

	span Span
}

func (a *spanAdapter) SpanFromContext(context.Context) Span { return a.span }

type idSpan struct {
	recordedSpan

	traceID        string
	spanID         string
	invalidID      bool
	invalidTraceID bool
}

func (s *idSpan) ID() (string, bool)      { return s.spanID, !s.invalidID }
func (s *idSpan) TraceID() (string, bool) { return s.traceID, !s.invalidTraceID }

type sampledIDSpan struct {
	idSpan

	sampled bool
}

func (s *sampledIDSpan) IsSampled() bool { return s.sampled }
