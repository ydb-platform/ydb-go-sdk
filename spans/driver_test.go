package spans

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func BenchmarkTraceparent(b *testing.B) {
	b.ReportAllocs()
	for i := 0; i < b.N; i++ {
		require.Equal(b,
			"00-8e3790822789a6917883e08d0eeb783e-729d847ca290963e-01",
			traceparent("8e3790822789a6917883e08d0eeb783e", "729d847ca290963e"),
		)
	}
}

type rpcAdapter struct {
	recordingAdapter

	parent recordedSpan
}

func (a *rpcAdapter) SpanFromContext(context.Context) Span { return &a.parent }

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
