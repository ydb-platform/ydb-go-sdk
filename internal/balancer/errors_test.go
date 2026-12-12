package balancer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	userBalancers "github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/mock"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestIsBadConn(t *testing.T) {
	ctx := xtest.Context(t)

	for i, tt := range []struct {
		err           error
		goodConnCodes []grpcCodes.Code
		badConn       bool
	}{
		{
			err:     fmt.Errorf("test"),
			badConn: false,
		},
		{
			err:     xerrors.Operation(),
			badConn: false,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.ResourceExhausted, "")),
			badConn: true,
		},
		{
			err:     grpcStatus.Error(grpcCodes.ResourceExhausted, "node overloaded"),
			badConn: true,
		},
		{
			err:           grpcStatus.Error(grpcCodes.ResourceExhausted, "node overloaded"),
			goodConnCodes: []grpcCodes.Code{grpcCodes.ResourceExhausted},
			badConn:       false,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.OK, "")),
			badConn: false,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Canceled, "")),
			badConn: false,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unknown, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.InvalidArgument, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.DeadlineExceeded, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.NotFound, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.AlreadyExists, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.PermissionDenied, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.FailedPrecondition, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Aborted, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.OutOfRange, "")),
			badConn: false,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unimplemented, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Internal, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.DataLoss, "")),
			badConn: true,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unauthenticated, "")),
			badConn: true,
		},
		{
			err: xerrors.Transport(grpcStatus.Error(grpcCodes.Unauthenticated, "")),
			goodConnCodes: []grpcCodes.Code{
				grpcCodes.Unauthenticated,
			},
			badConn: false,
		},
	} {
		t.Run(fmt.Sprintf("%d. %v", i, tt.err), func(t *testing.T) {
			require.Equal(t, tt.badConn, isBadConn(ctx, tt.err, tt.goodConnCodes...))
			require.Equal(t, tt.badConn, isBadConn(ctx, xerrors.WithStackTrace(tt.err), tt.goodConnCodes...))
			require.Equal(t, tt.badConn, isBadConn(ctx, xerrors.Retryable(tt.err), tt.goodConnCodes...))
		})
	}
}

func TestMessageSizeErrorsKeepEndpoint(t *testing.T) {
	for _, msg := range []string{
		"trying to send message larger than max (200 vs. 100)",
		"received message larger than max (200 vs. 100)",
		"grpc: message after decompression larger than max (200 vs. 100)",
		"grpc: received message after decompression larger than max 100",
		"grpc: message too large (4294967296 bytes)",
	} {
		err := grpcStatus.Error(grpcCodes.ResourceExhausted, msg)
		require.False(t, isBadConn(t.Context(), err), msg)
		require.False(t, isBadConn(t.Context(), xerrors.Retryable(xerrors.Transport(err))), msg)
	}
}

func TestServerMessageSizeErrorsKeepEndpoint(t *testing.T) {
	for _, tt := range []struct {
		message string
		errType xerrors.Type
	}{
		{"SERVER: Received message larger than max (200 vs. 100)", xerrors.TypeNonRetryable},
		{"SERVER: Sent message larger than max (200 vs. 100)", xerrors.TypeNonRetryable},
		{"received metadata size exceeds soft limit (9800 vs. 8192);  x-test:9500B", xerrors.TypeRetryable},
		{"received metadata size exceeds hard limit (20000 vs. 16384)", xerrors.TypeRetryable},
		{"received metadata size exceeds hard limit (key length 20000 vs. 16384)", xerrors.TypeRetryable},
		{"received metadata size exceeds hard limit (value length 20000 vs. 16384)", xerrors.TypeRetryable},
	} {
		t.Run(tt.message, func(t *testing.T) {
			b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
				_ context.Context, method string, _, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
			) error {
				if method == "/test/oversized" {
					return grpcStatus.Error(grpcCodes.ResourceExhausted, tt.message)
				}

				return nil
			}))
			ctx := endpoint.WithNodeID(t.Context(), 1, endpoint.WithFallback(false))

			err := b.Invoke(ctx, "/test/oversized", nil, nil)
			require.True(t, xerrors.IsTransportError(err, grpcCodes.ResourceExhausted), "%v", err)
			require.Equal(t, tt.errType, xerrors.TransportError(err).Type())
			selected, err := b.nextConn(endpoint.WithNodeID(t.Context(), 1))
			require.NoError(t, err)
			require.EqualValues(t, 1, selected.NodeID())
			require.NoError(t, b.Invoke(ctx, "/test/valid", nil, nil))
		})
	}
}

func TestResourceExhaustedRoutesNextRPCToSpare(t *testing.T) {
	ctx := t.Context()
	const spare = "node3:2135"
	p := userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 2)
	b := newTestBalancer(t, config.New(config.WithBalancer(p), config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
		_ context.Context, _ string, _, _ any, cc *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
	) error {
		if strings.HasSuffix(cc.Target(), spare) {
			return nil
		}

		return grpcStatus.Error(grpcCodes.ResourceExhausted, "node overloaded")
	}))))
	b.shuffle = noShuffle
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New("node1:2135", endpoint.WithID(1)),
		endpoint.New("node2:2135", endpoint.WithID(2)),
		endpoint.New(spare, endpoint.WithID(3)),
	}, ""))
	b.connections().intN = func(int) int { return 0 }

	for range 2 {
		err := b.Invoke(ctx, "/test", nil, nil)
		require.True(t, xerrors.IsTransportError(err, grpcCodes.ResourceExhausted), "%v", err)
	}
	require.NoError(t, b.Invoke(ctx, "/test", nil, nil))
}

func TestStrictNodeIDStreamCanRetryOverloadedOwner(t *testing.T) {
	const owner = "node1:2135"
	const spare = "node2:2135"
	ctx := t.Context()
	preferred := endpoint.WithNodeID(ctx, 1)
	required := endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false))
	controller := gomock.NewController(t)
	var inner *mock.MockClientStream
	var target string
	b := newRPCBalancer(t, grpc.WithStreamInterceptor(func(
		_ context.Context, _ *grpc.StreamDesc, cc *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		target = cc.Target()

		return inner, nil
	}))
	desc := &grpc.StreamDesc{ServerStreams: true, ClientStreams: true}
	openStream := func(ctx context.Context, address string) (grpc.ClientStream, *mock.MockClientStream) {
		t.Helper()
		inner = mock.NewMockClientStream(controller)
		stream, err := b.NewStream(ctx, desc, "/test")
		require.NoError(t, err)
		require.True(t, strings.HasSuffix(target, address), "selected %s, want %s", target, address)

		return stream, inner
	}
	failStream := func(stream grpc.ClientStream, inner *mock.MockClientStream, code grpcCodes.Code) {
		t.Helper()
		inner.EXPECT().RecvMsg(nil).Return(grpcStatus.Error(code, "test"))
		inner.EXPECT().Trailer().Return(nil)
		err := stream.RecvMsg(nil)
		require.True(t, xerrors.IsTransportError(err, code), "%v", err)
	}

	failed, failedInner := openStream(required, owner)
	late, lateInner := openStream(required, owner)
	failStream(failed, failedInner, grpcCodes.ResourceExhausted)

	openStream(ctx, spare)
	openStream(preferred, spare)

	reopened, reopenedInner := openStream(required, owner)
	reopenedInner.EXPECT().RecvMsg(nil).Return(nil)
	require.NoError(t, reopened.RecvMsg(nil))

	failStream(reopened, reopenedInner, grpcCodes.Unavailable)
	_, err := b.NewStream(required, desc, "/test")
	require.ErrorIs(t, err, ErrNoEndpoints)
	failStream(late, lateInner, grpcCodes.ResourceExhausted)
	_, err = b.NewStream(required, desc, "/test")
	require.ErrorIs(t, err, ErrNoEndpoints)

	b.clearBans(ctx)
	cleared, clearedInner := openStream(required, owner)
	failStream(cleared, clearedInner, grpcCodes.ResourceExhausted)
	require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
		endpoint.New(owner, endpoint.WithID(1)), endpoint.New(spare, endpoint.WithID(2)),
	}, ""))
	openStream(preferred, owner)
}

func TestBanOnOperationError(t *testing.T) {
	ctx := xtest.Context(t)
	// Ban on operation error ABORTED only
	ctx = BanOnOperationError(ctx, Ydb.StatusIds_ABORTED)
	require.False(t, isBadConn(ctx, nil))
	require.False(t, isBadConn(ctx, errors.New("test")))
	require.False(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))),
	))
	require.True(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_ABORTED))),
	))

	// Add OVERLOADED to operation error codes
	ctx = BanOnOperationError(ctx, Ydb.StatusIds_OVERLOADED)
	require.False(t, isBadConn(ctx, nil))
	require.False(t, isBadConn(ctx, errors.New("test")))
	require.True(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))),
	))
	require.True(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_ABORTED))),
	))
}

func TestBanOnContextDeadlineExceeded(t *testing.T) {
	ctx := xtest.Context(t)

	require.False(t, isBadConn(ctx, context.DeadlineExceeded))
	require.False(t, isBadConn(ctx, xerrors.WithStackTrace(context.DeadlineExceeded)))

	ctx = BanOnContextDeadlineExceeded(ctx)
	require.False(t, isBadConn(ctx, context.Canceled))
	require.True(t, isBadConn(ctx, context.DeadlineExceeded))
	require.True(t, isBadConn(ctx, xerrors.WithStackTrace(context.DeadlineExceeded)))
}

func TestBanOnSessionCreate(t *testing.T) {
	ctx := BanOnSessionCreate(xtest.Context(t))

	require.True(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))),
	))
	require.True(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE))),
	))
	require.False(t, isBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_NOT_FOUND))),
	))
	require.True(t, isBadConn(ctx, context.DeadlineExceeded))
	require.False(t, isBadConn(ctx, context.Canceled))
}

func isBadConn(ctx context.Context, err error, goodConnCodes ...grpcCodes.Code) bool {
	return classifyBan(ctx, err, goodConnCodes...) != banNone
}
