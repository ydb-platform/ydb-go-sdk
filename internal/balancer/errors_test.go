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
			require.Equal(t, tt.badConn, IsBadConn(ctx, tt.err, tt.goodConnCodes...))
			require.Equal(t, tt.badConn, IsBadConn(ctx, xerrors.WithStackTrace(tt.err), tt.goodConnCodes...))
			require.Equal(t, tt.badConn, IsBadConn(ctx, xerrors.Retryable(tt.err), tt.goodConnCodes...))
		})
	}
}

func TestResourceExhaustedEndpointSelection(t *testing.T) {
	for _, tt := range []struct {
		message     string
		errType     xerrors.Type
		ignoreCodes []grpcCodes.Code
		nextNode    uint32
	}{
		{"node overloaded", xerrors.TypeRetryable, nil, 2},
		{"node overloaded", xerrors.TypeRetryable, []grpcCodes.Code{grpcCodes.ResourceExhausted}, 1},
		{"trying to send message larger than max (200 vs. 100)", xerrors.TypeNonRetryable, nil, 1},
		{"received message larger than max (200 vs. 100)", xerrors.TypeNonRetryable, nil, 1},
		{"grpc: message after decompression larger than max (200 vs. 100)", xerrors.TypeNonRetryable, nil, 1},
		{"grpc: received message after decompression larger than max 100", xerrors.TypeNonRetryable, nil, 1},
		{"grpc: message too large (4294967296 bytes)", xerrors.TypeNonRetryable, nil, 1},
		{"SERVER: Received message larger than max (200 vs. 100)", xerrors.TypeNonRetryable, nil, 1},
		{"SERVER: Sent message larger than max (200 vs. 100)", xerrors.TypeNonRetryable, nil, 1},
		{"received metadata size exceeds soft limit (9800 vs. 8192); x-test:9500B", xerrors.TypeRetryable, nil, 1},
		{"received metadata size exceeds hard limit (20000 vs. 16384)", xerrors.TypeRetryable, nil, 1},
		{"received metadata size exceeds hard limit (key length 20000 vs. 16384)", xerrors.TypeRetryable, nil, 1},
		{"received metadata size exceeds hard limit (value length 20000 vs. 16384)", xerrors.TypeRetryable, nil, 1},
	} {
		t.Run(fmt.Sprintf("%s (ignore %v)", tt.message, tt.ignoreCodes), func(t *testing.T) {
			ctx := t.Context()
			var target string
			rpcErr := grpcStatus.Error(grpcCodes.ResourceExhausted, tt.message)
			require.Equal(t, tt.nextNode == 2, IsBadConn(ctx, rpcErr, tt.ignoreCodes...))

			b := newTestBalancer(t, config.New(
				config.WithBalancer(userBalancers.WithMaxConnections(userBalancers.RandomChoice(), 1)),
				config.ExcludeGRPCCodesForPessimization(tt.ignoreCodes...),
				config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
					_ context.Context, _ string, _, _ any, cc *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
				) error {
					target = cc.Target()

					return rpcErr
				})),
			))
			b.shuffle = noShuffle
			require.NoError(t, b.applyDiscoveredEndpoints(ctx, []endpoint.Endpoint{
				endpoint.New("node1:2135", endpoint.WithID(1)),
				endpoint.New("node2:2135", endpoint.WithID(2)),
			}, ""))

			err := b.Invoke(ctx, "/test", nil, nil)
			require.True(t, xerrors.IsTransportError(err, grpcCodes.ResourceExhausted), "%v", err)
			require.Equal(t, tt.errType, xerrors.TransportError(err).Type())
			require.True(t, strings.HasSuffix(target, "node1:2135"), target)

			rpcErr = nil
			require.NoError(t, b.Invoke(ctx, "/test", nil, nil))
			require.True(t, strings.HasSuffix(target, fmt.Sprintf("node%d:2135", tt.nextNode)), target)
		})
	}
}

func TestStrictNodeIDStreamCanRetryOverloadedOwner(t *testing.T) {
	ctx := t.Context()
	required := endpoint.WithNodeID(ctx, 1, endpoint.WithFallback(false))
	controller := gomock.NewController(t)
	var inner *mock.MockClientStream
	b := newRPCBalancer(t, grpc.WithStreamInterceptor(func(
		_ context.Context, _ *grpc.StreamDesc, cc *grpc.ClientConn, _ string, _ grpc.Streamer, _ ...grpc.CallOption,
	) (grpc.ClientStream, error) {
		require.True(t, strings.HasSuffix(cc.Target(), "node1:2135"), "selected %s", cc.Target())
		inner = mock.NewMockClientStream(controller)

		return inner, nil
	}))
	desc := &grpc.StreamDesc{ServerStreams: true}
	openStream := func() (grpc.ClientStream, *mock.MockClientStream) {
		t.Helper()
		stream, err := b.NewStream(required, desc, "/test")
		require.NoError(t, err)

		return stream, inner
	}
	failStream := func(stream grpc.ClientStream, inner *mock.MockClientStream, code grpcCodes.Code) {
		t.Helper()
		inner.EXPECT().RecvMsg(nil).Return(grpcStatus.Error(code, "test"))
		inner.EXPECT().Trailer().Return(nil)
		err := stream.RecvMsg(nil)
		require.True(t, xerrors.IsTransportError(err, code), "%v", err)
	}

	failed, failedInner := openStream()
	late, lateInner := openStream()
	failStream(failed, failedInner, grpcCodes.ResourceExhausted)

	for _, pickCtx := range []context.Context{ctx, endpoint.WithNodeID(ctx, 1)} {
		selected, err := b.nextConn(pickCtx)
		require.NoError(t, err)
		require.EqualValues(t, 2, selected.NodeID())
	}

	retried, retriedInner := openStream()
	retriedInner.EXPECT().RecvMsg(nil).Return(nil)
	require.NoError(t, retried.RecvMsg(nil))
	failStream(retried, retriedInner, grpcCodes.Unavailable)
	_, err := b.NewStream(required, desc, "/test")
	require.ErrorIs(t, err, ErrNoEndpoints)

	failStream(late, lateInner, grpcCodes.ResourceExhausted)
	_, err = b.NewStream(required, desc, "/test")
	require.ErrorIs(t, err, ErrNoEndpoints)
}

func TestBanOnOperationError(t *testing.T) {
	ctx := xtest.Context(t)
	// Ban on operation error ABORTED only
	ctx = BanOnOperationError(ctx, Ydb.StatusIds_ABORTED)
	require.False(t, IsBadConn(ctx, nil))
	require.False(t, IsBadConn(ctx, errors.New("test")))
	require.False(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))),
	))
	require.True(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_ABORTED))),
	))

	// Add OVERLOADED to operation error codes
	ctx = BanOnOperationError(ctx, Ydb.StatusIds_OVERLOADED)
	require.False(t, IsBadConn(ctx, nil))
	require.False(t, IsBadConn(ctx, errors.New("test")))
	require.True(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))),
	))
	require.True(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_ABORTED))),
	))
}

func TestBanOnContextDeadlineExceeded(t *testing.T) {
	ctx := xtest.Context(t)

	require.False(t, IsBadConn(ctx, context.DeadlineExceeded))
	require.False(t, IsBadConn(ctx, xerrors.WithStackTrace(context.DeadlineExceeded)))

	ctx = BanOnContextDeadlineExceeded(ctx)
	require.False(t, IsBadConn(ctx, context.Canceled))
	require.True(t, IsBadConn(ctx, context.DeadlineExceeded))
	require.True(t, IsBadConn(ctx, xerrors.WithStackTrace(context.DeadlineExceeded)))
}

func TestBanOnSessionCreate(t *testing.T) {
	ctx := BanOnSessionCreate(xtest.Context(t))

	require.True(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_OVERLOADED))),
	))
	require.True(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAVAILABLE))),
	))
	require.False(t, IsBadConn(ctx, xerrors.WithStackTrace(
		xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_NOT_FOUND))),
	))
	require.True(t, IsBadConn(ctx, context.DeadlineExceeded))
	require.False(t, IsBadConn(ctx, context.Canceled))
}
