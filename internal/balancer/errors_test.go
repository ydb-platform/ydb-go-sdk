package balancer

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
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
			require.Equal(t, tt.badConn, IsBadConn(ctx, tt.err, tt.goodConnCodes...))
			require.Equal(t, tt.badConn, IsBadConn(ctx, xerrors.WithStackTrace(tt.err), tt.goodConnCodes...))
			require.Equal(t, tt.badConn, IsBadConn(ctx, xerrors.Retryable(tt.err), tt.goodConnCodes...))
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
		require.False(t, IsBadConn(t.Context(), err), msg)
		require.False(t, IsBadConn(t.Context(), xerrors.Retryable(xerrors.Transport(err))), msg)
	}
}

func TestServerMessageSizeErrorsKeepEndpoint(t *testing.T) {
	for _, msg := range []string{
		"SERVER: Received message larger than max (200 vs. 100)",
		"SERVER: Sent message larger than max (200 vs. 100)",
	} {
		t.Run(msg, func(t *testing.T) {
			b := newRPCBalancer(t, grpc.WithUnaryInterceptor(func(
				_ context.Context, method string, _, _ any, _ *grpc.ClientConn, _ grpc.UnaryInvoker, _ ...grpc.CallOption,
			) error {
				if method == "/test/oversized" {
					return grpcStatus.Error(grpcCodes.ResourceExhausted, msg)
				}

				return nil
			}))
			ctx := endpoint.WithNodeID(t.Context(), 1, endpoint.WithFallback(false))

			err := b.Invoke(ctx, "/test/oversized", nil, nil)
			require.True(t, xerrors.IsTransportError(err, grpcCodes.ResourceExhausted), "%v", err)
			require.NoError(t, b.Invoke(ctx, "/test/valid", nil, nil))
		})
	}
}

func TestResourceExhaustedRoutesNextRPCToSpare(t *testing.T) {
	ctx := t.Context()
	const spare = "node3:2135"
	b := newTestBalancer(t, config.New(config.WithGrpcOptions(grpc.WithUnaryInterceptor(func(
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
