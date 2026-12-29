package balancer

import (
	"context"
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestPenaltyForError(t *testing.T) {
	ctx := xtest.Context(t)

	for i, tt := range []struct {
		err         error
		ignoreCodes []grpcCodes.Code
		penalty     penaltyKind
	}{
		{
			err:     fmt.Errorf("test"),
			penalty: noPenalty,
		},
		{
			err:     xerrors.Operation(),
			penalty: noPenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.ResourceExhausted, "")),
			penalty: overloadPenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unavailable, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.OK, "")),
			penalty: noPenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Canceled, "")),
			penalty: noPenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unknown, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.InvalidArgument, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.DeadlineExceeded, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.NotFound, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.AlreadyExists, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.PermissionDenied, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.FailedPrecondition, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Aborted, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.OutOfRange, "")),
			penalty: noPenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unimplemented, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Internal, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.DataLoss, "")),
			penalty: failurePenalty,
		},
		{
			err:     xerrors.Transport(grpcStatus.Error(grpcCodes.Unauthenticated, "")),
			penalty: failurePenalty,
		},
		{
			err: xerrors.Transport(grpcStatus.Error(grpcCodes.Unauthenticated, "")),
			ignoreCodes: []grpcCodes.Code{
				grpcCodes.Unauthenticated,
			},
			penalty: noPenalty,
		},
	} {
		t.Run(fmt.Sprintf("%d. %v", i, tt.err), func(t *testing.T) {
			require.Equal(t, tt.penalty, penaltyForError(ctx, tt.err, tt.ignoreCodes...))
			require.Equal(t, tt.penalty, penaltyForError(ctx, xerrors.WithStackTrace(tt.err), tt.ignoreCodes...))
			require.Equal(t, tt.penalty, penaltyForError(ctx, xerrors.Retryable(tt.err), tt.ignoreCodes...))
		})
	}
}

func TestPenaltyForResourceExhausted(t *testing.T) {
	for _, tt := range []struct {
		message string
		penalty penaltyKind
	}{
		{"node overloaded", overloadPenalty},
		{"grpc: received message larger than max (200 vs. 100)", noPenalty},
		{"grpc: trying to send message larger than max (200 vs. 100)", noPenalty},
		{"grpc: received message after decompression larger than max (200 vs. 100)", noPenalty},
		{"grpc: message too large (200 vs. 100)", noPenalty},
		{"received initial metadata size exceeds soft limit (9800 vs. 8192)", noPenalty},
		{"received initial metadata size exceeds hard limit (20000 vs. 16384)", noPenalty},
		{"received metadata size exceeds soft limit (9800 vs. 8192)", noPenalty},
		{"received metadata size exceeds hard limit (20000 vs. 16384)", noPenalty},
	} {
		t.Run(tt.message, func(t *testing.T) {
			err := grpcStatus.Error(grpcCodes.ResourceExhausted, tt.message)
			require.Equal(t, tt.penalty, penaltyForError(t.Context(), err))
			require.Equal(t, tt.penalty, penaltyForError(t.Context(), xerrors.WithStackTrace(xerrors.Transport(err))))
			require.Equal(t, noPenalty, penaltyForError(t.Context(), err, grpcCodes.ResourceExhausted))
		})
	}
}

func TestSessionPenalties(t *testing.T) {
	ctx := t.Context()
	create := PenalizeOnSessionCreate(ctx)
	implicit := PenalizeOnImplicitQuery(ctx)
	for _, tt := range []struct {
		code    Ydb.StatusIds_StatusCode
		penalty penaltyKind
	}{
		{Ydb.StatusIds_OVERLOADED, overloadPenalty},
		{Ydb.StatusIds_UNAVAILABLE, failurePenalty},
	} {
		err := xerrors.WithStackTrace(xerrors.Operation(xerrors.WithStatusCode(tt.code)))
		require.Equal(t, noPenalty, penaltyForError(ctx, err))
		require.Equal(t, tt.penalty, penaltyForError(create, err))
		require.Equal(t, tt.penalty, penaltyForError(implicit, err))
	}
	for _, ctx := range []context.Context{ctx, create, implicit} {
		require.Equal(t, noPenalty, penaltyForError(ctx, context.Canceled))
		require.Equal(t, noPenalty, penaltyForError(ctx, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_NOT_FOUND))))
	}
	deadline := xerrors.WithStackTrace(context.DeadlineExceeded)
	require.Equal(t, noPenalty, penaltyForError(ctx, deadline))
	require.Equal(t, noPenalty, penaltyForError(implicit, deadline))
	require.Equal(t, failurePenalty, penaltyForError(create, deadline))
}
