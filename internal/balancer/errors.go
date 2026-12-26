package balancer

import (
	"context"
	"slices"
	"strings"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

type (
	ctxSessionCreate struct{}
	ctxImplicitQuery struct{}
)

func PenalizeOnSessionCreate(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxSessionCreate{}, true)
}

func PenalizeOnImplicitQuery(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxImplicitQuery{}, true)
}

func penaltyForError(ctx context.Context, err error, ignoreCodes ...grpcCodes.Code) penaltyKind {
	creatingSession := ctx.Value(ctxSessionCreate{}) != nil
	if creatingSession && xerrors.Is(err, context.DeadlineExceeded) {
		return failurePenalty
	}
	if creatingSession || ctx.Value(ctxImplicitQuery{}) != nil {
		if xerrors.IsOperationError(err, Ydb.StatusIds_OVERLOADED) {
			return overloadPenalty
		}
		if xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE) {
			return failurePenalty
		}
	}

	transport := xerrors.TransportError(err)
	if transport == nil {
		return noPenalty
	}
	code := grpcCodes.Code(transport.Code())
	if slices.Contains(ignoreCodes, code) {
		return noPenalty
	}

	switch code {
	case grpcCodes.ResourceExhausted:
		if transport.Type() == xerrors.TypeRetryable &&
			!strings.Contains(grpcStatus.Convert(transport).Message(), "metadata size exceeds ") {
			return overloadPenalty
		}

		return noPenalty
	case grpcCodes.OK, grpcCodes.Canceled, grpcCodes.OutOfRange:
		return noPenalty
	default:
		return failurePenalty
	}
}
