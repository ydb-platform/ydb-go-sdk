package balancer

import (
	"context"
	"slices"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xslices"
)

// Session-create RPC status codes that indicate the target node should be pessimized.
var sessionCreatePenaltyOperationCodes = []Ydb.StatusIds_StatusCode{
	Ydb.StatusIds_OVERLOADED,
	Ydb.StatusIds_UNAVAILABLE,
}

type (
	ctxPenalizeOnOperationError          struct{}
	ctxPenalizeOnContextDeadlineExceeded struct{}
	operationErrorCodesType              []Ydb.StatusIds_StatusCode
)

func PenalizeOnOperationError(ctx context.Context, codes ...Ydb.StatusIds_StatusCode) context.Context {
	existingCodes, _ := ctx.Value(ctxPenalizeOnOperationError{}).(operationErrorCodesType)

	allCodes := make(operationErrorCodesType, 0, len(existingCodes)+len(codes))
	allCodes = append(allCodes, existingCodes...)
	allCodes = append(allCodes, codes...)
	allCodes = xslices.Uniq(allCodes)

	return context.WithValue(ctx, ctxPenalizeOnOperationError{}, allCodes)
}

// PenalizeOnContextDeadlineExceeded marks ctx so that context.DeadlineExceeded on the RPC
// pessimizes the connection. Intended for driver-level probes (CreateSession, AttachSession),
// not for query execution timeouts on otherwise healthy nodes.
func PenalizeOnContextDeadlineExceeded(ctx context.Context) context.Context {
	return context.WithValue(ctx, ctxPenalizeOnContextDeadlineExceeded{}, true)
}

// PenalizeOnSessionCreate marks ctx for CreateSession/AttachSession RPCs: penalize the connection on
// overload, unavailability, or client-side deadline exceeded.
func PenalizeOnSessionCreate(ctx context.Context) context.Context {
	ctx = PenalizeOnOperationError(ctx, sessionCreatePenaltyOperationCodes...)

	return PenalizeOnContextDeadlineExceeded(ctx)
}

func IsBadConn(ctx context.Context, err error, ignoreCodes ...grpcCodes.Code) bool {
	if transport := xerrors.TransportError(err); transport != nil {
		code := grpcCodes.Code(transport.Code())
		if slices.Contains(ignoreCodes, code) {
			return false
		}
		switch code {
		case grpcCodes.OK, grpcCodes.Canceled, grpcCodes.OutOfRange:
			return false
		case grpcCodes.ResourceExhausted:
			return transport.Type() != xerrors.TypeNonRetryable
		default:
			return true
		}
	}

	operationErrorCodes, _ := ctx.Value(ctxPenalizeOnOperationError{}).(operationErrorCodesType)

	if len(operationErrorCodes) > 0 && xerrors.IsOperationError(err, operationErrorCodes...) {
		return true
	}

	penalizeOnContextDeadlineExceeded, has := ctx.Value(ctxPenalizeOnContextDeadlineExceeded{}).(bool)
	if has && penalizeOnContextDeadlineExceeded && xerrors.Is(err, context.DeadlineExceeded) {
		return true
	}

	return false
}
