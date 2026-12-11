package topic

import (
	"context"
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

func TestIsLocalSessionCancellation(t *testing.T) {
	canceled := xerrors.Transport(grpcStatus.Error(grpcCodes.Canceled, "canceled"))
	deadline := xerrors.Transport(grpcStatus.Error(grpcCodes.DeadlineExceeded, "deadline exceeded"))
	unknown := xerrors.Transport(grpcStatus.Error(grpcCodes.Unknown, "server failure"))
	denied := xerrors.Transport(grpcStatus.Error(grpcCodes.PermissionDenied, "access revoked"))
	unauthorized := xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAUTHORIZED))

	for _, tt := range []struct {
		name  string
		err   error
		local bool
	}{
		{name: "bare cancellation", err: context.Canceled, local: true},
		{name: "wrapped deadline", err: xerrors.Transport(context.DeadlineExceeded), local: true},
		{name: "gRPC local cancellation", err: errors.Join(context.Canceled, canceled), local: true},
		{name: "gRPC local deadline", err: errors.Join(context.DeadlineExceeded, deadline), local: true},
		{name: "server cancellation", err: canceled},
		{name: "server deadline", err: deadline},
		{name: "server deadline with local cancellation", err: errors.Join(context.Canceled, deadline)},
		{name: "server unknown with local cancellation", err: errors.Join(context.Canceled, unknown)},
		{name: "server denied with local cancellation", err: errors.Join(context.Canceled, denied)},
		{name: "YDB unauthorized with local cancellation", err: errors.Join(context.Canceled, unauthorized)},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.local, IsLocalSessionCancellation(tt.err))
		})
	}
}
