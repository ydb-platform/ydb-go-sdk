package xerrors

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"

	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
)

func TestIsTransportError(t *testing.T) {
	for _, tt := range []struct {
		name  string
		err   error
		codes []grpcCodes.Code
		match bool
	}{
		// check only transport error with any grpc status code
		{
			name:  xtest.CurrentFileLine(),
			err:   grpcStatus.Error(grpcCodes.Canceled, ""),
			match: true,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   &transportError{status: grpcStatus.New(grpcCodes.Canceled, "")},
			match: true,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   fmt.Errorf("wrapped: %w", &transportError{status: grpcStatus.New(grpcCodes.Canceled, "")}),
			match: true,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   fmt.Errorf("wrapped: %w", grpcStatus.Error(grpcCodes.Canceled, "")),
			match: true,
		},
		{
			name: xtest.CurrentFileLine(),
			err: Join(
				fmt.Errorf("test"),
				grpcStatus.Error(grpcCodes.Canceled, ""),
				Retryable(fmt.Errorf("test")),
			),
			match: true,
		},
		// match grpc status code
		{
			name:  xtest.CurrentFileLine(),
			err:   grpcStatus.Error(grpcCodes.Canceled, ""),
			codes: []grpcCodes.Code{grpcCodes.Canceled},
			match: true,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   &transportError{status: grpcStatus.New(grpcCodes.Canceled, "")},
			codes: []grpcCodes.Code{grpcCodes.Canceled},
			match: true,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   fmt.Errorf("wrapped: %w", &transportError{status: grpcStatus.New(grpcCodes.Canceled, "")}),
			codes: []grpcCodes.Code{grpcCodes.Canceled},
			match: true,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   fmt.Errorf("wrapped: %w", grpcStatus.Error(grpcCodes.Canceled, "")),
			codes: []grpcCodes.Code{grpcCodes.Canceled},
			match: true,
		},
		{
			name: xtest.CurrentFileLine(),
			err: Join(
				fmt.Errorf("test"),
				grpcStatus.Error(grpcCodes.Canceled, ""),
				Retryable(fmt.Errorf("test")),
			),
			codes: []grpcCodes.Code{grpcCodes.Canceled},
			match: true,
		},
		// no match grpc status code
		{
			name:  xtest.CurrentFileLine(),
			err:   grpcStatus.Error(grpcCodes.Canceled, ""),
			codes: []grpcCodes.Code{grpcCodes.Aborted},
			match: false,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   &transportError{status: grpcStatus.New(grpcCodes.Canceled, "")},
			codes: []grpcCodes.Code{grpcCodes.Aborted},
			match: false,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   fmt.Errorf("wrapped: %w", &transportError{status: grpcStatus.New(grpcCodes.Canceled, "")}),
			codes: []grpcCodes.Code{grpcCodes.Aborted},
			match: false,
		},
		{
			name:  xtest.CurrentFileLine(),
			err:   fmt.Errorf("wrapped: %w", grpcStatus.Error(grpcCodes.Canceled, "")),
			codes: []grpcCodes.Code{grpcCodes.Aborted},
			match: false,
		},
		{
			name: xtest.CurrentFileLine(),
			err: Join(
				fmt.Errorf("test"),
				grpcStatus.Error(grpcCodes.Canceled, ""),
				Retryable(fmt.Errorf("test")),
			),
			codes: []grpcCodes.Code{grpcCodes.Aborted},
			match: false,
		},
	} {
		t.Run(tt.name, func(t *testing.T) {
			require.Equal(t, tt.match, IsTransportError(tt.err, tt.codes...))
		})
	}
}

func TestIsNonRetryableTransportError(t *testing.T) {
	for _, tt := range []struct {
		code    grpcCodes.Code
		message string
		want    bool
	}{
		{grpcCodes.ResourceExhausted, "grpc: message after decompression larger than max (200 vs. 100)", true},
		{grpcCodes.ResourceExhausted, "grpc: received message after decompression larger than max 100", true},
		{grpcCodes.ResourceExhausted, "grpc: message too large (4294967296 bytes)", true},
		{grpcCodes.ResourceExhausted, "SERVER: Received message larger than max (200 vs. 100)", true},
		{grpcCodes.ResourceExhausted, "SERVER: Sent message larger than max (200 vs. 100)", true},
		{grpcCodes.ResourceExhausted, "received initial metadata size exceeds soft limit", false},
		{grpcCodes.ResourceExhausted, "received metadata size exceeds hard limit", false},
		{grpcCodes.ResourceExhausted, "node overloaded", false},
		{grpcCodes.OutOfRange, "permanent failure", true},
		{grpcCodes.InvalidArgument, "invalid argument", true},
		{grpcCodes.PermissionDenied, "permission denied", true},
		{grpcCodes.Unimplemented, "unimplemented", true},
		{grpcCodes.Unavailable, "unavailable", false},
		{grpcCodes.Aborted, "aborted", false},
		{grpcCodes.Canceled, "canceled", false},
		{grpcCodes.DeadlineExceeded, "deadline exceeded", false},
		{grpcCodes.Internal, "internal", false},
	} {
		err := grpcStatus.Error(tt.code, tt.message)
		require.Equal(t, tt.want, IsNonRetryableTransportError(err), tt.message)
		require.Equal(t, tt.want, IsNonRetryableTransportError(WithStackTrace(Transport(err))), tt.message)
	}
	require.False(t, IsNonRetryableTransportError(nil))
}

func TestGrpcError(t *testing.T) {
	for _, err := range []error{
		WithStackTrace(grpcStatus.Error(grpcCodes.Aborted, "")),
		WithStackTrace(WithStackTrace(grpcStatus.Error(grpcCodes.Aborted, ""))),
		WithStackTrace(WithStackTrace(WithStackTrace(grpcStatus.Error(grpcCodes.Aborted, "")))),
		WithStackTrace(Transport(grpcStatus.Error(grpcCodes.Aborted, ""))),
		WithStackTrace(Transport(WithStackTrace(grpcStatus.Error(grpcCodes.Aborted, "")))),
		WithStackTrace(Transport(WithStackTrace(WithStackTrace(grpcStatus.Error(grpcCodes.Aborted, ""))))),
	} {
		t.Run(err.Error(), func(t *testing.T) {
			require.True(t, IsTransportError(err))
			s, has := grpcStatus.FromError(err)
			require.True(t, has)
			require.NotNil(t, s)
		})
	}
}

func TestTransportErrorString(t *testing.T) {
	for _, tt := range []struct {
		err  error
		text string
	}{
		{
			err:  Transport(grpcStatus.Error(grpcCodes.FailedPrecondition, "")),
			text: "transport/FailedPrecondition (code = 9, source error = \"rpc error: code = FailedPrecondition desc = \")",
		},
		{
			err:  Transport(grpcStatus.Error(grpcCodes.Unavailable, ""), WithAddress("localhost:2135")),
			text: "transport/Unavailable (code = 14, source error = \"rpc error: code = Unavailable desc = \", address: \"localhost:2135\")", //nolint:lll
		},
	} {
		t.Run("", func(t *testing.T) {
			require.Equal(t, tt.text, tt.err.Error())
		})
	}
}

func TestTransportErrorName(t *testing.T) {
	for _, tt := range []struct {
		err  error
		name string
	}{
		{
			err:  nil,
			name: "",
		},
		{
			err:  grpcStatus.Error(grpcCodes.Aborted, ""),
			name: "transport/Aborted",
		},
		{
			err:  TransportError(grpcStatus.Error(grpcCodes.Aborted, "")),
			name: "transport/Aborted",
		},
		{
			err:  WithStackTrace(grpcStatus.Error(grpcCodes.Aborted, "")),
			name: "transport/Aborted",
		},
		{
			err:  WithStackTrace(TransportError(grpcStatus.Error(grpcCodes.Aborted, ""))),
			name: "transport/Aborted",
		},
	} {
		t.Run("", func(t *testing.T) {
			if tt.err == nil {
				require.Nil(t, TransportError(tt.err)) //nolint:testifylint
			} else {
				require.Equal(t, tt.name, TransportError(tt.err).Name())
			}
		})
	}
}
