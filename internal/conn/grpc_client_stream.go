package conn

import (
	"context"
	"io"
	"slices"

	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/operation"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

type streamFinishObserverKey struct{}

// WithStreamFinishObserver installs an observer that runs before gRPC finish callbacks on pooled channels.
func WithStreamFinishObserver(ctx context.Context, observe func(error)) context.Context {
	return context.WithValue(ctx, streamFinishObserverKey{}, observe)
}

func observeStreamFinish(
	ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
	streamer grpc.Streamer, opts ...grpc.CallOption,
) (grpc.ClientStream, error) {
	if observe, ok := ctx.Value(streamFinishObserverKey{}).(func(error)); ok {
		// At this point gRPC has merged channel defaults and per-call options.
		opts = slices.Concat([]grpc.CallOption{grpc.OnFinish(observe)}, opts)
	}

	return streamer(ctx, desc, cc, method, opts...)
}

type grpcClientStream struct {
	parentConn *Conn
	stream     grpc.ClientStream
	requestCtx context.Context //nolint:containedctx
	wrapping   bool
	traceID    string
	sentMark   *modificationMark
}

func (s *grpcClientStream) Header() (metadata.MD, error) {
	return s.stream.Header()
}

func (s *grpcClientStream) Trailer() metadata.MD {
	return s.stream.Trailer()
}

func (s *grpcClientStream) Context() context.Context {
	return s.stream.Context()
}

// Endpoint returns the endpoint of the connection used by this stream.
// It implements the optional interface used by topic writer for session logging.
func (s *grpcClientStream) Endpoint() endpoint.Endpoint {
	return s.parentConn.Endpoint()
}

func (s *grpcClientStream) CloseSend() (err error) {
	var (
		ctx    = s.requestCtx
		onDone = gtrace.DriverOnConnStreamCloseSend(s.parentConn.trace, &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*grpcClientStream).CloseSend"),
		)
	)
	defer func() {
		onDone(err)
	}()

	err = s.stream.CloseSend()
	if err != nil {
		if !s.wrapping {
			return err
		}

		return xerrors.WithStackTrace(xerrors.Join(
			s.requestCtx.Err(),
			xerrors.Transport(err,
				xerrors.WithAddress(s.parentConn.Address()),
				xerrors.WithNodeID(s.parentConn.NodeID()),
				xerrors.WithTraceID(s.traceID),
			),
		))
	}

	return nil
}

func (s *grpcClientStream) SendMsg(m any) (err error) {
	var (
		ctx    = s.requestCtx
		onDone = gtrace.DriverOnConnStreamSendMsg(s.parentConn.trace, &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*grpcClientStream).SendMsg"),
		)
	)
	defer func() {
		onDone(err)
	}()

	err = s.stream.SendMsg(m)
	if err != nil {
		if !s.wrapping {
			return err
		}

		if s.sentMark.canRetry() {
			return beforeSendError(err, s.requestCtx.Err(), s.traceID, "SendMsg")
		}

		return xerrors.WithStackTrace(xerrors.Join(
			s.requestCtx.Err(),
			xerrors.Transport(err,
				xerrors.WithAddress(s.parentConn.Address()),
				xerrors.WithNodeID(s.parentConn.NodeID()),
				xerrors.WithTraceID(s.traceID),
			),
		))
	}

	return nil
}

func (s *grpcClientStream) finish(err error) {
	gtrace.DriverOnConnStreamFinish(s.parentConn.trace, s.requestCtx,
		stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*grpcClientStream).finish"), err,
	)
}

func (s *grpcClientStream) RecvMsg(m any) (err error) {
	var (
		ctx    = s.requestCtx
		onDone = gtrace.DriverOnConnStreamRecvMsg(s.parentConn.trace, &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/conn.(*grpcClientStream).RecvMsg"),
		)
	)
	defer func() {
		onDone(err)
	}()

	if err := s.stream.RecvMsg(m); err != nil {
		defer func() {
			meta.CallTrailerCallback(s.requestCtx, s.stream.Trailer())
		}()

		if xerrors.Is(err, io.EOF) {
			return io.EOF
		}

		if !s.wrapping {
			return err
		}

		if s.sentMark.canRetry() {
			return beforeSendError(err, s.requestCtx.Err(), s.traceID, "RecvMsg")
		}

		return xerrors.WithStackTrace(xerrors.Join(
			s.requestCtx.Err(),
			xerrors.Transport(err,
				xerrors.WithAddress(s.parentConn.Address()),
				xerrors.WithNodeID(s.parentConn.NodeID()),
				xerrors.WithTraceID(s.traceID),
			),
		))
	}

	if s.wrapping {
		if operation, ok := m.(operation.Status); ok {
			if status := operation.GetStatus(); status != Ydb.StatusIds_SUCCESS {
				return xerrors.WithStackTrace(xerrors.Operation(
					xerrors.FromOperation(operation),
					xerrors.WithAddress(s.parentConn.Address()),
					xerrors.WithNodeID(s.parentConn.NodeID()),
				))
			}
		}
	}

	return nil
}
