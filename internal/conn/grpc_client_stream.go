package conn

import (
	"context"
	"io"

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

type grpcClientStream struct {
	parentConn *Conn
	stream     grpc.ClientStream
	requestCtx context.Context //nolint:containedctx
	wrapping   bool
	traceID    string
	sentMark   *modificationMark
	observer   *RPCErrorObservation
}

func (s *grpcClientStream) open(
	ctx context.Context, cc grpc.ClientConnInterface, desc *grpc.StreamDesc, method string, opts ...grpc.CallOption,
) error {
	stream, err := cc.NewStream(ctx, desc, method, opts...)
	if s.observer != nil {
		stream = s.observer.selectStream(ctx, stream, err)
	}
	s.stream = stream

	return err
}

func (s *grpcClientStream) Header() (metadata.MD, error) {
	if s.observer != nil && !s.observer.trackWrappedIO {
		if call := s.observer.selected.Load(); call != nil {
			call.readStarted.Store(true)
		}
	}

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
	var sendFailure *rpcIOFailure
	defer func() {
		if sendFailure != nil {
			s.observer.sendFailure.Store(sendFailure.withWrappedError(err))
		}
		onDone(err)
	}()

	if s.observer != nil {
		sendFailure, err = s.observer.send(s.stream, m)
	} else {
		err = s.stream.SendMsg(m)
	}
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
	var receiveFailure *rpcIOFailure
	defer func() {
		if receiveFailure != nil {
			s.observer.receiveFailure.Store(receiveFailure.withWrappedError(err))
		}
		onDone(err)
	}()

	if s.observer != nil {
		receiveFailure, err = s.observer.receive(s.stream, m)
	} else {
		err = s.stream.RecvMsg(m)
	}
	if err != nil {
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
