package metrics

import (
	"context"
	"errors"
	"io"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/Ydb_Topic_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Issue"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Topic"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	grpcStatus "google.golang.org/grpc/status"
	"google.golang.org/protobuf/proto"

	"github.com/ydb-platform/ydb-go-sdk/v3"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/topic/topicoptions"
)

func TestTopicWriterIgnoresDescribeCancellationAfterSuccessfulRetry(t *testing.T) {
	for _, tc := range []struct {
		name       string
		firstError error
	}{
		{name: "after an unavailable attempt", firstError: grpcStatus.Error(grpcCodes.Unavailable, "retry describe")},
		{name: "after a canceled server attempt", firstError: grpcStatus.FromContextError(context.Canceled).Err()},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTopicWriterIgnoresDescribeCancellationAfterSuccessfulRetry(t, tc.firstError)
		})
	}
}

func TestTopicWriterUsesDescribeRetryErrorWithStaleResponse(t *testing.T) {
	ctx := t.Context()
	server := &writerDescribeStaleResponseServer{}
	var gotStaleResponse atomic.Bool
	var gotRetryCode atomic.Int32
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if err := invoke(ctx, method, req, reply, cc, opts...); err != nil {
				return err
			}
			operation := reply.(*Ydb_Topic.DescribeTopicResponse).GetOperation()
			err := invoke(ctx, method, req, reply, cc, opts...)
			gotRetryCode.Store(int32(grpcStatus.Code(err)))
			gotStaleResponse.Store(operation.GetReady() && operation.GetStatus() == Ydb.StatusIds_UNAVAILABLE &&
				operation == reply.(*Ydb_Topic.DescribeTopicResponse).GetOperation())
			cancel()

			return grpcStatus.FromContextError(ctx.Err()).Err()
		}))),
	)
	waitForCanceledWriterInit(t, db, topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true))
	require.EqualValues(t, 2, server.calls.Load())
	require.EqualValues(t, grpcCodes.PermissionDenied, gotRetryCode.Load())
	require.True(t, gotStaleResponse.Load(), "the reply no longer contains the first operation")
	requireOnlyWriterSessionError(t, registry, db, "PermissionDenied", "transport_error")
}

func TestTopicWriterUsesOnlyConfirmedDescribeOperationUnderEOF(t *testing.T) {
	for _, tc := range []struct {
		name       string
		retry      bool
		replyMode  string
		statusCode string
		errorType  string
	}{
		{name: "returned operation", statusCode: "UNAVAILABLE", errorType: "ydb_error"},
		{name: "moved operation", replyMode: "move", statusCode: "UNAVAILABLE", errorType: "ydb_error"},
		{name: "copied operation", replyMode: "copy", statusCode: "UNAVAILABLE", errorType: "ydb_error"},
		{name: "operation kept in temporary reply", replyMode: "discard", statusCode: "UNAVAILABLE", errorType: "ydb_error"},
		{name: "stale operation after retry", retry: true, statusCode: "Unknown", errorType: "transport_error"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			server := &writerDescribeStaleResponseServer{}
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
					ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
					opts ...grpc.CallOption,
				) error {
					if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
						return invoke(ctx, method, req, reply, cc, opts...)
					}
					out := reply.(*Ydb_Topic.DescribeTopicResponse)
					if tc.replyMode != "" {
						out = &Ydb_Topic.DescribeTopicResponse{}
					}
					if err := invoke(ctx, method, req, out, cc, opts...); err != nil {
						return err
					}
					operation := out.GetOperation()
					if !operation.GetReady() || operation.GetStatus() != Ydb.StatusIds_UNAVAILABLE {
						return nil
					}
					if tc.retry {
						err := invoke(ctx, method, req, &Ydb_Topic.DescribeTopicResponse{}, cc, opts...)
						if grpcStatus.Code(err) != grpcCodes.PermissionDenied {
							return err
						}
					}
					switch tc.replyMode {
					case "move":
						reply.(*Ydb_Topic.DescribeTopicResponse).Operation = operation
					case "copy":
						reply.(*Ydb_Topic.DescribeTopicResponse).Operation = proto.CloneOf(operation)
					}

					return io.EOF
				}))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
			requireOnlyWriterSessionError(t, registry, db, tc.statusCode, tc.errorType)
		})
	}
}

func TestTopicWriterKeepsAgreeingDescribeOperationsUnderEOF(t *testing.T) {
	ctx := t.Context()
	server := &writerDescribeStaleResponseServer{repeatOperation: true}
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
			opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			for range 2 {
				scratch := &Ydb_Topic.DescribeTopicResponse{}
				if err := invoke(ctx, method, req, scratch, cc, opts...); err != nil {
					return err
				}
				if op := scratch.GetOperation(); !op.GetReady() || op.GetStatus() != Ydb.StatusIds_UNAVAILABLE {
					return nil
				}
			}

			return io.EOF
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	require.EqualValues(t, 2, server.calls.Load())
	requireOnlyWriterSessionError(t, registry, db, "UNAVAILABLE", "ydb_error")
}

func TestTopicWriterKeepsDescribeTransportStatusUnderEOF(t *testing.T) {
	for _, tc := range []struct {
		name           string
		temporaryReply bool
		repeat         bool
	}{
		{name: "original reply"},
		{name: "temporary reply", temporaryReply: true},
		{name: "repeated calls with the same status", temporaryReply: true, repeat: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := t.Context()
			db, registry := openTopicWriterMetrics(ctx, t, &deniedDiagnosticDescriptionServer{},
				ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
					ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
					opts ...grpc.CallOption,
				) error {
					if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
						return invoke(ctx, method, req, reply, cc, opts...)
					}
					if tc.temporaryReply {
						reply = &Ydb_Topic.DescribeTopicResponse{}
					}
					err := invoke(ctx, method, req, reply, cc, opts...)
					if tc.repeat && grpcStatus.Code(err) == grpcCodes.Internal {
						err = invoke(ctx, method, req, reply, cc, opts...)
					}
					if grpcStatus.Code(err) == grpcCodes.Internal {
						return io.EOF
					}

					return err
				}))),
			)
			writer, err := db.Topic().StartWriter("orders",
				topicoptions.WithWriterStartTimeout(-1),
				topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
			)
			require.NoError(t, err)
			t.Cleanup(func() { _ = writer.Close(context.Background()) })

			require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
			requireOnlyWriterSessionError(t, registry, db, "Internal", "transport_error")
		})
	}
}

func TestTopicWriterKeepsRetriedDescribeOperationUnderEOF(t *testing.T) {
	ctx := t.Context()
	db, registry := openTopicWriterMetrics(ctx, t, &unauthorizedTopicDescriptionServer{failFirst: true},
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
			opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			if err := retryDescribeTopic(ctx, method, req, reply, cc, invoke, opts...); err != nil {
				return err
			}
			operation := reply.(*Ydb_Topic.DescribeTopicResponse).GetOperation()
			if operation.GetReady() && operation.GetStatus() == Ydb.StatusIds_UNAUTHORIZED {
				return io.EOF
			}

			return nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	requireOnlyWriterSessionError(t, registry, db, "UNAUTHORIZED", "ydb_error")
}

func TestTopicWriterAllowsInterceptorToReuseDescribeOperation(t *testing.T) {
	t.Run("changed copy from temporary reply", func(t *testing.T) {
		testTopicWriterAllowsInterceptorToReuseDescribeOperation(t, true, "Unknown", "transport_error")
	})
	t.Run("copy replacing the original operation", func(t *testing.T) {
		testTopicWriterAllowsInterceptorToReuseDescribeOperation(t, false, "UNAUTHORIZED", "ydb_error")
	})
}

func TestTopicWriterUsesInitStatusFromStreamOpenedDuringReceive(t *testing.T) {
	canceled := grpcStatus.FromContextError(context.Canceled).Err()
	joined := errors.Join(io.EOF, xerrors.Operation(xerrors.WithStatusCode(Ydb.StatusIds_UNAUTHORIZED)))
	unavailable := grpcStatus.Error(grpcCodes.Unavailable, "first stream rejected the writer init")
	for _, tc := range []struct {
		name              string
		useTemporaryReply bool
		returnError       error
		firstError        error
		firstOperation    bool
	}{
		{name: "original reply", returnError: canceled, firstError: unavailable},
		{
			name: "temporary reply reset after copying", useTemporaryReply: true,
			returnError: canceled, firstError: unavailable,
		},
		{name: "original reply under EOF", returnError: io.EOF, firstError: unavailable},
		{name: "temporary reply under EOF", useTemporaryReply: true, returnError: io.EOF, firstError: unavailable},
		{name: "temporary reply and explicit status", useTemporaryReply: true, returnError: joined, firstError: unavailable},
		{name: "original reply under EOF after a clean close", returnError: io.EOF},
		{name: "temporary reply under EOF after a clean close", useTemporaryReply: true, returnError: io.EOF},
		{
			name: "overwritten response with the same status", useTemporaryReply: true,
			returnError: canceled, firstOperation: true,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			testTopicWriterUsesInitStatusFromStreamOpenedDuringReceive(
				t, tc.useTemporaryReply, tc.returnError, tc.firstError, tc.firstOperation,
			)
		})
	}
}

func TestTopicWriterKeepsInitResponseWhenDiagnosticStreamIsCanceled(t *testing.T) {
	for _, initStatus := range []Ydb.StatusIds_StatusCode{Ydb.StatusIds_SUCCESS, Ydb.StatusIds_UNAUTHORIZED} {
		t.Run(initStatus.String(), func(t *testing.T) {
			ctx := t.Context()
			server := &writerDiagnosticInitServer{initStatus: initStatus}
			var gotDiagnosticCode, gotInitStatus atomic.Int32
			db, registry := openTopicWriterMetrics(ctx, t, server,
				ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
					ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
					streamer grpc.Streamer, opts ...grpc.CallOption,
				) (grpc.ClientStream, error) {
					if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
						return streamer(ctx, desc, cc, method, opts...)
					}
					diagnostic, err := streamer(ctx, desc, cc, method, opts...)
					if err != nil {
						return nil, err
					}
					writerCtx, cancel := context.WithCancel(ctx)
					stream, err := streamer(writerCtx, desc, cc, method, opts...)
					if err != nil {
						cancel()

						return nil, err
					}

					return writerInitWithDiagnosticStream{
						cancelAfterWriterInitStream: cancelAfterWriterInitStream{
							ClientStream: stream, cancel: cancel, receivedStatus: &gotInitStatus,
						},
						diagnostic: diagnostic, gotDiagnosticCode: &gotDiagnosticCode,
					}, nil
				}))),
			)
			waitForCanceledWriterInit(t, db)
			require.EqualValues(t, 2, server.calls.Load())
			require.EqualValues(t, grpcCodes.Canceled, gotDiagnosticCode.Load())
			require.EqualValues(t, initStatus, gotInitStatus.Load())
			if initStatus == Ydb.StatusIds_SUCCESS {
				require.Empty(t, registry.series("ydb.topic.writer.session.errors"))

				return
			}
			requireOnlyWriterSessionError(t, registry, db, "UNAUTHORIZED", "ydb_error")
		})
	}
}

func testTopicWriterAllowsInterceptorToReuseDescribeOperation(
	t *testing.T, temporary bool, statusCode, errorType string,
) {
	t.Helper()
	ctx := t.Context()
	reused := make(chan struct{})
	db, registry := openTopicWriterMetrics(ctx, t, &unauthorizedTopicDescriptionServer{failFirst: true},
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoke grpc.UnaryInvoker,
			opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			out := reply.(*Ydb_Topic.DescribeTopicResponse)
			if temporary {
				out = &Ydb_Topic.DescribeTopicResponse{}
			}
			if err := retryDescribeTopic(ctx, method, req, out, cc, invoke, opts...); err != nil {
				return err
			}
			operation := out.GetOperation()
			result := proto.CloneOf(operation)
			if temporary {
				result.Id = "changed by interceptor"
			}
			reply.(*Ydb_Topic.DescribeTopicResponse).Operation = result
			if operation.GetReady() && operation.GetStatus() == Ydb.StatusIds_UNAUTHORIZED {
				go func() {
					operation.Id = "reused"
					close(reused)
				}()

				return io.EOF
			}

			return nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders",
		topicoptions.WithWriterStartTimeout(-1),
		topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true),
	)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })

	require.ErrorIs(t, writer.WaitInit(ctx), io.EOF)
	xtest.WaitChannelClosed(t, reused)
	requireOnlyWriterSessionError(t, registry, db, statusCode, errorType)
}

func testTopicWriterIgnoresDescribeCancellationAfterSuccessfulRetry(t *testing.T, firstError error) {
	t.Helper()
	ctx := t.Context()
	server := &writerDescribeRetrySuccessServer{firstError: firstError}
	var gotReadySuccess atomic.Bool
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			ctx context.Context, method string, req, reply any, cc *grpc.ClientConn,
			invoke grpc.UnaryInvoker, opts ...grpc.CallOption,
		) error {
			if method != Ydb_Topic_V1.TopicService_DescribeTopic_FullMethodName {
				return invoke(ctx, method, req, reply, cc, opts...)
			}
			ctx, cancel := context.WithCancel(ctx)
			defer cancel()
			if err := invoke(ctx, method, req, reply, cc, opts...); grpcStatus.Code(err) != grpcStatus.Code(firstError) {
				return err
			}
			scratch := &Ydb_Topic.DescribeTopicResponse{}
			if err := invoke(ctx, method, req, scratch, cc, opts...); err != nil {
				return err
			}
			proto.Merge(reply.(*Ydb_Topic.DescribeTopicResponse), scratch)
			proto.Reset(scratch)
			operation := reply.(*Ydb_Topic.DescribeTopicResponse).GetOperation()
			gotReadySuccess.Store(operation.GetReady() && operation.GetStatus() == Ydb.StatusIds_SUCCESS)
			cancel()

			return grpcStatus.FromContextError(ctx.Err()).Err()
		}))),
	)
	waitForCanceledWriterInit(t, db, topicoptions.WithWriterPartitionID(0), topicoptions.WithWriterDirectWrite(true))
	require.EqualValues(t, 2, server.calls.Load())
	require.True(t, gotReadySuccess.Load(), "the retry did not return a ready SUCCESS operation")
	require.Empty(t, registry.series("ydb.topic.writer.session.errors"))
}

func testTopicWriterUsesInitStatusFromStreamOpenedDuringReceive(
	t *testing.T, useTemporaryReply bool, returnError, firstError error, firstOperation bool,
) {
	t.Helper()
	ctx := t.Context()
	server := &writerLateInitResponseServer{firstError: firstError, firstOperation: firstOperation}
	var gotFirstCode, gotRetryStatus atomic.Int32
	db, registry := openTopicWriterMetrics(ctx, t, server,
		ydb.With(config.WithGrpcOptions(grpc.WithChainStreamInterceptor(func(
			ctx context.Context, desc *grpc.StreamDesc, cc *grpc.ClientConn, method string,
			streamer grpc.Streamer, opts ...grpc.CallOption,
		) (grpc.ClientStream, error) {
			if method != Ydb_Topic_V1.TopicService_StreamWrite_FullMethodName {
				return streamer(ctx, desc, cc, method, opts...)
			}
			firstCtx, cancelFirst := context.WithCancel(ctx)
			stream, err := streamer(firstCtx, desc, cc, method, opts...)
			if err != nil {
				cancelFirst()

				return nil, err
			}

			return &writerLateRetryStream{
				topicStreamWithContext: topicStreamWithContext{ClientStream: stream, ctx: ctx},
				receivedCode:           &gotFirstCode,
				retryOnOperationError:  firstOperation,
				retry: func(init, reply any) error {
					cancelFirst()
					attemptCtx, cancel := context.WithCancel(ctx)
					defer cancel()
					next, openErr := streamer(attemptCtx, desc, cc, method, opts...)
					if openErr != nil {
						return openErr
					}
					if sendErr := next.SendMsg(init); sendErr != nil {
						return sendErr
					}

					response := reply.(*Ydb_Topic.StreamWriteMessage_FromServer)
					if useTemporaryReply {
						response = &Ydb_Topic.StreamWriteMessage_FromServer{}
					}
					if err := next.RecvMsg(response); err != nil {
						return err
					}
					gotRetryStatus.Store(int32(response.GetStatus()))
					if useTemporaryReply {
						proto.Reset(reply.(*Ydb_Topic.StreamWriteMessage_FromServer))
						proto.Merge(reply.(*Ydb_Topic.StreamWriteMessage_FromServer), response)
						proto.Reset(response)
					}

					return returnError
				},
			}, nil
		}))),
	)
	writer, err := db.Topic().StartWriter("orders", topicoptions.WithWriterStartTimeout(-1))
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	wantError := returnError
	if errors.Is(returnError, io.EOF) {
		wantError = io.EOF
	}
	require.ErrorIs(t, writer.WaitInit(ctx), wantError)
	require.EqualValues(t, 2, server.calls.Load())
	wantFirstCode := grpcCodes.Unknown // gRPC returned EOF after a successful half-close.
	wantStatus := Ydb.StatusIds_UNAUTHORIZED
	if firstError != nil {
		wantFirstCode = grpcStatus.Code(firstError)
	}
	if firstOperation {
		wantFirstCode = grpcCodes.OK
		wantStatus = Ydb.StatusIds_UNAVAILABLE
	}
	require.EqualValues(t, wantFirstCode, gotFirstCode.Load())
	require.EqualValues(t, wantStatus, gotRetryStatus.Load())
	requireOnlyWriterSessionError(t, registry, db, wantStatus.String(), "ydb_error")
}

func waitForCanceledWriterInit(t *testing.T, db *ydb.Driver, opts ...topicoptions.WriterOption) {
	t.Helper()
	writer, err := db.Topic().StartWriter("orders", append([]topicoptions.WriterOption{
		topicoptions.WithWriterStartTimeout(-1),
	}, opts...)...)
	require.NoError(t, err)
	t.Cleanup(func() { _ = writer.Close(context.Background()) })
	err = writer.WaitInit(t.Context())
	require.True(t, ydb.IsTransportError(err, grpcCodes.Canceled), "WaitInit returned %v", err)
}

type writerDescribeRetrySuccessServer struct {
	topicWriterTestServer

	firstError error
	calls      atomic.Int32
}

func (s *writerDescribeRetrySuccessServer) DescribeTopic(
	ctx context.Context, request *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	if s.calls.Add(1) == 1 {
		return nil, s.firstError
	}

	return s.topicWriterTestServer.DescribeTopic(ctx, request)
}

type writerDescribeStaleResponseServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	calls           atomic.Int32
	repeatOperation bool
}

func (s *writerDescribeStaleResponseServer) DescribeTopic(
	context.Context, *Ydb_Topic.DescribeTopicRequest,
) (*Ydb_Topic.DescribeTopicResponse, error) {
	if s.calls.Add(1) == 1 || s.repeatOperation {
		return &Ydb_Topic.DescribeTopicResponse{
			Operation: &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_UNAVAILABLE},
		}, nil
	}

	return nil, grpcStatus.Error(grpcCodes.PermissionDenied, "second DescribeTopic attempt failed")
}

type writerLateInitResponseServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	firstError     error
	firstOperation bool
	calls          atomic.Int32
}

func (s *writerLateInitResponseServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	if _, err := stream.Recv(); err != nil {
		return err
	}
	if s.calls.Add(1) == 1 {
		if s.firstOperation {
			return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{
				Status: Ydb.StatusIds_UNAVAILABLE,
				Issues: []*Ydb_Issue.IssueMessage{{Message: "first init rejected"}},
			})
		}

		return s.firstError
	}
	if s.firstOperation {
		return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{Status: Ydb.StatusIds_UNAVAILABLE})
	}

	return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{Status: Ydb.StatusIds_UNAUTHORIZED})
}

type writerDiagnosticInitServer struct {
	Ydb_Topic_V1.UnimplementedTopicServiceServer

	initStatus Ydb.StatusIds_StatusCode
	calls      atomic.Int32
}

func (s *writerDiagnosticInitServer) StreamWrite(stream Ydb_Topic_V1.TopicService_StreamWriteServer) error {
	request, err := stream.Recv()
	if err != nil {
		return err
	}
	s.calls.Add(1)
	if request.GetInitRequest().GetPath() == "diagnostic" {
		return grpcStatus.FromContextError(context.Canceled).Err()
	}
	if s.initStatus == Ydb.StatusIds_SUCCESS {
		return sendTopicTestWriterInit(stream)
	}

	return stream.Send(&Ydb_Topic.StreamWriteMessage_FromServer{Status: s.initStatus})
}

type writerInitWithDiagnosticStream struct {
	cancelAfterWriterInitStream

	diagnostic        grpc.ClientStream
	gotDiagnosticCode *atomic.Int32
}

func (s writerInitWithDiagnosticStream) RecvMsg(reply any) error {
	request := &Ydb_Topic.StreamWriteMessage_FromClient{
		ClientMessage: &Ydb_Topic.StreamWriteMessage_FromClient_InitRequest{
			InitRequest: &Ydb_Topic.StreamWriteMessage_InitRequest{Path: "diagnostic"},
		},
	}
	if err := s.diagnostic.SendMsg(request); err != nil {
		s.cancel()

		return err
	}
	err := s.diagnostic.RecvMsg(&Ydb_Topic.StreamWriteMessage_FromServer{})
	s.gotDiagnosticCode.Store(int32(grpcStatus.Code(err)))

	return s.cancelAfterWriterInitStream.RecvMsg(reply)
}
