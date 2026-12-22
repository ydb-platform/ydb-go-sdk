package coordination

import (
	"context"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Coordination"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/coordination/conversation"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
)

func TestSemaphoreResultStatus(t *testing.T) {
	for _, tt := range []struct {
		name  string
		call  func(ctx context.Context, s *session) error
		reply func(req *Ydb_Coordination.SessionRequest, status Ydb.StatusIds_StatusCode) *Ydb_Coordination.SessionResponse
	}{
		{
			name: "CreateSemaphore",
			call: func(ctx context.Context, s *session) error {
				return s.CreateSemaphore(ctx, "sem", 1)
			},
			reply: func(
				req *Ydb_Coordination.SessionRequest, status Ydb.StatusIds_StatusCode,
			) *Ydb_Coordination.SessionResponse {
				return &Ydb_Coordination.SessionResponse{
					Response: &Ydb_Coordination.SessionResponse_CreateSemaphoreResult_{
						CreateSemaphoreResult: &Ydb_Coordination.SessionResponse_CreateSemaphoreResult{
							ReqId:  req.GetCreateSemaphore().GetReqId(),
							Status: status,
						},
					},
				}
			},
		},
		{
			name: "UpdateSemaphore",
			call: func(ctx context.Context, s *session) error {
				return s.UpdateSemaphore(ctx, "sem")
			},
			reply: func(
				req *Ydb_Coordination.SessionRequest, status Ydb.StatusIds_StatusCode,
			) *Ydb_Coordination.SessionResponse {
				return &Ydb_Coordination.SessionResponse{
					Response: &Ydb_Coordination.SessionResponse_UpdateSemaphoreResult_{
						UpdateSemaphoreResult: &Ydb_Coordination.SessionResponse_UpdateSemaphoreResult{
							ReqId:  req.GetUpdateSemaphore().GetReqId(),
							Status: status,
						},
					},
				}
			},
		},
		{
			name: "DeleteSemaphore",
			call: func(ctx context.Context, s *session) error {
				return s.DeleteSemaphore(ctx, "sem")
			},
			reply: func(
				req *Ydb_Coordination.SessionRequest, status Ydb.StatusIds_StatusCode,
			) *Ydb_Coordination.SessionResponse {
				return &Ydb_Coordination.SessionResponse{
					Response: &Ydb_Coordination.SessionResponse_DeleteSemaphoreResult_{
						DeleteSemaphoreResult: &Ydb_Coordination.SessionResponse_DeleteSemaphoreResult{
							ReqId:  req.GetDeleteSemaphore().GetReqId(),
							Status: status,
						},
					},
				}
			},
		},
		{
			name: "DescribeSemaphore",
			call: func(ctx context.Context, s *session) error {
				_, err := s.DescribeSemaphore(ctx, "sem")

				return err
			},
			reply: func(
				req *Ydb_Coordination.SessionRequest, status Ydb.StatusIds_StatusCode,
			) *Ydb_Coordination.SessionResponse {
				return &Ydb_Coordination.SessionResponse{
					Response: &Ydb_Coordination.SessionResponse_DescribeSemaphoreResult_{
						DescribeSemaphoreResult: &Ydb_Coordination.SessionResponse_DescribeSemaphoreResult{
							ReqId:  req.GetDescribeSemaphore().GetReqId(),
							Status: status,
						},
					},
				}
			},
		},
		{
			name: "AcquireSemaphore",
			call: func(ctx context.Context, s *session) error {
				_, err := s.AcquireSemaphore(ctx, "sem", 1)

				return err
			},
			reply: func(
				req *Ydb_Coordination.SessionRequest, status Ydb.StatusIds_StatusCode,
			) *Ydb_Coordination.SessionResponse {
				return &Ydb_Coordination.SessionResponse{
					Response: &Ydb_Coordination.SessionResponse_AcquireSemaphoreResult_{
						AcquireSemaphoreResult: &Ydb_Coordination.SessionResponse_AcquireSemaphoreResult{
							ReqId:    req.GetAcquireSemaphore().GetReqId(),
							Status:   status,
							Acquired: status == Ydb.StatusIds_SUCCESS,
						},
					},
				}
			},
		},
	} {
		for _, status := range []Ydb.StatusIds_StatusCode{
			Ydb.StatusIds_SUCCESS,
			Ydb.StatusIds_NOT_FOUND,
			Ydb.StatusIds_ALREADY_EXISTS,
		} {
			t.Run(tt.name+"/"+status.String(), func(t *testing.T) {
				ctx, cancel := context.WithTimeout(context.Background(), time.Second)
				defer cancel()

				controller := conversation.NewController()
				s := &session{ctx: ctx, controller: controller}

				var wg sync.WaitGroup
				wg.Add(1)
				go func() {
					defer wg.Done()

					req, err := controller.OnSend(ctx)
					require.NoError(t, err)
					require.True(t, controller.OnRecv(tt.reply(req, status)))
				}()

				err := tt.call(ctx, s)
				wg.Wait()

				if status == Ydb.StatusIds_SUCCESS {
					require.NoError(t, err)
				} else {
					require.True(t, xerrors.IsOperationError(err, status), "unexpected error: %v", err)
				}
			})
		}
	}
}
