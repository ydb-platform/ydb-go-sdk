package discovery

import (
	"context"
	"testing"

	"github.com/jonboulle/clockwork"
	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Bridge"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"go.uber.org/mock/gomock"
	"google.golang.org/grpc"
	grpcCodes "google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/types/known/anypb"

	"github.com/ydb-platform/ydb-go-sdk/v3/discovery"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/meta"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	xtest "github.com/ydb-platform/ydb-go-sdk/v3/pkg/xtest"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

func TestDiscoveryEventScope(t *testing.T) {
	ctx := t.Context()
	init := WithEvent(ctx, EventInit)
	tick := WithEvent(init, EventTick)

	require.Empty(t, EventType(ctx))
	require.Equal(t, EventInit, EventType(init))
	require.Equal(t, EventTick, EventType(tick))
}

func TestDiscover(t *testing.T) {
	t.Run("HappyWay", func(t *testing.T) {
		ctx := xtest.Context(t)
		ctrl := gomock.NewController(t)
		clock := clockwork.NewFakeClock()
		client := NewMockDiscoveryServiceClient(ctrl)
		client.EXPECT().ListEndpoints(gomock.Any(), &Ydb_Discovery.ListEndpointsRequest{
			Database:     "test",
			SnapshotHash: []byte("previous hash"),
		}).Return(&Ydb_Discovery.ListEndpointsResponse{
			Operation: &Ydb_Operations.Operation{
				Ready:  true,
				Status: Ydb.StatusIds_SUCCESS,
				Result: xtest.Must(anypb.New(&Ydb_Discovery.ListEndpointsResult{
					Endpoints: []*Ydb_Discovery.EndpointInfo{
						{
							Address: "node1",
							Port:    1,
							Ssl:     true,
						},
						{
							Address:  "node2",
							Port:     2,
							Location: "AZ0",
							Ssl:      true,
						},
						{
							Address:        "node3",
							Port:           3,
							Ssl:            false,
							BridgePileName: "pile-a",
						},
						{
							Address:        "node4",
							Port:           4,
							Location:       "AZ0",
							Ssl:            false,
							BridgePileName: "pile-b",
						},
						{
							Address:        "node5",
							Port:           5,
							Ssl:            false,
							BridgePileName: "missing-pile",
						},
						{
							Address: "node6",
							Port:    6,
							Ssl:     false,
						},
					},
					SelfLocation: "AZ0",
					SnapshotHash: []byte("current hash"),
					PileStates: []*Ydb_Bridge.PileState{
						{PileName: "pile-a", State: Ydb_Bridge.PileState_PRIMARY},
						{PileName: "pile-b", State: Ydb_Bridge.PileState_SYNCHRONIZED},
					},
				})),
			},
		}, nil)
		snapshot, err := Discover(ctx, client, config.New(
			config.WithDatabase("test"),
			config.WithSecure(false),
			config.WithClock(clock),
		), []byte("previous hash"))
		require.NoError(t, err)
		require.Equal(t, Hash("current hash"), snapshot.Hash)
		require.True(t, snapshot.SupportsLongPolling())
		require.EqualValues(t, "AZ0", snapshot.Location)
		require.EqualValues(t, []endpoint.Endpoint{
			endpoint.New("node3:3",
				endpoint.WithMetadata(endpoint.Metadata{BridgePileState: endpoint.PileStatePrimary}),
				endpoint.WithLastUpdated(clock.Now()),
			),
			endpoint.New("node4:4",
				endpoint.WithLocation("AZ0"),
				endpoint.WithMetadata(endpoint.Metadata{
					LocalDC:         true,
					BridgePileState: endpoint.PileStateSynchronized,
				}),
				endpoint.WithLastUpdated(clock.Now()),
			),
			endpoint.New("node5:5",
				endpoint.WithMetadata(endpoint.Metadata{BridgePileState: endpoint.PileStateUnknown}),
				endpoint.WithLastUpdated(clock.Now()),
			),
			endpoint.New("node6:6",
				endpoint.WithMetadata(endpoint.Metadata{BridgePileState: endpoint.PileStateUnknown}),
				endpoint.WithLastUpdated(clock.Now()),
			),
		}, snapshot.Endpoints)
	})
	t.Run("TransportError", func(t *testing.T) {
		ctx := xtest.Context(t)
		ctrl := gomock.NewController(t)
		client := NewMockDiscoveryServiceClient(ctrl)
		client.EXPECT().ListEndpoints(gomock.Any(), &Ydb_Discovery.ListEndpointsRequest{
			Database: "test",
		}).Return(nil, status.Error(grpcCodes.Unavailable, ""))
		snapshot, err := Discover(ctx, client, config.New(
			config.WithDatabase("test"),
		), nil)
		require.Error(t, err)
		require.Equal(t, Snapshot{}, snapshot)
		require.True(t, xerrors.IsTransportError(err, grpcCodes.Unavailable))
		require.True(t, retry.Check(err).MustRetry(true), "must retry")
	})
	t.Run("CanceledByInterceptor", func(t *testing.T) {
		client := NewMockDiscoveryServiceClient(gomock.NewController(t))
		client.EXPECT().ListEndpoints(gomock.Any(), gomock.Any()).Return(nil, context.Canceled)
		snapshot, err := Discover(xtest.Context(t), client, config.New(), nil)
		require.ErrorIs(t, err, context.Canceled)
		require.False(t, xerrors.IsTransportError(err))
		require.Equal(t, Snapshot{}, snapshot)
	})
	t.Run("OperationError", func(t *testing.T) {
		ctx := xtest.Context(t)
		ctrl := gomock.NewController(t)
		client := NewMockDiscoveryServiceClient(ctrl)
		client.EXPECT().ListEndpoints(gomock.Any(), &Ydb_Discovery.ListEndpointsRequest{
			Database: "test",
		}).Return(&Ydb_Discovery.ListEndpointsResponse{
			Operation: &Ydb_Operations.Operation{
				Ready:  true,
				Status: Ydb.StatusIds_UNAVAILABLE,
			},
		}, nil)
		snapshot, err := Discover(ctx, client, config.New(
			config.WithDatabase("test"),
		), nil)
		require.Error(t, err)
		require.Equal(t, Snapshot{}, snapshot)
		require.True(t, xerrors.IsOperationError(err, Ydb.StatusIds_UNAVAILABLE))
	})
	t.Run("MalformedResult", func(t *testing.T) {
		client := NewMockDiscoveryServiceClient(gomock.NewController(t))
		result := xtest.Must(anypb.New(&Ydb_Discovery.ListEndpointsResult{}))
		result.Value = []byte{0xff}
		client.EXPECT().ListEndpoints(gomock.Any(), gomock.Any()).Return(&Ydb_Discovery.ListEndpointsResponse{
			Operation: &Ydb_Operations.Operation{
				Ready:  true,
				Status: Ydb.StatusIds_SUCCESS,
				Result: result,
			},
		}, nil)
		snapshot, err := Discover(xtest.Context(t), client, config.New(), nil)
		require.Error(t, err)
		require.Equal(t, Snapshot{}, snapshot)
	})
	t.Run("WithAddressMutator", func(t *testing.T) {
		ctx := xtest.Context(t)
		ctrl := gomock.NewController(t)
		clock := clockwork.NewFakeClock()
		client := NewMockDiscoveryServiceClient(ctrl)
		client.EXPECT().ListEndpoints(gomock.Any(), &Ydb_Discovery.ListEndpointsRequest{
			Database: "test",
		}).Return(&Ydb_Discovery.ListEndpointsResponse{
			Operation: &Ydb_Operations.Operation{
				Ready:  true,
				Status: Ydb.StatusIds_SUCCESS,
				Result: xtest.Must(anypb.New(&Ydb_Discovery.ListEndpointsResult{
					Endpoints: []*Ydb_Discovery.EndpointInfo{
						{
							Address: "node1",
							Port:    1,
						},
						{
							Address:  "node2",
							Port:     2,
							Location: "AZ0",
						},
					},
					SelfLocation: "AZ0",
				})),
			},
		}, nil)
		snapshot, err := Discover(ctx, client, config.New(
			config.WithDatabase("test"),
			config.WithAddressMutator(func(address string) string {
				return "u-" + address
			}),
			config.WithClock(clock),
		), nil)
		require.NoError(t, err)
		require.EqualValues(t, "AZ0", snapshot.Location)
		require.EqualValues(t, []endpoint.Endpoint{
			endpoint.New("u-node1:1",
				endpoint.WithLocalDC(false),
				endpoint.WithLastUpdated(clock.Now()),
			),
			endpoint.New("u-node2:2",
				endpoint.WithLocalDC(true),
				endpoint.WithLocation("AZ0"),
				endpoint.WithLastUpdated(clock.Now()),
			),
		}, snapshot.Endpoints)
	})
	t.Run("FiltersTLSBeforeAddressMutation", func(t *testing.T) {
		const nodeID uint32 = 42
		result := xtest.Must(anypb.New(&Ydb_Discovery.ListEndpointsResult{
			Endpoints: []*Ydb_Discovery.EndpointInfo{
				{NodeId: nodeID, Address: "secure", Port: 2135, Ssl: true},
				{NodeId: nodeID, Address: "insecure", Port: 2136},
			},
		}))
		for _, tt := range []struct {
			host    string
			secure  bool
			address string
		}{
			{host: "secure", secure: true, address: "mapped:2135"},
			{host: "insecure", address: "mapped:2136"},
		} {
			t.Run(tt.host, func(t *testing.T) {
				client := NewMockDiscoveryServiceClient(gomock.NewController(t))
				client.EXPECT().ListEndpoints(gomock.Any(), gomock.Any()).Return(&Ydb_Discovery.ListEndpointsResponse{
					Operation: &Ydb_Operations.Operation{Ready: true, Status: Ydb.StatusIds_SUCCESS, Result: result},
				}, nil)
				snapshot, err := Discover(t.Context(), client, config.New(
					config.WithSecure(tt.secure),
					config.WithAddressMutator(func(host string) string {
						require.Equal(t, tt.host, host)

						return "mapped"
					}),
				), nil)
				require.NoError(t, err)
				require.Len(t, snapshot.Endpoints, 1)
				require.Equal(t, nodeID, snapshot.Endpoints[0].NodeID())
				require.Equal(t, tt.address, snapshot.Endpoints[0].Address())
			})
		}
	})
}

func TestClientDiscover(t *testing.T) {
	client := NewMockDiscoveryServiceClient(gomock.NewController(t))
	client.EXPECT().ListEndpoints(gomock.Any(), &Ydb_Discovery.ListEndpointsRequest{
		Database: "test",
	}).Return(&Ydb_Discovery.ListEndpointsResponse{
		Operation: &Ydb_Operations.Operation{
			Ready:  true,
			Status: Ydb.StatusIds_SUCCESS,
			Result: xtest.Must(anypb.New(&Ydb_Discovery.ListEndpointsResult{
				Endpoints:    []*Ydb_Discovery.EndpointInfo{{Address: "node", Port: 2135}},
				SnapshotHash: []byte("current hash"),
			})),
		},
	}, nil)
	cfg := config.New(
		config.WithDatabase("test"),
		config.WithMeta(meta.New("test", nil, nil)),
	)
	discoveryClient := &Client{config: cfg, client: client}

	endpoints, err := discoveryClient.Discover(t.Context())

	require.NoError(t, err)
	require.Len(t, endpoints, 1)
	require.Equal(t, "node:2135", endpoints[0].Address())
}

func TestBridgePileState(t *testing.T) {
	tests := []struct {
		proto    Ydb_Bridge.PileState_State
		expected endpoint.PileState
	}{
		{Ydb_Bridge.PileState_UNSPECIFIED, endpoint.PileStateUnknown},
		{Ydb_Bridge.PileState_PRIMARY, endpoint.PileStatePrimary},
		{Ydb_Bridge.PileState_PROMOTED, endpoint.PileStatePromoted},
		{Ydb_Bridge.PileState_SYNCHRONIZED, endpoint.PileStateSynchronized},
		{Ydb_Bridge.PileState_NOT_SYNCHRONIZED, endpoint.PileStateNotSynchronized},
		{Ydb_Bridge.PileState_SUSPENDED, endpoint.PileStateSuspended},
		{Ydb_Bridge.PileState_DISCONNECTED, endpoint.PileStateDisconnected},
		{Ydb_Bridge.PileState_State(100), endpoint.PileStateUnknown},
	}

	for _, test := range tests {
		require.Equal(t, test.expected, bridgePileState(test.proto))
	}
}

func TestClientCloseSkipsConnWithoutIOCloser(t *testing.T) {
	client := &Client{
		cc: struct{ grpc.ClientConnInterface }{},
	}

	require.NoError(t, client.Close(t.Context()))
}

func TestWhoAmI(t *testing.T) {
	ctx := xtest.Context(t)
	ctrl := gomock.NewController(t)
	client := NewMockDiscoveryServiceClient(ctrl)
	client.EXPECT().WhoAmI(gomock.Any(), gomock.Any()).DoAndReturn(func(
		_ context.Context, request *Ydb_Discovery.WhoAmIRequest, _ ...grpc.CallOption,
	) (*Ydb_Discovery.WhoAmIResponse, error) {
		// the server returns groups only if the request asks for them
		result := &Ydb_Discovery.WhoAmIResult{User: "user"}
		if request.GetIncludeGroups() {
			result.Groups = []string{"group1", "group2"}
		}
		anyResult, err := anypb.New(result)
		require.NoError(t, err)

		return &Ydb_Discovery.WhoAmIResponse{
			Operation: &Ydb_Operations.Operation{
				Ready:  true,
				Status: Ydb.StatusIds_SUCCESS,
				Result: anyResult,
			},
		}, nil
	})

	c := &Client{
		config: config.New(config.WithMeta(meta.New("/local", nil, &trace.Driver{}))),
		client: client,
	}

	whoAmI, err := c.WhoAmI(ctx)
	require.NoError(t, err)
	require.Equal(t, &discovery.WhoAmI{
		User:   "user",
		Groups: []string{"group1", "group2"},
	}, whoAmI)
}
