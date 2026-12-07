package ydb

import (
	"context"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Operations"
	"google.golang.org/grpc"

	"github.com/ydb-platform/ydb-go-sdk/v3/balancers"
	"github.com/ydb-platform/ydb-go-sdk/v3/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/conn/state"
	internalDiscovery "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery"
	discoveryConfig "github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/retry"
)

func TestDriverDiscoveryClientCloseReleasesBootstrapRef(t *testing.T) {
	ctx := context.Background()
	pool := conn.NewPool(ctx, config.New())
	defer func() {
		_ = pool.RemoveRef(ctx)
	}()

	e := endpoint.New("bootstrap:2135")
	bootstrap, err := pool.Get(e)
	require.NoError(t, err)

	client := internalDiscovery.New(ctx, bootstrap, discoveryConfig.New())
	wrapper := &driverDiscoveryClient{
		Client: client,
		pool:   pool,
		conn:   bootstrap,
	}

	require.NoError(t, wrapper.Close(ctx))
	require.Equal(t, state.Destroyed, bootstrap.State())
}

func TestDriverConnectInitializesDiscoveryClient(t *testing.T) {
	ctx := context.Background()
	cfg := config.New(
		config.WithEndpoint("bootstrap:2135"),
		config.WithDatabase("/local"),
		config.WithBalancer(balancers.SingleConn()),
	)
	pool := conn.NewPool(ctx, cfg)

	d := &Driver{
		config: cfg,
		pool:   pool,
		metaBalancer: &balancerWithMeta{
			meta: cfg.Meta(),
			close: func(context.Context) error {
				return nil
			},
		},
	}

	require.NoError(t, d.connect(ctx))
	t.Cleanup(func() {
		require.NoError(t, d.metaBalancer.Close(ctx))
	})

	discoveryClient, err := d.discovery.Get()
	require.NoError(t, err)
	require.NotNil(t, discoveryClient)
	require.NotNil(t, discoveryClient.conn)

	require.NoError(t, discoveryClient.Close(ctx))
	require.NoError(t, pool.RemoveRef(ctx))
}

func TestDriverDiscoveryInitFailsWhenPoolClosed(t *testing.T) {
	ctx := context.Background()
	cfg := config.New(
		config.WithEndpoint("bootstrap:2135"),
		config.WithDatabase("/local"),
		config.WithBalancer(balancers.SingleConn()),
	)
	d, err := driverFromOptions(ctx,
		WithEndpoint(cfg.Endpoint()),
		WithDatabase(cfg.Database()),
		WithBalancer(balancers.SingleConn()),
	)
	require.NoError(t, err)

	require.NoError(t, d.connect(ctx))
	require.NoError(t, d.pool.RemoveRef(ctx))

	_, err = d.discovery.Get()
	require.Error(t, err)
	require.ErrorIs(t, err, conn.ErrClosedPool)
}

func TestDriverDiscoveryPreservesOperationError(t *testing.T) {
	driver, err := Open(t.Context(), "grpc://localhost:2135/local",
		WithBalancer(balancers.SingleConn()),
		With(config.WithGrpcOptions(grpc.WithChainUnaryInterceptor(func(
			_ context.Context, _ string, _, reply any, _ *grpc.ClientConn, _ grpc.UnaryInvoker,
			_ ...grpc.CallOption,
		) error {
			reply.(*Ydb_Discovery.ListEndpointsResponse).Operation = &Ydb_Operations.Operation{
				Ready:  true,
				Status: Ydb.StatusIds_UNAVAILABLE,
			}

			return nil
		}))),
	)
	require.NoError(t, err)
	defer func() { require.NoError(t, driver.Close(t.Context())) }()

	endpoints, err := driver.Discovery().Discover(t.Context())

	require.Error(t, err)
	require.Empty(t, endpoints)
	require.True(t, IsOperationErrorUnavailable(err), "%v", err)
	require.False(t, IsTransportError(err), "%v", err)
	require.True(t, retry.Check(err).MustRetry(true), "%v", err)
}
