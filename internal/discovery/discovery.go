package discovery

import (
	"context"
	"io"
	"net"
	"strconv"

	"github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Bridge"
	"github.com/ydb-platform/ydb-go-genproto/protos/Ydb_Discovery"
	"google.golang.org/grpc"

	"github.com/ydb-platform/ydb-go-sdk/v3/discovery"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/config"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery/gtrace"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/stack"
	"github.com/ydb-platform/ydb-go-sdk/v3/internal/xerrors"
	"github.com/ydb-platform/ydb-go-sdk/v3/trace"
)

//go:generate mockgen -destination grpc_client_mock_test.go --typed -package discovery -write_package_comment=false github.com/ydb-platform/ydb-go-genproto/Ydb_Discovery_V1 DiscoveryServiceClient

func New(ctx context.Context, cc grpc.ClientConnInterface, config *config.Config) *Client {
	return &Client{
		config: config,
		cc:     cc,
		client: Ydb_Discovery_V1.NewDiscoveryServiceClient(cc),
	}
}

var _ discovery.Client = &Client{}

type Client struct {
	config *config.Config
	cc     grpc.ClientConnInterface
	client Ydb_Discovery_V1.DiscoveryServiceClient
}

type Snapshot struct {
	Hash

	Endpoints []endpoint.Endpoint
	Location  string
}

type Hash []byte

// SupportsLongPolling reports whether the server advertised long polling.
// Sending its nonempty snapshot hash enables long polling on the next request.
func (hash Hash) SupportsLongPolling() bool {
	return len(hash) > 0
}

func Discover(
	ctx context.Context,
	client Ydb_Discovery_V1.DiscoveryServiceClient,
	config *config.Config,
	hash Hash,
) (Snapshot, error) {
	var (
		request = Ydb_Discovery.ListEndpointsRequest{
			Database:     config.Database(),
			SnapshotHash: hash,
		}
		result Ydb_Discovery.ListEndpointsResult
	)

	response, err := client.ListEndpoints(ctx, &request)
	if err != nil {
		var sdkErr xerrors.Error
		if !xerrors.As(err, &sdkErr) && xerrors.IsTransportError(err) {
			err = xerrors.Transport(err)
		}

		return Snapshot{}, xerrors.WithStackTrace(err)
	}

	if response.GetOperation().GetStatus() != Ydb.StatusIds_SUCCESS {
		return Snapshot{}, xerrors.WithStackTrace(
			xerrors.Operation(xerrors.FromOperation(response.GetOperation())),
		)
	}

	err = response.GetOperation().GetResult().UnmarshalTo(&result)
	if err != nil {
		return Snapshot{}, xerrors.WithStackTrace(err)
	}

	return Snapshot{
		Endpoints: endpointsFromDiscovery(&result, config),
		Location:  result.GetSelfLocation(),
		Hash:      result.GetSnapshotHash(),
	}, nil
}

func endpointsFromDiscovery(result *Ydb_Discovery.ListEndpointsResult, config *config.Config) []endpoint.Endpoint {
	pileStates := make(map[string]endpoint.PileState, len(result.GetPileStates()))
	for _, pile := range result.GetPileStates() {
		pileStates[pile.GetPileName()] = bridgePileState(pile.GetState())
	}

	endpoints := make([]endpoint.Endpoint, 0, len(result.GetEndpoints()))
	for _, candidate := range result.GetEndpoints() {
		if candidate.GetSsl() == config.Secure() {
			endpoints = append(endpoints, endpointFromDiscovery(
				candidate, result.GetSelfLocation(), pileStates, config,
			))
		}
	}

	return endpoints
}

func endpointFromDiscovery(
	candidate *Ydb_Discovery.EndpointInfo,
	selfLocation string,
	pileStates map[string]endpoint.PileState,
	config *config.Config,
) endpoint.Endpoint {
	metadata := endpoint.Metadata{LocalDC: candidate.GetLocation() == selfLocation}
	if pileName := candidate.GetBridgePileName(); pileName != "" {
		metadata.BridgePileState = pileStates[pileName]
	}

	return endpoint.New(
		net.JoinHostPort(config.MutateAddress(candidate.GetAddress()), strconv.Itoa(int(candidate.GetPort()))),
		endpoint.WithLocation(candidate.GetLocation()),
		endpoint.WithID(candidate.GetNodeId()),
		endpoint.WithLoadFactor(candidate.GetLoadFactor()),
		endpoint.WithMetadata(metadata),
		endpoint.WithServices(candidate.GetService()),
		endpoint.WithLastUpdated(config.Clock().Now()),
		endpoint.WithIPV4(candidate.GetIpV4()),
		endpoint.WithIPV6(candidate.GetIpV6()),
		endpoint.WithSslTargetNameOverride(candidate.GetSslTargetNameOverride()),
	)
}

func bridgePileState(state Ydb_Bridge.PileState_State) endpoint.PileState {
	switch state {
	case Ydb_Bridge.PileState_PRIMARY:
		return endpoint.PileStatePrimary
	case Ydb_Bridge.PileState_PROMOTED:
		return endpoint.PileStatePromoted
	case Ydb_Bridge.PileState_SYNCHRONIZED:
		return endpoint.PileStateSynchronized
	case Ydb_Bridge.PileState_NOT_SYNCHRONIZED:
		return endpoint.PileStateNotSynchronized
	case Ydb_Bridge.PileState_SUSPENDED:
		return endpoint.PileStateSuspended
	case Ydb_Bridge.PileState_DISCONNECTED:
		return endpoint.PileStateDisconnected
	case Ydb_Bridge.PileState_UNSPECIFIED:
		return endpoint.PileStateUnknown
	default:
		return endpoint.PileStateUnknown
	}
}

// Discover cluster endpoints
func (c *Client) Discover(ctx context.Context) (endpoints []endpoint.Endpoint, finalErr error) {
	var (
		onDone = gtrace.DiscoveryOnDiscover(
			c.config.Trace(), &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery.(*Client).Discover"),
			c.config.Endpoint(), c.config.Database(),
		)
		snapshot Snapshot
	)
	defer func() {
		nodes := make([]trace.EndpointInfo, 0, len(endpoints))
		for _, e := range endpoints {
			nodes = append(nodes, e)
		}
		onDone(snapshot.Location, nodes, finalErr)
	}()

	ctx, err := c.config.Meta().DiscoveryContext(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	snapshot, err = Discover(ctx, c.client, c.config, nil)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return snapshot.Endpoints, nil
}

func (c *Client) WhoAmI(ctx context.Context) (whoAmI *discovery.WhoAmI, err error) {
	var (
		onDone = gtrace.DiscoveryOnWhoAmI(c.config.Trace(), &ctx,
			stack.FunctionID("github.com/ydb-platform/ydb-go-sdk/v3/internal/discovery.(*Client).WhoAmI"),
		)
		request            = Ydb_Discovery.WhoAmIRequest{IncludeGroups: true}
		response           *Ydb_Discovery.WhoAmIResponse
		whoAmIResultResult Ydb_Discovery.WhoAmIResult
	)
	defer func() {
		if err != nil {
			onDone("", nil, err)
		} else {
			onDone(whoAmI.User, whoAmI.Groups, err)
		}
	}()

	ctx, err = c.config.Meta().Context(ctx)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	response, err = c.client.WhoAmI(ctx, &request)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	if response.GetOperation().GetStatus() != Ydb.StatusIds_SUCCESS {
		return nil, xerrors.WithStackTrace(
			xerrors.Operation(xerrors.FromOperation(
				response.GetOperation(),
			)),
		)
	}

	result := response.GetOperation().GetResult()
	if result == nil {
		return &discovery.WhoAmI{}, nil
	}

	err = response.GetOperation().GetResult().UnmarshalTo(&whoAmIResultResult)
	if err != nil {
		return nil, xerrors.WithStackTrace(err)
	}

	return &discovery.WhoAmI{
		User:   whoAmIResultResult.GetUser(),
		Groups: whoAmIResultResult.GetGroups(),
	}, nil
}

func (c *Client) Close(context.Context) error {
	if cc, has := c.cc.(io.Closer); has {
		return cc.Close()
	}

	return nil
}
