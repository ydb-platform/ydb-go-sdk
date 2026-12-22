package mock

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/ydb-platform/ydb-go-sdk/v3/internal/endpoint"
)

func TestEndpointMetadata(t *testing.T) {
	e := &Endpoint{
		AddrField:    "node:2135",
		LocalDCField: true,
		MetadataField: endpoint.Metadata{
			BridgePileState: endpoint.PileStatePrimary,
		},
	}

	metadata := e.Metadata()
	require.True(t, metadata.LocalDC)
	require.Equal(t, endpoint.PileStatePrimary, metadata.BridgePileState)
}
