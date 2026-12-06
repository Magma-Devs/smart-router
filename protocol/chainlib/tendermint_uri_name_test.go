package chainlib

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
)

// MAG-5258: the router's metrics read an unlisted name a request gave by URL as a path, and one a
// JSON-RPC body gave as a name. A Tendermint request does either, so the parser says which in the
// name: an unlisted method a URI GET named is named by its path with the leading slash, as an
// unlisted REST path is; one a JSON-RPC body named has none. A listed method keeps the spec's name,
// and the node is asked for the request's own path either way.
func TestAnUnlistedTendermintURIIsNamedByItsPath(t *testing.T) {
	spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, "COSMOSHUB")
	require.NoError(t, err)
	parser, err := NewChainParser(spectypes.APIInterfaceTendermintRPC)
	require.NoError(t, err)
	parser.SetSpec(spec)

	for _, tc := range []struct{ uri, body, name, path string }{
		{uri: "unlisted&cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq", name: "Default-/unlisted&cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq", path: "unlisted&cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"},
		{uri: "unlisted_method/x?height=5", name: "Default-/unlisted_method/x", path: "unlisted_method/x?height=5"},
		{uri: "status", name: "status", path: "status"},
		{body: `{"jsonrpc":"2.0","id":1,"method":"dump_consensus_state_v2","params":[]}`, name: "Default-dump_consensus_state_v2"},
		{body: `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`, name: "status"},
	} {
		message, err := parser.ParseMsg(tc.uri, []byte(tc.body), "", nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, "%s%s", tc.uri, tc.body)
		require.Equal(t, tc.name, message.GetApi().GetName(), "%s%s", tc.uri, tc.body)
		tendermintMessage, ok := message.GetRPCMessage().(*rpcInterfaceMessages.TendermintrpcMessage)
		require.True(t, ok)
		require.Equal(t, tc.path, tendermintMessage.Path, "the node is asked for the request's own path")
	}

	// The spec's own api is never renamed: a listed method parsed by URI is the spec's object.
	again, err := parser.ParseMsg("status", nil, "", nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, "status", again.GetApi().GetName())
}
