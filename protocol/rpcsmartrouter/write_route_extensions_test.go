package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// Extensions describe the blocks a request reads, and a write reads none: a write takes no extension
// the request's router-extension names, so its route is the one any write takes. A read keeps the
// extension it names.
func TestParseRelay_AWriteTakesNoExtensionTheDirectiveNames(t *testing.T) {
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlib.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", []string{extensionslib.ArchiveExtension})
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainParser.SetPolicy(PolicySt{extensions: []string{extensionslib.ArchiveExtension}, apiInterface: spectypes.APIInterfaceJsonRPC}, "ETH1", spectypes.APIInterfaceJsonRPC)
	srv := &RPCSmartRouterServer{
		chainParser:    chainParser,
		listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC},
	}
	directive := []pairingtypes.Metadata{{Name: common.EXTENSION_OVERRIDE_HEADER_NAME, Value: extensionslib.ArchiveExtension}}
	parse := func(body string) chainlib.ProtocolMessage {
		protocolMessage, err := srv.ParseRelay(ctx, "", body, http.MethodPost, "test-dapp", "127.0.0.1", directive)
		require.NoError(t, err)
		return protocolMessage
	}

	read := parse(`{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]}`)
	require.Equal(t, []string{extensionslib.ArchiveExtension}, common.GetExtensionNames(read.GetExtensions()), "setup: a read takes the extension it names")

	write := parse(`{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x01"]}`)
	require.Equal(t, uint32(common.CONSISTENCY_SELECT_ALL_PROVIDERS), chainlib.GetStateful(write), "setup: the request must be a write")
	require.Empty(t, write.GetExtensions())
	require.Empty(t, write.GetUnavailableExtensions())
	require.Empty(t, write.RelayPrivateData().Extensions)
}
