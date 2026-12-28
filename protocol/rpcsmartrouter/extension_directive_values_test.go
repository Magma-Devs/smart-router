package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// What a router-extension header does to a request, on a router with an archive node (MAG-6713):
// "none" keeps off the archive the router would add, by the block rule and by the rule for an
// eth_call, and a name counts however it is written.
func TestParseRelay_ExtensionHeaderValues(t *testing.T) {
	const tip = 1_000_000
	ctx := context.Background()
	noop := http.HandlerFunc(func(http.ResponseWriter, *http.Request) {})
	parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", []string{extensionslib.ArchiveExtension})
	require.NoError(t, err)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	parser.SetPolicy(PolicySt{extensions: []string{extensionslib.ArchiveExtension}, apiInterface: spectypes.APIInterfaceJsonRPC}, "ETH1", spectypes.APIInterfaceJsonRPC)
	state := chainstate.New("ETH1", chainstate.DefaultConfig(12*time.Second))
	state.SetLatestBlock(tip)
	srv := &RPCSmartRouterServer{
		chainParser:    parser,
		chainState:     state,
		listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC},
	}
	const (
		oldBalance = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","0x10"]}`
		oldCall    = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x1111111111111111111111111111111111111111","data":"0x"},"0x10"]}`
		newBalance = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]}`
	)
	archive := []string{extensionslib.ArchiveExtension}

	for _, c := range []struct {
		name, body, header string
		want               []string
	}{
		{"an old read with no header goes to archive", oldBalance, "", archive},
		{"none keeps it off", oldBalance, "none", nil},
		{"in capitals too", oldBalance, " None ", nil},
		{"an old eth_call with no header goes to archive", oldCall, "", archive},
		{"none keeps it off", oldCall, "none", nil},
		{"none beside a name is dropped", newBalance, "none,archive", archive},
		{"a new read with no header takes no extension", newBalance, "", nil},
		{"archive", newBalance, "archive", archive},
		{"archive in capitals", newBalance, "Archive", archive},
		{"archive after a comma and a space", newBalance, "a1, archive", archive},
	} {
		t.Run(c.name+" "+c.header, func(t *testing.T) {
			var metadata []pairingtypes.Metadata
			if c.header != "" {
				metadata = []pairingtypes.Metadata{{Name: common.EXTENSION_OVERRIDE_HEADER_NAME, Value: c.header}}
			}
			message, err := srv.ParseRelay(ctx, "", c.body, http.MethodPost, "dapp", "1.2.3.4", metadata)
			require.NoError(t, err)
			require.ElementsMatch(t, c.want, common.GetExtensionNames(message.GetExtensions()))
			require.ElementsMatch(t, c.want, message.RelayPrivateData().Extensions)
			require.Empty(t, message.GetUnavailableExtensions())

			// A height learned for a hash later runs the block rule again.
			if c.body == oldBalance {
				message.UpdateEarliestAndValidateExtensionRules(parser.ExtensionsParser(), 5, "", tip)
				require.ElementsMatch(t, c.want, message.RelayPrivateData().Extensions)
			}
		})
	}
}
