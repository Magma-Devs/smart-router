package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// Extensions describe the blocks a request reads, and a write reads none: a request that holds a write
// takes no extension the request's router-extension names, so its route is the one any write takes,
// and its reply names what it did not take in Router-Extension-Unavailable. A read keeps the extension
// it names. The operator is neither warned of nor counted a write's extension: some node offers it.
func TestParseRelay_AWriteTakesNoExtensionTheDirectiveNames(t *testing.T) {
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlib.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", []string{extensionslib.ArchiveExtension})
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainParser.SetPolicy(PolicySt{extensions: []string{extensionslib.ArchiveExtension}, apiInterface: spectypes.APIInterfaceJsonRPC}, "ETH1", spectypes.APIInterfaceJsonRPC)
	// A spec label no other test uses, so the default registry's series are this test's alone.
	const spec = "ETH1-MAG5232-WRITE-EXTENSIONS"
	srv := &RPCSmartRouterServer{
		chainParser:                chainParser,
		listenEndpoint:             &routersession.RPCEndpoint{ChainID: spec, ApiInterface: spectypes.APIInterfaceJsonRPC},
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}
	directive := []pairingtypes.Metadata{{Name: common.EXTENSION_OVERRIDE_HEADER_NAME, Value: extensionslib.ArchiveExtension}}
	const (
		getBalance = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0x1111111111111111111111111111111111111111","latest"]}`
		sendRawTx  = `{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction","params":["0x01"]}`
	)
	unavailableHeader := func(protocolMessage chainlib.ProtocolMessage) []string {
		relayResult := &common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@provider1"}, Reply: &pairingtypes.RelayReply{}}
		srv.appendHeadersToRelayResult(ctx, relayResult, 0, &MockRelayProcessorForHeaders{}, protocolMessage, protocolMessage.GetApi().GetName(), nil, true)
		return headerValues(relayResult.Reply.Metadata, common.EXTENSION_UNAVAILABLE_HEADER_NAME)
	}

	// The default registry is process-wide and outlives a -count run, so measure the change.
	before := extensionUnavailableCount(t, spec)
	for _, c := range []struct {
		name       string
		body       string
		write      bool
		extensions []string
		header     []string
	}{
		{"a read keeps it", getBalance, false, []string{extensionslib.ArchiveExtension}, nil},
		{"a write takes none, and its reply says so", sendRawTx, true, nil, []string{extensionslib.ArchiveExtension}},
		{"a batch that holds a write takes none, and its reply says so", "[" + getBalance + "," + sendRawTx + "]", true, nil, []string{extensionslib.ArchiveExtension}},
		{"a batch of writes takes none, and its reply says so", "[" + sendRawTx + "," + sendRawTx + "]", true, nil, []string{extensionslib.ArchiveExtension}},
	} {
		t.Run(c.name, func(t *testing.T) {
			protocolMessage, err := srv.ParseRelay(ctx, "", c.body, http.MethodPost, "test-dapp", "127.0.0.1", directive)
			require.NoError(t, err)
			require.Equal(t, c.write, chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS, "setup: which requests are writes")
			require.Equal(t, c.extensions, common.GetExtensionNames(protocolMessage.GetExtensions()))
			require.Equal(t, c.extensions, protocolMessage.RelayPrivateData().Extensions)
			require.Empty(t, protocolMessage.GetUnavailableExtensions(), "every node here offers archive")
			if c.header == nil {
				require.Empty(t, unavailableHeader(protocolMessage))
				return
			}
			require.Equal(t, c.header, unavailableHeader(protocolMessage))
		})
	}
	require.Equal(t, before, extensionUnavailableCount(t, spec), "no request was served without an extension no node offers")
	warned := 0
	srv.warnedUnavailableExtensions.Range(func(_, _ any) bool { warned++; return true })
	require.Zero(t, warned, "nor was the operator warned of one")
}

// So on every interface a write goes through: a Tendermint RPC broadcast, a REST transaction post and
// a gRPC BroadcastTx take no extension the router-extension names, and the reply names it.
func TestParseRelay_AWriteTakesNoExtensionOnEveryInterface(t *testing.T) {
	ctx := context.Background()
	directive := []pairingtypes.Metadata{{Name: common.EXTENSION_OVERRIDE_HEADER_NAME, Value: extensionslib.ArchiveExtension}}
	for _, c := range []struct {
		apiInterface, url, body, connectionType string
	}{
		{spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_sync","params":{"tx":"dHg="}}`, ""},
		{spectypes.APIInterfaceRest, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"dHg=","mode":"BROADCAST_MODE_SYNC"}`, http.MethodPost},
		{spectypes.APIInterfaceGrpc, "cosmos.tx.v1beta1.Service/BroadcastTx", "", ""},
	} {
		t.Run(c.apiInterface, func(t *testing.T) {
			chainParser := relayEndSpecParser(t, "COSMOSHUB", c.apiInterface)
			chainParser.SetPolicy(PolicySt{extensions: []string{extensionslib.ArchiveExtension}, apiInterface: c.apiInterface}, "COSMOSHUB", c.apiInterface)
			srv := &RPCSmartRouterServer{
				chainParser:    chainParser,
				listenEndpoint: &routersession.RPCEndpoint{ChainID: "COSMOSHUB", ApiInterface: c.apiInterface},
			}
			protocolMessage, err := srv.ParseRelay(ctx, c.url, c.body, c.connectionType, "test-dapp", "127.0.0.1", directive)
			require.NoError(t, err)
			require.True(t, chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS, "setup: the request is a write")
			require.Empty(t, common.GetExtensionNames(protocolMessage.GetExtensions()))
			require.Empty(t, protocolMessage.RelayPrivateData().Extensions)
			relayResult := &common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@provider1"}, Reply: &pairingtypes.RelayReply{}}
			srv.appendHeadersToRelayResult(ctx, relayResult, 0, &MockRelayProcessorForHeaders{}, protocolMessage, protocolMessage.GetApi().GetName(), nil, true)
			require.Equal(t, []string{extensionslib.ArchiveExtension}, headerValues(relayResult.Reply.Metadata, common.EXTENSION_UNAVAILABLE_HEADER_NAME))
		})
	}
}
