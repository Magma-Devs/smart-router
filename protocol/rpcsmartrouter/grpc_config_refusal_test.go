package rpcsmartrouter

import (
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// One gRPC node url the router cannot run as written no longer stops every chain (MAG-5134): it is
// refused, its provider keeps its other urls, a listener whose chain lost every static provider is
// not started, and the rest of the config boots. Only a config with no listener left is refused.
func TestRefuseGRPCConfigs_RefusesTheURLNotTheProcess(t *testing.T) {
	provider := func(chainID, name, apiInterface string, configs ...common.GrpcConfig) *routersession.RPCStaticProviderEndpoint {
		p := &routersession.RPCStaticProviderEndpoint{ChainID: chainID, Name: name, ApiInterface: apiInterface}
		for i, config := range configs {
			p.NodeUrls = append(p.NodeUrls, common.NodeUrl{Url: "grpcs://" + name + string(rune('a'+i)) + ".example:443", GrpcConfig: config})
		}
		return p
	}
	listener := func(chainID, apiInterface string) *routersession.RPCEndpoint {
		return &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface, NetworkAddress: "127.0.0.1:0"}
	}
	valid := common.GrpcConfig{}
	invalid := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile} // no descriptor-set-path

	cosmos, sui, eth := listener("COSMOSHUB", spectypes.APIInterfaceGrpc), listener("SUI", spectypes.APIInterfaceGrpc), listener("ETH1", spectypes.APIInterfaceJsonRPC)
	static := []*routersession.RPCStaticProviderEndpoint{
		provider("COSMOSHUB", "c1", spectypes.APIInterfaceGrpc, invalid, valid),
		provider("SUI", "s1", spectypes.APIInterfaceGrpc, invalid),
		provider("ETH1", "e1", spectypes.APIInterfaceJsonRPC, common.GrpcConfig{DescriptorSource: "bogus"}),
	}
	backup := []*routersession.RPCStaticProviderEndpoint{provider("SUI", "s2", spectypes.APIInterfaceGrpc, valid)}

	listeners, keptStatic, keptBackup, err := refuseGRPCConfigs([]*routersession.RPCEndpoint{cosmos, sui, eth}, static, backup)
	require.NoError(t, err, "the process boots")
	require.Equal(t, []*routersession.RPCEndpoint{cosmos, eth}, listeners, "SUI lost its only static gRPC url; the other listeners stay")
	require.Len(t, keptStatic, 2)
	require.Equal(t, "c1", keptStatic[0].Name)
	require.Len(t, keptStatic[0].NodeUrls, 1, "c1 keeps its valid url")
	require.Same(t, static[2], keptStatic[1], "a jsonrpc provider is not checked")
	require.Equal(t, backup, keptBackup, "a valid backup is kept")

	_, _, _, err = refuseGRPCConfigs([]*routersession.RPCEndpoint{sui}, static[1:2], nil)
	require.Error(t, err, "with no listener left, the config is refused")
}

// A single-chain router whose only gRPC url declares hybrid with no descriptor-set-path boots, as it
// did before: the url runs as reflection alone, and is warned of (MAG-5134).
func TestDecideGRPCConfigs_HybridWithoutAPathBoots(t *testing.T) {
	sui := &routersession.RPCEndpoint{ChainID: "SUI", ApiInterface: spectypes.APIInterfaceGrpc, NetworkAddress: "127.0.0.1:0"}
	static := []*routersession.RPCStaticProviderEndpoint{{
		ChainID: "SUI", Name: "s1", ApiInterface: spectypes.APIInterfaceGrpc,
		NodeUrls: []common.NodeUrl{{Url: "grpcs://s1.example:443", GrpcConfig: common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid}}},
	}}

	verdict := decideGRPCConfigs([]*routersession.RPCEndpoint{sui}, static, nil)

	require.NoError(t, verdict.err, "the router starts")
	require.Equal(t, []*routersession.RPCEndpoint{sui}, verdict.listeners)
	require.Equal(t, static, verdict.static, "the url is kept")
	require.Empty(t, verdict.refusals)
	require.Len(t, verdict.warnings, 1, "and warned of")
}

// A provider every url of which was refused for its grpc-config is still a name the config has, so a
// request pinned to it gets the unavailable reply, not the "not configured" refusal (Part I R-Q,
// MAG-5134): the session manager's configured names are read from the config before the refusal.
func TestRefusedProviderIsUnavailableNotUnconfigured(t *testing.T) {
	u := newFakeUpstreams(t)
	_, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upArchive)}},
	}}, nil, nil, func(options *rpcSmartRouterStartOptions) {
		// refused-1's only url was refused at boot (refuseGRPCConfigs), so the lists lack it.
		options.configuredProviderNames = []string{"primary-1", "refused-1"}
	})

	pinned := func(name string) int {
		return relayGetCodeAnyStatus(t, server, "latest", map[string]string{common.SELECT_PROVIDER_HEADER_NAME: name}).StatusCode
	}
	require.NotEqual(t, http.StatusBadRequest, pinned("refused-1"), "a configured provider that lost every url is unavailable, not the caller's mistake")
	require.Equal(t, http.StatusBadRequest, pinned("nobody"), "the control: a name the config does not have is refused as not configured")
}
