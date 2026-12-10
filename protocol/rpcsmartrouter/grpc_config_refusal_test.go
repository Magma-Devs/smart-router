package rpcsmartrouter

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// grpcStaticProvider is a provider of chainID named name, with one url per config.
func grpcStaticProvider(chainID, name, apiInterface string, configs ...common.GrpcConfig) *routersession.RPCStaticProviderEndpoint {
	p := &routersession.RPCStaticProviderEndpoint{ChainID: chainID, Name: name, ApiInterface: apiInterface}
	for i, config := range configs {
		p.NodeUrls = append(p.NodeUrls, common.NodeUrl{Url: "grpcs://" + name + string(rune('a'+i)) + ".example:443", GrpcConfig: config})
	}
	return p
}

// A gRPC node url the router cannot run as written is refused on its own (MAG-5134): its provider
// keeps its other urls, a provider left with none leaves the list, and every chain keeps a static
// url to start its listener with. A chain every static gRPC url of which is invalid keeps them, so
// a config the router started before still starts.
func TestRefuseGRPCConfigs_RefusesTheURLNotTheChain(t *testing.T) {
	valid := common.GrpcConfig{}
	invalid := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile} // no descriptor-set-path
	static := []*routersession.RPCStaticProviderEndpoint{
		grpcStaticProvider("COSMOSHUB", "c1", spectypes.APIInterfaceGrpc, invalid, valid),
		grpcStaticProvider("COSMOSHUB", "c2", spectypes.APIInterfaceGrpc, invalid),
		grpcStaticProvider("SUI", "s1", spectypes.APIInterfaceGrpc, invalid),
		grpcStaticProvider("ETH1", "e1", spectypes.APIInterfaceJsonRPC, common.GrpcConfig{DescriptorSource: "bogus"}),
	}
	backup := []*routersession.RPCStaticProviderEndpoint{grpcStaticProvider("SUI", "s2", spectypes.APIInterfaceGrpc, invalid, valid)}

	keptStatic, keptBackup := refuseGRPCConfigs(static, backup)
	require.Len(t, keptStatic, 3, "c2 lost its only url; the rest stay")
	require.Equal(t, "c1", keptStatic[0].Name)
	require.Len(t, keptStatic[0].NodeUrls, 1, "c1 keeps its valid url")
	require.Same(t, static[2], keptStatic[1], "SUI's only static url is kept: the chain has no other")
	require.Same(t, static[3], keptStatic[2], "a jsonrpc provider is not checked")
	require.Len(t, keptBackup, 1)
	require.Len(t, keptBackup[0].NodeUrls, 1, "a backup's invalid url is refused")
}

// Configs the router refused before, for urls that resolve definitions differently, start (MAG-5134):
// no url is refused, nothing is dropped, and nothing is warned of. The urls share definitions only
// within their group (routersession.ChainDescriptorGroups).
func TestDecideGRPCConfigs_ConfigsThatMixDescriptorSourcesStart(t *testing.T) {
	reflection := common.GrpcConfig{}
	file := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile, DescriptorSetPath: "/etc/cosmos.pb"}
	hybrid := common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid, DescriptorSetPath: "/etc/cosmos.pb"}
	for name, config := range map[string]struct {
		static, backup []*routersession.RPCStaticProviderEndpoint
	}{
		"a reflection primary, a backup with two file urls": {
			static: []*routersession.RPCStaticProviderEndpoint{grpcStaticProvider("COSMOSHUB", "primary", spectypes.APIInterfaceGrpc, reflection)},
			backup: []*routersession.RPCStaticProviderEndpoint{grpcStaticProvider("COSMOSHUB", "backup", spectypes.APIInterfaceGrpc, file, file)},
		},
		"a hybrid primary with a path, a default backup": {
			static: []*routersession.RPCStaticProviderEndpoint{grpcStaticProvider("COSMOSHUB", "primary", spectypes.APIInterfaceGrpc, hybrid)},
			backup: []*routersession.RPCStaticProviderEndpoint{grpcStaticProvider("COSMOSHUB", "backup", spectypes.APIInterfaceGrpc, reflection)},
		},
		"two primaries, reflection and hybrid": {
			static: []*routersession.RPCStaticProviderEndpoint{
				grpcStaticProvider("COSMOSHUB", "p1", spectypes.APIInterfaceGrpc, reflection),
				grpcStaticProvider("COSMOSHUB", "p2", spectypes.APIInterfaceGrpc, hybrid),
			},
		},
	} {
		t.Run(name, func(t *testing.T) {
			verdict := decideGRPCConfigs(config.static, config.backup)
			require.Empty(t, verdict.refusals)
			require.Empty(t, verdict.warnings)
			require.Equal(t, config.static, verdict.static)
			require.Equal(t, config.backup, verdict.backup)
		})
	}
}

// A single-chain router whose only gRPC url declares hybrid with no descriptor-set-path boots, as it
// did before: the url runs as reflection alone, and is warned of (MAG-5134).
func TestDecideGRPCConfigs_HybridWithoutAPathBoots(t *testing.T) {
	static := []*routersession.RPCStaticProviderEndpoint{grpcStaticProvider("SUI", "s1", spectypes.APIInterfaceGrpc,
		common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceHybrid})}

	verdict := decideGRPCConfigs(static, nil)

	require.Equal(t, static, verdict.static, "the url is kept")
	require.Empty(t, verdict.refusals)
	require.Len(t, verdict.warnings, 1, "and warned of")
}

// relayPinned sends body to server's JSON-RPC listener pinned to the provider named name, and returns
// what the client got: the status, the body and the headers.
func relayPinned(t *testing.T, server *RPCSmartRouterServer, name, body string) (status int, reply string, header http.Header) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	request.Header.Set(common.SELECT_PROVIDER_HEADER_NAME, name)
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	defer response.Body.Close()
	read, err := io.ReadAll(response.Body)
	require.NoError(t, err)
	return response.StatusCode, string(read), response.Header
}

// A provider every url of which boot refused for its grpc-config is still a name the config has, so a
// request pinned to it gets the unavailable reply, not the "not configured" refusal (Part I R-Q,
// MAG-5134). Driven through boot's own order (bootDirectRPCLists): the names are read from the config
// as written, and then the urls are refused.
func TestRefusedProviderIsUnavailableNotUnconfigured(t *testing.T) {
	u := newFakeUpstreams(t)
	configured := []*routersession.RPCStaticProviderEndpoint{
		{Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upArchive)}}},
		grpcStaticProvider("COSMOSHUB", "cosmos-1", spectypes.APIInterfaceGrpc, common.GrpcConfig{}),
		grpcStaticProvider("COSMOSHUB", "refused-1", spectypes.APIInterfaceGrpc, common.GrpcConfig{DescriptorSource: common.GrpcDescriptorSourceFile}),
	}
	static, backup, names := bootDirectRPCLists(configured, nil)
	require.Len(t, static, 2, "setup: boot refused refused-1's only url")
	_, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", static, backup, nil, func(options *rpcSmartRouterStartOptions) {
		options.configuredProviderNames = names
	})

	const read = `{"jsonrpc":"2.0","id":1,"method":"eth_getCode","params":["0x1111111111111111111111111111111111111111","latest"]}`
	const write = `{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction","params":["0xf86c"]}`

	// The router's PROVIDER_UNAVAILABLE at main's status (MAG-5247): the reply names the router error,
	// not the internal "Selected provider not available" text, which stays in its log line.
	status, body, _ := relayPinned(t, server, "refused-1", read)
	require.Equal(t, http.StatusInternalServerError, status, body)
	require.Contains(t, body, `"router_error":"PROVIDER_UNAVAILABLE"`, "a configured provider that lost every url is unavailable")
	status, body, header := relayPinned(t, server, "refused-1", write)
	require.Equal(t, http.StatusOK, status, body)
	require.Contains(t, body, `"router_error":"PROVIDER_UNAVAILABLE"`, "a write pinned to it is told the provider cannot be asked")
	require.Equal(t, writeOutcomeNotSent, header.Get(common.WRITE_OUTCOME_HEADER_NAME))

	status, body, _ = relayPinned(t, server, "nobody", read)
	require.Equal(t, http.StatusBadRequest, status, "the control: a name the config does not have is refused as not configured")
	require.Contains(t, body, routersession.SelectedProviderNotConfiguredError.Error())
}
