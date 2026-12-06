package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// methodLabels is every value of a method or function label gatherer's series carry for spec on
// apiInterface.
func methodLabels(t *testing.T, gatherer prometheus.Gatherer, spec, apiInterface string) map[string]bool {
	t.Helper()
	families, err := gatherer.Gather()
	require.NoError(t, err)
	values := map[string]bool{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["spec"] != spec || labels["apiInterface"] != apiInterface {
				continue
			}
			for _, name := range []string{"method", "function"} {
				if value, ok := labels[name]; ok {
					values[value] = true
				}
			}
		}
	}
	return values
}

// MAG-5258 through the real boot and a real request: a REST endpoint registers its chain's route
// words with the router's metrics, and a request that matches no api is labelled by its own path,
// with the route words its spec names kept and the values replaced. COSMOSHUB serves
// .../withdraw_address over GET, so a POST to it matches no api (COSMOSHUB has a POST collection, so
// the request is relayed as an unlisted read). Its label keeps "withdraw_address", 16 characters,
// and loses the address beside it; without the registration both would be {}.
func TestARealUnmatchedRESTRequestIsLabelledByItsShape(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{}`))
	}))
	t.Cleanup(node.Close)

	server := bootEndpoint(t, "COSMOSHUB", spectypes.APIInterfaceRest, "../../specs/", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest,
		// The node answers {} to everything, so it skips the spec's checks, as a url may (skip-verifications).
		NodeUrls: []common.NodeUrl{{Url: node.URL, SkipVerifications: []string{common.SkipVerificationsWildcard}}},
	}}, nil, nil)

	const path = "/cosmos/distribution/v1beta1/delegators/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/withdraw_address"
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 5_258_300), relayEndShortWait)
	defer cancel()
	parsed, err := server.chainParser.ParseMsg(path, []byte("{}"), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, chainlib.DefaultApiName+path, parsed.GetApi().GetName(), "precondition: no api matched, so the api is named by the path")
	_, err = server.SendRelay(ctx, path, "{}", http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	require.NoError(t, err)

	labels := methodLabels(t, prometheus.DefaultGatherer, "COSMOSHUB", spectypes.APIInterfaceRest)
	require.True(t, labels["Default-/cosmos/distribution/v1beta1/delegators/{}/withdraw_address"],
		"the spec's route word stays and the address is replaced; labels written: %v", labels)
	require.False(t, labels["Default-"+path], "the address never reaches a label")
}

// MAG-5258 on Tendermint RPC, through its real parser: a URI GET's unlisted name carries the path's
// leading slash, so its label is read as a path (never a batch, "&" included), with COSMOSHUB's
// Tendermint method names kept as route words. A JSON-RPC body's unlisted name has no slash and keeps
// main's rule, however long, and a body batch keeps its batch: signature.
func TestAnUnmatchedTendermintURIIsLabelledByItsShape(t *testing.T) {
	parser := relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	words := chainlib.RouteWords(parser, spectypes.APIInterfaceTendermintRPC)
	require.Contains(t, words, "consensus_params", "precondition: the spec's Tendermint method names are its route words")

	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	manager.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, words)

	const address = "cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"
	for _, tc := range []struct{ uri, body, label string }{
		{uri: "unlisted_method/" + address + "/x?height=5", label: "Default-/unlisted_method/{}/x"},
		{uri: "consensus_params/" + address, label: "Default-/consensus_params/{}"},
		{uri: "unlisted&" + address, label: "Default-/{}"},
		{uri: "unlisted_method/" + address + "&x/y", label: "Default-/unlisted_method/{}/y"},
		{body: `{"jsonrpc":"2.0","id":1,"method":"dump_consensus_state_v2","params":[]}`, label: "Default-dump_consensus_state_v2"},
		{body: `[{"jsonrpc":"2.0","id":1,"method":"status","params":[]},{"jsonrpc":"2.0","id":2,"method":"not_a_method","params":[]}]`, label: "batch:Default-not_a_method+status"},
	} {
		// The URI listener hands a GET over with no connection type, as the parser's own tests do.
		message, err := parser.ParseMsg(tc.uri, []byte(tc.body), "", nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, "%s%s", tc.uri, tc.body)
		name := message.GetApi().GetName()
		manager.RecordRouterEndToEndLatency("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name, 1)
		labels := methodLabels(t, registry, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
		require.True(t, labels[tc.label], "%s%s (named %q) is labelled %s; labels written: %v", tc.uri, tc.body, name, tc.label, labels)
	}
	for label := range methodLabels(t, registry, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC) {
		require.NotContains(t, label, address, "no address in a label")
	}
}

// MAG-5258 through the real boot of a Tendermint RPC endpoint and a real URI GET: the endpoint
// registers its chain's Tendermint method names as route words, so the unlisted
// consensus_params/<address> is labelled Default-/consensus_params/{}. Without the registration,
// consensus_params, 16 characters, would read {} too.
func TestBootRegistersTheChainsTendermintRouteWords(t *testing.T) {
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
	}))
	t.Cleanup(node.Close)

	server := bootEndpoint(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "../../specs/", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceTendermintRPC,
		// The node answers the same to everything, so it skips the spec's checks, as a url may.
		NodeUrls: []common.NodeUrl{{Url: node.URL, SkipVerifications: []string{common.SkipVerificationsWildcard}}},
	}}, nil, nil)

	const uri = "consensus_params/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq"
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 5_258_400), relayEndShortWait)
	defer cancel()
	// The URI listener's own call: the path and query, no body, no connection type.
	_, err := server.SendRelay(ctx, uri, "", "", relayEndNoCustomerID, "", nil, nil)
	require.NoError(t, err)

	labels := methodLabels(t, prometheus.DefaultGatherer, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	require.True(t, labels["Default-/consensus_params/{}"], "the spec's method name stays and the address is replaced; labels written: %v", labels)
}
