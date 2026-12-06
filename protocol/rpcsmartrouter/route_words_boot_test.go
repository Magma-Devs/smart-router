package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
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

// MAG-5258 on Tendermint RPC, through its real parser: a URI GET's unmatched name has its leading
// slash dropped (unlisted_method/<value>/x), and its label is split on "/" all the same, with
// COSMOSHUB's Tendermint method names kept as route words.
func TestAnUnmatchedTendermintURIIsLabelledByItsShape(t *testing.T) {
	parser := relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
	words := chainlib.RouteWords(parser, spectypes.APIInterfaceTendermintRPC)
	require.Contains(t, words, "consensus_params", "precondition: the spec's Tendermint method names are its route words")

	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	manager.RegisterRouteWords("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, words)

	for _, tc := range []struct{ uri, label string }{
		{"unlisted_method/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/x?height=5", "Default-unlisted_method/{}/x"},
		{"consensus_params/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t", "Default-consensus_params/{}"},
	} {
		// The URI listener hands a GET over with no connection type, as the parser's own tests do.
		message, err := parser.ParseMsg(tc.uri, nil, "", nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, tc.uri)
		name := message.GetApi().GetName()
		require.False(t, strings.HasPrefix(strings.TrimPrefix(name, chainlib.DefaultApiName), "/"), "precondition: the parser names a URI without its leading slash: %q", name)
		manager.RecordRouterEndToEndLatency("COSMOSHUB", spectypes.APIInterfaceTendermintRPC, name, 1)
		require.True(t, methodLabels(t, registry, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)[tc.label],
			"%s (named %q) is labelled %s; labels written: %v", tc.uri, name, tc.label, methodLabels(t, registry, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC))
	}
}
