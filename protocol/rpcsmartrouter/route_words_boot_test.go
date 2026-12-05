package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// endToEndLatencyFunctions is every function label smartrouter_end_to_end_latency_milliseconds
// carries for spec on apiInterface, from the default registry the booted router writes to.
func endToEndLatencyFunctions(t *testing.T, spec, apiInterface string) map[string]bool {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	functions := map[string]bool{}
	for _, family := range families {
		if family.GetName() != "smartrouter_end_to_end_latency_milliseconds" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["spec"] == spec && labels["apiInterface"] == apiInterface {
				functions[labels["function"]] = true
			}
		}
	}
	return functions
}

// MAG-5258 through the real boot: a REST endpoint registers its chain's route words with the
// router's metrics, so a request that matched no api keeps a route word of 16 or more characters
// its spec names ("withdraw_address", COSMOSHUB's distribution api) and loses the address beside
// it. Without the registration both segments would be {}.
func TestBootRegistersTheChainsRESTRouteWords(t *testing.T) {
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

	const unmatched = "Default-/cosmos/distribution/v1beta1/delegators/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/withdraw_address/"
	server.smartRouterEndpointMetrics.RecordRouterEndToEndLatency("COSMOSHUB", spectypes.APIInterfaceRest, unmatched, 1)

	functions := endToEndLatencyFunctions(t, "COSMOSHUB", spectypes.APIInterfaceRest)
	require.True(t, functions["Default-/cosmos/distribution/v1beta1/delegators/{}/withdraw_address/"],
		"the spec's route word stays and the address is replaced; labels written: %v", functions)
}
