package rpcsmartrouter

import (
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// labelValuesContaining gathers, off the default registry, the values of label on family's series
// whose value of that label contains marker.
func labelValuesContaining(t *testing.T, family, label, marker string) map[string]bool {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	values := map[string]bool{}
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
		for _, metric := range f.GetMetric() {
			for _, pair := range metric.GetLabel() {
				if pair.GetName() == label && strings.Contains(pair.GetValue(), marker) {
					values[pair.GetValue()] = true
				}
			}
		}
	}
	return values
}

// The canonical endpoint_id copies provider_address. That makes them one label only if
// provider_address holds the very string endpoint_id holds on the rpc_endpoint_* families: the
// provider entry's name, as configured, mixed case included. The dead provider fails verification
// at boot and is in none of these. The verification families' provider is the configured name too:
// publishVerificationFailedLocked reads a provider as admitted when its name is a session's
// PublicAddress, the value provider_address carries.
func TestCanonicalEndpointID_IsOneNameAcrossFamilies(t *testing.T) {
	const good, dead = "Label-Identity-Good", "Label-Identity-Dead"
	up := newFakeUpstreams(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: good, ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL("/good/" + upArchive)}}},
		{Name: dead, ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL("/dead/" + upDead)}}},
	}, nil, nil)
	relayGetBalance(t, server)

	want := map[string]bool{good: true}
	require.Eventually(t, func() bool {
		return len(labelValuesContaining(t, "smartrouter_requests_total", "provider_address", "Label-Identity")) > 0
	}, 5*time.Second, 20*time.Millisecond)
	require.Equal(t, want, labelValuesContaining(t, "rpc_endpoint_latest_block", "endpoint_id", "Label-Identity"))
	require.Equal(t, want, labelValuesContaining(t, "smartrouter_requests_total", "provider_address", "Label-Identity"))
	require.Equal(t, want, labelValuesContaining(t, "smartrouter_requests_total", "endpoint_id", "Label-Identity"))
	require.Equal(t, want, labelValuesContaining(t, "smartrouter_node_errors_total", "provider_address", "Label-Identity"))
	require.Equal(t, want, labelValuesContaining(t, "smartrouter_csm_provider_blocked", "provider_address", "Label-Identity"))
	require.Equal(t, want, labelValuesContaining(t, "smartrouter_csm_provider_blocked", "endpoint_id", "Label-Identity"))
}
