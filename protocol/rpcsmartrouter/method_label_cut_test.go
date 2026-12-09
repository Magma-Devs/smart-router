package rpcsmartrouter

import (
	"net/http"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// An unlisted method on a chain whose listed names are all short keeps its own label when it is
// within the 64-byte cut (Part I line 904): BTC lists nothing longer than 23 bytes, and
// signrawtransactionwithkey, a bitcoind method the spec does not list, is 25. A longer unlisted name,
// through the same real parser, is cut to its first 64 bytes.
func TestAnUnlistedMethodWithinTheCutKeepsItsLabelOnAShortNamedChain(t *testing.T) {
	parser := relayEndSpecParser(t, "BTC", spectypes.APIInterfaceJsonRPC)
	nameOf := func(method string) string {
		t.Helper()
		body := `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":[]}`
		message, err := parser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		return message.GetApi().GetName()
	}
	near := nameOf("signrawtransactionwithkey")
	require.Equal(t, chainlib.DefaultApiName+"signrawtransactionwithkey", near, "precondition: BTC does not list it")
	long := nameOf("signrawtransactionwithkey" + strings.Repeat("k", 100))

	registry := prometheus.NewRegistry()
	manager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
	for _, name := range []string{near, long} {
		manager.RecordDirectRelayEnd("BTC", spectypes.APIInterfaceJsonRPC, "node-1", name, 1, metrics.RelayOutcomeSuccess, &metrics.RelayMetrics{})
	}
	labels := methodLabels(t, registry, "BTC", spectypes.APIInterfaceJsonRPC)
	require.True(t, labels[near], "the 25-byte name keeps its own label; labels written: %v", labels)
	require.True(t, labels[long[:64]], "the longer name is cut to 64 bytes; labels written: %v", labels)
	require.Len(t, labels, 2, "labels written: %v", labels)
}
