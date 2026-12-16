package rpcsmartrouter

import (
	"net/http"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
)

// specLockSeries reads, from the default registry, smartrouter_spec_lock_enforced{rule="stateful"} for
// chainID's endpoint on apiInterface. found is false when the boot wrote no such series.
func specLockSeries(t *testing.T, chainID, apiInterface string) (value float64, found bool) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "smartrouter_spec_lock_enforced" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["spec"] == chainID && labels["apiInterface"] == apiInterface && labels["rule"] == metrics.SpecLockRuleStateful {
				return metric.GetGauge().GetValue(), true
			}
		}
	}
	return 0, false
}

// MAG-5593's done-when through the real boot (PRD §8.3): a chain whose spec declares a write without
// stateful 1 boots with that write loaded stateful, and smartrouter_spec_lock_enforced reads, for its
// chain and interface, how many writes the lock forced. Before this, only the setter had a test, so a
// call site that wrote the wrong count, or none, passed every test.
//
//   - LOCKBAD redeclares two of ETH1's writes in ETH1's jsonrpc collection: eth_sendRawTransaction at
//     stateful 0, and eth_sendTransaction at stateful 2, a level no reader relays to every provider. Both
//     sit in one collection, so the gauge reads 2 only if it counts writes, not collections.
//   - LOCKKID imports LOCKBAD and declares nothing. It inherits both writes as LOCKBAD declares them.
//     The lock runs on the expanded spec, so it forces them for LOCKKID too, and the gauge reads 2. A
//     lock that ran before expansion would find no apis on LOCKKID and leave both writes reads.
//   - LOCKOK imports ETH1 and changes nothing: the gauge is written for it at 0.
func TestBootPublishesTheWritesTheLockForced(t *testing.T) {
	dir := t.TempDir()
	specPath := filepath.Join(dir, "lock.json")
	chain := func(index, imports, collections string) string {
		raw := `{"index": "` + index + `", "name": "` + index + `", "enabled": true, "imports": [` + imports + `],
			"block_distance_for_finalized_data": 8, "blocks_in_finalization_proof": 3, "average_block_time": 13000,
			"allowed_block_lag_for_qos_sync": 2`
		if collections != "" {
			raw += `, "api_collections": ` + collections
		}
		return raw + `}`
	}
	write := func(name string, stateful int) string {
		return `{"name": "` + name + `", "enabled": true, "compute_units": 10,
			"block_parsing": {"parser_arg": ["latest"], "parser_func": "DEFAULT"},
			"category": {"deterministic": false, "stateful": ` + strconv.Itoa(stateful) + `, "hanging_api": true}}`
	}
	cleared := `[{"enabled": true,
		"collection_data": {"api_interface": "jsonrpc", "internal_path": "", "type": "POST", "add_on": ""},
		"apis": [` + write("eth_sendRawTransaction", 0) + `, ` + write("eth_sendTransaction", 2) + `]}]`
	specs := []string{
		chain("LOCKBAD", `"ETH1"`, cleared),
		chain("LOCKKID", `"LOCKBAD"`, ""),
		chain("LOCKOK", `"ETH1"`, ""),
	}
	require.NoError(t, os.WriteFile(specPath, []byte(`{"proposal": {"specs": [`+strings.Join(specs, ",")+`]}}`), 0o600))
	specPaths := "../../specs/ethereum.json," + specPath

	for _, tc := range []struct {
		chainID string
		forced  float64
	}{
		{"LOCKBAD", 2},
		{"LOCKKID", 2},
		{"LOCKOK", 0},
	} {
		t.Run(tc.chainID, func(t *testing.T) {
			u := newFakeUpstreams(t)
			server := bootEndpoint(t, tc.chainID, spectypes.APIInterfaceJsonRPC, specPaths, []*routersession.RPCStaticProviderEndpoint{{
				Name: "primary-1", ChainID: tc.chainID, ApiInterface: spectypes.APIInterfaceJsonRPC,
				NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary-1/" + upArchive)}},
			}}, nil, nil)

			value, found := specLockSeries(t, tc.chainID, spectypes.APIInterfaceJsonRPC)
			require.True(t, found, "the gauge is written at boot for every endpoint, 0 included")
			require.Equal(t, tc.forced, value, "smartrouter_spec_lock_enforced{spec=%s, apiInterface=jsonrpc, rule=stateful}", tc.chainID)

			// What the gauge reports is what the chain serves: both writes reach the parser stateful.
			for _, method := range []string{"eth_sendRawTransaction", "eth_sendTransaction"} {
				chainMessage, err := server.chainParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","method":"`+method+`","params":["0x01"],"id":1}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err, method)
				require.Equal(t, speckeeper.StatefulAllProviders, chainMessage.GetApi().Category.Stateful, "%s on %s is relayed stateful", method, tc.chainID)
			}
		})
	}
}
