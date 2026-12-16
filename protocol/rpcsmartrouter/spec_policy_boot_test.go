package rpcsmartrouter

import (
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/specvalidate"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// specPolicySeries reads, from the default registry, the boot check's gauge for chainID's jsonrpc
// endpoint and its counter, each by reason.
func specPolicySeries(t *testing.T, chainID string) (fallback, dropped map[string]float64) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	fallback, dropped = map[string]float64{}, map[string]float64{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			switch family.GetName() {
			case "smartrouter_spec_policy_fallback":
				if labels["spec"] == chainID && labels["apiInterface"] == spectypes.APIInterfaceJsonRPC {
					fallback[labels["reason"]] = metric.GetGauge().GetValue()
				}
			case "smartrouter_spec_errors_section_dropped_total":
				if labels["chain_id"] == chainID {
					dropped[labels["reason"]] = metric.GetCounter().GetValue()
				}
			}
		}
	}
	return fallback, dropped
}

// MAG-5847's done-when, through the real boot: a deliberately invalid errors section on a test chain
// loads in fallback, the endpoint boots (its listener comes up), and the gauge and the counter show
// it: 1 for its interface and reason, 0 for every other reason (PRD §5.6, §8.3). Each reason is
// published the same way: a chain whose parent's section fails (dependency_invalid) and one whose
// section carries a key this router doesn't know (schema_unknown). A sibling chain whose section
// passes boots at 0 on every reason.
//
// The counter is read as what this boot added: the default registry outlives a test, and each boot
// builds its own metrics manager, so a second run in one process counts again (-count=2).
func TestBootPublishesTheErrorsSectionItDropped(t *testing.T) {
	dir := t.TempDir()
	specPath := filepath.Join(dir, "policy.json")
	// Each test chain imports ETH1, directly or through POLICYBAD, so it serves ETH1's apis and the
	// fake upstreams answer its checks.
	chain := func(index, imports, errors string) string {
		raw := `{"index": "` + index + `", "name": "` + index + `", "enabled": true, "imports": [` + imports + `],
			"block_distance_for_finalized_data": 8, "blocks_in_finalization_proof": 3, "average_block_time": 13000,
			"allowed_block_lag_for_qos_sync": 2`
		if errors != "" {
			raw += `, "errors": ` + errors
		}
		return raw + `}`
	}
	invalid := `{"schema_version": 1, "rows": [{"id": "eth.made_up", "interface": "jsonrpc", "code": -32000, "error": "CHAIN_SOLANA_MADE_UP", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`
	unknownKey := `{"schema_version": 1, "rows": [], "colour": "red"}`
	valid := `{"schema_version": 1, "inherit": false}`
	specs := []string{
		chain("POLICYBAD", `"ETH1"`, invalid),
		chain("POLICYKID", `"POLICYBAD"`, ""),
		chain("POLICYODD", `"ETH1"`, unknownKey),
		chain("POLICYOK", `"ETH1"`, valid),
	}
	require.NoError(t, os.WriteFile(specPath, []byte(`{"proposal": {"specs": [`+strings.Join(specs, ",")+`]}}`), 0o600))
	specPaths := "../../specs/ethereum.json," + specPath

	for _, tc := range []struct {
		chainID, reason string
	}{
		{"POLICYBAD", specvalidate.ReasonRuleViolation},
		{"POLICYKID", specvalidate.ReasonDependencyInvalid},
		{"POLICYODD", specvalidate.ReasonSchemaUnknown},
		{"POLICYOK", ""},
	} {
		t.Run(tc.chainID, func(t *testing.T) {
			_, before := specPolicySeries(t, tc.chainID)
			u := newFakeUpstreams(t)
			bootEndpoint(t, tc.chainID, spectypes.APIInterfaceJsonRPC, specPaths, []*routersession.RPCStaticProviderEndpoint{{
				Name: "primary-1", ChainID: tc.chainID, ApiInterface: spectypes.APIInterfaceJsonRPC,
				NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary-1/" + upArchive)}},
			}}, nil, nil)

			fallback, dropped := specPolicySeries(t, tc.chainID)
			for _, reason := range specvalidate.Reasons {
				want := 0.0
				if reason == tc.reason {
					want = 1
				}
				require.Contains(t, fallback, reason, "every reason is written at boot")
				require.Equal(t, want, fallback[reason], "smartrouter_spec_policy_fallback reason=%s", reason)
				require.Contains(t, dropped, reason, "every reason is written at boot")
				require.Equal(t, want, dropped[reason]-before[reason], "smartrouter_spec_errors_section_dropped_total reason=%s, this boot's count", reason)
			}
		})
	}
}
