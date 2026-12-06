package metrics

import (
	"encoding/json"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The side by side's counters (PRD §7 Step 1, §9; MAG-5606): a hit per spec row that read a node
// error, and a mismatch per disagreement at the family stage, labelled with what the switch's
// windows read: chain, interface, kind, row, both verdicts and scope.
func TestInitSpecRowsMetricsCountsHitsAndMismatches(t *testing.T) {
	InitSpecRowsMetrics()
	const chainID = "MAG5606METRICS"
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID, Imports: []string{"SOLANA"}}, "SOLANA": {Index: "SOLANA"}})
	common.RegisterChainErrorPolicy(chainID, common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		Rows: []*spectypes.ErrorRow{
			{ID: "solana.unhealthy", Interface: spectypes.InterfaceList{"jsonrpc"}, Code: json.RawMessage(`-32005`), Error: "NODE_SOLANA_UNHEALTHY", Class: "C5", Source: "s"},
			{ID: "solana.renamed", Interface: spectypes.InterfaceList{"jsonrpc"}, Code: json.RawMessage(`-32002`), Error: "CHAIN_SOLANA_OTHER_NAME", Class: "C2", Source: "s"},
		},
	}, false))
	record := func(code string, text string) common.ErrorRecord {
		return common.ErrorRecord{Interface: "jsonrpc", Status: 200, Code: json.Number(code), Text: text}
	}
	common.ObserveSpecRows(chainID, []common.ErrorRecord{
		record("-32005", "Node is unhealthy"),             // agree: a hit
		record("-32002", "Transaction simulation failed"), // differ
		record("-32004", "Block not available"),           // code_only
	}, common.ReplyContext{IsWrite: true})

	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	hits, mismatches := map[string]float64{}, map[string]map[string]string{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := labelsOf(metric)
			if labels["chain_id"] != chainID {
				continue
			}
			require.Equal(t, "jsonrpc", labels["apiInterface"])
			require.Equal(t, "write", labels["scope"])
			require.Equal(t, chainID, labels["spec"], "%s carries spec beside chain_id", family.GetName())
			switch family.GetName() {
			case "smartrouter_spec_error_rows_hits_total":
				hits[labels["row_id"]] += metric.GetCounter().GetValue()
			case "smartrouter_spec_error_rows_mismatch_total":
				require.Equal(t, 1.0, metric.GetCounter().GetValue())
				mismatches[labels["kind"]] = labels
			}
		}
	}
	require.Equal(t, map[string]float64{"solana.unhealthy": 1, "solana.renamed": 1}, hits)
	require.Len(t, mismatches, 2)
	require.Equal(t, "solana.renamed", mismatches["differ"]["row_id"])
	require.Equal(t, "CHAIN_SOLANA_SIMULATION_FAILED", mismatches["differ"]["code_error"])
	require.Equal(t, "CHAIN_SOLANA_OTHER_NAME", mismatches["differ"]["spec_error"])
	require.Equal(t, "", mismatches["code_only"]["row_id"])
	require.Equal(t, "CHAIN_BLOCK_NOT_FOUND", mismatches["code_only"]["code_error"])
	require.Equal(t, "", mismatches["code_only"]["spec_error"])
}
