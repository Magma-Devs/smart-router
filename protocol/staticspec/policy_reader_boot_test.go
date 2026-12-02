package staticspec

import (
	"context"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

func rowIDs(section *spectypes.ErrorsSection) []string {
	ids := make([]string, 0, len(section.Rows))
	for _, row := range section.Rows {
		ids = append(ids, row.ID)
	}
	return ids
}

// The boot registers each chain's effective policy, its imports' rows included (PRD §2.5; MAG-5606).
// A chain whose section the boot check refuses registers none and runs on the router's own rules, as
// does a chain with no section anywhere. A loaded source's rows never act (PRD §5.4): the policy is
// counted beside the router's own rows, never bundled.
func TestStaticSpecLoadRegistersTheChainsEffectivePolicy(t *testing.T) {
	t.Cleanup(func() {
		for _, chainID := range []string{"POLREADCHILD", "POLREADBAD", "POLREADBARE"} {
			common.RegisterChainErrorPolicy(chainID, nil)
		}
	})
	parent := policySpec("POLREADPARENT", "", validPolicy)
	child := policySpec("POLREADCHILD", `"POLREADPARENT"`, `{"schema_version": 1, "rows": [
		{"id": "solana.pol_own", "interface": "jsonrpc", "code": -40001, "error": "CHAIN_SOLANA_POL_OWN", "class": "C2", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`)
	_, spec := loadPolicy(t, "POLREADCHILD", parent, child)
	require.True(t, spec.Errors.Effective(), "the parser gets the chain's effective section")

	policy := common.ChainErrorPolicyOf("POLREADCHILD")
	require.NotNil(t, policy)
	require.Equal(t, []string{"solana.pol_own", "solana.node_unhealthy"}, rowIDs(policy.Section()), "its own row first, then its import's")
	require.False(t, policy.Bundled(), "a loaded source's rows never act")
	require.Contains(t, policy.OwnVerdicts(), "CHAIN_SOLANA_POL_OWN")

	loadPolicy(t, "POLREADBAD", policySpec("POLREADBAD", "", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`))
	require.Nil(t, common.ChainErrorPolicyOf("POLREADBAD"), "a refused section is no policy")

	loadPolicy(t, "POLREADBARE", policySpec("POLREADBARE", "", ""))
	require.Nil(t, common.ChainErrorPolicyOf("POLREADBARE"))
}

// PRD §8.2 "Shapes", MAG-5606's acceptance: a chain with "inherit": false still reads its imports'
// shapes. On CANTO, a broadcast whose tx_response.code is not 0 inside a 200 is a node error, read
// through the Cosmos SDK shape it inherits, though it inherits none of the Cosmos rows.
func TestStaticSpecLoadAnOptedOutChainStillReadsItsImportsShapes(t *testing.T) {
	t.Cleanup(func() { common.RegisterChainErrorPolicy("POLCANTO", nil) })
	const broadcast = "/cosmos/tx/v1beta1/txs"
	restSpec := func(index, imports, errors string) string {
		raw := `{"index": "` + index + `", "name": "` + strings.ToLower(index) + `", "enabled": true, "imports": [` + imports + `],
			"average_block_time": 2000, "block_distance_for_finalized_data": 1, "blocks_in_finalization_proof": 1, "allowed_block_lag_for_qos_sync": 5,
			"api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest", "internal_path": "", "type": "POST", "add_on": ""},
			"apis": [` + api(broadcast, 1, false) + `]}]`
		if errors != "" {
			raw += `, "errors": ` + errors
		}
		return raw + `}`
	}
	cosmos := restSpec("POLCOSMOS", "", `{"schema_version": 1,
		"shapes": [{"id": "cosmossdk.broadcast", "interface": "rest", "methods": ["POST `+broadcast+`"],
			"when": {"at": "/tx_response/code", "not": 0},
			"code": "/tx_response/code", "space": "/tx_response/codespace", "message": "/tx_response/raw_log", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}],
		"rows": [{"id": "cosmossdk.insufficient_funds", "interface": "rest", "code": "sdk/5", "error": "CHAIN_COSMOS_POL_FUNDS", "class": "C2", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`)
	canto := restSpec("POLCANTO", `"POLCOSMOS"`, `{"schema_version": 1, "inherit": false}`)

	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "canto.json"), []byte(`{"proposal": {"specs": [`+cosmos+`,`+canto+`]}}`), 0o600))
	parser, err := chainlib.NewChainParser(spectypes.APIInterfaceRest)
	require.NoError(t, err)
	report, err := Load(context.Background(), parser, []string{dir}, routersession.RPCEndpoint{ChainID: "POLCANTO", ApiInterface: spectypes.APIInterfaceRest}, "", "")
	require.NoError(t, err)
	require.False(t, report.Policy.Fallback(), "%v", report.Policy.Findings)

	policy := common.ChainErrorPolicyOf("POLCANTO")
	require.NotNil(t, policy, "no rows, but a shape to read its replies with")
	require.Empty(t, policy.Section().Rows, "inherit false drops the rows")

	body := []byte(`{"tx_response": {"height": "0", "code": 5, "codespace": "sdk", "raw_log": "insufficient funds: 1uatom < 2uatom"}}`)
	method := common.ErrorRowMethod(spectypes.APIInterfaceRest, "POST", broadcast)
	records := chainlib.RecordsFromReply(policy.Section(), spectypes.APIInterfaceRest, method, 200, body, "")
	require.Len(t, records, 1)
	require.True(t, records[0].InSuccess, "an error inside a success: a node error for the router's decisions")
	require.Equal(t, "sdk/5", records[0].CodeText())
	require.Equal(t, "insufficient funds: 1uatom < 2uatom", records[0].Text)

	// Without the shape the same 200 is the node's answer.
	kind, _ := common.ReadRESTReply(nil, method, false, 200, body)
	require.Equal(t, common.ReplyAnswer, kind)
}
