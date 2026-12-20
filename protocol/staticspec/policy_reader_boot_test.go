package staticspec

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/specvalidate"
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
// does a chain with no section anywhere. Load has no bundle, so the policy is counted beside the
// router's own rows and never acts (PRD §5.4).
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
	require.False(t, policy.Bundled(), "a router without a bundle never acts on its rows")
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

// Only bundled rows may act (PRD §5.4): a router with a bundle registers every chain's policy as
// bundled, from the bundled section whatever source its apis came from, so the switch can let it act.
// A router without one, as the released image runs, counts its sources' rows and never uses them.
func TestLoadSpecFromCatalogRegistersABundledPolicyOnlyFromTheBundle(t *testing.T) {
	t.Cleanup(func() { common.RegisterChainErrorPolicy("SOLANA", nil) })
	load := func(bundle string, sources ...string) *common.ChainErrorPolicy {
		t.Helper()
		catalog, err := LoadSpecCatalog(context.Background(), bundle, sources, "", "")
		require.NoError(t, err)
		parser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		_, err = LoadSpecFromCatalog(parser, catalog, routersession.RPCEndpoint{ChainID: "SOLANA", ApiInterface: spectypes.APIInterfaceJsonRPC})
		require.NoError(t, err)
		return common.ChainErrorPolicyOf("SOLANA")
	}

	bundled := load(solanaBundle(t))
	require.NotNil(t, bundled)
	require.True(t, bundled.Bundled(), "the bundle's rows may act")
	require.Len(t, bundled.Section().Rows, 3)

	// A source whose SOLANA has no rows: its apis load over the bundle, the bundled rows act.
	var proposal struct {
		Proposal struct {
			Specs []map[string]json.RawMessage `json:"specs"`
		} `json:"proposal"`
	}
	require.NoError(t, json.Unmarshal([]byte(fixture(t, "../specvalidate/testdata/specs/solana.json")), &proposal))
	require.Len(t, proposal.Proposal.Specs, 1)
	proposal.Proposal.Specs[0]["errors"] = json.RawMessage(`{"schema_version": 1, "rows": []}`)
	rowless, err := json.Marshal(proposal)
	require.NoError(t, err)
	overBundle := load(solanaBundle(t), specFolder(t, "", map[string]string{"solana.json": string(rowless)}))
	require.NotNil(t, overBundle)
	require.True(t, overBundle.Bundled())
	require.Len(t, overBundle.Section().Rows, 3, "the bundled section, not the source's")

	// No bundle: the source's own rows, counted and never used.
	source := specFolder(t, "", map[string]string{"solana.json": fixture(t, "../specvalidate/testdata/specs/solana.json")})
	unbundled := load(filepath.Join(t.TempDir(), "no-bundle"), source)
	require.NotNil(t, unbundled)
	require.False(t, unbundled.Bundled(), "a router without a bundle never acts on its rows")
	require.Len(t, unbundled.Section().Rows, 3)
}

// PRD §5.6 and §8.3, revision 15: a chain with "inherit": false keeps its parents' shapes, so a parent
// whose section fails takes it down at boot: dependency_invalid on the fallback gauge, and no policy,
// so it reads neither its parents' shapes nor any row. While the parent passes, the same chain reads 0
// and keeps the parent's shape, with no rows.
func TestStaticSpecLoadAnOptedOutChainFallsBackWithItsParent(t *testing.T) {
	t.Cleanup(func() { common.RegisterChainErrorPolicy("POLOPTOUT", nil) })
	const shape = `{"id": "pol.shape", "interface": "jsonrpc", "code": "/error/data/code", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}`
	optOut := policySpec("POLOPTOUT", `"POLOPTPARENT"`, `{"schema_version": 1, "inherit": false}`)

	failing := policySpec("POLOPTPARENT", "", `{"schema_version": 1, "shapes": [`+shape+`], "rows": [
		{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`)
	report, spec := loadPolicy(t, "POLOPTOUT", failing, optOut)
	require.Equal(t, specvalidate.ReasonDependencyInvalid, report.PolicyFallbackReason())
	require.True(t, spec.Errors.Refused())
	require.Nil(t, common.ChainErrorPolicyOf("POLOPTOUT"), "no policy: not even the parent's shapes")

	passing := policySpec("POLOPTPARENT", "", `{"schema_version": 1, "shapes": [`+shape+`]}`)
	report, _ = loadPolicy(t, "POLOPTOUT", passing, optOut)
	require.Empty(t, report.PolicyFallbackReason())
	policy := common.ChainErrorPolicyOf("POLOPTOUT")
	require.NotNil(t, policy)
	require.Empty(t, policy.Section().Rows)
	require.Len(t, policy.Shapes(), 1)
}
