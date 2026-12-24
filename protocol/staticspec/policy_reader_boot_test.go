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
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/specfetcher"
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
// does a chain with no section anywhere. Load has no bundle and its folder no SPEC_COMMIT, so the
// policy is counted beside the router's own rows and never acts (PRD §5.4).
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
	require.False(t, policy.MayAct(), "a source without a SPEC_COMMIT is not pinned: its rows never act")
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

// Rows may act only when every spec source the router loaded is pinned (PRD §5.4, MAG-5609), a bundle
// mounted at --bundled-spec-dir included: it is pinned when its SPEC_COMMIT names a commit. A router
// with a bundle still takes every chain's section from it, whatever source its apis came from.
// Otherwise it counts the rows and never uses them.
func TestLoadSpecFromCatalogRegistersAPolicyThatMayActOnlyFromPinnedSources(t *testing.T) {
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
	require.True(t, bundled.MayAct(), "a bundle whose SPEC_COMMIT names a commit is pinned")
	require.Len(t, bundled.Section().Rows, 3)

	// A source whose SOLANA has no rows: its apis load over the bundle and the bundled section is the
	// chain's, but the source is not pinned, so no row acts.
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
	require.False(t, overBundle.MayAct(), "an unpinned source over the bundle keeps every row from acting")
	require.Len(t, overBundle.Section().Rows, 3, "the bundled section, not the source's")

	// No bundle and an unpinned source: the source's own rows, counted and never used.
	noBundle := filepath.Join(t.TempDir(), "no-bundle")
	solana := fixture(t, "../specvalidate/testdata/specs/solana.json")
	unpinned := load(noBundle, specFolder(t, "", map[string]string{"solana.json": solana}))
	require.NotNil(t, unpinned)
	require.False(t, unpinned.MayAct(), "a folder without a SPEC_COMMIT is not pinned")
	require.Len(t, unpinned.Section().Rows, 3)

	// No bundle and a pinned folder: its rows may act.
	pinnedFolder := specFolder(t, catalogTestSourceCommit, map[string]string{"solana.json": solana})
	pinned := load(noBundle, pinnedFolder)
	require.NotNil(t, pinned)
	require.True(t, pinned.MayAct(), "a folder whose SPEC_COMMIT names a commit is pinned")
	require.Len(t, pinned.Section().Rows, 3)

	// One unpinned source beside a pinned one: none of the rows act.
	mixed := load(noBundle, pinnedFolder, specFolder(t, "", map[string]string{"other.json": `{"proposal": {"specs": [{"index": "OTHER", "name": "other"}]}}`}))
	require.NotNil(t, mixed)
	require.False(t, mixed.MayAct(), "rows act only when every source is pinned")
}

// PRD §8.3: an unpinned source's rows never act at any stage, and the same rows from a pinned
// source act from the stage that lets them: a lava-specs URL at a branch or a tag is counted only, the
// same URL at a full commit acts, and a fork's URL at that commit does not.
func TestAPinnedSourcesRowsActFromTheStageThatLetsThem(t *testing.T) {
	t.Cleanup(func() {
		common.RegisterChainErrorPolicy("SOLANA", nil)
		common.SetSpecRowsStage(common.SpecRowsStageShadow)
	})
	// The repository serves the validator's SOLANA fixture, as the spec loader reads it.
	served, err := speckeeper.LoadSpecSource(specFolder(t, "", map[string]string{"solana.json": fixture(t, "../specvalidate/testdata/specs/solana.json")}))
	require.NoError(t, err)
	replaceRemoteFetch(t, func(context.Context, string, string) (specfetcher.Result, error) {
		return specfetcher.Result{Specs: served.Specs, Commit: catalogTestSourceCommit}, nil
	})
	policyFrom := func(url string) *common.ChainErrorPolicy {
		t.Helper()
		catalog, err := LoadSpecCatalog(context.Background(), filepath.Join(t.TempDir(), "no-bundle"), []string{url}, "", "")
		require.NoError(t, err)
		parser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		_, err = LoadSpecFromCatalog(parser, catalog, routersession.RPCEndpoint{ChainID: "SOLANA", ApiInterface: spectypes.APIInterfaceJsonRPC})
		require.NoError(t, err)
		policy := common.ChainErrorPolicyOf("SOLANA")
		require.NotNil(t, policy)
		require.Len(t, policy.Section().Rows, 3, "the source's rows are the chain's policy, acting or not")
		return policy
	}

	cases := []struct {
		url    string
		mayAct bool
	}{
		{"https://github.com/magma-devs/lava-specs", false},
		{"https://github.com/magma-devs/lava-specs/tree/main/", false},
		{"https://github.com/magma-devs/lava-specs/tree/v1.8.0/", false},
		{"https://github.com/someone/lava-specs/tree/" + catalogTestSourceCommit + "/", false},
		{"https://github.com/magma-devs/lava-specs/tree/" + catalogTestSourceCommit + "/", true},
	}
	for _, tc := range cases {
		t.Run(tc.url, func(t *testing.T) {
			policy := policyFrom(tc.url)
			require.Equal(t, tc.mayAct, policy.MayAct())
			for _, stage := range common.SpecRowsStages {
				common.SetSpecRowsStage(stage)
				wantRead := tc.mayAct && stage != common.SpecRowsStageShadow
				wantWrite := tc.mayAct && stage == common.SpecRowsStageAll
				require.Equal(t, wantRead, policy.ActsOn(false), "a read at stage %s", stage)
				require.Equal(t, wantWrite, policy.ActsOn(true), "a write at stage %s", stage)
			}
			common.SetSpecRowsStage(common.SpecRowsStageShadow)
		})
	}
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
