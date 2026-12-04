package common

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// solanaPolicy is SOLANA's policy with its family table as spec rows, minus the rows drop names.
func solanaPolicy(t *testing.T, drop ...string) *ChainErrorPolicy {
	t.Helper()
	var rows []*spectypes.ErrorRow
	for _, row := range familyRowsAsSpecRows(t, ChainFamilySolana, spectypes.APIInterfaceJsonRPC) {
		dropped := false
		for _, name := range drop {
			dropped = dropped || row.Error == name
		}
		if !dropped {
			rows = append(rows, row)
		}
	}
	policy := NewChainErrorPolicy("SOLANA", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}, false)
	require.NotNil(t, policy)
	return policy
}

// MAG-5606's acceptance: a family row taken out of the spec is code_only, though the reply's final
// verdict does not move (the family table still decides it until the switch deletes it).
func TestCompareAtFamilyStage_ARemovedFamilyRowIsCodeOnlyWithTheVerdictUnchanged(t *testing.T) {
	scope := FamilyScope(ChainFamilySolana)
	record := jsonRPCRecord(-32005, "Node is unhealthy")
	ctx := ReplyContext{Method: "getBalance"}

	whole := solanaPolicy(t)
	comparison, ok := whole.CompareAtFamilyStage(scope, record, ctx)
	require.True(t, ok)
	assert.Empty(t, comparison.Kind, "the spec carries the row: the two stages agree")
	require.NotNil(t, comparison.Row, "a hit")
	assert.Equal(t, "NODE_SOLANA_UNHEALTHY", comparison.SpecError)

	without := solanaPolicy(t, "NODE_SOLANA_UNHEALTHY")
	comparison, ok = without.CompareAtFamilyStage(scope, record, ctx)
	require.True(t, ok)
	assert.Equal(t, SpecRowsCodeOnly, comparison.Kind)
	assert.Nil(t, comparison.Row)
	assert.Equal(t, "NODE_SOLANA_UNHEALTHY", comparison.CodeError)
	assert.Equal(t, SpecRowsScopeRead, comparison.Scope)
	assert.Equal(t, "SOLANA", comparison.ChainID)
	assert.Equal(t, spectypes.APIInterfaceJsonRPC, comparison.APIInterface)

	assert.Same(t, ClassifyInOrder(nil, ChainFamilySolana, record, ctx).Classified(), without.Classify(scope, record, ctx).Classified(),
		"the final verdict is unchanged: the family table still reads the reply")
}

// The other two kinds, and a reply both stages agree on.
func TestCompareAtFamilyStage_DifferAndSpecOnly(t *testing.T) {
	scope := FamilyScope(ChainFamilySolana)
	rows := []*spectypes.ErrorRow{
		policyRow("solana.renamed", -32005, "NODE_SOLANA_SOMETHING_ELSE", spectypes.ErrorClassC5, ""),
		policyRow("solana.new", -40020, "CHAIN_SOLANA_BRAND_NEW", spectypes.ErrorClassC2, ""),
	}
	policy := NewChainErrorPolicy("SOLANA", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}, false)

	differ, ok := policy.CompareAtFamilyStage(scope, jsonRPCRecord(-32005, "Node is unhealthy"), ReplyContext{IsWrite: true})
	require.True(t, ok)
	assert.Equal(t, SpecRowsDiffer, differ.Kind)
	assert.Equal(t, "solana.renamed", differ.Row.ID)
	assert.Equal(t, "NODE_SOLANA_SOMETHING_ELSE", differ.SpecError)
	assert.Equal(t, "NODE_SOLANA_UNHEALTHY", differ.CodeError)
	assert.Equal(t, SpecRowsScopeWrite, differ.Scope)

	specOnly, ok := policy.CompareAtFamilyStage(scope, jsonRPCRecord(-40020, "brand new"), ReplyContext{})
	require.True(t, ok)
	assert.Equal(t, SpecRowsSpecOnly, specOnly.Kind)
	assert.Empty(t, specOnly.CodeError)

	_, ok = policy.CompareAtFamilyStage(scope, jsonRPCRecord(-1, "read by neither"), ReplyContext{})
	assert.False(t, ok, "nothing to compare")
}

// What runs ahead of the family stage runs on both sides, so a reply it decides is compared nowhere:
// the prefix (a 429, a connection fault), the Cosmos refusal stage. A reply XRP's catch-all reads is
// router code after the spec rows: no family-stage verdict, so no code_only.
func TestCompareAtFamilyStage_TheSharedStagesComeFirst(t *testing.T) {
	solana := solanaPolicy(t)
	rateLimited := jsonRPCRecord(-32005, "Node is unhealthy")
	rateLimited.Status = 429
	_, ok := solana.CompareAtFamilyStage(FamilyScope(ChainFamilySolana), rateLimited, ReplyContext{})
	assert.False(t, ok, "a 429 is the status's")
	_, ok = solana.CompareAtFamilyStage(FamilyScope(ChainFamilySolana), jsonRPCRecord(-32005, "x"), ReplyContext{ConnectionError: RouterErrorConnectionReset})
	assert.False(t, ok, "no reply")

	cosmos := NewChainErrorPolicy("COSMOSHUB", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{{
		ID: "cosmossdk.greedy", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest}, Contains: "cosmos tx refused",
		Error: "CHAIN_COSMOS_GREEDY", Class: spectypes.ErrorClassC2, Source: "s",
	}}}, false)
	refused := ErrorRecord{Interface: spectypes.APIInterfaceRest, Status: 400, Text: "cosmos tx refused: code 5, codespace bank: insufficient funds"}
	_, ok = cosmos.CompareAtFamilyStage(FamilyScope(ChainFamilyCosmosSDK), refused, ReplyContext{})
	assert.False(t, ok, "the Cosmos refusal stage decides first")

	xrp := NewChainErrorPolicy("XRP", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("xrp.unrelated", -40030, "CHAIN_XRP_UNRELATED", spectypes.ErrorClassC2, ""),
	}}, false)
	catchAll := ErrorRecord{Interface: spectypes.APIInterfaceJsonRPC, Status: 200, Text: "temBAD_FEE: invalid fee"}
	require.Same(t, RouterErrorChainTxRejected, ClassifyInOrder(nil, ChainFamilyXRP, catchAll, ReplyContext{}).Classified(), "the catch-all reads it on main")
	_, ok = xrp.CompareAtFamilyStage(FamilyScope(ChainFamilyXRP), catchAll, ReplyContext{})
	assert.False(t, ok, "the catch-all stays router code: no code_only for it")
}

// A family whose table Step 1 did not move has no family stage to compare: its table stays.
func TestCompareAtFamilyStage_AFamilyNotMovedHasNoFamilyStage(t *testing.T) {
	require.NotContains(t, SpecRowFamilies, ChainFamilyTron)
	require.NotEmpty(t, chainErrorMappings[ChainFamilyTron])
	tron := NewChainErrorPolicy("TRX", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("tron.x", -40040, "CHAIN_TRON_X", spectypes.ErrorClassC2, ""),
	}}, false)
	mapping := chainErrorMappings[ChainFamilyTron][0]
	code, texts, _, ok := mappingInputs(t, mapping)
	require.True(t, ok)
	record := ErrorRecord{Interface: spectypes.APIInterfaceJsonRPC, Status: 200}
	if code != nil {
		record.Code = jsonRPCRecord(*code, "").Code
	}
	if len(texts) > 0 {
		record.Text = texts[0]
	}
	_, compared := tron.CompareAtFamilyStage(FamilyScope(ChainFamilyTron), record, ReplyContext{})
	assert.False(t, compared)
}

// ObserveSpecRows counts each record of a reply on a chain with a policy, and nothing on a chain
// without one; it never changes a verdict.
func TestObserveSpecRows(t *testing.T) {
	var seen []SpecRowsComparison
	SetSpecRowsCallback(func(comparison SpecRowsComparison) { seen = append(seen, comparison) })
	t.Cleanup(func() { SetSpecRowsCallback(nil); RegisterChainErrorPolicy("OBSERVETEST", nil) })

	records := []ErrorRecord{jsonRPCRecord(-32005, "Node is unhealthy"), jsonRPCRecord(-1, "nothing"), jsonRPCRecord(-32004, "Block not available")}
	ObserveSpecRows("OBSERVETEST", records, ReplyContext{})
	assert.Empty(t, seen, "no policy, nothing counted")

	RegisterChainFamilies(map[string]spectypes.Spec{"OBSERVETEST": {Index: "OBSERVETEST", Imports: []string{"SOLANA"}}, "SOLANA": {Index: "SOLANA"}})
	RegisterChainErrorPolicy("OBSERVETEST", solanaPolicy(t, "CHAIN_BLOCK_NOT_FOUND"))
	ObserveSpecRows("OBSERVETEST", records, ReplyContext{})
	require.Len(t, seen, 2, "one comparison per record either side reads")
	assert.Empty(t, seen[0].Kind)
	assert.Equal(t, SpecRowsCodeOnly, seen[1].Kind)
	assert.Equal(t, "CHAIN_BLOCK_NOT_FOUND", seen[1].CodeError)
}
