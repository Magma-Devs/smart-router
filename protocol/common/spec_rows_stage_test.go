package common

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// withSpecRowsStage sets the switch for one test.
func withSpecRowsStage(t *testing.T, stage SpecRowsStage) {
	t.Helper()
	previous := CurrentSpecRowsStage()
	SetSpecRowsStage(stage)
	t.Cleanup(func() { SetSpecRowsStage(previous) })
}

func TestParseSpecRowsStage(t *testing.T) {
	for _, value := range []string{"shadow", "reads", "all", " ALL "} {
		_, err := ParseSpecRowsStage(value)
		require.NoError(t, err, value)
	}
	_, err := ParseSpecRowsStage("writes")
	require.ErrorContains(t, err, "shadow, reads, all")
	require.Equal(t, SpecRowsStageShadow, CurrentSpecRowsStage(), "shadow until set")
}

// PRD §7 Step 2's table: shadow acts on nothing, reads on reads, all on reads and writes; and only a
// policy from the bundled specs acts, at any stage (PRD §5.4, invariant 6).
func TestChainErrorPolicy_ActsOnFollowsTheStageAndTheSource(t *testing.T) {
	rows := []*spectypes.ErrorRow{policyRow("solana.own", -40001, "CHAIN_SOLANA_OWN", spectypes.ErrorClassC2, "")}
	bundled := NewChainErrorPolicy("SOLANA", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}, true)
	loaded := NewChainErrorPolicy("SOLANA", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}, false)
	for stage, want := range map[SpecRowsStage][2]bool{
		SpecRowsStageShadow: {false, false},
		SpecRowsStageReads:  {true, false},
		SpecRowsStageAll:    {true, true},
	} {
		withSpecRowsStage(t, stage)
		assert.Equal(t, want[0], bundled.ActsOn(false), "%s read", stage)
		assert.Equal(t, want[1], bundled.ActsOn(true), "%s write", stage)
		assert.False(t, loaded.ActsOn(false), "%s: a loaded source's rows never act", stage)
		assert.False(t, loaded.ActsOn(true), "%s: a loaded source's rows never act", stage)
		var none *ChainErrorPolicy
		assert.False(t, none.ActsOn(false))
	}
}

// MAG-5609's write_rows test: write rows act only at all, only for the chain that declares them (a
// child doesn't inherit them), and before that a chain's success and duplicate rows change no copy's
// verdict.
func TestChainErrorPolicy_WriteRowsActOnlyAtAllForTheDeclaringChain(t *testing.T) {
	duplicate := &spectypes.ErrorRow{
		ID: "cosmossdk.tx_in_mempool", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
		Code: json.RawMessage(`"sdk/19"`), Error: "CHAIN_TX_ALREADY_KNOWN", Write: spectypes.ErrorWriteTookIt, Source: "s",
	}
	parentSpec := familyCheckSpec("COSMOSSDK", nil, []*spectypes.ErrorRow{duplicate}, spectypes.APIInterfaceRest)
	parentSpec.Errors.WriteRows = []string{spectypes.APIInterfaceRest}
	catalog := map[string]spectypes.Spec{"COSMOSSDK": parentSpec, "COSMOSHUB": familyCheckSpec("COSMOSHUB", []string{"COSMOSSDK"}, nil, spectypes.APIInterfaceRest)}
	parent := NewChainErrorPolicy("COSMOSSDK", spectypes.ResolveErrors(catalog, "COSMOSSDK"), true)
	child := NewChainErrorPolicy("COSMOSHUB", spectypes.ResolveErrors(catalog, "COSMOSHUB"), true)
	require.Len(t, child.Section().Rows, 1, "the child inherits the row")

	record := ErrorRecord{Interface: spectypes.APIInterfaceRest, Status: 400, Code: "sdk/19", Text: "tx already in mempool"}
	write := ReplyContext{Method: "POST /cosmos/tx/v1beta1/txs", IsWrite: true}
	scope := FamilyScope(ChainFamilyCosmosSDK)

	withSpecRowsStage(t, SpecRowsStageAll)
	assert.True(t, parent.WriteRowsAct(spectypes.APIInterfaceRest))
	assert.False(t, parent.WriteRowsAct(spectypes.APIInterfaceGrpc), "only the interfaces it names")
	assert.False(t, child.WriteRowsAct(spectypes.APIInterfaceRest), "write_rows is never inherited")
	verdict, acts := parent.ActingVerdict(scope, record, write)
	require.True(t, acts)
	assert.Equal(t, StageWriteRow, verdict.Stage)
	assert.True(t, verdict.TookIt, "the copy took it")
	verdict, acts = child.ActingVerdict(scope, record, write)
	require.True(t, acts, "the row still classifies the child's reply")
	assert.False(t, verdict.TookIt, "but never as the write landing")

	withSpecRowsStage(t, SpecRowsStageReads)
	assert.False(t, parent.WriteRowsAct(spectypes.APIInterfaceRest))
	_, acts = parent.ActingVerdict(scope, record, write)
	assert.False(t, acts, "at reads no spec row decides a write")

	loaded := NewChainErrorPolicy("COSMOSSDK", spectypes.ResolveErrors(catalog, "COSMOSSDK"), false)
	withSpecRowsStage(t, SpecRowsStageAll)
	assert.False(t, loaded.WriteRowsAct(spectypes.APIInterfaceRest), "only bundled specs")
}

// ActingVerdict acts only where a spec row decided: the prefix still runs ahead of every row, and a
// reply no spec row reads is the router's own rules', as on main.
func TestChainErrorPolicy_ActingVerdict(t *testing.T) {
	withSpecRowsStage(t, SpecRowsStageReads)
	policy := NewChainErrorPolicy("SOLANA", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{
		policyRow("solana.own", -40001, "CHAIN_SOLANA_OWN", spectypes.ErrorClassC2, ""),
		policyRow("solana.unhealthy", -32005, "NODE_SOLANA_UNHEALTHY", "", ""),
	}}, true)
	scope := FamilyScope(ChainFamilySolana)

	verdict, acts := policy.ActingVerdict(scope, jsonRPCRecord(-40001, "own"), ReplyContext{})
	require.True(t, acts)
	assert.Same(t, policy.OwnVerdicts()["CHAIN_SOLANA_OWN"], verdict.Classified())
	assert.False(t, verdict.Classified().Retryable)

	rateLimited := jsonRPCRecord(-40001, "own")
	rateLimited.Status = 429
	_, acts = policy.ActingVerdict(scope, rateLimited, ReplyContext{})
	assert.False(t, acts, "the prefix decides a 429 ahead of every spec row")

	_, acts = policy.ActingVerdict(scope, jsonRPCRecord(-1, "no row reads it"), ReplyContext{})
	assert.False(t, acts)

	_, acts = policy.ActingVerdict(scope, jsonRPCRecord(-40001, "own"), ReplyContext{IsWrite: true})
	assert.False(t, acts, "reads: writes stay the router's")
}
