package common

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5858: a spec row that names a node fault (a strike or a hold-off, speaksForTheNode) is not
// applied to an application's own text (applicationText), as the router's own rows are not. A row
// about the request or the chain still is, and the node's own text still gets every row.

// textRow is a read row on the Cosmos interfaces that reads words in a reply's text.
func textRow(id, words, errorName, class, reason string) *spectypes.ErrorRow {
	return &spectypes.ErrorRow{
		ID: id, Interface: spectypes.InterfaceList{spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceGrpc, spectypes.APIInterfaceRest},
		Contains: words, Error: errorName, Class: class, Reason: reason, Source: "s",
	}
}

// applicationTextRecords are the records the readers build around an application's text holding
// words: a failed abci_query's log on Tendermint RPC, alone, behind a 5xx status and in a batch, and a
// failed contract query's text on gRPC and on REST.
func applicationTextRecords(words string) map[string]ErrorRecord {
	abciQuery := ABCIQueryFailureMessage("sdk", 6, "Generic error: "+words+": query wasm contract failed: unknown request")
	contractQuery := ContractQueryFailureMessage("Generic error: " + words + ": query wasm contract failed")
	return map[string]ErrorRecord{
		"abci_query":                {Interface: spectypes.APIInterfaceTendermintRPC, Status: 200, Text: abciQuery},
		"abci_query behind a 5xx":   {Interface: spectypes.APIInterfaceTendermintRPC, Status: 500, Text: abciQuery},
		"abci_query in a batch":     {Interface: spectypes.APIInterfaceTendermintRPC, Status: 200, Text: "tx (AB) not found,-," + abciQuery},
		"contract query on gRPC":    {Interface: spectypes.APIInterfaceGrpc, GRPCCode: 2, Text: contractQuery},
		"contract query on REST":    {Interface: spectypes.APIInterfaceRest, Status: 500, Text: contractQuery},
		"contract query behind 200": {Interface: spectypes.APIInterfaceRest, Status: 200, Text: contractQuery},
	}
}

// nodeTextRecords are the same interfaces' records around the node's own text holding words.
func nodeTextRecords(words string) map[string]ErrorRecord {
	return map[string]ErrorRecord{
		"Tendermint RPC error": {Interface: spectypes.APIInterfaceTendermintRPC, Status: 200, Code: json.Number("-32603"), Text: "Internal error: " + words},
		"gRPC status":          {Interface: spectypes.APIInterfaceGrpc, GRPCCode: 2, Text: words},
		"REST body":            {Interface: spectypes.APIInterfaceRest, Status: 500, Text: words},
	}
}

func TestSpecRows_ApplicationTextTakesNoNodeVerdictFromARow(t *testing.T) {
	withSpecRowsStage(t, SpecRowsStageReads)
	nodeRows := []*spectypes.ErrorRow{
		textRow("test.registered_fault", "row one words", RouterErrorNodeServerError.Name, "", ""),
		textRow("test.registered_hold_off", "row two words", RouterErrorNodeRateLimited.Name, "", ""),
		textRow("test.own_c5", "row three words", "NODE_TEST_OWN_FAULT", spectypes.ErrorClassC5, ""),
		textRow("test.own_c4", "row four words", "NODE_TEST_OWN_LIMIT", spectypes.ErrorClassC4, ""),
	}
	policy := NewChainErrorPolicy("COSMOSHUB", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: nodeRows}, true)
	require.NotNil(t, policy)
	scope := FamilyScope(ChainFamilyCosmosSDK)
	ctx := ReplyContext{Method: "abci_query"}

	for _, row := range nodeRows {
		rowVerdict := policy.VerdictOf(row)
		require.True(t, speaksForTheNode(rowVerdict), "%s names a node fault", row.ID)
		t.Run(row.ID, func(t *testing.T) {
			for name, record := range applicationTextRecords(row.Contains) {
				_, acts := policy.ActingVerdict(scope, record, ctx)
				assert.False(t, acts, "%s: the row is not applied, the router's own rules decide", name)
				verdict := policy.Classify(scope, record, ctx)
				assert.Nil(t, verdict.Row, "%s", name)
				assert.False(t, speaksForTheNode(verdict.Classified()), "%s: %s", name, verdict.Classified().Name)
			}
			for name, record := range nodeTextRecords(row.Contains) {
				verdict, acts := policy.ActingVerdict(scope, record, ctx)
				require.True(t, acts, "%s: the node's own text still gets the row", name)
				assert.Same(t, row, verdict.Row, "%s", name)
				assert.Same(t, rowVerdict, verdict.Classified(), "%s", name)
			}
		})
	}
}

func TestSpecRows_ApplicationTextKeepsARequestOrChainRow(t *testing.T) {
	withSpecRowsStage(t, SpecRowsStageReads)
	nodeRow := textRow("test.own_c5", "row three words", "NODE_TEST_OWN_FAULT", spectypes.ErrorClassC5, "")
	otherRows := []*spectypes.ErrorRow{
		textRow("test.registered_request", "row five words", RouterErrorUserInvalidAddress.Name, "", ""),
		textRow("test.own_c2", "row six words", "CHAIN_TEST_OWN_INVALID", spectypes.ErrorClassC2, ""),
		textRow("test.own_c3", "row seven words", "CHAIN_TEST_OWN_BEHIND", spectypes.ErrorClassC3, spectypes.ErrorReasonBehind),
	}
	policy := NewChainErrorPolicy("COSMOSHUB", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: append([]*spectypes.ErrorRow{nodeRow}, otherRows...)}, true)
	require.NotNil(t, policy)
	scope := FamilyScope(ChainFamilyCosmosSDK)
	ctx := ReplyContext{Method: "abci_query"}

	for _, row := range otherRows {
		rowVerdict := policy.VerdictOf(row)
		require.False(t, speaksForTheNode(rowVerdict), "%s says nothing about the node", row.ID)
		t.Run(row.ID, func(t *testing.T) {
			for name, record := range applicationTextRecords(row.Contains) {
				verdict, acts := policy.ActingVerdict(scope, record, ctx)
				require.True(t, acts, "%s: a row about the request or the chain still applies", name)
				assert.Same(t, row, verdict.Row, "%s", name)
				assert.Same(t, rowVerdict, verdict.Classified(), "%s", name)
			}
			// The node row comes first and reads the same text: the application's text skips it to the
			// row that follows, the node's own text stops at it.
			both := nodeRow.Contains + " " + row.Contains
			for name, record := range applicationTextRecords(both) {
				verdict, acts := policy.ActingVerdict(scope, record, ctx)
				require.True(t, acts, "%s", name)
				assert.Same(t, row, verdict.Row, "%s: the next row decides", name)
			}
			for name, record := range nodeTextRecords(both) {
				verdict, acts := policy.ActingVerdict(scope, record, ctx)
				require.True(t, acts, "%s", name)
				assert.Same(t, nodeRow, verdict.Row, "%s: the first row decides", name)
			}
		})
	}
}

// The skip reads a row's verdict as the policy resolves it (ChainErrorPolicy.VerdictOf): an answer
// row that comes first defines a chain's own verdict, so an error row naming it with another class
// gives the answer row's verdict, and that verdict decides whether the row is applied.
func TestSpecRows_TheSkipReadsARowsVerdictAsThePolicyResolvesIt(t *testing.T) {
	withSpecRowsStage(t, SpecRowsStageReads)
	answerRow := &spectypes.ErrorRow{
		ID: "test.answer_not_found", Answer: true, Interface: spectypes.InterfaceList{spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceGrpc, spectypes.APIInterfaceRest},
		At: "/result/found", Present: boolPtr(false), Error: "NODE_COSMOS_X", Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound, Source: "s",
	}
	errorRow := textRow("test.error_c5", "row nine words", "NODE_COSMOS_X", spectypes.ErrorClassC5, "")
	policy := NewChainErrorPolicy("COSMOSHUB", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: []*spectypes.ErrorRow{answerRow, errorRow}}, true)
	require.NotNil(t, policy, "setup: a usable section")
	resolved := policy.VerdictOf(errorRow)
	require.False(t, speaksForTheNode(resolved), "setup: the policy resolves the error row to the answer row's C3 verdict")
	scope := FamilyScope(ChainFamilyCosmosSDK)
	ctx := ReplyContext{Method: "abci_query"}

	for name, record := range applicationTextRecords(errorRow.Contains) {
		verdict, acts := policy.ActingVerdict(scope, record, ctx)
		require.True(t, acts, "%s: the row's verdict says nothing about the node, so it applies", name)
		assert.Same(t, errorRow, verdict.Row, "%s", name)
		assert.Same(t, resolved, verdict.Classified(), "%s", name)
		comparison, ok := policy.CompareAtFamilyStage(scope, record, ctx)
		require.True(t, ok, "%s", name)
		assert.Same(t, errorRow, comparison.Row, "%s: the side by side reads it as the acting stage does", name)
	}
}

// The shadow side by side reads the spec rows with the rule the acting stage reads them with: a
// node row that reads an application's text is no hit (and the Cosmos SDK family table has no row
// that reads it either), while the node's own text is one.
func TestCompareAtFamilyStage_ApplicationTextReadsAsTheActingStage(t *testing.T) {
	nodeRows := []*spectypes.ErrorRow{
		textRow("test.registered_fault", "row one words", RouterErrorNodeServerError.Name, "", ""),
		textRow("test.own_c4", "row four words", "NODE_TEST_OWN_LIMIT", spectypes.ErrorClassC4, ""),
	}
	requestRow := textRow("test.registered_request", "row five words", RouterErrorUserInvalidAddress.Name, "", "")
	policy := NewChainErrorPolicy("COSMOSHUB", &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: append(nodeRows, requestRow)}, false)
	require.NotNil(t, policy)
	scope := FamilyScope(ChainFamilyCosmosSDK)
	ctx := ReplyContext{Method: "abci_query"}

	for _, row := range nodeRows {
		for name, record := range applicationTextRecords(row.Contains) {
			comparison, ok := policy.CompareAtFamilyStage(scope, record, ctx)
			assert.False(t, ok, "%s, %s: no hit (spec %q)", row.ID, name, comparison.SpecError)
		}
		for name, record := range nodeTextRecords(row.Contains) {
			comparison, ok := policy.CompareAtFamilyStage(scope, record, ctx)
			require.True(t, ok, "%s, %s", row.ID, name)
			assert.Same(t, row, comparison.Row, "%s, %s", row.ID, name)
			assert.Equal(t, SpecRowsSpecOnly, comparison.Kind, "%s, %s", row.ID, name)
		}
	}
	for name, record := range applicationTextRecords(nodeRows[0].Contains + " " + requestRow.Contains) {
		comparison, ok := policy.CompareAtFamilyStage(scope, record, ctx)
		require.True(t, ok, "%s", name)
		assert.Same(t, requestRow, comparison.Row, "%s: the row about the request is the hit", name)
	}
}
