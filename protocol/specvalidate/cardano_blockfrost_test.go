package specvalidate

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// cardanoErrorsSection is the errors section lava-specs gives CARDANO (MAG-5345), which CARDANOT
// inherits: Blockfrost's error body as a shape, and its documented not-found reply as a not-found row
// on reads (rulebook R-F; PRD §2.2, §2.4, §7 Step 3).
const cardanoErrorsSection = `{"schema_version": 1,
	"shapes": [{"id": "blockfrost.error", "interface": "rest", "code": "/status_code", "message": "/message",
		"source": "https://github.com/blockfrost/openapi/tree/v0.1.93/src/responses/errors"}],
	"rows": [{"id": "blockfrost.not_found", "interface": "rest", "scope": "read", "status": 404, "code": 404,
		"contains": "The requested component has not been found", "error": "CHAIN_CARDANO_NOT_FOUND",
		"class": "C3", "reason": "not_found",
		"source": "https://github.com/blockfrost/openapi/blob/v0.1.93/src/responses/errors/404.yaml"}]}`

// blockfrostNotFound is Blockfrost's not-found reply, byte for byte as a Cardano provider sends it.
const blockfrostNotFound = `{"error":"Not Found","message":"The requested component has not been found.","status_code":404}`

func cardanoCatalog(t *testing.T) map[string]spectypes.Spec {
	t.Helper()
	return catalog(t,
		`{"index": "CARDANO", "enabled": true, "imports": [], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"},
				"apis": [{"name": "/blocks/{hash_or_number}", "enabled": true}]},
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
				"apis": [{"name": "/tx/submit", "enabled": true, "category": {"stateful": 1}}]}],
		"errors": `+cardanoErrorsSection+`}`,
		`{"index": "CARDANOT", "enabled": true, "imports": ["CARDANO"], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"}, "apis": []}]}`)
}

// The section passes the boot check on the mainnet that declares it and the testnet that imports it:
// its sources are on the allowlist, its verdict is Cardano's own, and its row reads no status the
// status decides.
func TestCardanoBlockfrostSectionPassesTheBootCheck(t *testing.T) {
	specs := cardanoCatalog(t)
	for _, index := range []string{"CARDANO", "CARDANOT"} {
		result := Chain(specs, index)
		require.Empty(t, result.Reason, index)
		require.Empty(t, result.Findings, index)
	}
}

// MAG-5345 Expected: Blockfrost's not-found 404 on a read is the not-found row (C3 not_found, a
// data-scope verdict that is retried and never blames the provider). A 404 with any other body, the
// same body to a write, and Blockfrost's 400 for a path it doesn't serve are never the row: the
// router's own rows read them as before.
func TestCardanoBlockfrostNotFoundRowReadsOnlyItsReply(t *testing.T) {
	section := spectypes.ResolveErrors(cardanoCatalog(t), "CARDANOT")
	policy := common.NewChainErrorPolicy("CARDANOT", section, true)
	require.NotNil(t, policy)
	require.Len(t, policy.Shapes(), 1, "the testnet reads its mainnet's shape")
	scope := common.FamilyScope(common.ChainFamilyCardano)
	read := common.ErrorRowMethod(spectypes.APIInterfaceRest, "GET", "/blocks/{hash_or_number}")
	write := common.ErrorRowMethod(spectypes.APIInterfaceRest, "POST", "/tx/submit")

	for _, tc := range []struct {
		name     string
		method   string
		isWrite  bool
		status   int
		body     string
		wantKind common.ReplyKind
		wantRow  bool
	}{
		{"Blockfrost's not-found reply to a read", read, false, 404, blockfrostNotFound, common.ReplyWellFormedError, true},
		{"the same reply to a write", write, true, 404, blockfrostNotFound, common.ReplyWellFormedError, false},
		{"an HTML 404", read, false, 404, "<html><body><h1>404 Not Found</h1></body></html>", common.ReplyBare, false},
		{"a 404 with another JSON body", read, false, 404, `{"message":"no Route matched with those values"}`, common.ReplyBare, false},
		{
			"a 404 in Blockfrost's shape with another message", read, false, 404,
			`{"error":"Not Found","message":"Not Found","status_code":404}`, common.ReplyWellFormedError, false,
		},
		{
			"Blockfrost's answer to a path it doesn't serve", read, false, 400,
			`{"error":"Bad Request","message":"Invalid path. Please check https://docs.blockfrost.io/","status_code":400}`, common.ReplyWellFormedError, false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kind, records := common.ReadRESTReply(policy.Shapes(), tc.method, false, tc.status, []byte(tc.body))
			require.Equal(t, tc.wantKind, kind)
			require.Len(t, records, 1)
			verdict := policy.Classify(scope, records[0], common.ReplyContext{Method: tc.method, IsWrite: tc.isWrite})
			if !tc.wantRow {
				require.Nil(t, verdict.Row, "row %v", verdict.Row)
				require.Equal(t, common.StageRouterRows, verdict.Stage)
				return
			}
			require.True(t, common.JSONValueEquals(records[0].Code, []byte("404")), "the shape reads status_code: %v", records[0].Code)
			require.Equal(t, "The requested component has not been found.", records[0].Text)
			require.Equal(t, common.StageSpecRow, verdict.Stage)
			require.Equal(t, "blockfrost.not_found", verdict.Row.ID)
			got := verdict.Classified()
			require.Equal(t, "CHAIN_CARDANO_NOT_FOUND", got.Name)
			require.Equal(t, spectypes.ErrorClassC3, got.Class)
			require.Equal(t, spectypes.ErrorReasonNotFound, got.Reason)
			require.True(t, got.SubCategory.IsDataScope(), "not the provider's fault")
			require.True(t, got.Retryable, "another provider may hold it")
		})
	}
}
