package specvalidate

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// cardanoSubmitErrorsSection is the errors section lava-specs proposes for CARDANO (MAG-6250), which
// CARDANOT inherits: cardanoErrorsSection's Blockfrost shape and not-found row, and a write row
// for cardano-ledger's Conway MEMPOOL refusal of a transaction whose inputs are all spent, cited at the
// cardano-ledger-conway release that adds it.
const cardanoSubmitErrorsSection = `{"schema_version": 1,
	"shapes": [{"id": "blockfrost.error", "interface": "rest", "code": "/status_code", "message": "/message",
		"source": "https://github.com/blockfrost/openapi/tree/v0.1.93/src/responses/errors"}],
	"rows": [
		{"id": "blockfrost.not_found", "interface": "rest", "scope": "read", "status": 404, "code": 404,
			"contains": "The requested component has not been found", "error": "CHAIN_CARDANO_NOT_FOUND", "class": "C3", "reason": "not_found",
			"source": "https://github.com/blockfrost/openapi/blob/v0.1.93/src/responses/errors/404.yaml"},
		{"id": "cardano.all_inputs_spent", "interface": "rest", "methods": ["POST /tx/submit"], "scope": "write", "status": 400, "code": 400,
			"contains": "All inputs are spent. Transaction has probably already been included", "error": "CHAIN_DOUBLE_SPEND",
			"source": "https://github.com/IntersectMBO/cardano-ledger/blob/cardano-ledger-conway-1.20.0.0/eras/conway/impl/src/Cardano/Ledger/Conway/Rules/Mempool.hs#L110-L117"}]}`

func cardanoSubmitCatalog(t *testing.T, section string) map[string]spectypes.Spec {
	t.Helper()
	return catalog(t,
		`{"index": "CARDANO", "enabled": true, "imports": [], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
				"apis": [{"name": "/tx/submit", "enabled": true, "category": {"stateful": 1}}]},
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"},
				"apis": [{"name": "/blocks/{hash_or_number}", "enabled": true}]}],
		"errors": `+section+`}`,
		`{"index": "CARDANOT", "enabled": true, "imports": ["CARDANO"], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"}, "apis": []}]}`)
}

// The section passes the boot check on CARDANO and on CARDANOT, which imports it. The same section
// citing a fork of cardano-ledger fails it on that row's source alone, so the pass is the allowlist's.
func TestCardanoSectionPassesTheBootCheck(t *testing.T) {
	specs := cardanoSubmitCatalog(t, cardanoSubmitErrorsSection)
	for _, index := range []string{"CARDANO", "CARDANOT"} {
		result := Chain(specs, index)
		require.Empty(t, result.Reason, index)
		require.Empty(t, result.Findings, index)
	}

	forked := strings.ReplaceAll(cardanoSubmitErrorsSection, "github.com/IntersectMBO/", "github.com/a-fork/")
	result := Chain(cardanoSubmitCatalog(t, forked), "CARDANO")
	require.Len(t, result.Findings, 1)
	require.Contains(t, result.Findings[0].String(), "is not on the router's allowlist")
}

// submitAPIRefusal is cardano-submit-api's error for a transaction the ledger refused, with the
// ledger's failure as it renders it; blockfrostWrapped is the body Blockfrost answers it with, the
// submit-api JSON as a string in its message (as Blockfrost's own submit fixtures show it).
func submitAPIRefusal(ledgerFailure string) string {
	failure, err := json.Marshal(ledgerFailure)
	if err != nil {
		panic(err)
	}
	return `{"contents":{"contents":{"contents":{"era":"ShelleyBasedEraConway","error":[` + string(failure) + `],"kind":"ShelleyTxValidationError"},"tag":"TxValidationErrorInCardanoMode"},"tag":"TxCmdTxSubmitValidationError"},"tag":"TxSubmitFail"}`
}

func blockfrostWrapped(status int, errorName, message string) string {
	body, err := json.Marshal(map[string]any{"status_code": status, "error": errorName, "message": message})
	if err != nil {
		panic(err)
	}
	return string(body)
}

// MAG-6250 Expected: Blockfrost's error body is read through its shape, so the record's text is
// submit-api's JSON and the write row finds the ledger's sentence in it. A refusal for some inputs
// already spent reads no row, nor does submit-api's own body without Blockfrost's wrapper: the router's
// own rows read them, as before. The read row is unchanged.
func TestCardanoSubmitRefusalsReadTheirRows(t *testing.T) {
	section := spectypes.ResolveErrors(cardanoSubmitCatalog(t, cardanoSubmitErrorsSection), "CARDANOT")
	policy := common.NewChainErrorPolicy("CARDANOT", section, true)
	require.NotNil(t, policy)
	require.Len(t, policy.Shapes(), 1, "the testnet reads its mainnet's shape")
	scope := common.FamilyScope(common.ChainFamilyCardano)
	allSpent := submitAPIRefusal(`ConwayMempoolFailure "All inputs are spent. Transaction has probably already been included"`)
	someSpent := submitAPIRefusal(`ConwayUtxowFailure (UtxoFailure (BadInputsUTxO (fromList [TxIn (TxId {unTxId = SafeHash "ab"}) (TxIx {unTxIx = 0})])))`)

	for _, tc := range []struct {
		name      string
		httpType  string
		api       string
		isWrite   bool
		status    int
		body      string
		wantKind  common.ReplyKind
		wantText  string
		wantRow   string // "" when no row reads the reply
		wantError string
	}{
		{
			name: "a submit whose inputs are all spent", httpType: "POST", api: "/tx/submit", isWrite: true, status: 400,
			body: blockfrostWrapped(400, "Bad Request", allSpent), wantKind: common.ReplyWellFormedError, wantText: allSpent,
			wantRow: "cardano.all_inputs_spent", wantError: "CHAIN_DOUBLE_SPEND",
		},
		{
			name: "a submit with some inputs already spent", httpType: "POST", api: "/tx/submit", isWrite: true, status: 400,
			body: blockfrostWrapped(400, "Bad Request", someSpent), wantKind: common.ReplyWellFormedError, wantText: someSpent,
		},
		{
			name: "submit-api's own body, without Blockfrost's wrapper", httpType: "POST", api: "/tx/submit", isWrite: true, status: 400,
			body: allSpent, wantKind: common.ReplyBare, wantText: allSpent,
		},
		{
			name: "a block Blockfrost does not hold", httpType: "GET", api: "/blocks/{hash_or_number}", status: 404,
			body:     blockfrostNotFound,
			wantKind: common.ReplyWellFormedError, wantText: "The requested component has not been found.",
			wantRow: "blockfrost.not_found", wantError: "CHAIN_CARDANO_NOT_FOUND",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := common.ErrorRowMethod(spectypes.APIInterfaceRest, tc.httpType, tc.api)
			kind, records := common.ReadRESTReply(policy.Shapes(), method, false, tc.status, []byte(tc.body))
			require.Equal(t, tc.wantKind, kind)
			require.Len(t, records, 1)
			require.Equal(t, tc.wantText, records[0].Text)
			verdict := policy.Classify(scope, records[0], common.ReplyContext{Method: method, IsWrite: tc.isWrite})
			if tc.wantRow == "" {
				require.Nil(t, verdict.Row, "row %v", verdict.Row)
				require.Equal(t, common.StageRouterRows, verdict.Stage)
				return
			}
			require.Equal(t, common.StageSpecRow, verdict.Stage)
			require.Equal(t, tc.wantRow, verdict.Row.ID)
			require.Equal(t, tc.wantError, verdict.Classified().Name)
		})
	}
}
