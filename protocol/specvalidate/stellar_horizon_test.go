package specvalidate

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// xlmErrorsSection is the errors section lava-specs proposes for XLM (MAG-6248), which XLMT inherits:
// stellar-horizon's transaction_failed problem as a shape that reads the transaction's result code,
// and the code for a sequence number that is not the source account's next one as a row. Both cite
// stellar-horizon at its v30.0.1 release tag.
const xlmErrorsSection = `{"schema_version": 1,
	"shapes": [{"id": "stellar.horizon_transaction_failed", "interface": "rest", "methods": ["POST /transactions"],
		"code": "/extras/result_codes/transaction",
		"source": "https://github.com/stellar/stellar-horizon/blob/v30.0.1/internal/actions/submit_transaction.go#L113-L148"}],
	"rows": [{"id": "stellar.tx_bad_seq", "interface": "rest", "methods": ["POST /transactions"],
		"status": 400, "code": "tx_bad_seq", "error": "CHAIN_INVALID_SEQUENCE",
		"source": "https://github.com/stellar/stellar-horizon/blob/v30.0.1/internal/codes/main.go#L65-L66"}]}`

func xlmCatalog(t *testing.T, section string) map[string]spectypes.Spec {
	t.Helper()
	return catalog(t,
		`{"index": "XLM", "enabled": true, "imports": [], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
				"apis": [{"name": "/transactions", "enabled": true, "category": {"stateful": 1}}]}],
		"errors": `+section+`}`,
		`{"index": "XLMT", "enabled": true, "imports": ["XLM"], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"}, "apis": []}]}`)
}

// The section passes the boot check on XLM and on XLMT, which imports it. The same section citing a
// fork of stellar-horizon fails it, so the pass is the allowlist's.
func TestXLMSectionPassesTheBootCheck(t *testing.T) {
	specs := xlmCatalog(t, xlmErrorsSection)
	for _, index := range []string{"XLM", "XLMT"} {
		result := Chain(specs, index)
		require.Empty(t, result.Reason, index)
		require.Empty(t, result.Findings, index)
	}

	forked := strings.ReplaceAll(xlmErrorsSection, "github.com/stellar/", "github.com/a-fork/")
	result := Chain(xlmCatalog(t, forked), "XLM")
	require.NotEmpty(t, result.Findings)
	for _, finding := range result.Findings {
		require.Contains(t, finding.String(), "is not on the router's allowlist")
	}
}

// horizonTransactionFailed is the problem Horizon v30.0.1 answers a refused POST /transactions with,
// indented as its problem renderer writes it, with the transaction's result code.
func horizonTransactionFailed(code string) string {
	return `{
  "type": "https://stellar.org/horizon-errors/transaction_failed",
  "title": "Transaction Failed",
  "status": 400,
  "detail": "The transaction failed when submitted to the stellar network. The ` + "`extras.result_codes`" + ` field on this response contains further details.  Descriptions of each code can be found at: https://developers.stellar.org/api/errors/http-status-codes/horizon-specific/transaction-failed/",
  "extras": {
    "envelope_xdr": "AAAAAgAAAAA=",
    "result_xdr": "AAAAAAAAAAD////7AAAAAA==",
    "result_codes": {
      "transaction": "` + code + `"
    }
  }
}`
}

// MAG-6248 Expected: Horizon's transaction_failed problem is read through the shape, its code from
// extras.result_codes.transaction, so tx_bad_seq reads its row and another transaction code reads
// none: the router's own rows read it, as before. Horizon's other problems carry no result codes, so
// the shape's code misses and the reply stays bare: a malformed envelope, and the submission timeout,
// which says the transaction may still land.
func TestHorizonSubmitRefusalsReadTheirRows(t *testing.T) {
	section := spectypes.ResolveErrors(xlmCatalog(t, xlmErrorsSection), "XLMT")
	policy := common.NewChainErrorPolicy("XLMT", section, true)
	require.NotNil(t, policy)
	require.Len(t, policy.Shapes(), 1, "the testnet reads its mainnet's shape")
	method := common.ErrorRowMethod(spectypes.APIInterfaceRest, "POST", "/transactions")

	for _, tc := range []struct {
		name      string
		status    int
		body      string
		wantKind  common.ReplyKind
		wantCode  string // the result code the shape puts on the record, "" when it reads none
		wantRow   string // "" when no row reads the reply
		wantError string
	}{
		{
			name: "a sequence number that is not the account's next", status: 400, body: horizonTransactionFailed("tx_bad_seq"),
			wantKind: common.ReplyWellFormedError, wantCode: "tx_bad_seq",
			wantRow: "stellar.tx_bad_seq", wantError: "CHAIN_INVALID_SEQUENCE",
		},
		{
			name: "another transaction code", status: 400, body: horizonTransactionFailed("tx_insufficient_fee"),
			wantKind: common.ReplyWellFormedError, wantCode: "tx_insufficient_fee",
		},
		{
			name: "an envelope Horizon can't decode", status: 400,
			body:     `{"type":"https://stellar.org/horizon-errors/transaction_malformed","title":"Transaction Malformed","status":400,"detail":"Horizon could not decode the transaction envelope in this request.","extras":{"envelope_xdr":"AAAA"}}`,
			wantKind: common.ReplyBare,
		},
		{
			name: "the submission timeout", status: 504,
			body:     `{"type":"https://stellar.org/horizon-errors/transaction_submission_timeout","title":"Transaction Submission Timeout","status":504,"detail":"Your transaction submission request has timed out. This does not necessarily mean the submission has failed.","extras":{"hash":"0000000000000000000000000000000000000000000000000000000000000000","envelope_xdr":"AAAAAgAAAAA="}}`,
			wantKind: common.ReplyBare,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			kind, records := common.ReadRESTReply(policy.Shapes(), method, false, tc.status, []byte(tc.body))
			require.Equal(t, tc.wantKind, kind)
			require.Len(t, records, 1)
			if tc.wantCode == "" {
				require.Nil(t, records[0].Code)
			} else {
				require.True(t, common.JSONValueEquals(records[0].Code, json.RawMessage(`"`+tc.wantCode+`"`)), "the shape reads the result code: %v", records[0].Code)
			}
			verdict := policy.Classify(common.FamilyScope(common.ChainFamilyStellar), records[0], common.ReplyContext{Method: method, IsWrite: true})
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
