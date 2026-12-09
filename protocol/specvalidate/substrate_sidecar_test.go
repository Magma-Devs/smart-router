package specvalidate

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// polkadotAssetHubErrorsSection is a part of the errors section lava-specs proposes for
// POLKADOTASSETHUB (MAG-4898), which its testnets inherit: substrate-api-sidecar's transaction error
// body as a shape, its two refusals of a submit as REST rows, and two of polkadot-sdk's author RPC rows
// for a JSON-RPC submit, a specific one ahead of the catch-all. Each cites its node software pinned:
// polkadot-sdk at a commit, sidecar at a release tag. A polkadot-stableYYMM tag carries no version
// number, so the source check does not take it as a tag; polkadot-sdk tags the same commit
// polkadot-vX.Y.Z (ab6dc252 is polkadot-stable2611 and polkadot-v1.26.0), which it does take.
const polkadotAssetHubErrorsSection = `{"schema_version": 1,
	"shapes": [{"id": "sidecar.tx_error", "interface": "rest",
		"methods": ["POST /transaction", "POST /rc/transaction", "POST /transaction/dry-run",
			"POST /rc/transaction/dry-run", "POST /transaction/fee-estimate", "POST /rc/transaction/fee-estimate"],
		"code": "/code", "message": "/error",
		"source": "https://github.com/paritytech/substrate-api-sidecar/blob/v20.14.1/src/middleware/error/txErrorMiddleware.ts#L35-L52"}],
	"rows": [
		{"id": "substrate.tx_payment", "interface": "jsonrpc", "methods": ["author_submitExtrinsic", "author_submitAndWatchExtrinsic"],
			"code": 1010, "field": "detail", "contains": "Inability to pay some fees", "error": "CHAIN_INSUFFICIENT_FUNDS",
			"source": "https://github.com/paritytech/polkadot-sdk/blob/ab6dc25243abd566abec27f3024e80b104759edc/substrate/primitives/runtime/src/transaction_validity.rs#L117-L119"},
		{"id": "substrate.tx_invalid", "interface": "jsonrpc", "methods": ["author_submitExtrinsic", "author_submitAndWatchExtrinsic"],
			"code": 1010, "error": "CHAIN_SUBSTRATE_INVALID_TRANSACTION", "class": "C2", "reason": "invalid",
			"source": "https://github.com/paritytech/polkadot-sdk/blob/ab6dc25243abd566abec27f3024e80b104759edc/substrate/client/rpc-api/src/author/error.rs#L114-L135"},
		{"id": "substrate.sidecar_parse_failed", "interface": "rest", "methods": ["POST /transaction", "POST /rc/transaction"],
			"code": 400, "contains": "Failed to parse transaction.", "error": "CHAIN_SUBSTRATE_TX_PARSE_FAILED", "class": "C2", "reason": "invalid",
			"source": "https://github.com/paritytech/substrate-api-sidecar/blob/v20.14.1/src/services/transaction/TransactionSubmitService.ts#L37-L44"},
		{"id": "substrate.sidecar_submit_refused", "interface": "rest", "methods": ["POST /transaction", "POST /rc/transaction"],
			"code": 400, "contains": "Failed to submit transaction.", "error": "CHAIN_TX_REJECTED",
			"source": "https://github.com/paritytech/substrate-api-sidecar/blob/v20.14.1/src/services/transaction/TransactionSubmitService.ts#L55-L62"}]}`

func polkadotAssetHubCatalog(t *testing.T, section string) map[string]spectypes.Spec {
	t.Helper()
	return catalog(t,
		`{"index": "POLKADOTASSETHUB", "enabled": true, "imports": [], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "jsonrpc", "type": "POST"},
				"apis": [{"name": "author_submitExtrinsic", "enabled": true, "category": {"stateful": 1}},
					{"name": "author_submitAndWatchExtrinsic", "enabled": true, "category": {"stateful": 1}}]},
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
				"apis": [{"name": "/transaction", "enabled": true, "category": {"stateful": 1}},
					{"name": "/rc/transaction", "enabled": true, "category": {"stateful": 1}},
					{"name": "/transaction/dry-run", "enabled": true},
					{"name": "/rc/transaction/dry-run", "enabled": true},
					{"name": "/transaction/fee-estimate", "enabled": true},
					{"name": "/rc/transaction/fee-estimate", "enabled": true}]}],
		"errors": `+section+`}`,
		`{"index": "POLKADOTASSETHUBT", "enabled": true, "imports": ["POLKADOTASSETHUB"], "api_collections": [
			{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"}, "apis": []}]}`)
}

// The section passes the boot check on the mainnet that declares it and the testnet that imports it:
// polkadot-sdk and substrate-api-sidecar are on the allowlist, and each source is pinned. The same
// section citing a fork of either repository fails it, so the pass is the allowlist's.
func TestPolkadotAssetHubSectionPassesTheBootCheck(t *testing.T) {
	specs := polkadotAssetHubCatalog(t, polkadotAssetHubErrorsSection)
	for _, index := range []string{"POLKADOTASSETHUB", "POLKADOTASSETHUBT"} {
		result := Chain(specs, index)
		require.Empty(t, result.Reason, index)
		require.Empty(t, result.Findings, index)
	}

	forked := strings.ReplaceAll(polkadotAssetHubErrorsSection, "github.com/paritytech/", "github.com/a-fork/")
	result := Chain(polkadotAssetHubCatalog(t, forked), "POLKADOTASSETHUB")
	require.NotEmpty(t, result.Findings)
	for _, finding := range result.Findings {
		require.Contains(t, finding.String(), "is not on the router's allowlist")
	}
}

// MAG-4898 Expected: sidecar's error body is read through the shape, its code from /code and its
// message from /error, so the two submit refusals are told apart: a transaction sidecar can't parse is
// the caller's (C2), and one sidecar failed to submit is CHAIN_TX_REJECTED. "Failed to submit
// transaction." is not only the node's refusal: at v20.14.1 sidecar sends it for any failure of
// api.rpc.author.submitExtrinsic (TransactionSubmitService.ts L53-L62), so a lost or timed-out node
// connection and a transaction the pool already holds get the same body, told apart only by its
// cause, which no row reads. The row is pinned here as lava-specs proposes it. Sidecar's other
// refusals, a dry-run's for one, are in the shape but on no row's method, and a body without sidecar's
// fields stays bare: the router's own rows read both, as before. On JSON-RPC the specific 1010 row
// reads the error's data ahead of the catch-all. Sidecar's bodies are as its txErrorMiddleware sends
// them at v20.14.1.
func TestSubstrateSubmitRefusalsReadTheirRows(t *testing.T) {
	section := spectypes.ResolveErrors(polkadotAssetHubCatalog(t, polkadotAssetHubErrorsSection), "POLKADOTASSETHUBT")
	policy := common.NewChainErrorPolicy("POLKADOTASSETHUBT", section, true)
	require.NotNil(t, policy)
	require.Len(t, policy.Shapes(), 1, "the testnet reads its mainnet's shape")
	scope := common.FamilyScope(common.ChainFamilySubstrate)
	rest, jsonrpc := spectypes.APIInterfaceRest, spectypes.APIInterfaceJsonRPC

	for _, tc := range []struct {
		name         string
		apiInterface string
		api          string
		isWrite      bool
		status       int
		body         string
		wantKind     common.ReplyKind
		wantText     string // the record's text; a row reads it unless the row names a field
		wantRow      string // "" when no row reads the reply
		wantError    string
	}{
		{
			name: "sidecar's failure to submit, here the node's payment refusal", apiInterface: rest, api: "/transaction", isWrite: true, status: 400,
			body:     `{"code":400,"error":"Failed to submit transaction.","transaction":"0x2d02","cause":"1010: Invalid Transaction: Inability to pay some fees (e.g. account balance too low)","stack":"Error: 1010: Invalid Transaction"}`,
			wantKind: common.ReplyWellFormedError, wantText: "Failed to submit transaction.",
			wantRow: "substrate.sidecar_submit_refused", wantError: "CHAIN_TX_REJECTED",
		},
		{
			name: "sidecar's refusal of bytes it can't parse", apiInterface: rest, api: "/transaction", isWrite: true, status: 400,
			body:     `{"code":400,"error":"Failed to parse transaction.","transaction":"0x00","cause":"createType(ExtrinsicV4):: Unable to decode","stack":"Error: createType"}`,
			wantKind: common.ReplyWellFormedError, wantText: "Failed to parse transaction.",
			wantRow: "substrate.sidecar_parse_failed", wantError: "CHAIN_SUBSTRATE_TX_PARSE_FAILED",
		},
		{
			name: "sidecar's refusal of a dry-run", apiInterface: rest, api: "/transaction/dry-run", status: 400,
			body:     `{"code":400,"error":"Unable to dry-run transaction","transaction":"0x2d02","cause":"Execution failed","stack":"Error: Execution failed","at":{"hash":"0x4e2a"}}`,
			wantKind: common.ReplyWellFormedError, wantText: "Unable to dry-run transaction",
		},
		{
			name: "a gateway's 502 without sidecar's fields", apiInterface: rest, api: "/transaction", isWrite: true, status: 502,
			body:     `{"message":"An invalid response was received from the upstream server"}`,
			wantKind: common.ReplyBare, wantText: "An invalid response was received from the upstream server",
		},
		{
			name: "the node's payment refusal on JSON-RPC", apiInterface: jsonrpc, api: "author_submitExtrinsic", isWrite: true, status: 200,
			body:     `{"jsonrpc":"2.0","id":1,"error":{"code":1010,"message":"Invalid Transaction","data":"Inability to pay some fees (e.g. account balance too low)"}}`,
			wantKind: common.ReplyWellFormedError, wantText: "Invalid Transaction",
			wantRow: "substrate.tx_payment", wantError: "CHAIN_INSUFFICIENT_FUNDS",
		},
		{
			name: "another invalid transaction on JSON-RPC", apiInterface: jsonrpc, api: "author_submitExtrinsic", isWrite: true, status: 200,
			body:     `{"jsonrpc":"2.0","id":1,"error":{"code":1010,"message":"Invalid Transaction","data":"Transaction has a bad signature"}}`,
			wantKind: common.ReplyWellFormedError, wantText: "Invalid Transaction",
			wantRow: "substrate.tx_invalid", wantError: "CHAIN_SUBSTRATE_INVALID_TRANSACTION",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			method := common.ErrorRowMethod(tc.apiInterface, "POST", tc.api)
			var kind common.ReplyKind
			var records []common.ErrorRecord
			if tc.apiInterface == rest {
				kind, records = common.ReadRESTReply(policy.Shapes(), method, false, tc.status, []byte(tc.body))
			} else {
				kind, records = common.ReadJSONRPCReply(tc.apiInterface, tc.status, []byte(tc.body))
			}
			require.Equal(t, tc.wantKind, kind)
			require.Len(t, records, 1)
			require.Equal(t, tc.wantText, records[0].Text)
			if tc.apiInterface == rest && kind == common.ReplyWellFormedError {
				require.True(t, common.JSONValueEquals(records[0].Code, []byte("400")), "the shape reads /code: %v", records[0].Code)
			}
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
