package specvalidate

import (
	"encoding/json"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/stretchr/testify/require"
)

// section decodes raw strictly, as lava-specs CI reads a spec, and checks it as spec index, serving
// served.
func section(t *testing.T, index string, served []string, raw string) []Finding {
	t.Helper()
	decoded, err := DecodeSectionStrict(json.RawMessage(raw))
	require.NoError(t, err)
	servedSet := map[string]bool{}
	for _, apiInterface := range served {
		servedSet[apiInterface] = true
	}
	return Section(spectypes.Spec{Index: index, Errors: decoded}, servedSet)
}

func rules(findings []Finding) []string {
	var out []string
	for _, finding := range findings {
		out = append(out, finding.Rule)
	}
	return out
}

// PRD §2.7's examples pass: router-owned verdicts without a class, a chain's own with one, answer
// rows, a duplicate row, a shape and a disabled row.
func TestSectionAcceptsThePRDExamples(t *testing.T) {
	examples := map[string][]string{
		`{"schema_version": 1, "rows": [
			{"id": "solana.block_cleaned_up", "interface": "jsonrpc", "code": -32001, "error": "CHAIN_STATE_PRUNED", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"},
			{"id": "solana.node_unhealthy", "interface": "jsonrpc", "code": -32005, "error": "NODE_SOLANA_UNHEALTHY", "class": "C5", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"},
			{"id": "solana.min_context_slot", "interface": "jsonrpc", "code": -32016, "error": "CHAIN_SOLANA_MIN_CONTEXT_SLOT_NOT_REACHED", "class": "C3", "reason": "behind", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"},
			{"id": "solana.blockhash_not_found", "interface": "jsonrpc", "contains": "blockhash not found", "error": "CHAIN_SOLANA_BLOCKHASH_NOT_FOUND", "class": "C2", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"jsonrpc"},
		`{"schema_version": 1,
			"shapes": [{"id": "ton.error", "interface": "rest", "code": "/code", "message": "/error", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}],
			"rows": [{"id": "ton.block_not_found", "interface": "rest", "scope": "read", "status": 500, "contains": "block not found",
				"error": "CHAIN_TON_BLOCK_NOT_FOUND", "class": "C3", "reason": "not_found", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"rest"},
		`{"schema_version": 1, "rows": [
			{"id": "cosmos.broadcast_ok", "interface": "rest", "methods": ["POST /cosmos/tx/v1beta1/txs"], "answer": true, "at": "/tx_response/code", "code": 0, "write": "took_it", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"},
			{"id": "cosmos.tx_in_mempool", "interface": "rest", "methods": ["POST /cosmos/tx/v1beta1/txs"], "code": "sdk/19", "error": "CHAIN_TX_ALREADY_KNOWN", "write": "took_it", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"rest"},
		`{"schema_version": 1, "rows": [{"id": "sui.tx_not_found", "interface": "graphql", "methods": ["transaction"], "answer": true,
			"at": "/data/transaction", "code": null, "error": "CHAIN_SUI_TX_NOT_FOUND", "class": "C3", "reason": "not_found", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"graphql"},
		`{"schema_version": 1, "rows": [{"id": "cosmossdk.account_not_found", "disabled": true}]}`: {"rest"},
		// On grpc a number is a gateway's HTTP status (PRD §3.1, Part III D12), as the matcher reads it.
		`{"schema_version": 1, "rows": [{"id": "sui.gateway_unavailable", "interface": "grpc", "status": 503, "error": "CHAIN_SUI_GATEWAY_DOWN", "class": "C5", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"grpc"},
		// grpc-go's gateway text is checked on grpc rows only: on GraphQL a short contains is no gateway text.
		`{"schema_version": 1, "rows": [{"id": "sui.x", "interface": "graphql", "contains": "x", "error": "CHAIN_SUI_X", "class": "C2", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"graphql"},
		// A not-found answer row naming a verdict the router relies on keeps the C3 an answer row gives.
		`{"schema_version": 1, "rows": [{"id": "bitcoin.tx_not_found", "interface": "jsonrpc", "methods": ["getrawtransaction"], "answer": true,
			"at": "/result", "code": null, "error": "CHAIN_TX_NOT_FOUND", "class": "C3", "reason": "not_found", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`: {"jsonrpc"},
	}
	for raw, served := range examples {
		require.Empty(t, section(t, "CHAIN", served, raw), raw)
	}
}

// One case per rule: the smallest section that breaks it, and the rule it is reported under.
func TestSectionReportsEachRule(t *testing.T) {
	cases := []struct {
		name, raw, rule string
		served          []string
	}{
		{"an unknown schema version", `{"schema_version": 2}`, "4.1/schema_version", nil},
		{"a class no row gives", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C6"}]}`, "4.1/class", nil},
		{"a reason its class doesn't take", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C2","reason":"pruned"}]}`, "4.1/reason", nil},
		{"a C3 without its reason", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C3"}]}`, "4.1/reason", nil},
		{"a write verdict R-L doesn't have", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C2","write":"sent"}]}`, "4.1/write", nil},
		{"write on a read row", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","scope":"read","code":1,"error":"CHAIN_SOLANA_A","class":"C2","write":"refused_it"}]}`, "4.1/write", nil},
		{"a chain's own verdict without a class", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_NEW"}]}`, "4.1/class", nil},
		{"an own name outside a family", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_ACME_A","class":"C2"}]}`, "4.1/error", nil},
		{"a protocol verdict", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"PROTOCOL_CONNECTION_REFUSED"}]}`, "4.2/error", nil},
		{"a rate-limit verdict", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"NODE_RATE_LIMITED"}]}`, "4.2/error", nil},
		{"a C6 verdict", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"NODE_ACCESS_DENIED"}]}`, "4.2/error", nil},
		{"the unknown default", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"UNKNOWN_ERROR"}]}`, "4.2/error", nil},
		{"already-known off a duplicate row", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_TX_ALREADY_KNOWN"}]}`, "4.2/error", nil},
		{"a status the status decides", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","status":403,"contains":"nope","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/status", nil},
		{"a gRPC status the status decides", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","status":"PERMISSION_DENIED","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/status", nil},
		{"RESOURCE_EXHAUSTED on a C5 row", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","status":"RESOURCE_EXHAUSTED","error":"CHAIN_SOLANA_A","class":"C5"}]}`, "4.3/status", nil},
		{"an HTTP status the status decides on a gRPC row", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","status":403,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/status", nil},
		{"code 429", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":"429","error":"CHAIN_SOLANA_A","class":"C4"}]}`, "4.3/code", nil},
		{"the router's status prefix", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","contains":"HTTP 429","error":"CHAIN_SOLANA_A","class":"C4"}]}`, "4.3/text", nil},
		{"grpc-go's gateway text", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","regex":"(?i)unexpected http status code","error":"CHAIN_SOLANA_A","class":"C5"}]}`, "4.3/text", nil},
		{"a route-refusal phrase on rest", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","contains":"route not found","error":"CHAIN_SOLANA_A","class":"C3","reason":"method_off"}]}`, "4.3/text", nil},
		{"an answer row without methods", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","answer":true,"write":"took_it"}]}`, "4.1/answer", nil},
		{"an answer row giving neither", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","methods":["GET /a"],"answer":true,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.1/answer", nil},
		{"at on an error row", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","at":"/a","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.1/at", nil},
		{"path off GraphQL", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","path":true,"code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.1/path", nil},
		{"an error row with no match", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","status":404,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/match", nil},
		{"a regex that doesn't compile", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","regex":"(","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/regex", nil},
		{"an interface the spec doesn't serve", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/interface", []string{"jsonrpc"}},
		{"a shape pointer that isn't one", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","code":"code"}]}`, "4.1/shape_pointer", nil},
		{"two rows with one id", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","code":1,"error":"CHAIN_SOLANA_A","class":"C2"},{"id":"x.a","interface":"rest","code":2,"error":"CHAIN_SOLANA_B","class":"C2"}]}`, "2.2/id", nil},
		{"a disabled row with more than its id", `{"schema_version":1,"rows":[{"id":"x.a","disabled":true,"code":1}]}`, "2.2/disabled", nil},
		{"two shapes with one id", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","code":"/code"},{"id":"x.s","interface":"rest","code":"/c"}]}`, "2.4/id", nil},
		{"a shape without an id", `{"schema_version":1,"shapes":[{"interface":"rest","code":"/code"}]}`, "2.4/id", nil},
		{"a disabled shape without an id", `{"schema_version":1,"shapes":[{"disabled":true}]}`, "2.4/id", nil},
		{"a value that is not an interface", `{"schema_version":1,"rows":[{"id":"x.a","interface":"soap","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/interface", nil},
		{"a row without an interface", `{"schema_version":1,"rows":[{"id":"x.a","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/interface", nil},
		{"an id that isn't <family>.<snake_case>", `{"schema_version":1,"rows":[{"id":"Solana-A","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/id", nil},
		{"a scope that isn't read, write or both", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","scope":"always","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/scope", nil},
		{"contains and regex together", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","contains":"a","regex":"b","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/regex", nil},
		{"a field that isn't text or detail", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","field":"body","contains":"a","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/field", nil},
		{"field without contains or regex", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","field":"detail","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/field", nil},
		{"a status that is neither a number nor a name", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","status":true,"code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/status", nil},
		{"a gRPC status name that isn't one", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","status":"MOSTLY_FINE","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/status", nil},
		{"a gRPC status name on a rest row", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","status":"NOT_FOUND","contains":"a","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/status", nil},
		{"a reason without a class", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_STATE_PRUNED","reason":"pruned"}]}`, "4.1/reason", nil},
		{"an answer row matching by contains", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","methods":["GET /a"],"answer":true,"at":"/a","code":0,"contains":"a","write":"took_it"}]}`, "4.1/answer", nil},
		{"an answer row's code without at", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","methods":["GET /a"],"answer":true,"code":0,"write":"took_it"}]}`, "4.1/answer", nil},
		{"an answer row's at that isn't a pointer", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","methods":["GET /a"],"answer":true,"at":"a","code":0,"write":"took_it"}]}`, "4.1/answer", nil},
		{"an answer row's at without code or present", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","methods":["GET /a"],"answer":true,"at":"/a","write":"took_it"}]}`, "4.1/answer", nil},
		{"an error row without a verdict", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1}]}`, "2.2/error", nil},
		{"a chain's own registered verdict with another class", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":-32005,"error":"NODE_SOLANA_UNHEALTHY","class":"C2"}]}`, "4.1/class", nil},
		{"a chain's own registered verdict without its class", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":-32005,"error":"NODE_SOLANA_UNHEALTHY"}]}`, "4.1/class", nil},
		{"a chain's own C3 verdict with another reason", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":-32007,"error":"CHAIN_SOLANA_LEDGER_JUMP","class":"C3","reason":"behind"}]}`, "4.1/reason", nil},
		{"a router-owned verdict with a class", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":-32004,"error":"CHAIN_BLOCK_NOT_FOUND","class":"C3","reason":"not_found"}]}`, "4.1/class", nil},
		// Without the class rule this row beats the status: step 3 lets an over_limit row decide a RESOURCE_EXHAUSTED.
		{"a router-owned verdict on RESOURCE_EXHAUSTED as C2 over_limit", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","status":"RESOURCE_EXHAUSTED","error":"NODE_SERVICE_UNAVAILABLE","class":"C2","reason":"over_limit"}]}`, "4.1/class", nil},
		{"a regex with grpc-go's gateway text in its own casing", `{"schema_version":1,"rows":[{"id":"x.a","interface":"grpc","regex":"unexpected HTTP status code received from server","error":"CHAIN_SOLANA_A","class":"C5"}]}`, "4.3/text", nil},
		{"a regex with a route phrase in the reply's casing", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","regex":"Method Not Allowed","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/text", nil},
		{"a regex that reaches a route phrase only in another casing", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","regex":"(Method|METHOD) Not Allowed","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/text", nil},
		{"a regex with a route phrase and more after it", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","regex":"(?i)route not found: /v1","error":"CHAIN_SOLANA_A","class":"C2"}]}`, "4.3/text", nil},
		{"a regex with the router's status prefix and more after it", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","regex":"^HTTP 429: Too Many","error":"CHAIN_SOLANA_A","class":"C4"}]}`, "4.3/text", nil},
		{"a row without its source", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/source", nil},
		{"a code that is an object", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":{"a":1},"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/code", nil},
		{"a code that is an array", `{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":[1],"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/code", nil},
		{"a shape without its code", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","message":"/m"}]}`, "2.4/code", nil},
		{"a when with both checks", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","code":"/c","when":{"at":"/c","equals":1,"not":0}}]}`, "2.4/when", nil},
		{"a when with no check", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","code":"/c","when":{"at":"/c"}}]}`, "2.4/when", nil},
		{"a when whose value is an object", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","code":"/c","when":{"at":"/c","not":{}}}]}`, "2.4/when", nil},
		{"an interface named twice", `{"schema_version":1,"rows":[{"id":"x.a","interface":["rest","rest"],"code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/interface", nil},
		{"a method named twice", `{"schema_version":1,"rows":[{"id":"x.a","interface":"rest","methods":["GET /a","GET /a"],"code":1,"error":"CHAIN_SOLANA_A","class":"C2"}]}`, "2.2/methods", nil},
		{"a shape's method named twice", `{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","methods":["GET /a","GET /a"],"code":"/c"}]}`, "2.4/methods", nil},
		{"write_rows naming an interface twice", `{"schema_version":1,"write_rows":["rest","rest"]}`, "2.1/write_rows", nil},
		{"plain_text naming a method twice", `{"schema_version":1,"plain_text":["GET /a","GET /a"]}`, "2.1/plain_text", nil},
		{"plain_text naming a path without its verb", `{"schema_version":1,"plain_text":["/blocks/tip/hash"]}`, "2.1/plain_text", nil},
		{"plain_text naming a verb in lower case", `{"schema_version":1,"plain_text":["get /blocks/tip/hash"]}`, "2.1/plain_text", nil},
		{"plain_text naming a verb and no api", `{"schema_version":1,"plain_text":["GET "]}`, "2.1/plain_text", nil},
		{"plain_text naming a verb alone", `{"schema_version":1,"plain_text":["GET"]}`, "2.1/plain_text", nil},
		{"plain_text naming a method with two spaces", `{"schema_version":1,"plain_text":["GET  /blocks/tip/hash"]}`, "2.1/plain_text", nil},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			served := tc.served
			if served == nil {
				served = []string{"jsonrpc", "tendermintrpc", "rest", "grpc", "graphql"}
			}
			findings := section(t, "SOLANA", served, tc.raw)
			require.Contains(t, rules(findings), tc.rule, "%v", findings)
		})
	}
}

// Every route-refusal phrase the router reads is refused on rest and graphql, as a contains and as a
// regex in the casing a reply carries it.
func TestEveryRouteRefusalPhraseIsRefused(t *testing.T) {
	phrases := common.RouteRefusalPhrases()
	require.NotEmpty(t, phrases)
	for _, phrase := range phrases {
		for _, apiInterface := range []string{"rest", "graphql"} {
			for _, matcher := range []string{`"contains":"` + phrase + `"`, `"regex":"` + strings.ToUpper(phrase[:1]) + phrase[1:] + `"`} {
				raw := `{"schema_version":1,"rows":[{"id":"x.a","interface":"` + apiInterface + `",` + matcher + `,"error":"CHAIN_SOLANA_A","class":"C2","source":"https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`
				require.Equal(t, []string{"4.3/text"}, rules(section(t, "SOLANA", []string{apiInterface}, raw)), raw)
			}
		}
	}
}

// A section of schema version 1 the router could not decode is reported, not passed as the empty
// section it decoded to.
func TestASectionTheRouterCannotDecodeIsReported(t *testing.T) {
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(`{"index":"SOLANA","errors":{"schema_version":1,"rows":"not a list"}}`), &spec))
	require.Error(t, spec.Errors.DecodeError())
	findings := Section(spec, nil)
	require.Equal(t, []string{"4.1/schema"}, rules(findings))
	require.Equal(t, ReasonSchemaUnknown, findings[0].Reason)
}

// A key in another casing than the router's is a schema mismatch, at every level: encoding/json
// alone would decode "Class" as class.
func TestAKeyInAnotherCasingIsASchemaMismatch(t *testing.T) {
	for _, raw := range []string{
		`{"schema_version":1,"Rows":[]}`,
		`{"schema_version":1,"rows":[{"id":"x.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","Class":"C2","source":"https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`,
		`{"schema_version":1,"shapes":[{"id":"x.s","interface":"rest","code":"/c","when":{"At":"/c","not":0}}]}`,
	} {
		_, err := DecodeSectionStrict(json.RawMessage(raw))
		require.Error(t, err, raw)
		require.Contains(t, err.Error(), "case-sensitive", raw)
	}
}

// Own names carry the family's token (common.ChainFamilyToken): PRD §2.7's Cosmos write-rows example
// names CHAIN_COSMOS_*, the CosmosSDK family's token, and the family's name upper-cased is not one.
func TestOwnNamesUseTheFamilysToken(t *testing.T) {
	raw := `{"schema_version":1,"rows":[{"id":"cosmos.insufficient_funds","interface":"rest","methods":["POST /cosmos/tx/v1beta1/txs"],"code":"sdk/5",
		"error":"%s","class":"C2","write":"refused_it","source":"https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`
	require.Empty(t, section(t, "COSMOSSDK", []string{"rest"}, strings.Replace(raw, "%s", "CHAIN_COSMOS_INSUFFICIENT_FUNDS", 1)))
	require.Equal(t, []string{"4.1/error"}, rules(section(t, "COSMOSSDK", []string{"rest"}, strings.Replace(raw, "%s", "CHAIN_COSMOSSDK_INSUFFICIENT_FUNDS", 1))))
	require.True(t, ownNamePattern().MatchString("CHAIN_ZKEVM_OUT_OF_COUNTERS"), "Polygon zkEVM's token is the registry's ZKEVM")
	require.True(t, ownNamePattern().MatchString("NODE_STARKNET_A"), "any other family's token is its name upper-cased")
}

// A key this router version doesn't know is a schema mismatch, which drops the section as
// schema_unknown rather than a rule violation.
func TestAnUnknownKeyIsASchemaMismatch(t *testing.T) {
	dir := t.TempDir()
	proposal := `{"proposal":{"specs":[{"index":"SOLANA","api_collections":[{"collection_data":{"api_interface":"jsonrpc"}}],
		"errors":{"schema_version":1,"rows":[{"id":"solana.a","interface":"jsonrpc","code":1,"error":"CHAIN_SOLANA_A","class":"C2","severity":"high"}]}}]}}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "solana.json"), []byte(proposal), 0o600))
	loaded, err := LoadPath(dir)
	require.NoError(t, err)
	findings := Validate(loaded)
	require.Len(t, findings, 1)
	require.Equal(t, ReasonSchemaUnknown, findings[0].Reason)
	require.Contains(t, findings[0].Detail, "severity")
}

// An interface a spec serves through its imports is one it serves.
func TestServedInterfacesFollowImports(t *testing.T) {
	specs := map[string]spectypes.Spec{
		"COSMOSSDK": {Index: "COSMOSSDK", ApiCollections: []*spectypes.ApiCollection{{Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: "rest"}}}},
		"COSMOSHUB": {Index: "COSMOSHUB", Imports: []string{"COSMOSSDK"}, ApiCollections: []*spectypes.ApiCollection{{Enabled: true, CollectionData: spectypes.CollectionData{ApiInterface: "grpc"}}}},
	}
	served, missing := ServedInterfaces(specs, "COSMOSHUB")
	require.Empty(t, missing)
	require.Equal(t, map[string]bool{"rest": true, "grpc": true}, served)
	_, missing = ServedInterfaces(map[string]spectypes.Spec{"COSMOSHUB": specs["COSMOSHUB"]}, "COSMOSHUB")
	require.Equal(t, []string{"COSMOSSDK"}, missing, "an import the caller didn't load")
}

// A disabled collection is never served, and a collection a spec disables is not served through
// an import that enables it: the spec's own declaration replaces its import's, as expansion does.
func TestServedInterfacesSkipDisabledCollections(t *testing.T) {
	rest := spectypes.CollectionData{ApiInterface: "rest"}
	specs := map[string]spectypes.Spec{
		"PARENT": {Index: "PARENT", ApiCollections: []*spectypes.ApiCollection{
			{Enabled: true, CollectionData: rest},
			{Enabled: false, CollectionData: spectypes.CollectionData{ApiInterface: "grpc"}},
		}},
		"CHILD": {Index: "CHILD", Imports: []string{"PARENT"}, ApiCollections: []*spectypes.ApiCollection{{Enabled: false, CollectionData: rest}}},
	}
	served, _ := ServedInterfaces(specs, "PARENT")
	require.Equal(t, map[string]bool{"rest": true}, served)
	served, _ = ServedInterfaces(specs, "CHILD")
	require.Empty(t, served)
}

// A spec whose imports were not all read is reported, so its interface check is never skipped
// without a word.
func TestAMissingImportIsReported(t *testing.T) {
	dir := t.TempDir()
	proposal := `{"proposal":{"specs":[{"index":"COSMOSHUB","imports":["COSMOSSDK"],"api_collections":[{"enabled":true,"collection_data":{"api_interface":"grpc"}}],
		"errors":{"schema_version":1,"rows":[{"id":"cosmos.a","interface":"rest","code":1,"error":"CHAIN_COSMOS_A","class":"C2","source":"https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}}]}}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "cosmoshub.json"), []byte(proposal), 0o600))
	loaded, err := LoadPath(dir)
	require.NoError(t, err)
	findings := Validate(loaded)
	require.Equal(t, []string{"4.1/imports"}, rules(findings))
	require.Equal(t, ReasonDependencyInvalid, findings[0].Reason)
}

// The fixture is a spec with an errors section, so this test reads a section the bundled specs
// don't yet carry: it passes as written, and fails once a row breaks a rule.
func TestAFixtureSectionIsReadAndChecked(t *testing.T) {
	loaded, err := LoadPath("testdata/specs")
	require.NoError(t, err)
	sections := 0
	for _, entry := range loaded {
		if entry.Spec.Errors != nil && len(entry.Spec.Errors.Rows) > 0 {
			sections++
		}
	}
	require.NotZero(t, sections, "the fixture carries an errors section")
	require.Empty(t, Validate(loaded))

	broken := loaded["SOLANA"]
	broken.Spec.Errors.Rows[1].Class = spectypes.ErrorClassC2 // NODE_SOLANA_UNHEALTHY is registered as C5
	loaded["SOLANA"] = broken
	require.Equal(t, []string{"4.1/class"}, rules(Validate(loaded)))
}

// Router CI runs the validator over every bundled section (PRD §6). No bundled spec carries one
// yet, so the fixture test above is the one that reads a section today.
func TestBundledSpecsPassTheValidator(t *testing.T) {
	loaded, err := LoadPath("../../specs")
	require.NoError(t, err)
	require.NotEmpty(t, loaded)
	require.Empty(t, Validate(loaded))
}

// The JSON Schema names exactly the fields the router decodes, at every level.
func TestTheSchemaNamesEveryFieldTheRouterDecodes(t *testing.T) {
	var schema struct {
		Properties map[string]json.RawMessage `json:"properties"`
		Defs       map[string]struct {
			Properties map[string]struct {
				Properties map[string]json.RawMessage `json:"properties"`
			} `json:"properties"`
		} `json:"$defs"`
	}
	require.NoError(t, json.Unmarshal(Schema, &schema))
	require.Equal(t, jsonFields(reflect.TypeOf(spectypes.ErrorsSection{})), keys(schema.Properties))
	rowProperties := map[string]json.RawMessage{}
	for name := range schema.Defs["row"].Properties {
		rowProperties[name] = nil
	}
	require.Equal(t, jsonFields(reflect.TypeOf(spectypes.ErrorRow{})), keys(rowProperties))
	shapeProperties := map[string]json.RawMessage{}
	for name := range schema.Defs["shape"].Properties {
		shapeProperties[name] = nil
	}
	require.Equal(t, jsonFields(reflect.TypeOf(spectypes.ErrorShape{})), keys(shapeProperties))
	require.Equal(t, jsonFields(reflect.TypeOf(spectypes.ShapeWhen{})), keys(schema.Defs["shape"].Properties["when"].Properties))
}

// The schema's enums, row id pattern and plain_text entry pattern are the validator's own vocabulary,
// so a class, reason, write verdict, scope, field or interface added to one cannot be missing from
// the other.
func TestTheSchemaEnumsAreTheValidatorsVocabulary(t *testing.T) {
	var schema struct {
		Properties struct {
			PlainText struct {
				Items struct {
					Pattern string `json:"pattern"`
				} `json:"items"`
			} `json:"plain_text"`
		} `json:"properties"`
		Defs struct {
			Interface struct {
				Enum []string `json:"enum"`
			} `json:"interface"`
			Row struct {
				Properties map[string]struct {
					Enum    []string `json:"enum"`
					Pattern string   `json:"pattern"`
				} `json:"properties"`
			} `json:"row"`
		} `json:"$defs"`
	}
	require.NoError(t, json.Unmarshal(Schema, &schema))
	copyOf := func(values []string) []string { return sorted(append([]string(nil), values...)) }
	var interfaces, classNames, reasons []string
	for apiInterface := range apiInterfaces {
		interfaces = append(interfaces, apiInterface)
	}
	for class, classReasons := range classes {
		classNames = append(classNames, class)
		reasons = append(reasons, classReasons...)
	}
	row := schema.Defs.Row.Properties
	require.Equal(t, sorted(interfaces), copyOf(schema.Defs.Interface.Enum))
	require.Equal(t, sorted(classNames), copyOf(row["class"].Enum))
	require.Equal(t, sorted(reasons), copyOf(row["reason"].Enum))
	require.Equal(t, copyOf(writeVerdicts), copyOf(row["write"].Enum))
	require.Equal(t, copyOf(scopes), copyOf(row["scope"].Enum))
	require.Equal(t, copyOf(fields), copyOf(row["field"].Enum))
	require.Equal(t, rowIDPattern.String(), row["id"].Pattern)
	require.Equal(t, plainTextMethodPattern.String(), schema.Properties.PlainText.Items.Pattern, "a plain_text entry")
}

// The lists the validator enforces are the router's own.
func TestTheValidatorReadsTheRoutersLists(t *testing.T) {
	require.True(t, ownNamePattern().MatchString("CHAIN_SOLANA_BLOCKHASH_NOT_FOUND"))
	require.Contains(t, common.RouteRefusalPhrases(), "endpoint not found")
	writes := keeper.WriteMethods()
	require.NotEmpty(t, writes)
	var sendRaw bool
	for _, method := range writes {
		sendRaw = sendRaw || (method.Interface == "jsonrpc" && method.Name == "eth_sendRawTransaction")
	}
	require.True(t, sendRaw, "the write-method table the lock enforces")
}

func jsonFields(typ reflect.Type) []string {
	var names []string
	for i := 0; i < typ.NumField(); i++ {
		tag := typ.Field(i).Tag.Get("json")
		if name, _, _ := strings.Cut(tag, ","); name != "" && name != "-" {
			names = append(names, name)
		}
	}
	return sorted(names)
}

func keys(m map[string]json.RawMessage) []string {
	var names []string
	for name := range m {
		names = append(names, name)
	}
	return sorted(names)
}

func sorted(names []string) []string {
	for i := 1; i < len(names); i++ {
		for j := i; j > 0 && names[j] < names[j-1]; j-- {
			names[j], names[j-1] = names[j-1], names[j]
		}
	}
	return names
}

// A directory is its top-level *.json files, as a spec repository keeps them: a non-spec JSON at
// the root (compatibility.json) holds no spec, and what sits below (skill fixtures) is not read.
func TestLoadPathReadsTheTopLevelSpecsOnly(t *testing.T) {
	dir := t.TempDir()
	require.NoError(t, os.WriteFile(filepath.Join(dir, "solana.json"), []byte(`{"proposal":{"specs":[{"index":"SOLANA"}]}}`), 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, "compatibility.json"), []byte(`{"schema_versions":{"1":{"min_router":"v1.8.0"}}}`), 0o600))
	fixtures := filepath.Join(dir, ".claude", "skills", "fixtures")
	require.NoError(t, os.MkdirAll(fixtures, 0o700))
	require.NoError(t, os.WriteFile(filepath.Join(fixtures, "bad.json"), []byte(`{"proposal":{"specs":[{"index":7}]}}`), 0o600))
	loaded, err := LoadPath(dir)
	require.NoError(t, err)
	require.Len(t, loaded, 1)
	require.Contains(t, loaded, "SOLANA")
}
