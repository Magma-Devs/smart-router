package common

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// Aptos answers a transaction its mempool does not take with 507 and error_code
// mempool_is_full. The Aptos row reads it by that error_code, and claims the reply as the node's
// answer, since 507 is a 5xx no status row names.
func TestAptosMempoolFullRow(t *testing.T) {
	const (
		mempoolFull     = "Mempool is full. Mempool size: 2000000, Capacity: 2000000"
		accountCapacity = "Mempool over capacity for account. Number of seq number transactions from account: 100 Capacity per account: 100"
		orderless       = "Mempool over capacity for account. Number of orderless transactions from account: 100 Capacity per account: 100"
	)
	for _, message := range []string{mempoolFull, accountCapacity, orderless} {
		aptosBody := jsonBody(t, map[string]string{"message": message, "error_code": "mempool_is_full"})
		for _, text := range []string{AptosErrorMessage("mempool_is_full", message), "HTTP 507: " + AptosErrorMessage("mempool_is_full", message)} {
			require.Equal(t, RouterErrorChainMempoolFull, ClassifyError(nil, ChainFamilyAptos, TransportREST, 507, text), text)
			require.True(t, ChainClaimsServerErrorReply(ChainFamilyAptos, 507, aptosBody, text), text)
		}
	}
	require.False(t, RouterErrorChainMempoolFull.EndpointAtFault(), "the endpoint is not at fault")
	require.False(t, RouterErrorChainMempoolFull.IsRateLimited(), "and is not held off")
	require.False(t, RouterErrorChainMempoolFull.MayHaveReachedNode, "the transaction was not submitted")
}

// What the Aptos row does not claim keeps NODE_UNLISTED_SERVER_ERROR: a provider fault.
func TestAptosMempoolFullRow_ClaimsOnlyItsOwnError(t *testing.T) {
	for _, tc := range []struct {
		name    string
		family  ChainFamily
		status  int
		message string
	}{
		{"another Aptos error_code", ChainFamilyAptos, 507, AptosErrorMessage("internal_error", "Internal error")},
		{"the words without the error_code", ChainFamilyAptos, 507, "Mempool is full. Mempool size: 2000000, Capacity: 2000000"},
		{"the prefix quoted inside other text", ChainFamilyAptos, 507, `bad request: "aptos error mempool_is_full: x"`},
		{"a proxy's page", ChainFamilyAptos, 507, "<html><body><h1>507 Insufficient Storage</h1></body></html>"},
		{"another family", ChainFamilyCosmosSDK, 507, AptosErrorMessage("mempool_is_full", "Mempool is full. Mempool size: 1, Capacity: 1")},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, RouterErrorNodeUnlistedServerError, ClassifyError(nil, tc.family, TransportREST, tc.status, tc.message))
			require.False(t, ChainClaimsServerErrorReply(tc.family, tc.status, jsonBody(t, map[string]string{"message": tc.message}), tc.message))
		})
	}
}

// Aptos's row claims under a 5xx no status row names only. A listed 5xx keeps its own reading: a
// gateway's 502 or 504 may have forwarded the request, and a JSON body under a 503 is already the
// node's reply (ServerErrorIsNodeReply). A 500 is claimed by the REST chain rows alone
// (TestChainClaimsA500ByItsVerdict), and Aptos's row gives a 500 no verdict of its own.
func TestChainClaimsServerErrorReply_OnlyUnderAnUnlistedStatus(t *testing.T) {
	text := AptosErrorMessage("mempool_is_full", "Mempool is full. Mempool size: 1, Capacity: 1")
	body := jsonBody(t, map[string]string{"message": "Mempool is full. Mempool size: 1, Capacity: 1", "error_code": "mempool_is_full"})
	for _, status := range []int{505, 506, 507, 508, 510, 511, 599} {
		require.True(t, ChainClaimsServerErrorReply(ChainFamilyAptos, status, body, text), "status %d", status)
	}
	for _, status := range []int{200, 400, 429, 500, 501, 502, 503, 504, 520, 522, 524, 600} {
		require.False(t, ChainClaimsServerErrorReply(ChainFamilyAptos, status, body, text), "status %d", status)
	}
}

// The Aptos row decides only the replies the claim takes: under a 5xx a status row names, or any
// other status, an Aptos reply gets the verdict any chain's would. Under a 500 or a 503 the row used
// to file it CHAIN_MEMPOOL_FULL, so the endpoint was excused while the session release, which reads
// the status there, still scored it as failed.
func TestAptosMempoolFullRow_DecidesOnlyUnderAnUnlistedStatus(t *testing.T) {
	text := AptosErrorMessage("mempool_is_full", "Mempool is full. Mempool size: 2000000, Capacity: 2000000")
	for _, message := range []string{text, "HTTP 503: " + text} {
		for _, status := range []int{400, 404, 429, 500, 501, 502, 503, 504, 520, 522, 524, 530} {
			require.Equal(t, ClassifyError(nil, ChainFamilyUnknown, TransportREST, status, message).Name,
				ClassifyError(nil, ChainFamilyAptos, TransportREST, status, message).Name, "status %d: %q", status, message)
		}
		for _, status := range []int{505, 507, 529, 599} {
			require.Equal(t, RouterErrorChainMempoolFull, ClassifyError(nil, ChainFamilyAptos, TransportREST, status, message), "status %d", status)
		}
	}
	require.Equal(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyAptos, TransportREST, 500, text))
	require.Equal(t, RouterErrorNodeServiceUnavailable, ClassifyError(nil, ChainFamilyAptos, TransportREST, 503, text))
}

// MAG-4061: a JSON 500 whose verdict excuses the endpoint is claimed, so the session is scored by
// that verdict and not by the 500, whichever row gives it: a REST chain row or a family row. Each body is the one the row was written from, with and without the direct-RPC
// sender's "HTTP 500: " prefix.
func TestChainClaimsA500ByItsVerdict(t *testing.T) {
	for _, tc := range []struct {
		name    string
		family  ChainFamily
		message string
		want    *RouterError
	}{
		{"Cosmos pruned height", ChainFamilyCosmosSDK, "height 1 is not available, lowest height is 26000000", RouterErrorChainStatePruned},
		{"Cosmos malformed address", ChainFamilyCosmosSDK, "decoding bech32 failed: invalid checksum", RouterErrorUserInvalidParams},
		{"Cosmos simulate with a stale sequence", ChainFamilyCosmosSDK, "account sequence mismatch, expected 5, got 4: incorrect account sequence", RouterErrorChainInvalidSequence},
		{"Cosmos insufficient fees", ChainFamilyCosmosSDK, "insufficient fees; got: 1uatom required: 2uatom: insufficient fee", RouterErrorChainInsufficientFee},
		{"CANTO's gateway pruned height", ChainFamilyEVM, "height 1 is not available, lowest height is 26000000", RouterErrorChainStatePruned},
		{"Sidecar unknown block hash", ChainFamilySubstrate, "Unable to retrieve header and parent from supplied hash", RouterErrorChainBlockNotFound},
		{"MultiversX transaction not found", ChainFamilyMultiversX, "transaction not found", RouterErrorChainTxNotFound},
		{"TON block past the head", ChainFamilyTON, "LITE_SERVER_NOTREADY: cannot find block (-1,8000000000000000) seqno=999999999: ltdb: block not found (last known masterchain block: 107225627)", RouterErrorChainBlockNotFound},
		{"a chain with no family keeps every REST chain row", ChainFamilyUnknown, "height 1 is not available, lowest height is 26000000", RouterErrorChainStatePruned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := jsonBody(t, map[string]any{"code": 2, "message": tc.message, "details": []any{}})
			for _, message := range []string{tc.message, "HTTP 500: " + tc.message} {
				verdict := ClassifyError(nil, tc.family, TransportREST, 500, message)
				require.Equal(t, tc.want, verdict, message)
				require.False(t, verdict.EndpointAtFault(), "setup: the verdict excuses the endpoint")
				require.True(t, ChainClaimsServerErrorReply(tc.family, 500, body, message), message)
			}
		})
	}
}

// What is not claimed under a 500: a body whose verdict blames the endpoint (it keeps
// NODE_INTERNAL_ERROR and the session release scores it by its status), and a body that is not JSON
// even when it quotes a row's words, since the rows read free text. A JSON body under another listed
// 5xx is not claimed either.
func TestChainClaimsA500ByItsVerdict_OnlyAJSONAnswer(t *testing.T) {
	const pruned = "height 1 is not available, lowest height is 26000000"
	jsonError := func(message string) []byte { return jsonBody(t, map[string]any{"code": 2, "message": message}) }
	for _, tc := range []struct {
		name    string
		family  ChainFamily
		status  int
		body    []byte
		message string
	}{
		{"an empty body", ChainFamilyCosmosSDK, 500, nil, ""},
		{"a proxy's page", ChainFamilyCosmosSDK, 500, []byte("<html><body><h1>500 Internal Server Error</h1></body></html>"), "<html><body><h1>500 Internal Server Error</h1></body></html>"},
		{"an error no row knows", ChainFamilyCosmosSDK, 500, jsonError("something the node never documented"), "something the node never documented"},
		{"another node software's words", ChainFamilyCosmosSDK, 500, jsonError("transaction not found"), "transaction not found"},
		{"TON's node did not answer", ChainFamilyTON, 500, jsonError("LITE_SERVER_NETWORK"), "LITE_SERVER_NETWORK"},
		{"a family whose rows do not read it", ChainFamilyAptos, 500, jsonError(pruned), pruned},
		{"an HTML page quoting a row's words", ChainFamilyMultiversX, 500, []byte("<html><body><pre>lookup failed: transaction not found</pre></body></html>"), "<html><body><pre>lookup failed: transaction not found</pre></body></html>"},
		{"plain text quoting a row's words, no family", ChainFamilyUnknown, 500, []byte("upstream said: " + pruned), "upstream said: " + pruned},
		{"under a 502", ChainFamilyCosmosSDK, 502, jsonError(pruned), pruned},
		{"under a 503", ChainFamilyCosmosSDK, 503, jsonError(pruned), pruned},
		// No row reads a missing route or a disallowed method, so the 500 decides it.
		{"a route phrase", ChainFamilyCosmosSDK, 500, jsonError("method not allowed"), "method not allowed"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, ChainClaimsServerErrorReply(tc.family, tc.status, tc.body, tc.message))
		})
	}
}

// The control for the JSON check: the HTML and plain-text bodies above would be claimed by their
// words alone, so it is the JSON check that turns them down.
func TestChainClaimsA500ByItsVerdict_TheRowsReadTheWordsInAnyBody(t *testing.T) {
	for _, tc := range []struct {
		family  ChainFamily
		message string
	}{
		{ChainFamilyMultiversX, "<html><body><pre>lookup failed: transaction not found</pre></body></html>"},
		{ChainFamilyUnknown, "upstream said: height 1 is not available, lowest height is 26000000"},
	} {
		require.False(t, ClassifyError(nil, tc.family, TransportREST, 500, tc.message).EndpointAtFault(), tc.message)
		require.True(t, ChainClaimsServerErrorReply(tc.family, 500, jsonBody(t, map[string]string{"message": tc.message}), tc.message), tc.message)
	}
}

func jsonBody(t *testing.T, v any) []byte {
	t.Helper()
	body, err := json.Marshal(v)
	require.NoError(t, err)
	return body
}
