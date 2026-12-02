package common

import (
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
		for _, text := range []string{AptosErrorMessage("mempool_is_full", message), "HTTP 507: " + AptosErrorMessage("mempool_is_full", message)} {
			require.Equal(t, RouterErrorChainMempoolFull, ClassifyError(nil, ChainFamilyAptos, TransportREST, 507, text), text)
			require.True(t, ChainClaimsServerErrorReply(ChainFamilyAptos, 507, text), text)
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
			require.False(t, ChainClaimsServerErrorReply(tc.family, tc.status, tc.message))
		})
	}
}

// Aptos's row claims under a 5xx no status row names only. A listed 5xx keeps its own reading: a
// gateway's 502 or 504 may have forwarded the request, and a JSON body under a 503 is already the
// node's reply (ServerErrorIsNodeReply). A 500 is claimed by the REST chain rows alone
// (TestChainClaimsA500ByItsRESTChainRows), and Aptos has none.
func TestChainClaimsServerErrorReply_OnlyUnderAnUnlistedStatus(t *testing.T) {
	text := AptosErrorMessage("mempool_is_full", "Mempool is full. Mempool size: 1, Capacity: 1")
	for _, status := range []int{505, 506, 507, 508, 510, 511, 599} {
		require.True(t, ChainClaimsServerErrorReply(ChainFamilyAptos, status, text), "status %d", status)
	}
	for _, status := range []int{200, 400, 429, 500, 501, 502, 503, 504, 520, 522, 524, 600} {
		require.False(t, ChainClaimsServerErrorReply(ChainFamilyAptos, status, text), "status %d", status)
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

// MAG-4061: under a 500, a REST chain row that reads the body claims the reply, so the session is
// scored by the row's verdict, which excuses the endpoint, and not by the 500. Each body is the one
// the row was written from, with and without the direct-RPC sender's "HTTP 500: " prefix.
func TestChainClaimsA500ByItsRESTChainRows(t *testing.T) {
	for _, tc := range []struct {
		name    string
		family  ChainFamily
		message string
		want    *RouterError
	}{
		{"Cosmos pruned height", ChainFamilyCosmosSDK, "height 1 is not available, lowest height is 26000000", RouterErrorChainStatePruned},
		{"Cosmos malformed address", ChainFamilyCosmosSDK, "decoding bech32 failed: invalid checksum", RouterErrorUserInvalidParams},
		{"CANTO's gateway pruned height", ChainFamilyEVM, "height 1 is not available, lowest height is 26000000", RouterErrorChainStatePruned},
		{"Sidecar unknown block hash", ChainFamilySubstrate, "Unable to retrieve header and parent from supplied hash", RouterErrorChainBlockNotFound},
		{"MultiversX transaction not found", ChainFamilyMultiversX, "transaction not found", RouterErrorChainTxNotFound},
		{"a chain with no family keeps every REST chain row", ChainFamilyUnknown, "height 1 is not available, lowest height is 26000000", RouterErrorChainStatePruned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, message := range []string{tc.message, "HTTP 500: " + tc.message} {
				verdict := ClassifyError(nil, tc.family, TransportREST, 500, message)
				require.Equal(t, tc.want, verdict, message)
				require.False(t, verdict.EndpointAtFault(), "setup: the row excuses the endpoint")
				require.True(t, ChainClaimsServerErrorReply(tc.family, 500, message), message)
			}
		})
	}
}

// What no REST chain row reads under a 500 is not claimed: it keeps NODE_INTERNAL_ERROR and the
// session release scores it by its status. A chain row's body under another listed 5xx is not
// claimed either: the rows were written from the 500s the nodes send.
func TestChainClaimsA500ByItsRESTChainRows_OnlyWhatTheyRead(t *testing.T) {
	const pruned = "height 1 is not available, lowest height is 26000000"
	for _, tc := range []struct {
		name    string
		family  ChainFamily
		status  int
		message string
	}{
		{"an empty body", ChainFamilyCosmosSDK, 500, ""},
		{"a proxy's page", ChainFamilyCosmosSDK, 500, "<html><body><h1>500 Internal Server Error</h1></body></html>"},
		{"an error no row knows", ChainFamilyCosmosSDK, 500, "something the node never documented"},
		{"another node software's words", ChainFamilyCosmosSDK, 500, "transaction not found"},
		{"a family with no REST chain rows", ChainFamilyAptos, 500, pruned},
		{"under a 502", ChainFamilyCosmosSDK, 502, pruned},
		{"under a 503", ChainFamilyCosmosSDK, 503, pruned},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.False(t, ChainClaimsServerErrorReply(tc.family, tc.status, tc.message))
		})
	}
}
