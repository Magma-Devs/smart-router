package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A failed abci_query's log is the application's text, not the node's. Whatever it says,
// it takes no verdict about the node: no hold-off, no strike. A verdict about the request or the
// chain still applies.
func TestApplicationTextTakesNoVerdictAboutTheNode(t *testing.T) {
	for _, tc := range []struct {
		name, log string
		want      *RouterError
	}{
		{"says rate limit", "unknown query: [app rate limit]: unknown request", RouterErrorUnknown},
		{"says too many requests", "unknown query: [app too many requests]: unknown request", RouterErrorUnknown},
		{"says all attempts exhausted", "unknown query: [app all attempts exhausted]: unknown request", RouterErrorUnknown},
		{"says the node is syncing", "unknown query: [app node is syncing]: unknown request", RouterErrorUnknown},
		{"a contract's error", "Generic error: too many requests: query wasm contract failed", RouterErrorUnknown},
		{"says nothing a row reads", "unknown query: [app foo]: unknown request", RouterErrorUnknown},
		{"a chain verdict stays", "insufficient funds: 10uatom is smaller than 20uatom: insufficient funds", RouterErrorChainInsufficientFunds},
		{"a request verdict stays", "decoding bech32 failed: invalid address", RouterErrorUserInvalidAddress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := ABCIQueryFailureMessage("sdk", 6, tc.log)
			for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown} {
				for _, text := range []string{message, "HTTP 200: " + message, "tx (AB) not found,-," + message} {
					got := ClassifyError(nil, family, TransportJsonRPC, 200, text)
					require.Equal(t, tc.want, got, "family %d: %s", family, text)
					require.False(t, got.EndpointAtFault(), "no strike")
					require.False(t, got.IsRateLimited(), "no hold-off")
				}
			}
		})
	}
}

// The node's own words keep their verdicts: only the application's text is kept from those rows.
func TestApplicationText_LeavesTheNodesOwnWordsAlone(t *testing.T) {
	require.Equal(t, RouterErrorNodeSyncing, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 200, "node is syncing"))
	require.Equal(t, RouterErrorNodeServerError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 200, "all attempts exhausted"))
	// The prefix counts only where the reader writes it, not quoted inside other text.
	require.Equal(t, RouterErrorNodeSyncing, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 200, "node is syncing for abci query failed: code 6"))
}

// MAG-5248 item 10, round 2: Cosmos SDK's answer to an abci_query for a height whose state this node
// does not hold (baseapp CreateQueryContext) is a pruned row, and for a height past its own a behind
// row: cannot serve here (C3), asked of another node and blamed on none, so an archive node's answer
// beats a pruned node's no. Only the SDK's own sentence under its own code reads so: an application's
// or a contract's text that says the same words elsewhere, or under another code, does not.
func TestABCIQueryForAHeightTheNodeDoesNotHold(t *testing.T) {
	for _, tc := range []struct {
		name      string
		code      int
		codespace string
		log       string
		want      *RouterError
	}{
		{"pruned, SDK v0.50 and later", 38, "sdk", "failed to load state at height 100; version mismatch on immutable IAVL tree; version does not exist. Version has either been pruned, or is for a future block height (latest height: 2000): not found", RouterErrorChainStatePruned},
		{"pruned, SDK v0.47 and earlier", 18, "sdk", "failed to load state at height 100; version does not exist (latest height: 2000): invalid request", RouterErrorChainStatePruned},
		{"behind", 26, "sdk", "cannot query with height in the future; please provide a valid height: invalid height", RouterErrorChainBlockNotFound},
		{"another code", 6, "sdk", "failed to load state at height 100; x: query wasm contract failed: unknown request", nil},
		{"another codespace", 38, "wasm", "failed to load state at height 100; version does not exist (latest height: 2000)", nil},
		{"the words later in the log", 38, "sdk", "my contract says failed to load state at height 100; x", nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			message := ABCIQueryFailureMessage(tc.codespace, tc.code, tc.log)
			for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown} {
				for _, text := range []string{message, "HTTP 200: " + message} {
					got := ClassifyError(nil, family, TransportJsonRPC, 200, text)
					if tc.want == nil {
						require.NotSame(t, RouterErrorChainStatePruned, got, "family %d: %s", family, text)
						require.NotSame(t, RouterErrorChainBlockNotFound, got, "family %d: %s", family, text)
						continue
					}
					require.Same(t, tc.want, got, "family %d: %s", family, text)
					require.True(t, got.SubCategory.IsDataScope(), "cannot serve here")
					require.False(t, got.EndpointAtFault(), "no strike")
				}
			}
		})
	}
}

func TestABCIQueryFailureMessage(t *testing.T) {
	require.Equal(t, "abci query failed: code 6, codespace sdk: unknown request", ABCIQueryFailureMessage("sdk", 6, "unknown request"))
	require.Equal(t, "abci query failed: code 1: internal", ABCIQueryFailureMessage("", 1, "internal"))
}

// The results manager reads a reply's text for a connection fault ahead of ClassifyError.
// A failed abci_query's log is the application's text, so it names no connection fault there either,
// alone or as a batch element. The node's own words still do.
func TestApplicationTextNamesNoConnectionFault(t *testing.T) {
	for _, log := range []string{
		"unknown query: [app connection refused]: unknown request",
		"unknown query: [app context deadline exceeded]: unknown request",
		"unknown query: [app connection reset by peer]: unknown request",
		"unknown query: [app no route to host]: unknown request",
	} {
		failed := ABCIQueryFailureMessage("sdk", 6, log)
		require.Nil(t, DetectConnectionErrorInReplyText(failed), "%q", failed)
		require.Nil(t, DetectConnectionErrorInReplyText("Internal error: height must be greater than 0, but got 0,-,"+failed), "batch element %q", failed)
	}
	require.Same(t, RouterErrorConnectionRefused, DetectConnectionErrorInReplyText("upstream connect error or disconnect/reset before headers. reset reason: connection refused"))
}

// applicationText looks for the two prefixes before it runs its pattern, and gives the pattern's
// answer on every text: where a reader writes a prefix (the start, behind "HTTP <status>: ", the
// start of a batch element), where a prefix stands inside other text or without its code, and where
// the text holds a prefix's words in another case or holds neither.
func TestApplicationText_ThePrefixCheckGivesThePatternsAnswer(t *testing.T) {
	abci := ABCIQueryFailureMessage("sdk", 6, "unknown query: unknown request")
	contract := ContractQueryFailureMessage("Generic error: unknown request: query wasm contract failed")
	for _, tc := range []struct {
		name, text string
		want       bool
	}{
		{"an abci_query failure at the start", abci, true},
		{"an abci_query failure behind a status", "HTTP 500: " + abci, true},
		{"an abci_query failure at the start of a batch element", "tx (AB) not found,-," + abci, true},
		{"an abci_query failure under a negative code", abciQueryFailurePrefix + "-1: internal", true},
		{"a contract query failure at the start", contract, true},
		{"a contract query failure behind a status", "HTTP 500: " + contract, true},
		{"a contract query failure at the start of a batch element", "tx (AB) not found,-," + contract, true},
		{"an abci_query failure inside other text", "node is syncing for " + abci, false},
		{"a contract query failure inside other text", "node is syncing for " + contract, false},
		{"the abci_query prefix without a code", abciQueryFailurePrefix + "unknown", false},
		{"the abci_query prefix in another case", "ABCI QUERY FAILED: CODE 6: unknown request", false},
		{"the contract query prefix in another case", "Contract query failed: unknown request", false},
		{"neither prefix", "node is syncing", false},
		{"an empty text", "", false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, applicationTextInMessage.MatchString(tc.text), "the pattern alone")
			require.Equal(t, tc.want, applicationText(tc.text))
		})
	}
}
