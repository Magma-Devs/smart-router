package common

import (
	"encoding/json"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// CometBFT answers a request it cannot serve as asked with -32603 "Internal error" and its
// reason in data (rpc/core, the same sentences in v0.37, v0.38 and v1.0). The rows read who the
// reason is about. A request no node can serve is the caller's: it ends at the first node, and no
// endpoint is blamed. A range a node clamps to its own base and height, and a page count from its
// own index, can differ on another node: it is tried there, and this one is not blamed either.
func TestCometBFTRequestRows(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		want       *RouterError
	}{
		{"height zero", "height must be greater than 0, but got 0", RouterErrorUserInvalidParams},
		{"negative height", "height must be greater than 0, but got -1", RouterErrorUserInvalidParams},
		{"negative blockchain bounds", "heights must be non-negative", RouterErrorUserInvalidParams},
		{"page zero", "page should be within [1, 3] range, given 0", RouterErrorUserInvalidParams},
		{"negative page", "page should be within [1, 3] range, given -2", RouterErrorUserInvalidParams},
		{"bad order_by (v0.37, v0.38)", "expected order_by to be either `asc` or `desc` or empty", RouterErrorUserInvalidParams},
		{"bad order_by (v1)", "invalid order_by: expected `asc`, `desc` or ``, but got up", RouterErrorUserInvalidParams},
		{"query too long", "maximum query length exceeded", RouterErrorUserInvalidParams},
		{"query syntax, tx_search", "offset 9: got TNumber, wanted TTag", RouterErrorUserInvalidParams},
		{"query syntax, subscribe", "failed to parse query: offset 3: unexpected operator =", RouterErrorUserInvalidParams},
		// v0.37 parses a query with a PEG parser, whose error starts on a line of its own.
		{"query syntax, subscribe (v0.37)", "failed to parse query: \nparse error near Unknown (line 1 symbol 1 - line 1 symbol 11):\n\"\\\"tm.event==\\\"\"\n", RouterErrorUserInvalidParams},
		{"query syntax, tx_search (v0.37)", "\nparse error near value (line 1 symbol 10 - line 1 symbol 11):\n\"=\"\n", RouterErrorUserInvalidParams},
		{"query character", "invalid input ! at offset 4", RouterErrorUserInvalidParams},
		{"query that does not compile", "compile tm.event > 'x': invalid op/arg combination (>, TString)", RouterErrorUserInvalidParams},
		{"no evidence", "no evidence was provided", RouterErrorUserInvalidParams},
		{"evidence that does not validate", "evidence.ValidateBasic failed: empty vote A", RouterErrorUserInvalidParams},
		{"evidence the node finds invalid", "failed to add evidence: Invalid evidence: don't have header #5. Evidence: DuplicateVoteEvidence{}", RouterErrorUserInvalidParams},
		{"blockchain range outside this node's", "min height 500 can't be greater than max height 400", RouterErrorChainDataNotAvailable},
		{"page past this node's index", "page should be within [1, 3] range, given 7", RouterErrorChainDataNotAvailable},
		// Controls: the node's own failures keep NODE_INTERNAL_ERROR.
		{"evidence the node could not store", "failed to add evidence: can't add evidence to pending list: leveldb: closed", RouterErrorNodeInternalError},
		{"no data", "", RouterErrorNodeInternalError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", tc.data)
			for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown, ChainFamilyEVM} {
				require.Equal(t, tc.want, ClassifyError(nil, family, TransportJsonRPC, JSONRPCInternalErrorCode, text), "family %d", family)
			}
			if tc.want == RouterErrorNodeInternalError {
				return
			}
			// A GET URI request's 500, read on the sender's second pass, and a batch element.
			require.Equal(t, tc.want, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 500, "HTTP 500: "+text))
			require.Equal(t, tc.want, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 200, "tx (AB) not found,-,"+text))
			require.False(t, tc.want.EndpointAtFault(), "no endpoint is blamed")
		})
	}
}

// The caller's verdicts end the relay at the first node; the node's range does not.
func TestCometBFTRequestRows_WhoIsAsked(t *testing.T) {
	require.False(t, RouterErrorUserInvalidParams.Retryable)
	require.True(t, RouterErrorChainDataNotAvailable.Retryable)
	require.True(t, RouterErrorChainDataNotAvailable.SubCategory.IsDataScope())
}

// The rows read CometBFT's sentence where its reader writes it, at the start of the data: a revert
// or another element whose text quotes one keeps its own verdict.
func TestCometBFTRequestRows_ReadTheSentenceWhereCometBFTWritesIt(t *testing.T) {
	quoted := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", "abci query: height must be greater than 0, but got 0")
	require.Equal(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, JSONRPCInternalErrorCode, quoted))
	revert := "execution reverted: Internal error: height must be greater than 0, but got 0"
	require.Equal(t, RouterErrorChainExecutionReverted, ClassifyError(nil, ChainFamilyEVM, TransportJsonRPC, 500, "HTTP 500: "+revert))
}

// Two more requests every node answers the same under -32603: a tx_search whose tx.hash is
// not hex (CometBFT's kv indexer decodes it before it searches), and a genesis_chunked chunk past the
// last one. Both are the caller's, as a single reply, under the URI GET's 500 and in a batch.
func TestCometBFTRequestRows_AHashThatIsNotHexAndAChunkPastTheLast(t *testing.T) {
	for _, data := range []string{
		"error during searching for a hash in the query: encoding/hex: invalid byte: U+007A 'z'",
		"error during searching for a hash in the query: encoding/hex: odd length hex string",
		"there are 4 chunks, 9 is invalid",
		"there are 4 chunks, -1 is invalid",
	} {
		text := "Internal error: " + data
		for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown, ChainFamilyEVM} {
			require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, family, TransportJsonRPC, JSONRPCInternalErrorCode, text), "%q", data)
			require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, family, TransportJsonRPC, JSONRPCInternalErrorCode, "HTTP 500: "+text), "%q under a 500", data)
			require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, family, TransportJsonRPC, 200, "Internal error: odd,-,"+text), "%q in a batch", data)
		}
	}
	// The indexer failing to read what it found is the node's own fault, as before.
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, JSONRPCInternalErrorCode, "Internal error: error while retrieving the result: leveldb: closed"))
}

// A condition that does not compile is the caller's in every form CometBFT writes it (v0.38 on): from
// tx_search and block_search bare, from subscribe behind "failed to parse query: ", and with a quoted
// string that holds a line break, which CometBFT's scanner takes inside quotes. The verdict ends the
// request and blames no endpoint, as read for a retry (ClassifyNodeErrorForRetry, which a WebSocket
// subscribe's failover reads) as well as by ClassifyError.
func TestCometBFTRequestRows_AConditionThatDoesNotCompile(t *testing.T) {
	for _, data := range []string{
		"compile tm.event > 'x': invalid op/arg combination (>, string)",
		"compile tm.event > 'a\nb': invalid op/arg combination (>, string)",
		"failed to parse query: compile tm.event > 'x': invalid op/arg combination (>, string)",
		"failed to parse query: compile tm.event > 'a\nb': invalid op/arg combination (>, string)",
		"failed to parse query: compile tm.event =: missing argument for =",
		"failed to parse query: compile tm.event = x: unknown argument type TTag",
	} {
		text := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", data)
		for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown} {
			got := ClassifyError(nil, family, TransportJsonRPC, JSONRPCInternalErrorCode, text)
			require.Same(t, RouterErrorUserInvalidParams, got, "family %d: %q", family, text)
			require.False(t, got.Retryable, "%q", text)
			require.False(t, got.EndpointAtFault(), "%q", text)
			require.True(t, ClassifyNodeErrorForRetry(family, TransportJsonRPC, JSONRPCInternalErrorCode, text).IsNonRetryable, "%q", text)
		}
		require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 500, "HTTP 500: "+text))
		require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, 200, "tx (AB) not found,-,"+text))
	}
}

// A Cosmos SDK node hands tx_search's answer to the query as sent on through GetTxsEvent: behind
// "failed to search for txs: ", under Internal (13), and its gateway under a 500; bare from the
// in-process client, or behind the HTTP client's wrapper. The gateway's REST rows give it the
// Tendermint RPC rows' verdict, ahead of the gateway's other rows and of the generic REST rows, so no
// word in a quoted query that those rows read decides it; the chain family's own rows still run first.
// Under gRPC Internal the answer keeps Internal's verdict, on the status message as the sender reads it
// and in the router's JSON as the results manager does. An answer that quotes the query names no
// connection fault, as the REST message, the gRPC status message, or that message in the router's JSON.
func TestCometBFTRequestAnswersThroughTheSDK(t *testing.T) {
	const httpClient = "error in json rpc client, with http response metadata: (Status: 200 OK, Protocol HTTP/1.1). RPC error -32603 - Internal error: "
	quoting := func(words string) []string {
		return []string{
			"failed to search for txs: compile tx.height < '" + words + "': invalid op/arg combination (<, string)",
			"failed to search for txs: " + httpClient + "compile tx.memo = '" + words + "\nx': invalid op/arg combination (=, string)",
			"failed to search for txs: \nparse error near value (line 1 symbol 13 - line 1 symbol 40):\n\"'" + words + "\"\n",
			"rpc error: code = Internal desc = failed to search for txs: compile tx.height < '" + words + "': invalid op/arg combination (<, string)",
		}
	}
	grpcJSON := func(t *testing.T, message string) string {
		t.Helper()
		encoded, err := json.Marshal(struct {
			ErrorMessage string `json:"error_message"`
			ErrorCode    uint32 `json:"error_code"`
		}{message, 13})
		require.NoError(t, err)
		require.True(t, strings.HasPrefix(string(encoded), grpcNodeErrorRecordLead), "the router's JSON opens with its message")
		return string(encoded)
	}
	for _, words := range []string{"connection refused", "connection reset by peer", "too many requests", "not implemented", "is not available, lowest height 5"} {
		for _, message := range quoting(words) {
			for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM, ChainFamilyUnknown} {
				require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, family, TransportREST, 500, message), "REST 500, family %d: %q", family, message)
			}
			require.Nil(t, DetectConnectionErrorInReplyText(message), "%q", message)
			require.Nil(t, DetectConnectionErrorInReplyText(grpcJSON(t, message)), "in the router's JSON: %q", message)
		}
	}
	// The sentences that quote nothing take the rows' verdict as well.
	for _, message := range []string{
		"failed to search for txs: maximum query length exceeded",
		"failed to search for txs: offset 9: got TNumber, wanted TTag",
		"failed to search for txs: " + httpClient + "error during searching for a hash in the query: encoding/hex: invalid byte: U+007A 'z'",
	} {
		require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, message), "REST 500: %q", message)
		require.False(t, cometBFTQuotesTheRequest(message), "%q", message)
	}
	// Under gRPC Internal the answer is Internal's, NODE_INTERNAL_ERROR, read from the status message
	// as the sender reads it and from the router's JSON as the results manager does: the two agree.
	for _, message := range append(quoting("connection refused"), "failed to search for txs: maximum query length exceeded") {
		require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, message), "gRPC 13: %q", message)
		require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, grpcJSON(t, message)), "gRPC 13, in the router's JSON: %q", message)
	}
	// The chain family's own rows run ahead of the gateway's: on a Cosmos SDK chain a quoted "account
	// not found" is that row's verdict, which neither retries the request nor blames the endpoint.
	accountNotFound := quoting("account not found")[0]
	got := ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, accountNotFound)
	require.Same(t, RouterErrorChainAccountNotFound, got)
	require.False(t, got.Retryable)
	require.False(t, got.EndpointAtFault())
	require.Same(t, RouterErrorUserInvalidParams, ClassifyError(nil, ChainFamilyEVM, TransportREST, 500, accountNotFound), "a chain of another family reads the gateway's row")

	// The controls. A node's own fault behind the same lead still names the connection, as text and in
	// the router's JSON, and is still the node's.
	dial := "failed to search for txs: " + httpClient + "dial tcp 10.0.0.1:26657: connect: connection refused"
	require.Same(t, RouterErrorConnectionRefused, DetectConnectionErrorInReplyText(dial))
	require.Same(t, RouterErrorConnectionRefused, DetectConnectionErrorInReplyText(grpcJSON(t, dial)))
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, dial))
	// A request sentence elsewhere in the message is not CometBFT's answer.
	quotedLater := "tx not found: compile tx.height < 'connection refused': invalid op/arg combination (<, string)"
	require.Same(t, RouterErrorConnectionRefused, DetectConnectionErrorInReplyText(quotedLater))
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, quotedLater))
	// Under another status the status decides: GetTxsEvent answers Internal, never Unknown.
	answer := quoting("x")[0]
	require.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 2, answer))
	require.Same(t, RouterErrorUserInvalidRequest, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 400, answer))
}
