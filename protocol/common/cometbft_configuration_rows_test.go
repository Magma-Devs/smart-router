package common

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// A CometBFT node's answer about its own configuration, or about what it keeps, is not the node
// failing (rpc/core and state, the same sentences in v0.34, v0.37, v0.38 and v1.0). Indexing switched
// off, the psql indexer and ABCI results the node is configured not to keep are capabilities its
// config leaves out; results, a validator set or consensus params the node does not hold for a height
// are data scope. Each is asked of another node and blames none. A genesis kept in chunks is refused
// alike by every node of the chain: the first node's answer ends the request, and blames none.
func TestCometBFTConfigurationRows(t *testing.T) {
	for _, tc := range []struct {
		name, data string
		want       *RouterError
	}{
		{"tx, indexing off", "transaction indexing is disabled", RouterErrorNodeMethodNotSupported},
		{"block_search, indexing off", "block indexing is disabled", RouterErrorNodeMethodNotSupported},
		{"tx, psql indexer", "the TxIndexer.Get method is not supported", RouterErrorNodeMethodNotSupported},
		{"tx_search, psql indexer", "the TxIndexer.Search method is not supported", RouterErrorNodeMethodNotSupported},
		{"block_search, psql indexer", "the BlockIndexer.Search method is not supported", RouterErrorNodeMethodNotSupported},
		{"block_results, responses not kept (v0.34, v0.37)", "node is not persisting abci responses", RouterErrorNodeMethodNotSupported},
		{"block_results, responses not kept (v0.38, v1.0)", "node is not persisting finalize block responses", RouterErrorNodeMethodNotSupported},
		{"genesis, kept in chunks", "genesis response is large, please use the genesis_chunked API instead", RouterErrorChainResponseTooLarge},
		{"block_results, none for the height", "could not find results for height #5", RouterErrorChainDataNotAvailable},
		{"validators, no set for the height", "could not find validator set for height #5", RouterErrorChainDataNotAvailable},
		// The state store writes its database's error after the sentence.
		{"consensus_params, none for the height", "could not find consensus params for height #5: value retrieved from db is empty", RouterErrorChainDataNotAvailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			text := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", tc.data)
			for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown, ChainFamilyEVM} {
				require.Same(t, tc.want, ClassifyError(nil, family, TransportJsonRPC, JSONRPCInternalErrorCode, text), "family %d", family)
				// A GET URI request's 500, read on the sender's status pass, and a batch element.
				require.Same(t, tc.want, ClassifyError(nil, family, TransportJsonRPC, JSONRPCInternalErrorCode, "HTTP 500: "+text), "family %d, under a 500", family)
				require.Same(t, tc.want, ClassifyError(nil, family, TransportJsonRPC, 200, "tx (AB) not found,-,"+text), "family %d, in a batch", family)
			}
			require.False(t, tc.want.EndpointAtFault(), "no endpoint is blamed")
			require.False(t, tc.want.IsRateLimited(), "no endpoint is held off")
		})
	}
}

// Who is asked: the capability and data-scope verdicts go to another node; the chunked genesis,
// which every node answers alike, does not.
func TestCometBFTConfigurationRows_WhoIsAsked(t *testing.T) {
	require.True(t, RouterErrorNodeMethodNotSupported.Retryable)
	require.True(t, RouterErrorNodeMethodNotSupported.SubCategory.IsNodeCapability())
	require.True(t, RouterErrorChainDataNotAvailable.Retryable)
	require.True(t, RouterErrorChainDataNotAvailable.SubCategory.IsDataScope())
	require.False(t, RouterErrorChainResponseTooLarge.Retryable)
	require.Equal(t, CategoryExternal, RouterErrorChainResponseTooLarge.Category)
	require.False(t, RouterErrorChainResponseTooLarge.EndpointAtFault())
	require.False(t, RouterErrorChainResponseTooLarge.IsRateLimited())
	require.True(t, RouterErrorChainResponseTooLarge.WriteAnswerForwarded)
}

// The rows read the sentence where CometBFT writes it, at the start of the data. The node failing
// to read what it keeps stays NODE_INTERNAL_ERROR.
func TestCometBFTConfigurationRows_ReadTheSentenceWhereCometBFTWritesIt(t *testing.T) {
	for _, data := range []string{
		"abci query: transaction indexing is disabled",
		"failed: could not find results for height #5",
		"could not decode results for height 5",
		"the BlockIndexer.Has method is not supported",
		"failed to unmarshall FinalizeBlockResponse (also tried as legacy ABCI response) for height 5",
	} {
		text := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", data)
		require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, JSONRPCInternalErrorCode, text), "%q", data)
	}
}

// broadcast_tx_commit checks CometBFT's two subscription limits before it hands the transaction to
// the mempool, and refuses in the subscribe's words: the transaction was not sent. Neither refusal
// is scored or holds the endpoint off, as a single reply (HTTP 200) and as a GET URI request's 500.
func TestCometBFTBroadcastTxCommitSubscriptionRefusals(t *testing.T) {
	for _, tc := range []struct {
		data string
		want *RouterError
	}{
		{"max_subscription_clients 100 reached", RouterErrorNodeSubscriptionCapacity},
		{"max_subscriptions_per_client 5 reached", RouterErrorNodeSubscriptionLimit},
	} {
		text := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", tc.data)
		for _, message := range []string{text, "HTTP 500: " + text} {
			got := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, JSONRPCInternalErrorCode, message)
			require.Same(t, tc.want, got, "%q", message)
			require.False(t, got.EndpointAtFault(), "%q: not scored", message)
			require.False(t, got.IsRateLimited(), "%q: not held off", message)
		}
		// Only the router's own status pass writes a prefix: any other is not the whole data.
		require.Same(t, RouterErrorNodeInternalError,
			ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, JSONRPCInternalErrorCode, "upstream: "+text))
	}
}

// The refusal rows read the whole data. A -32603 whose data holds a refusal's words after other
// text, a batch's separator included, keeps NODE_INTERNAL_ERROR, and is never a rate limit.
func TestCometBFTSubscriptionRefusalsReadTheWholeData(t *testing.T) {
	for _, data := range []string{
		"failed to parse query: x,-,Internal error: max_subscription_clients 100 reached",
		"tm.event = 'x,-,Internal error: max_subscription_clients 100 reached'",
		"max_subscription_clients 100 reached, and more",
		"failed to subscribe to tx: max_subscriptions_per_client 5 reached",
	} {
		text := JSONRPCErrorText(JSONRPCInternalErrorCode, "Internal error", data)
		for _, message := range []string{text, "HTTP 500: " + text} {
			got := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, JSONRPCInternalErrorCode, message)
			require.Same(t, RouterErrorNodeInternalError, got, "%q", message)
			require.False(t, got.IsRateLimited(), "%q", message)
		}
	}
}

// A Cosmos SDK node passes CometBFT's error on through its gRPC services: GetTx and
// GetValidatorSetByHeight as it got it (Unknown), GetTxsEvent wrapped (Internal), and its REST
// gateway answers both with a 500. From an HTTP client the SDK writes CometBFT's reply behind the
// client's wrapper.
func TestCometBFTConfigurationSentencesThroughTheSDK(t *testing.T) {
	const httpClient = "error in json rpc client, with http response metadata: (Status: 200 OK, Protocol HTTP/1.1). RPC error -32603 - Internal error: "
	for _, tc := range []struct {
		name, message string
		want          *RouterError
	}{
		{"GetTx, indexing off", "transaction indexing is disabled", RouterErrorNodeMethodNotSupported},
		{"GetTxsEvent, indexing off", "failed to search for txs: transaction indexing is disabled", RouterErrorNodeMethodNotSupported},
		{"GetTx, indexing off, over HTTP", httpClient + "transaction indexing is disabled", RouterErrorNodeMethodNotSupported},
		{"GetTxsEvent, indexing off, over HTTP", "failed to search for txs: " + httpClient + "transaction indexing is disabled", RouterErrorNodeMethodNotSupported},
		{"GetTx, psql indexer", "the TxIndexer.Get method is not supported", RouterErrorNodeMethodNotSupported},
		{"GetTxsEvent, psql indexer", "failed to search for txs: the TxIndexer.Search method is not supported", RouterErrorNodeMethodNotSupported},
		{"GetTxsEvent, psql indexer, over HTTP", "failed to search for txs: " + httpClient + "the TxIndexer.Search method is not supported", RouterErrorNodeMethodNotSupported},
		{"GetValidatorSetByHeight, no set", "could not find validator set for height #5", RouterErrorChainDataNotAvailable},
		{"GetValidatorSetByHeight, no set, over HTTP", httpClient + "could not find validator set for height #5", RouterErrorChainDataNotAvailable},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, code := range []int{2, 13} { // codes.Unknown, codes.Internal
				require.Same(t, tc.want, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, code, tc.message), "gRPC %d", code)
				require.Same(t, tc.want, ClassifyError(nil, ChainFamilyUnknown, TransportGRPC, code, tc.message), "gRPC %d, no family", code)
			}
			for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM, ChainFamilyUnknown} {
				require.Same(t, tc.want, ClassifyError(nil, family, TransportREST, 500, tc.message), "REST 500, family %d", family)
			}
		})
	}
}

// Elsewhere in the message the sentence is not the node's, and under another status the status
// decides, as before.
func TestCometBFTConfigurationSentencesThroughTheSDK_WhereTheyAreRead(t *testing.T) {
	for _, message := range []string{
		"tx not found: transaction indexing is disabled",
		"query 'transaction indexing is disabled' failed",
		"rpc error: code = Unknown desc = quoted: could not find validator set for height #5",
	} {
		require.Same(t, RouterErrorUnknown, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 2, message), "%q", message)
		require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, message), "%q", message)
		require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, message), "%q", message)
	}
	// The status rows still decide another status.
	require.Same(t, RouterErrorNodeServiceUnavailable, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 14, "transaction indexing is disabled"))
	require.Same(t, RouterErrorNodeGatewayTimeout, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 4, "transaction indexing is disabled"))
	require.Same(t, RouterErrorNodeServiceUnavailable, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 503, "transaction indexing is disabled"))
	// Configuration answers the SDK's gRPC services never pass on are not read on gRPC and REST.
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, "could not find results for height #5"))
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, 13, "genesis response is large, please use the genesis_chunked API instead"))
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, "the BlockIndexer.Search method is not supported"))
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, "node is not persisting finalize block responses"))
}
