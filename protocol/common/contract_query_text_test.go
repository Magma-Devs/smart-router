package common

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// wasmd's error for a smart query whose contract run failed, in each form a node sends it, and the
// node's other errors, which are not it.
func TestCosmWasmQueryFailure(t *testing.T) {
	for _, text := range []string{
		// x/wasm's keeper wraps the contract's error in ErrQueryFailed: the error's own string, which
		// the ABCI log and a status built through errors.As carry.
		"Generic error: the query is not supported: query wasm contract failed",
		// The status the wrapped error builds itself (cosmossdk.io/errors wrappedError.GRPCStatus).
		"codespace wasm code 9: query wasm contract failed: Generic error: the query is not supported",
		// ErrVMError around the contract virtual machine's error, in both forms.
		"Error calling the VM: Error executing Wasm: the run was aborted: wasmvm error",
		"codespace wasm code 29: wasmvm error: Error calling the VM: Error executing Wasm: the run was aborted",
		// A gateway that renders the status it got from a gRPC client, and Cosmos SDK v0.45's query
		// router, which wraps a handler's error once more.
		"rpc error: code = Unknown desc = Generic error: the query is not supported: query wasm contract failed",
		"Generic error: the query is not supported: query wasm contract failed: unknown request",
		// A contract that wrote no text.
		"query wasm contract failed",
	} {
		require.True(t, CosmWasmQueryFailure(text), "%q", text)
	}
	for _, text := range []string{
		"",
		"codespace wasm code 22: no such contract: address cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu",
		"out of gas in location: wasm contract; gasWanted: 3000000, gasUsed: 3000001: out of gas",
		"invalid query data",
		"connection refused",
		// The words count only where wasmd's wrap writes them, as a whole segment.
		"the query wasm contract failed to load",
		"no wasmvm errors here",
		"an unrelated query wasm contract failed",
		"store: wasmvm errors: none",
	} {
		require.False(t, CosmWasmQueryFailure(text), "%q", text)
	}
}

func TestContractQueryFailureMessage(t *testing.T) {
	require.Equal(t, "contract query failed: Generic error: x: query wasm contract failed",
		ContractQueryFailureMessage("Generic error: x: query wasm contract failed"))
}

// A failed contract query's text is the contract's, not the node's. Whatever it says, it takes no
// verdict about the node on gRPC (an UNKNOWN status, which wasmd's errors carry) or REST (the
// gateway's 500 for it): no hold-off, no strike. A verdict that says neither, such as a method the
// node does not serve, still applies.
func TestContractQueryFailureTakesNoVerdictAboutTheNode(t *testing.T) {
	const grpcUnknown = 2
	for _, tc := range []struct {
		name, text string
		transport  TransportType
		code       int
		want       *RouterError
	}{
		{"gRPC, a text the rate-limit rows read", GRPCRateLimitTexts[0] + ": query wasm contract failed", TransportGRPC, grpcUnknown, RouterErrorUnknown},
		{"gRPC, a text the status rows read", "HTTP 503: the contract's text: query wasm contract failed", TransportGRPC, grpcUnknown, RouterErrorUnknown},
		{"gRPC, a text the unimplemented rows read", "not implemented: query wasm contract failed", TransportGRPC, grpcUnknown, RouterErrorNodeUnimplemented},
		{"REST, the gateway's 500", "Generic error: the query is not supported: query wasm contract failed", TransportREST, http.StatusInternalServerError, RouterErrorUnknown},
		{"REST, a text the rate-limit rows read", GRPCRateLimitTexts[0] + ": query wasm contract failed", TransportREST, http.StatusInternalServerError, RouterErrorUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got := ClassifyError(nil, ChainFamilyCosmosSDK, tc.transport, tc.code, ContractQueryFailureMessage(tc.text))
			require.Equal(t, tc.want, got)
			require.False(t, got.EndpointAtFault(), "no strike")
			require.False(t, got.IsRateLimited(), "no hold-off")
		})
	}
}

// The same texts as the node's own words keep their verdicts, so each case above measures the
// reading: the rows blame or hold off the node for them.
func TestContractQueryFailure_TheNodesOwnWordsKeepTheirVerdicts(t *testing.T) {
	const grpcUnknown = 2
	require.Equal(t, RouterErrorNodeRateLimited,
		ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, grpcUnknown, GRPCRateLimitTexts[0]+": query wasm contract failed"))
	require.Equal(t, RouterErrorNodeServiceUnavailable,
		ClassifyError(nil, ChainFamilyCosmosSDK, TransportGRPC, grpcUnknown, "HTTP 503: the contract's text: query wasm contract failed"))
	require.Equal(t, RouterErrorNodeInternalError,
		ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, http.StatusInternalServerError, "Generic error: the query is not supported: query wasm contract failed"))
	// The prefix counts only where the reader writes it, at the start, not quoted inside other text.
	require.Equal(t, RouterErrorNodeInternalError,
		ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, http.StatusInternalServerError, "the node says: "+ContractQueryFailureMessage("x: query wasm contract failed")))
}

// A failed contract query's text names no connection fault either.
func TestContractQueryFailureNamesNoConnectionFault(t *testing.T) {
	failed := ContractQueryFailureMessage("Generic error: connection refused: query wasm contract failed")
	require.Nil(t, DetectConnectionErrorInReplyText(failed), "%q", failed)
	require.True(t, IsApplicationText(failed))
	require.False(t, IsApplicationText("Generic error: connection refused: query wasm contract failed"), "only the reader's message is")
}
