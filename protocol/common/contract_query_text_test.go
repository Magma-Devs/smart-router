package common

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
)

// wasmd's error for a smart query whose run failed, in each form a node sends it, and the node's
// other errors, which are not it.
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
		// The VM ran out of the query's gas (wasmvm's OutOfGasError).
		"Out of gas: wasmvm error",
		// An address that holds no contract (ErrNoSuchContractFn), in both forms.
		"address cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu: no such contract",
		"codespace wasm code 22: no such contract: address cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu",
		// A query that used up its gas (SmartContractState's ErrOutOfGas), in both forms.
		"out of gas in location: wasm contract; gasWanted: 3000000, gasUsed: 3000001: out of gas",
		"codespace sdk code 11: out of gas: out of gas in location: wasm contract; gasWanted: 3000000, gasUsed: 3000001",
		// A gateway that renders the status it got from a gRPC client, and Cosmos SDK's ABCI query
		// path, which rewraps a handler's error as ErrUnknownRequest.
		"rpc error: code = Unknown desc = Generic error: the query is not supported: query wasm contract failed",
		"Generic error: the query is not supported: query wasm contract failed: unknown request",
		"address cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu: no such contract: unknown request",
		"Error calling the VM: Error executing Wasm: the run was aborted: wasmvm error: unknown request",
		// A contract that wrote no text.
		"query wasm contract failed",
	} {
		require.True(t, CosmWasmQueryFailure(text), "%q", text)
	}
	for _, text := range []string{
		"",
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

// A VM error about the VM's own storage (its cache, or the integrity of the code it stores) is the
// node's, in both forms an ErrVMError takes. It is read only at the start of the VM's text: the
// same words anywhere a contract's text sits stay the contract's.
func TestCosmWasmQueryFailure_TheVMsOwnStorageErrorsAreTheNodes(t *testing.T) {
	for _, vmError := range []string{
		"Cache error: Error opening Wasm file for reading",
		"Cache error: Error reading Wasm file",
		"Cache error: Wasm file does not exist",
		"Cache error: Error opening module file: No such file or directory (os error 2)",
		"Hash doesn't match stored data",
	} {
		for _, text := range []string{
			"Error calling the VM: " + vmError + ": wasmvm error",
			// The ABCI query path's rewrap after it.
			"Error calling the VM: " + vmError + ": wasmvm error: unknown request",
			"codespace wasm code 29: wasmvm error: Error calling the VM: " + vmError,
			"rpc error: code = Unknown desc = Error calling the VM: " + vmError + ": wasmvm error",
		} {
			require.False(t, CosmWasmQueryFailure(text), "%q", text)
		}
	}
	for _, text := range []string{
		// The words inside a contract's panic, which the VM reports as a runtime error.
		"Error calling the VM: Error executing Wasm: Wasmer runtime error: RuntimeError: Aborted: panicked at 'Cache error: Error opening Wasm file for reading': wasmvm error",
		"codespace wasm code 29: wasmvm error: Error calling the VM: Error executing Wasm: Aborted: Cache error: Error opening Wasm file for reading",
		// The words as a contract's own error, which ErrQueryFailed wraps, in both forms.
		"Error calling the VM: Cache error: Error opening Wasm file for reading: query wasm contract failed",
		"Error calling the VM: Cache error: Error opening Wasm file for reading: wasmvm error: query wasm contract failed",
		"Error calling the VM: Cache error: Error opening Wasm file for reading: wasmvm error: unknown request: query wasm contract failed: unknown request",
		"codespace wasm code 9: query wasm contract failed: Error calling the VM: Cache error: Error opening Wasm file for reading",
		// A contract's own error written as an ErrVMError's status, which ErrQueryFailed still wraps.
		"codespace wasm code 29: wasmvm error: Error calling the VM: Cache error: Error opening Wasm file for reading: query wasm contract failed",
		"codespace wasm code 29: wasmvm error: Error calling the VM: Cache error: Error opening Wasm file for reading: query wasm contract failed: unknown request",
		// The storage words without libwasmvm's lead, which every error libwasmvm returns from a call
		// into the VM opens with: no report of the VM's own.
		"Cache error: Error opening Wasm file for reading: wasmvm error",
		"Cache error: Error opening Wasm file for reading: wasmvm error: unknown request",
		"codespace wasm code 29: wasmvm error: Hash doesn't match stored data",
		// A contract's own error that ends in an ErrVMError's description, which ErrQueryFailed wraps.
		"codespace wasm code 9: query wasm contract failed: Error calling the VM: Cache error: Error opening Wasm file for reading: wasmvm error",
	} {
		require.True(t, CosmWasmQueryFailure(text), "%q", text)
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

// secretContractCiphertext stands for the base64 of a contract's encrypted error.
const secretContractCiphertext = "q1R2tN0b5Jx8mA0cV1z3eW9yP7uQ+/kLm2c4ZXJyb3I="

// Secret Network's error for a contract query that the contract's run answered with an error, or
// that named an address holding no contract, in each form a node sends it, and the node's other
// errors on the same query, which are not it.
func TestSecretContractQueryFailure(t *testing.T) {
	for _, text := range []string{
		// x/compute's keeper wraps the contract's encrypted error in ErrQueryFailed: the error's own
		// string, which the ABCI log carries.
		"encrypted: " + secretContractCiphertext + ": query contract failed",
		// Cosmos SDK's ABCI query path, which rewraps a handler's error as ErrUnknownRequest.
		"encrypted: " + secretContractCiphertext + ": query contract failed: unknown request",
		// The status the wrapped error builds itself (cosmossdk.io/errors wrappedError.GRPCStatus).
		"codespace compute code 4: query contract failed: encrypted: " + secretContractCiphertext,
		// An address that holds no contract (contractInstance wraps "contract" in ErrNotFound), in the
		// same three forms.
		"contract: not found",
		"contract: not found: unknown request",
		"codespace compute code 9: not found: contract",
		// A gateway that renders the status it got from a gRPC client.
		"rpc error: code = Unknown desc = encrypted: " + secretContractCiphertext + ": query contract failed",
		"rpc error: code = Unknown desc = codespace compute code 4: query contract failed: encrypted: " + secretContractCiphertext,
		"rpc error: code = Unknown desc = codespace compute code 9: not found: contract",
	} {
		require.True(t, SecretContractQueryFailure(text), "%q", text)
	}
	for _, text := range []string{
		"",
		"query contract failed",
		// The enclave's and the VM's own errors, which the keeper wraps in ErrQueryFailed too.
		"Enclave: failed to unseal data: query contract failed",
		"Cache error: Error opening Wasm file for reading: query contract failed",
		"Hash doesn't match stored data: query contract failed",
		"codespace compute code 4: query contract failed: Enclave: failed to unseal data",
		// The keeper's other not-found errors: a query with no answer, and a contract's code info or
		// key missing from the node's store.
		"not found",
		"codespace compute code 9: not found",
		"contract info: not found",
		"codespace compute code 9: not found: contract info",
		"contract key: not found: unknown request",
		"codespace compute code 9: not found: contract key",
		// Only the whole text, as the keeper writes it.
		"encrypted: two words: query contract failed",
		"encrypted: " + secretContractCiphertext + ": query contract failed: other words",
		"Enclave: encrypted: " + secretContractCiphertext + ": query contract failed",
		"store: contract: not found",
		"codespace wasm code 9: not found: contract",
		"codespace sdk code 6: unknown request: contract: not found: unknown request",
		// wasmd's error for a smart query, which is not Secret Network's.
		"Generic error: the query is not supported: query wasm contract failed",
	} {
		require.False(t, SecretContractQueryFailure(text), "%q", text)
	}
}
