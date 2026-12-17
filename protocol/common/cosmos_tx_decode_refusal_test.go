package common

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// celestiaDecodeRefusalData is the data of celestia-app's -32603 "Internal error" for a
// broadcast_tx_sync whose bytes do not decode (tx "AAAA"; MAG-6471), as a public testnet node answered
// it inside an HTTP 200.
const celestiaDecodeRefusalData = "invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/x/auth/tx/decoder.go:23]"

// The SDK's decode refusal under CometBFT's internal error is CHAIN_TX_REJECTED (MAG-6471): not the
// endpoint failing, not retried, and the node's answer to a write under a 2xx (under any other status
// a write holds it: TestCosmosTxDecodeRefusalHeldFromAWriteUnderAStatus). Like CometBFT's own rows it applies
// on every family, since the SDK's sentence is the same on every Cosmos SDK chain, CANTO's (EVM) and
// the chains with no family included, and it is read where the readers write it: inside a 2xx, behind
// the direct-RPC sender's "HTTP <status>: " prefix (CometBFT's 500 for a GET), and as a batch element.
func TestCosmosTxDecodeRefusalRow(t *testing.T) {
	data := []struct {
		name string
		data string
	}{
		{"celestia-app's answer", celestiaDecodeRefusalData},
		// What a write reads of a copy's 5xx body, after the router withheld what looks like a secret.
		{"with its source redacted", "invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/[redacted]]"},
		{"with no source", "invalid length; proto: invalid field number: tx parse error"},
		{"the description alone", "tx parse error"},
		{"a decoder's error with commas", "expected 2 wire type, got 0: tx parse error"},
		{"broadcast_tx_commit", "error on broadcastTxCommit: " + celestiaDecodeRefusalData},
	}
	for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown, ChainFamilyEVM} {
		for _, tc := range data {
			text := JSONRPCErrorText(-32603, "Internal error", tc.data)
			for _, reading := range []struct {
				name    string
				code    int
				message string
			}{
				{"single reply", -32603, text},
				{"behind a status", -32603, "HTTP 500: " + text},
				{"batch, first element", 200, text + ",-,Invalid params"},
				{"batch, later element", 200, "Invalid params,-," + text},
			} {
				t.Run(fmt.Sprintf("%s/%s/%s", family, tc.name, reading.name), func(t *testing.T) {
					got := ClassifyError(nil, family, TransportJsonRPC, reading.code, reading.message)
					require.Same(t, RouterErrorChainTxRejected, got, "message %q", reading.message)
					require.False(t, got.EndpointAtFault())
					require.False(t, got.Retryable)
					require.True(t, got.WriteAnswerForwarded, "the client gets the node's answer to the write")
				})
			}
		}
	}
}

// The row reads the sentence only as the SDK writes it: last in an internal error's data, before the
// source at most, and in one batch element. Anything else keeps the verdict it had.
func TestCosmosTxDecodeRefusalRowReadsOnlyTheSDKsSentence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		code    int
		message string
		want    *RouterError
	}{
		{"words after the sentence", -32603, JSONRPCErrorText(-32603, "Internal error", "tx parse error happened elsewhere"), RouterErrorNodeInternalError},
		{"words after the source", -32603, JSONRPCErrorText(-32603, "Internal error", "tx parse error [x/auth/tx/decoder.go:23] and more"), RouterErrorNodeInternalError},
		{"the sentence inside a word", -32603, JSONRPCErrorText(-32603, "Internal error", "invalid length: xtx parse error"), RouterErrorNodeInternalError},
		{"not CometBFT's internal error", -32603, "Server error: tx parse error", RouterErrorNodeInternalError},
		{"another element's text, which is no internal error", 200, JSONRPCErrorText(-32603, "Internal error", "limit reached") + ",-,bar: tx parse error", RouterErrorUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Same(t, tc.want, ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, tc.code, tc.message))
		})
	}
	// Under another code the text keeps its code's verdict: the row reads -32603 and the statuses only.
	other := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, -32000, JSONRPCErrorText(-32603, "Internal error", celestiaDecodeRefusalData))
	require.NotSame(t, RouterErrorChainTxRejected, other)
}

// A write does not take the decode refusal as the node's answer under a non-2xx status (MAG-6471):
// main read CometBFT's 500 for a GET as NODE_INTERNAL_ERROR, a copy that may have run, and so it stays
// for the write. The verdict is the same as under a 2xx, so the endpoint's health and the session's
// score read the chain's refusal. CometBFT's rows that forwarded such a copy before this one are not
// held, and neither is the held row's text under a verdict the row did not give.
func TestCosmosTxDecodeRefusalHeldFromAWriteUnderAStatus(t *testing.T) {
	for _, data := range []string{
		celestiaDecodeRefusalData,
		"invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/[redacted]]",
		"error on broadcastTxCommit: " + celestiaDecodeRefusalData,
	} {
		message := "HTTP 500: " + JSONRPCErrorText(-32603, "Internal error", data)
		verdict := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, -32603, message)
		require.Same(t, RouterErrorChainTxRejected, verdict, message)
		require.True(t, WriteAnswerHeldUnderAStatus(verdict, -32603, message), message)
	}
	for _, data := range []string{
		"Tx too large. Max size is 1048576, but got 2000000",
		"tx pre check: tx size is too big",
		"height 5 is not available, lowest height is 100",
	} {
		message := "HTTP 500: " + JSONRPCErrorText(-32603, "Internal error", data)
		verdict := ClassifyError(nil, ChainFamilyCosmosSDK, TransportJsonRPC, -32603, message)
		require.True(t, verdict.WriteAnswerForwarded, "%s: %s", message, verdict.Name)
		require.False(t, WriteAnswerHeldUnderAStatus(verdict, -32603, message), "%s is forwarded, as on main", message)
	}
	message := "HTTP 500: " + JSONRPCErrorText(-32603, "Internal error", celestiaDecodeRefusalData)
	require.False(t, WriteAnswerHeldUnderAStatus(RouterErrorNodeInternalError, -32603, message))
	require.False(t, WriteAnswerHeldUnderAStatus(nil, -32603, message))
}

// A refusal read from its parts (CosmosTxNamedRefusalVerdict, the Cosmos SDK's gRPC list) gets the
// verdict a coded refusal with the same codespace, code and log gets from the registry, on every chain
// and transport the coded readers run on, when a row names its code. Every other code is the
// catch-all's there, and the function declines it.
func TestCosmosTxNamedRefusalVerdictIsTheCodedRefusals(t *testing.T) {
	for _, codespace := range []string{"sdk", "module", "blob", ""} {
		for code := uint32(0); code <= 41; code++ {
			for _, log := range []string{"", "tx parse error: invalid length", "invalid height: simapp is not ready; please wait for first block"} {
				message := CosmosTxRefusalMessage(codespace, code, log)
				got, named := CosmosTxNamedRefusalVerdict(codespace, code, log)
				for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyUnknown, ChainFamilyEVM} {
					for _, transport := range []TransportType{TransportGRPC, TransportJsonRPC} {
						coded := ClassifyError(nil, family, transport, 0, message)
						if !named {
							require.Nil(t, got, message)
							require.Same(t, RouterErrorChainTxRejected, coded, "%s on %s/%s: only the catch-all reads it", message, family, transport)
							continue
						}
						require.Same(t, coded, got, "%s on %s/%s", message, family, transport)
					}
				}
			}
		}
	}
	for code, want := range map[uint32]*RouterError{
		4:  RouterErrorChainInvalidSignature,
		5:  RouterErrorChainInsufficientFunds,
		9:  RouterErrorChainAccountNotFound,
		11: RouterErrorChainOutOfGas,
		13: RouterErrorChainInsufficientFee,
		19: RouterErrorChainTxAlreadyKnown,
		20: RouterErrorChainMempoolFull,
		21: RouterErrorChainTxTooLarge,
		32: RouterErrorChainInvalidSequence,
	} {
		got, named := CosmosTxNamedRefusalVerdict("sdk", code, "")
		require.True(t, named, "sdk %d", code)
		require.Same(t, want, got, "sdk %d", code)
		_, named = CosmosTxNamedRefusalVerdict("module", code, "")
		require.False(t, named, "a module's code %d is the catch-all's", code)
	}
	for _, code := range []uint32{0, 2, 18, 26} {
		_, named := CosmosTxNamedRefusalVerdict("sdk", code, "")
		require.False(t, named, "sdk %d: the decode refusal, an invalid request and a node with no block are no named row's", code)
	}
	require.Len(t, cosmosTxRefusalRows, len(cosmosTxNamedRefusalRows)+1, "the refusal rows are the named rows and the catch-all")
	for i, row := range cosmosTxNamedRefusalRows {
		require.Same(t, row.RouterError, cosmosTxRefusalRows[i].RouterError, "row %d keeps its place", i)
	}
}
