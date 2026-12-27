package common

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
)

// celestiaGatewayDecodeRefusal is the message of the gRPC-gateway's 500 for a broadcast whose bytes do
// not decode (tx "AAAA"; MAG-6471), as a Celestia mainnet node answered it on 2026-12-17. The decode
// api (POST /cosmos/tx/v1beta1/decode) answers the same message on cosmoshub and Celestia.
const celestiaGatewayDecodeRefusal = "codespace sdk code 2: tx parse error: invalid length; proto: invalid field number"

// celestiaGatewayDecodeRefusalBody is that 500's body as the node sent it.
const celestiaGatewayDecodeRefusalBody = `{"code":2, "message":"` + celestiaGatewayDecodeRefusal + `", "details":[]}`

// celestiaBroadcastDecodeRefusal is celestiaGatewayDecodeRefusal as the REST reader writes it for a
// broadcast write (CosmosGatewayTxDecodeRefusalMessage).
const celestiaBroadcastDecodeRefusal = "cosmos tx refused: code 2, codespace sdk: tx parse error: invalid length; proto: invalid field number"

// The REST reader writes the gateway's decode refusal of a broadcast as the broadcast checker writes a
// refusal, and the refusal rows read it as CHAIN_TX_REJECTED (MAG-6471), as the Tendermint RPC row and
// the gRPC list read the same refusal: not the endpoint failing. It is read on the families that run
// the gateway on REST (Cosmos SDK, CANTO's EVM, and a chain with no family), alone and behind the
// direct-RPC sender's "HTTP <status>: " prefix. The 500 is the node's answer
// (ChainClaimsServerErrorReply), so the session is scored by the verdict.
func TestCosmosGatewayTxDecodeRefusalMessage(t *testing.T) {
	for _, tc := range []struct{ gateway, written string }{
		{celestiaGatewayDecodeRefusal, celestiaBroadcastDecodeRefusal},
		{"rpc error: code = Unknown desc = " + celestiaGatewayDecodeRefusal, celestiaBroadcastDecodeRefusal},
		{"codespace sdk code 2: tx parse error", "cosmos tx refused: code 2, codespace sdk: tx parse error"},
		{"codespace sdk code 2: tx parse error: expected 2 wire type, got 0\nat line 2", "cosmos tx refused: code 2, codespace sdk: tx parse error: expected 2 wire type, got 0\nat line 2"},
		// The decoder's error after the status can quote the transaction: the words the family's and
		// the gateway's rows read anywhere in a message are the quote's, not the node's.
		{"codespace sdk code 2: tx parse error: unable to resolve type URL /decoding bech32 failed", "cosmos tx refused: code 2, codespace sdk: tx parse error: unable to resolve type URL /decoding bech32 failed"},
		{"codespace sdk code 2: tx parse error: unable to resolve type URL /is not available, lowest height", "cosmos tx refused: code 2, codespace sdk: tx parse error: unable to resolve type URL /is not available, lowest height"},
		{"codespace sdk code 2: tx parse error: unable to resolve type URL /account sequence mismatch", "cosmos tx refused: code 2, codespace sdk: tx parse error: unable to resolve type URL /account sequence mismatch"},
	} {
		written, ok := CosmosGatewayTxDecodeRefusalMessage(tc.gateway)
		require.True(t, ok, tc.gateway)
		require.Equal(t, tc.written, written)
		for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM, ChainFamilyUnknown} {
			for _, message := range []string{written, "HTTP 500: " + written} {
				t.Run(fmt.Sprintf("%s/%s", family, message), func(t *testing.T) {
					got := ClassifyError(nil, family, TransportREST, 500, message)
					require.Same(t, RouterErrorChainTxRejected, got, "got %s", got.Name)
					require.False(t, got.EndpointAtFault())
					require.False(t, got.Retryable)
					require.True(t, ChainClaimsServerErrorReply(family, 500, []byte(celestiaGatewayDecodeRefusalBody), message),
						"the 500 is the node's answer, scored by its verdict")
				})
			}
		}
	}
}

// Only the SDK's status, as the gateway writes it, is read as the decode refusal: at the start of the
// message, for ErrTxDecode (sdk 2).
func TestCosmosGatewayTxDecodeRefusalMessageReadsOnlyTheSDKsStatus(t *testing.T) {
	for _, message := range []string{
		"",
		"invalid denom: codespace sdk code 2: tx parse error",
		"codespace sdk code 22: tx parse error",
		"codespace blob code 2: tx parse error",
		"codespace sdk code 2: tx parse errors",
		"HTTP 500: " + celestiaGatewayDecodeRefusal, // the gateway's body never carries the sender's prefix
		// The simulate api answers the same bytes with the SDK's error text and the gas it used.
		"invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/x/auth/tx/decoder.go:23] with gas used: '1180'",
	} {
		written, ok := CosmosGatewayTxDecodeRefusalMessage(message)
		require.False(t, ok, message)
		require.Empty(t, written)
	}
}

// The gateway's decode refusal, as the node writes it, is no row of the registry's: only the REST reader
// of a broadcast write writes it as a refusal. The same 500 answers reads, the decode api's bytes and a
// GET of a stored transaction the node's binary cannot decode, and there it keeps the reading it had
// before MAG-6471, the gateway's 500 (NODE_INTERNAL_ERROR on a Cosmos SDK chain), so the read is asked of
// another node, which may run another binary.
func TestCosmosGatewayTxDecodeRefusalIsNoRowOfItsOwn(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM, ChainFamilyUnknown} {
		for _, message := range []string{
			celestiaGatewayDecodeRefusal,
			"HTTP 500: " + celestiaGatewayDecodeRefusal,
			"codespace sdk code 2: tx parse error",
		} {
			got := ClassifyError(nil, family, TransportREST, 500, message)
			require.Same(t, ClassifyError(nil, family, TransportREST, 500, "codespace sdk code 1: internal"), got,
				"%s/%s: got %s", family, message, got.Name)
			require.NotSame(t, RouterErrorChainTxRejected, got)
		}
	}
	require.Same(t, RouterErrorNodeInternalError, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, celestiaGatewayDecodeRefusal))
}

// A REST write does not take the decode refusal as the node's answer under its 500 (MAG-6471): main
// read it as NODE_INTERNAL_ERROR, a copy that may have run, and so it stays for the write until the
// chain's REST write rows read it. The rows that forwarded a claimed 500 before are not held, nor is
// the held text under a verdict the refusal rows did not give, nor under a status other than the
// gateway's 500 (a refusal under a 200 is a tx_response's), nor another code's refusal, nor any
// JSON-RPC reply.
func TestCosmosGatewayTxDecodeRefusalHeldFromAWriteUnderItsStatus(t *testing.T) {
	for _, message := range []string{
		celestiaBroadcastDecodeRefusal,
		"HTTP 500: " + celestiaBroadcastDecodeRefusal,
		"cosmos tx refused: code 2, codespace sdk: tx parse error",
		"cosmos tx refused: code 2, codespace sdk: tx parse error: unable to resolve type URL /decoding bech32 failed",
	} {
		verdict := ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, message)
		require.Same(t, RouterErrorChainTxRejected, verdict, message)
		require.True(t, verdict.WriteAnswerForwarded, "the verdict is the node's answer on every other path")
		require.True(t, RESTWriteAnswerHeldUnderAStatus(verdict, 500, message), message)
	}
	for _, message := range []string{
		"decoding bech32 failed: invalid checksum",
		"height 1 is not available, lowest height is 26000000",
	} {
		verdict := ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, message)
		require.True(t, verdict.WriteAnswerForwarded, "%s: %s", message, verdict.Name)
		require.False(t, RESTWriteAnswerHeldUnderAStatus(verdict, 500, message), "%s is forwarded, as on main", message)
	}
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorNodeInternalError, 500, celestiaBroadcastDecodeRefusal))
	require.False(t, RESTWriteAnswerHeldUnderAStatus(nil, 500, celestiaBroadcastDecodeRefusal))
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 200, celestiaBroadcastDecodeRefusal), "a tx_response's refusal under a 200")
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 503, celestiaBroadcastDecodeRefusal), "the 500 only")
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 500, "cosmos tx refused: code 22, codespace sdk: tx parse error"))
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 500, celestiaGatewayDecodeRefusal), "the gateway's own text is no refusal")
	require.False(t, WriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 500, "HTTP 500: "+celestiaBroadcastDecodeRefusal), "the JSON-RPC rows are held by their own list")
}

// The decoder's error can quote the transaction as it was sent: "unable to resolve type URL <url>"
// names a message's type URL, which can hold any words. A broadcast's decode refusal, as the REST reader
// writes it, is not read for a connection fault, as the same refusal under CometBFT's internal error is
// not (TestCosmosTxDecodeRefusalNamesNoConnectionFault): the refusal rows give it its verdict. The words
// still name a connection fault on their own, and in a text that does not open with the refusal.
func TestCosmosGatewayTxDecodeRefusalNamesNoConnectionFault(t *testing.T) {
	for _, words := range []string{"connection reset by peer", "goaway", "context deadline exceeded", "no route to host", "connection refused"} {
		require.NotNil(t, DetectConnectionErrorInReplyText(words), "%q names a connection fault on its own", words)
		written, ok := CosmosGatewayTxDecodeRefusalMessage("codespace sdk code 2: tx parse error: unable to resolve type URL /" + words)
		require.True(t, ok)
		for _, text := range []string{written, "HTTP 500: " + written} {
			require.Nil(t, DetectConnectionErrorInReplyText(text), "%q", text)
			require.Same(t, RouterErrorChainTxRejected, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, text), "%q", text)
		}
		require.NotNil(t, DetectConnectionErrorInReplyText("invalid denom: "+written), "the refusal inside a quote")
	}
}
