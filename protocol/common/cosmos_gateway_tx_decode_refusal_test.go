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

// The gateway's 500 for the SDK's decode refusal is CHAIN_TX_REJECTED (MAG-6471), as the Tendermint RPC
// row and the gRPC list read the same refusal: not the endpoint failing, and not asked of another
// node. It is read on the families that run the gateway on REST (Cosmos SDK, CANTO's EVM, and a chain
// with no family), as the REST reader writes its message: alone, behind the direct-RPC sender's
// "HTTP <status>: " prefix, and behind grpc-go's rendering of the status, which a gateway that reaches
// its gRPC service through an ABCI query writes. The 500 is the node's answer
// (ChainClaimsServerErrorReply), so the session is scored by the verdict.
func TestCosmosGatewayTxDecodeRefusalRow(t *testing.T) {
	for _, family := range []ChainFamily{ChainFamilyCosmosSDK, ChainFamilyEVM, ChainFamilyUnknown} {
		for _, message := range []string{
			celestiaGatewayDecodeRefusal,
			"HTTP 500: " + celestiaGatewayDecodeRefusal,
			"rpc error: code = Unknown desc = " + celestiaGatewayDecodeRefusal,
			"codespace sdk code 2: tx parse error",
			"codespace sdk code 2: tx parse error: expected 2 wire type, got 0",
			// The decoder's error after the status can quote the transaction: the words the rows below
			// this one read anywhere in the message are the quote's, not the node's.
			"codespace sdk code 2: tx parse error: unable to resolve type URL /decoding bech32 failed",
			"codespace sdk code 2: tx parse error: unable to resolve type URL /is not available, lowest height",
		} {
			t.Run(fmt.Sprintf("%s/%s", family, message), func(t *testing.T) {
				got := ClassifyError(nil, family, TransportREST, 500, message)
				require.Same(t, RouterErrorChainTxRejected, got)
				require.False(t, got.EndpointAtFault())
				require.False(t, got.Retryable)
				require.True(t, ChainClaimsServerErrorReply(family, 500, []byte(celestiaGatewayDecodeRefusalBody), message),
					"the 500 is the node's answer, scored by its verdict")
			})
		}
	}
}

// The row reads the SDK's status only as the gateway writes it: at the start of the message, for
// ErrTxDecode (sdk 2), under the 500 the gateway answers UNKNOWN with. Anything else keeps the verdict
// it had before the row.
func TestCosmosGatewayTxDecodeRefusalRowReadsOnlyTheSDKsStatus(t *testing.T) {
	for _, tc := range []struct {
		name    string
		status  int
		message string
		want    *RouterError
	}{
		{"the status inside a quote", 500, "invalid denom: codespace sdk code 2: tx parse error", RouterErrorNodeInternalError},
		{"another SDK code", 500, "codespace sdk code 22: tx parse error", RouterErrorNodeInternalError},
		{"another codespace", 500, "codespace blob code 2: tx parse error", RouterErrorNodeInternalError},
		{"words joined to the description", 500, "codespace sdk code 2: tx parse errors", RouterErrorNodeInternalError},
		// The simulate api answers the same bytes with the SDK's error text and the gas it used, which
		// the row does not read (cosmosGatewayTxDecodeRefusalPattern).
		{"simulate's answer", 500, "invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/x/auth/tx/decoder.go:23] with gas used: '1180'", RouterErrorNodeInternalError},
		// Under another status the message gets the status's verdict, as with no message at all.
		{"under a 503", 503, celestiaGatewayDecodeRefusal, nil},
		{"under a 400", 400, celestiaGatewayDecodeRefusal, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			want := tc.want
			if want == nil {
				want = ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, tc.status, "")
			}
			got := ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, tc.status, tc.message)
			require.Same(t, want, got, "got %s", got.Name)
			require.NotSame(t, RouterErrorChainTxRejected, got)
		})
	}
}

// A REST write does not take the gateway's decode refusal as the node's answer under its 500 (MAG-6471):
// main read it as NODE_INTERNAL_ERROR, a copy that may have run, and so it stays for the write until
// the chain's REST write rows read it. The rows that forwarded a claimed 500 before this one are not
// held, nor is the held row's text under a verdict the row did not give, nor any JSON-RPC reply.
func TestCosmosGatewayTxDecodeRefusalHeldFromAWriteUnderItsStatus(t *testing.T) {
	for _, message := range []string{
		celestiaGatewayDecodeRefusal,
		"HTTP 500: " + celestiaGatewayDecodeRefusal,
		"codespace sdk code 2: tx parse error: unable to resolve type URL /decoding bech32 failed",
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
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorNodeInternalError, 500, celestiaGatewayDecodeRefusal))
	require.False(t, RESTWriteAnswerHeldUnderAStatus(nil, 500, celestiaGatewayDecodeRefusal))
	require.False(t, RESTWriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 503, celestiaGatewayDecodeRefusal), "the row reads the 500 only")
	require.False(t, WriteAnswerHeldUnderAStatus(RouterErrorChainTxRejected, 500, "HTTP 500: "+celestiaGatewayDecodeRefusal), "the JSON-RPC rows are held by their own list")
}

// The decoder's error after the SDK's status can quote the transaction as it was sent: "unable to
// resolve type URL <url>" names a message's type URL, which can hold any words. A message that opens
// with the gateway's decode refusal is not read for a connection fault, as the same refusal under
// CometBFT's internal error is not (TestCosmosTxDecodeRefusalNamesNoConnectionFault): the row gives it
// its verdict. The words still name a connection fault on their own, and with the status where the
// row does not read it.
func TestCosmosGatewayTxDecodeRefusalNamesNoConnectionFault(t *testing.T) {
	for _, words := range []string{"connection reset by peer", "goaway", "context deadline exceeded", "no route to host", "connection refused"} {
		require.NotNil(t, DetectConnectionErrorInReplyText(words), "%q names a connection fault on its own", words)
		quote := "codespace sdk code 2: tx parse error: unable to resolve type URL /" + words
		for _, text := range []string{quote, "HTTP 500: " + quote, "rpc error: code = Unknown desc = " + quote} {
			require.Nil(t, DetectConnectionErrorInReplyText(text), "%q", text)
			require.Same(t, RouterErrorChainTxRejected, ClassifyError(nil, ChainFamilyCosmosSDK, TransportREST, 500, text), "%q", text)
		}
		require.NotNil(t, DetectConnectionErrorInReplyText("invalid denom: "+quote), "the status inside a quote: no refusal")
	}
}
