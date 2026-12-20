package rpcInterfaceMessages

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// gatewayDecodeRefusal is the message in the gRPC-gateway's 500 for bytes that do not decode as a
// transaction (tx "AAAA"), as a Celestia mainnet node answered the broadcast, and Celestia and
// cosmoshub nodes the decode api, on 2026-12-17 (MAG-6471).
const gatewayDecodeRefusal = "codespace sdk code 2: tx parse error: invalid length; proto: invalid field number"

// gatewayDecodeRefusalBody is that 500's body as the Celestia node sent it.
const gatewayDecodeRefusalBody = `{"code":2, "message":"` + gatewayDecodeRefusal + `", "details":[]}`

// A broadcast write's 500 for bytes that do not decode is written as the broadcast checker writes a
// refusal, which the refusal rows read as CHAIN_TX_REJECTED, on the spec api and on a client's path.
func TestRestMessage_CheckResponseError_CosmosBroadcastDecodeRefusal(t *testing.T) {
	const written = "cosmos tx refused: code 2, codespace sdk: tx parse error: invalid length; proto: invalid field number"
	for name, message := range map[string]RestMessage{
		"the spec api":    {SpecPath: cosmosBroadcastPath, Path: cosmosBroadcastPath, IsWrite: true, Broadcast: true},
		"a client's path": {Path: cosmosBroadcastPath + "?x=1", IsWrite: true, Broadcast: true},
	} {
		for _, body := range [][]byte{[]byte(gatewayDecodeRefusalBody), gatewayErrorBody(codes.Unknown, gatewayDecodeRefusal)} {
			hasError, errorMessage := message.CheckResponseError(body, http.StatusInternalServerError)
			require.True(t, hasError, name)
			require.Equal(t, written, errorMessage, name)
			require.Same(t, common.RouterErrorChainTxRejected,
				common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportREST, http.StatusInternalServerError, errorMessage), name)
		}
	}
}

// The gateway answers the same 500 to requests that are not a broadcast write, and there it keeps
// extractErrorMessage's reading, the gateway's own text, which reads as the node's 500: the read is
// asked of another node, which may run another binary. The decode api, a GET of a stored transaction
// the node's binary cannot decode (x/auth/tx's GetTx returns the decoder's error), and a broadcast the
// spec does not list, which goes to one provider as a read does. A broadcast write keeps that reading
// too for a body that is not the decode refusal under the gateway's 500.
func TestRestMessage_CheckResponseError_CosmosDecodeRefusalOnlyOnABroadcastWrite(t *testing.T) {
	broadcastWrite := RestMessage{SpecPath: cosmosBroadcastPath, Path: cosmosBroadcastPath, IsWrite: true, Broadcast: true}
	refusal := []byte(gatewayDecodeRefusalBody)
	for _, tc := range []struct {
		name    string
		message RestMessage
		status  int
		body    []byte
	}{
		{"the decode api", RestMessage{SpecPath: "/cosmos/tx/v1beta1/decode", Path: "/cosmos/tx/v1beta1/decode"}, http.StatusInternalServerError, refusal},
		{"the decode api, were it a write", RestMessage{SpecPath: "/cosmos/tx/v1beta1/decode", Path: "/cosmos/tx/v1beta1/decode", IsWrite: true}, http.StatusInternalServerError, refusal},
		{"a transaction's read", RestMessage{SpecPath: "/cosmos/tx/v1beta1/txs/{hash}", Path: "/cosmos/tx/v1beta1/txs/AB12"}, http.StatusInternalServerError, refusal},
		{"a broadcast the spec does not list", RestMessage{Path: cosmosBroadcastPath, Broadcast: true}, http.StatusInternalServerError, refusal},
		{"under a 503", broadcastWrite, http.StatusServiceUnavailable, refusal},
		{"under a 400", broadcastWrite, http.StatusBadRequest, refusal},
		{"another gRPC code", broadcastWrite, http.StatusInternalServerError, gatewayErrorBody(codes.Internal, gatewayDecodeRefusal)},
		{"another SDK code", broadcastWrite, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, "codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence")},
		{"no code", broadcastWrite, http.StatusInternalServerError, []byte(`{"message":"` + gatewayDecodeRefusal + `"}`)},
		{"not JSON", broadcastWrite, http.StatusInternalServerError, []byte(gatewayDecodeRefusal)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasError, errorMessage := tc.message.CheckResponseError(tc.body, tc.status)
			require.True(t, hasError)
			require.Equal(t, extractErrorMessage(tc.body, tc.status), errorMessage)
			require.NotSame(t, common.RouterErrorChainTxRejected,
				common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportREST, tc.status, errorMessage))
		})
	}
}
