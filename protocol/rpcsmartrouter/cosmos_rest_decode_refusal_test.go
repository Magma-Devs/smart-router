package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-6471, REST: the Cosmos SDK gRPC-gateway answers bytes that do not decode as a transaction with
// HTTP 500 and the SDK's own status in its body. celestia-app's broadcast does, where cosmoshub's
// answers a coded tx_response under a 200. The REST reader of a broadcast write writes that 500 as the
// broadcast checker writes a refusal, and the refusal rows read it as the chain refusing the
// transaction, CHAIN_TX_REJECTED, as they read the same refusal over gRPC and Tendermint RPC: no
// failure sample for the node that answered. A write's answer is unchanged: OUTCOME_UNKNOWN until the
// chain's REST write rows read the 500. The gateway answers the same 500 to reads too, the decode api's
// bytes and a GET of a stored transaction the node's binary cannot decode, and those keep main's
// reading: the read is asked of another node, which may run another binary.

// cosmosGatewayDecodeRefusal is the gateway's 500 body for tx "AAAA", as a Celestia mainnet node
// answered the broadcast, and Celestia and cosmoshub nodes the decode api, on 2026-12-17.
const cosmosGatewayDecodeRefusal = `{"code":2, "message":"codespace sdk code 2: tx parse error: invalid length; proto: invalid field number", "details":[]}`

// cosmosGatewayDecodeRefusalQuotingAConnectionFault is the same refusal where the decoder's error
// quotes a message's type URL that names a connection fault.
const cosmosGatewayDecodeRefusalQuotingAConnectionFault = `{"code":2,"message":"codespace sdk code 2: tx parse error: unable to resolve type URL /connection refused","details":[]}`

// relayEndAttemptCodes is the request's relay_end: its error_code, and each attempt's error_code
// with whether it was retryable.
func relayEndAttemptCodes(t *testing.T, read func() []string, guid uint64) (errorCode string, attempts []relayEndAttemptCode) {
	t.Helper()
	encoded, err := json.Marshal(relayEndOfGUID(t, read, guid))
	require.NoError(t, err)
	var event struct {
		ErrorCode string                `json:"error_code"`
		Attempts  []relayEndAttemptCode `json:"attempts"`
	}
	require.NoError(t, json.Unmarshal(encoded, &event))
	return event.ErrorCode, event.Attempts
}

// relayEndAttemptCode is one attempt of a relay_end, as relayEndAttemptCodes reads it.
type relayEndAttemptCode struct {
	ErrorCode string `json:"error_code"`
	Retryable bool   `json:"retryable"`
}

// A read the gateway answers with the same 500 keeps main's reading, NODE_INTERNAL_ERROR: the decode
// api's bytes, and a GET of a stored transaction the node's binary cannot decode. Another node, which
// may run another binary, is asked, and the node that answered gets its failure sample.
func TestCosmosRESTDecodeRefusal_AReadIsAskedOfAnotherNode(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, method, path, request string }{
		{"the decode api", http.MethodPost, "/cosmos/tx/v1beta1/decode", `{"tx_bytes":"AAAA"}`},
		{"a transaction's read", http.MethodGet, "/cosmos/tx/v1beta1/txs/" + strings.Repeat("AB", 32), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, hits := cosmos500Nodes(t, cosmosGatewayDecodeRefusal)
			read := captureRelayEnds(t)
			result := sendCosmosREST(t, server, 6_471_001, tc.method, tc.path, tc.request)

			require.Equal(t, http.StatusInternalServerError, result.StatusCode)
			require.EqualValues(t, 2, hits.Load(), "another node is asked")
			require.Eventually(t, func() bool { return spy.failures.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
				"the node that answered gets its failure sample")
			_, attempts := relayEndAttemptCodes(t, read, 6_471_001)
			require.NotEmpty(t, attempts)
			for _, attempt := range attempts {
				require.Equal(t, relayEndAttemptCode{ErrorCode: "NODE_INTERNAL_ERROR", Retryable: true}, attempt)
			}
		})
	}
}

// A broadcast whose every copy answers the refusal: each node received it once and gets no failure
// sample, and the client's answer is main's, the router's OUTCOME_UNKNOWN with Router-Write-Outcome:
// unknown. The write does not take the row's verdict as the node's answer under the 500
// (common.RESTWriteAnswerHeldUnderAStatus). TestRESTWrite_UnknownOutcomeIsTheRoutersReply pins the
// same answer through the REST listener. relay_end files each copy as the chain's refusal.
func TestCosmosRESTDecodeRefusal_ABroadcastBlamesNoEndpointAndStaysUnknown(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, body string }{
		{"the gateway's refusal", cosmosGatewayDecodeRefusal},
		{"the refusal quoting a connection fault", cosmosGatewayDecodeRefusalQuotingAConnectionFault},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, hits := cosmos500Nodes(t, tc.body)
			read := captureRelayEnds(t)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 6_471_002), relayEndShortWait)
			defer cancel()
			result, _ := server.SendRelay(ctx, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"AAAA","mode":"BROADCAST_MODE_SYNC"}`, http.MethodPost, relayEndNoCustomerID, "", nil, nil)

			require.NotNil(t, result)
			requireUnknownWriteResult(t, result)
			require.EqualValues(t, 2, hits.Load(), "the write went to every node, once")
			// A write's copies give no success sample. Each copy's session is released before SendRelay
			// returns, and one read as the node failing gives its failure sample there: main's
			// NODE_INTERNAL_ERROR gave both nodes one by then.
			require.Zero(t, spy.failures.Load(), "the nodes refused the bytes: no failure sample")
			_, attempts := relayEndAttemptCodes(t, read, 6_471_002)
			require.Equal(t, []relayEndAttemptCode{{ErrorCode: "CHAIN_TX_REJECTED"}, {ErrorCode: "CHAIN_TX_REJECTED"}}, attempts)
		})
	}
}
