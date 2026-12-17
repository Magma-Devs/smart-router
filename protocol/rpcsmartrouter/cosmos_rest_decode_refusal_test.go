package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-6471, REST: the Cosmos SDK gRPC-gateway answers bytes that do not decode as a transaction with
// HTTP 500 and the SDK's own status in its body. celestia-app's broadcast does, where cosmoshub's
// answers a coded tx_response under a 200, and every Cosmos SDK chain's decode api does. The router
// reads that 500 as the chain refusing the transaction, CHAIN_TX_REJECTED, as it reads the same
// refusal over gRPC and Tendermint RPC: no failure sample for the node that answered, and a read is
// not asked of another node. A write's answer is unchanged: OUTCOME_UNKNOWN until the chain's REST
// write rows read the 500.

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

// A read whose bytes do not decode: the client gets the node's 500 as it came, from the first node
// asked, and that node gets no failure sample. relay_end files the attempt as the chain's refusal,
// whatever the decoder's error quotes, and not as a connection fault.
func TestCosmosRESTDecodeRefusal_AReadIsTheNodesAnswerAndBlamesNoEndpoint(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct{ name, body string }{
		{"the gateway's refusal", cosmosGatewayDecodeRefusal},
		{"the refusal quoting a connection fault", cosmosGatewayDecodeRefusalQuotingAConnectionFault},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, spy, hits := cosmos500Nodes(t, tc.body)
			read := captureRelayEnds(t)
			result := sendCosmosREST(t, server, 6_471_001, http.MethodPost, "/cosmos/tx/v1beta1/decode", `{"tx_bytes":"AAAA"}`)

			require.Equal(t, http.StatusInternalServerError, result.StatusCode)
			require.JSONEq(t, tc.body, string(result.Reply.Data), "the client gets the node's reply")
			require.EqualValues(t, 1, hits.Load(), "the refusal is the chain's: no other node is asked")
			require.Eventually(t, func() bool { return spy.successes.Load()+spy.syncs.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
				"a release that excuses the endpoint (%d failure samples)", spy.failures.Load())
			require.Zero(t, spy.failures.Load(), "the node refused the bytes: no failure sample")
			errorCode, attempts := relayEndAttemptCodes(t, read, 6_471_001)
			require.Equal(t, "CHAIN_TX_REJECTED", errorCode)
			require.Equal(t, []relayEndAttemptCode{{ErrorCode: "CHAIN_TX_REJECTED"}}, attempts)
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
