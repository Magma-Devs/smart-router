package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5242 end to end: an EVM transaction send goes through a real JSON-RPC listener, the real
// router and the real direct sender to httptest upstreams. A copy that shows the node holds the
// transaction (it served it, or it answered "already known") makes the write accepted, and accepted
// beats every other copy (Part I R-L point 4). The client gets that copy's reply as the node sent
// it, with Router-Write-Outcome: accepted and Router-Tx-Hash.

const (
	gethAlreadyKnown       = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"already known"}}`
	nethermindAlreadyKnown = `{"jsonrpc":"2.0","id":77,"error":{"code":-32010,"message":"AlreadyKnown"}}`
	besuKnownTransaction   = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"Known transaction"}}`
	gethNonceTooLow        = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"nonce too low: next nonce 5, tx nonce 4"}}`
)

// delayedUpstream answers every request with status and a JSON body, after delay.
func delayedUpstream(t *testing.T, delay time.Duration, status int, body string) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		select {
		case <-time.After(delay):
		case <-r.Context().Done():
			return
		}
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// requireAcceptedWrite asserts an accepted EVM write as the client reads it: HTTP 200, the
// accepting copy's body as the node sent it, Router-Write-Outcome: accepted, Router-Tx-Hash, and no
// node-error flag, since the write did not fail.
func requireAcceptedWrite(t *testing.T, read failedReplyClientRead, body, txHash string) {
	t.Helper()
	require.Equal(t, http.StatusOK, read.status, read.body)
	require.JSONEq(t, body, read.body, "the accepting copy's reply, as the node sent it")
	require.Equal(t, writeOutcomeAccepted, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, txHash, read.header.Get(common.TX_HASH_HEADER_NAME))
	require.Empty(t, read.nodeError, "an accepted write is not a node's error")
	require.NotEmpty(t, read.guid)
}

// Ticket test 1: one copy answers "nonce too low" at once, the other "already known" 300 ms later.
// Both read as the caller's mistake, so the first to arrive used to win, and the client was told
// that a transaction the node holds had failed. "Already known" counts as accepted, and accepted
// beats "nonce too low": the client gets copy 2's reply.
func TestEVMWrite_AlreadyKnownBeatsAnEarlierNonceTooLow(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	read := startFailedReplyRouter(t, evmWrite,
		answeringUpstream(t, http.StatusOK, gethNonceTooLow, "application/json"),
		delayedUpstream(t, 300*time.Millisecond, http.StatusOK, gethAlreadyKnown))()
	requireAcceptedWrite(t, read, gethAlreadyKnown, evmRawTxKeccak(t))
}

// A copy that answered "already known" makes the write accepted, whatever the other copies did:
// a 5xx (ticket test 2), a 429, a refusal, a copy that never answered, or a "nonce too low" that
// came first. Every EVM node software's wording the router reads is accepted the same way.
func TestEVMWrite_AlreadyKnownIsAccepted(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	for _, c := range []struct {
		name      string
		upstreams func(t *testing.T) []string
		want      string
	}{
		{"already known beside a 503", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"), answeringUpstream(t, http.StatusServiceUnavailable, "down", "text/plain")}
		}, gethAlreadyKnown},
		{"a 503 first, already known later", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusServiceUnavailable, "down", "text/plain"), delayedUpstream(t, 100*time.Millisecond, http.StatusOK, gethAlreadyKnown)}
		}, gethAlreadyKnown},
		{"already known beside a 429", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"), answeringUpstream(t, http.StatusTooManyRequests, `{"message":"slow down"}`, "application/json")}
		}, gethAlreadyKnown},
		{"already known beside a 403", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"), answeringUpstream(t, http.StatusForbidden, `{"message":"forbidden"}`, "application/json")}
		}, gethAlreadyKnown},
		{"already known beside a copy that never answered", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"), hangingUpstream(t, nil)}
		}, gethAlreadyKnown},
		{"every copy already known", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"), answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json")}
		}, gethAlreadyKnown},
		{"Nethermind's AlreadyKnown beside a nonce too low", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethNonceTooLow, "application/json"), delayedUpstream(t, 100*time.Millisecond, http.StatusOK, nethermindAlreadyKnown)}
		}, nethermindAlreadyKnown},
		{"Besu's Known transaction beside a nonce too low", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethNonceTooLow, "application/json"), delayedUpstream(t, 100*time.Millisecond, http.StatusOK, besuKnownTransaction)}
		}, besuKnownTransaction},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, evmWrite, c.upstreams(t)...)()
			requireAcceptedWrite(t, read, c.want, hash)
		})
	}
}

// A copy that served the write is accepted too, with the hash. It beats an "already known", the
// node's own word that it holds the transaction, since a success carries the hash itself: the
// fan-out ends on the first success, as it does today.
func TestEVMWrite_ASuccessIsAccepted(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	success := `{"jsonrpc":"2.0","id":77,"result":"` + hash + `"}`
	for _, c := range []struct {
		name      string
		upstreams func(t *testing.T) []string
	}{
		{"every copy served it", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, success, "application/json"), answeringUpstream(t, http.StatusOK, success, "application/json")}
		}},
		{"a nonce too low first, a success later", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethNonceTooLow, "application/json"), delayedUpstream(t, 100*time.Millisecond, http.StatusOK, success)}
		}},
		{"already known first, a success later", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"), delayedUpstream(t, 100*time.Millisecond, http.StatusOK, success)}
		}},
		{"a success beside a 503", func(t *testing.T) []string {
			return []string{answeringUpstream(t, http.StatusOK, success, "application/json"), answeringUpstream(t, http.StatusServiceUnavailable, "down", "text/plain")}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, evmWrite, c.upstreams(t)...)()
			requireAcceptedWrite(t, read, success, hash)
		})
	}
}

// Ticket test 3 (epic decision 3): a write every copy answered "nonce too low" goes back as the
// node's reply, as today, with no write outcome.
func TestEVMWrite_EveryCopyNonceTooLowIsTheNodesReplyAsToday(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	read := startFailedReplyRouter(t, evmWrite,
		answeringUpstream(t, http.StatusOK, gethNonceTooLow, "application/json"),
		answeringUpstream(t, http.StatusOK, gethNonceTooLow, "application/json"))()
	require.Equal(t, http.StatusOK, read.status)
	require.JSONEq(t, gethNonceTooLow, read.body)
	require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, "true", read.nodeError, "the node's error, flagged as one")
}

// What the acceptance does not read keeps its handling:
//   - "already known" under a 5xx is read by its status (MAG-5232): the copy may have run, so the
//     write is unknown;
//   - eth_sendTransaction is no raw-transaction submit: the node signs it, and its reply goes back
//     as today;
//   - bitcoind's sendrawtransaction is no EVM send, and its chain reads no EVM row: a -32000
//     "already known" is not its duplicate (bitcoind's is -27).
func TestEVMWrite_OutsideTheAcceptanceKeepsItsHandling(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	// A 400 reaches the relay as the node's reply, a node error with its status; a 500 as the
	// upstream's error status. Neither is a 2xx, so neither is accepted.
	for _, status := range []int{http.StatusBadRequest, http.StatusInternalServerError} {
		t.Run(fmt.Sprintf("already known under a %d on every copy is unknown", status), func(t *testing.T) {
			read := startFailedReplyRouter(t, evmWrite,
				answeringUpstream(t, status, gethAlreadyKnown, "application/json"),
				answeringUpstream(t, status, gethAlreadyKnown, "application/json"))()
			requireUnknownWrite(t, read, `77`, evmRawTxKeccak(t))
		})
	}
	t.Run("eth_sendTransaction", func(t *testing.T) {
		sendTransaction := writeIface("jsonrpc eth_sendTransaction", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/",
			`{"jsonrpc":"2.0","id":77,"method":"eth_sendTransaction","params":[{"from":"0x0000000000000000000000000000000000000001","to":"0x0000000000000000000000000000000000000002"}]}`)
		read := startFailedReplyRouter(t, sendTransaction,
			answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"),
			answeringUpstream(t, http.StatusOK, gethAlreadyKnown, "application/json"))()
		require.Equal(t, http.StatusOK, read.status)
		require.JSONEq(t, gethAlreadyKnown, read.body)
		require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	})
	t.Run("bitcoin", func(t *testing.T) {
		const bitcoindAlreadyKnown = `{"jsonrpc":"1.0","id":77,"result":null,"error":{"code":-32000,"message":"already known"}}`
		read := startFailedReplyRouter(t, bitcoinWrite,
			answeringUpstream(t, http.StatusOK, bitcoindAlreadyKnown, "application/json"),
			answeringUpstream(t, http.StatusOK, bitcoindAlreadyKnown, "application/json"))()
		require.NotEqual(t, writeOutcomeAccepted, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), read.body)
	})
}

// evmCopyAlreadyKnown reads the copy's verdict as the relay recorded it, under a 2xx, on a
// JSON-RPC reply: never a body under another status, and never another verdict.
func TestEVMCopyAlreadyKnown(t *testing.T) {
	copyOf := func(verdict *common.RouterError, status int, body string) relaycore.RelayError {
		return relaycore.RelayError{
			RouterError: verdict,
			Response: &relaycore.RelayResponse{RelayResult: common.RelayResult{
				StatusCode: status,
				Reply:      &pairingtypes.RelayReply{Data: []byte(body)},
			}},
		}
	}
	for _, c := range []struct {
		name string
		copy relaycore.RelayError
		want bool
	}{
		{"already known under a 200", copyOf(common.RouterErrorChainTxAlreadyKnown, http.StatusOK, gethAlreadyKnown), true},
		{"already known under a 500", copyOf(common.RouterErrorChainTxAlreadyKnown, http.StatusInternalServerError, gethAlreadyKnown), false},
		{"already known under a 429", copyOf(common.RouterErrorChainTxAlreadyKnown, http.StatusTooManyRequests, gethAlreadyKnown), false},
		{"nonce too low under a 200", copyOf(common.RouterErrorChainNonceTooLow, http.StatusOK, gethNonceTooLow), false},
		{"no verdict", copyOf(nil, http.StatusOK, gethAlreadyKnown), false},
		{"a body that is not JSON-RPC", copyOf(common.RouterErrorChainTxAlreadyKnown, http.StatusOK, `{"message":"already known"}`), false},
		{"no reply", relaycore.RelayError{RouterError: common.RouterErrorChainTxAlreadyKnown}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			require.Equal(t, c.want, evmCopyAlreadyKnown(c.copy))
		})
	}
}
