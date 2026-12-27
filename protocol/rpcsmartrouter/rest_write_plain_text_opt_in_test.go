package rpcsmartrouter

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A REST write's empty or plain-text 2xx follows the chain's plain_text opt-in, the one a read's 2xx
// follows (rulebook Part V R-D6; MAG-6260, decision 2 of MAG-5256, Avi 2026-12-06). On a chain that
// declares plain_text, such a 2xx may have run unless the list names the write: the client gets the
// router's OUTCOME_UNKNOWN reply. On any other chain it stays a success: the normal answer of Ethereum
// Beacon's and Algorand's writes (no body), Esplora's and Arweave's (plain text).

// restWriteMethod is restWrite's api as plain_text names it.
const restWriteMethod = "POST /cosmos/tx/v1beta1/txs"

// optInToPlainText registers chainID's plain_text as a bundled spec declares it, methods its list,
// until the test ends.
func optInToPlainText(t *testing.T, chainID string, methods ...string) {
	t.Helper()
	common.RegisterChainPlainText(chainID, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: append([]string{}, methods...)}, true)
	t.Cleanup(func() { common.RegisterChainPlainText(chainID, nil, false) })
}

// The sender's side: on a chain that declares plain_text, a write's empty or plain-text 2xx is a node
// error, as an HTML page is on any chain (TestRESTRelay_Write_HTML200_IsANodeError), so a broadcast
// keeps waiting for a sibling and the reply never proves the endpoint healthy. The sender and the
// results manager read it alike. A write the list names, and every write of a chain that declared
// nothing, keep it as the answer (TestRESTRelay_Write_OtherBodies200_AreSuccesses).
func TestRESTRelay_Write_NotJSON200_FollowsThePlainTextOptIn(t *testing.T) {
	bodies := map[string]string{"empty": "", "whitespace": " \r\n", "text OK": "OK", "text txid": "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"}

	requireAnswer := func(t *testing.T, body string) {
		t.Helper()
		result, checkSaysError := sendRESTWriteAndCheck(t, http.StatusOK, body)
		assert.Equal(t, http.StatusOK, result.StatusCode)
		assert.False(t, result.IsNodeError)
		assert.False(t, checkSaysError, "the results manager must file it as a success too")
		assert.True(t, relayProvesEndpointHealthy(result))
		assert.Equal(t, body, string(result.Reply.Data))
	}

	for name, body := range bodies {
		t.Run(name+" on a chain that declared nothing", func(t *testing.T) {
			requireAnswer(t, body)
		})
		t.Run(name+" on a chain that declared plain_text", func(t *testing.T) {
			optInToPlainText(t, "COSMOSHUB")
			result, checkSaysError := sendRESTWriteAndCheck(t, http.StatusOK, body)
			assert.Equal(t, http.StatusOK, result.StatusCode)
			assert.True(t, result.IsNodeError)
			assert.True(t, checkSaysError, "the results manager must file it as a node error too")
			assert.False(t, result.IsNonRetryable)
			assert.False(t, result.IsNodeAtFault, "read as an HTML page answering a write is: not the endpoint's fault")
			assert.False(t, relayProvesEndpointHealthy(result), "no answer must not prove the endpoint healthy")
			assert.Equal(t, body, string(result.Reply.Data), "the node's reply travels unchanged")
		})
		t.Run(name+" on a write the chain's plain_text names", func(t *testing.T) {
			optInToPlainText(t, "COSMOSHUB", restWriteMethod)
			requireAnswer(t, body)
		})
	}

	t.Run("a JSON answer on a chain that declared plain_text", func(t *testing.T) {
		optInToPlainText(t, "COSMOSHUB")
		requireAnswer(t, `{"tx_response":{"code":0,"txhash":"ABC"}}`)
	})
}

// End to end, through the real REST listener and router: what the client of a write whose every copy
// answered an empty or plain-text 2xx reads. On a chain that declares plain_text it is the router's
// OUTCOME_UNKNOWN reply, HTTP 500 with Router-Write-Outcome: unknown, unless the list names the write;
// and such a copy no longer ends the broadcast, so a sibling's answer that arrives later is the reply.
// On any other chain it is the node's 2xx as it came, with no outcome header, as before.
func TestRESTWrite_AnEmptyOrPlainText2xxFollowsThePlainTextOptIn(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const accepted = `{"tx_response":{"code":0,"txhash":"ABC"}}`
	copies := map[string]restCopy{
		"an empty 200":      {status: http.StatusOK},
		"a plain-text 200":  {status: http.StatusOK, body: "OK", contentType: "text/plain"},
		"an empty 202":      {status: http.StatusAccepted},
		"a plain-text txid": {status: http.StatusOK, body: "4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b", contentType: "text/plain"},
	}

	requireTheNodesAnswer := func(t *testing.T, c restCopy) {
		t.Helper()
		// Both copies answer after a wait, so both have arrived before the first answer ends the
		// broadcast. With no wait the sibling copy can still be on its way when the client's read
		// returns, and requireSentOnce counts it 0 times.
		c.delay = 100 * time.Millisecond
		read, arrivals := sendRESTWrite(t, c, c)
		require.Equal(t, c.status, read.status, read.body)
		require.Equal(t, c.body, read.body, "the node's answer as it came")
		require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "a copy the chain took carries no outcome")
		requireSentOnce(t, arrivals)
	}

	for name, c := range copies {
		t.Run("every copy "+name+" on a chain that declared plain_text", func(t *testing.T) {
			optInToPlainText(t, restWrite.chainID)
			read, arrivals := sendRESTWrite(t, c, c)
			requireRESTUnknownWrite(t, read)
			requireSentOnce(t, arrivals)
		})
		t.Run("every copy "+name+" on a write the chain's plain_text names", func(t *testing.T) {
			optInToPlainText(t, restWrite.chainID, restWriteMethod)
			requireTheNodesAnswer(t, c)
		})
		t.Run("every copy "+name+" on a chain that declared nothing", func(t *testing.T) {
			requireTheNodesAnswer(t, c)
		})
	}

	t.Run("an empty 200 first, then a sibling's answer, on a chain that declared plain_text", func(t *testing.T) {
		optInToPlainText(t, restWrite.chainID)
		read, arrivals := sendRESTWrite(t, restCopy{status: http.StatusOK}, restCopy{status: http.StatusOK, body: accepted, delay: 100 * time.Millisecond})
		require.Equal(t, http.StatusOK, read.status, read.body)
		require.JSONEq(t, accepted, read.body, "the empty 200 did not end the broadcast")
		require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		requireSentOnce(t, arrivals)
	})
	t.Run("an empty 200 beside a sibling's 503, on a chain that declared plain_text", func(t *testing.T) {
		optInToPlainText(t, restWrite.chainID)
		read, arrivals := sendRESTWrite(t, restCopy{status: http.StatusOK}, restCopy{status: http.StatusServiceUnavailable, body: `{"message":"down"}`, delay: 100 * time.Millisecond})
		requireRESTUnknownWrite(t, read)
		requireSentOnce(t, arrivals)
	})
	t.Run("a 204 on a chain that declared plain_text: empty by protocol", func(t *testing.T) {
		optInToPlainText(t, restWrite.chainID)
		requireTheNodesAnswer(t, restCopy{status: http.StatusNoContent})
	})
}
