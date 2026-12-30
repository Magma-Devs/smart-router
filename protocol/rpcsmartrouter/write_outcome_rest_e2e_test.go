package rpcsmartrouter

import (
	"context"
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"net/url"
	"os"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5256 end to end: a REST write goes through the real REST listener, the real router and the
// real direct sender to httptest upstreams, and the test asserts what the client reads: the HTTP
// status, Part I's envelope, Router-Write-Outcome, Router-Tx-Hash and Router-Guid, and how many times
// each upstream received the write.

// restWriteBody is a Cosmos SDK broadcast: the REST write every case here sends.
const restWriteBody = `{"tx_bytes":"dHg=","mode":"BROADCAST_MODE_SYNC"}`

// restWrite is POST /cosmos/tx/v1beta1/txs on COSMOSHUB, a write on REST, with a window short
// enough for a test that waits out a copy that never answers.
var restWrite = func() failedReplyInterface {
	iface := writeIface("rest", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/txs", restWriteBody)
	iface.jsonRpcShape, iface.restShape = false, true
	return iface
}()

// restRouterWriteReply is the router's own reply to a REST write, as the client reads it.
type restRouterWriteReply struct {
	Error struct {
		Code    string            `json:"code"`
		Message string            `json:"message"`
		Data    map[string]string `json:"data"`
	} `json:"error"`
}

// requireRESTRouterWriteReply asserts the router's own reply to a REST write (MAG-5256 Expected 2
// and 3): status, Part I's envelope with code in error.code and error.data.router_error, write_outcome,
// the guid Router-Guid carries, the outcome header, and no hash for a body the formula reads none from.
func requireRESTRouterWriteReply(t *testing.T, read failedReplyClientRead, status int, code chainlib.RouterReplyCode, outcome string) restRouterWriteReply {
	t.Helper()
	require.Equal(t, status, read.status, "body=%s", read.body)
	require.Contains(t, read.contentType, "application/json")
	var reply restRouterWriteReply
	require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
	require.Equal(t, code.Name, reply.Error.Code, read.body)
	require.Equal(t, code.Name, reply.Error.Data["router_error"])
	require.Equal(t, outcome, reply.Error.Data["write_outcome"])
	require.NotEmpty(t, read.guid)
	require.Equal(t, read.guid, reply.Error.Data["guid"], "the body's guid is Router-Guid")
	require.Equal(t, outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	// restWriteBody's tx_bytes, the bytes "tx", is no transaction, so COSMOSHUB's formula names no
	// hash: no header and no field. A real transaction's hash reaches the client in
	// TestRESTWrite_TheClientsTxHashIsTheChainsHashOfItsTransaction (MAG-6266).
	require.Empty(t, read.header.Get(common.TX_HASH_HEADER_NAME))
	require.NotContains(t, reply.Error.Data, "tx_hash")
	require.Empty(t, read.nodeError, "the router's own reply is not a node's error")
	for _, leak := range []string{"127.0.0.1", "upstream-", "Service Unavailable", "transaction status unclear"} {
		require.NotContains(t, reply.Error.Message, leak, "no provider, no transport and no router reason in the sentence")
	}
	return reply
}

// requireRESTUnknownWrite asserts the OUTCOME_UNKNOWN reply with Part I's no-hash sentence: HTTP 500.
func requireRESTUnknownWrite(t *testing.T, read failedReplyClientRead) {
	t.Helper()
	reply := requireRESTRouterWriteReply(t, read, http.StatusInternalServerError, chainlib.RouterReplyOutcomeUnknown, writeOutcomeUnknown)
	require.Equal(t, unknownWriteMessage(""), reply.Error.Message)
}

// countingRESTUpstream answers every request with status and body after delay, and counts the
// requests. Its name is its own: main's write_batch_reply_test.go declares a countingUpstream of
// another shape in this package.
func countingRESTUpstream(t *testing.T, status int, body, contentType string, delay time.Duration, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		arrivals.Add(1)
		if delay > 0 {
			select {
			case <-time.After(delay):
			case <-r.Context().Done():
				return
			}
		}
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// restCopy is one upstream of a REST write: what it answers, after how long, or that it never does.
type restCopy struct {
	status      int
	body        string
	contentType string
	delay       time.Duration
	hang        bool
}

// sendRESTWrite serves restWrite through a router whose providers answer as copies, sends it once,
// and returns what the client read and how many requests each upstream received.
func sendRESTWrite(t *testing.T, copies ...restCopy) (failedReplyClientRead, []*atomic.Int32) {
	t.Helper()
	arrivals := make([]*atomic.Int32, len(copies))
	upstreams := make([]string, len(copies))
	for i, c := range copies {
		arrivals[i] = &atomic.Int32{}
		if c.hang {
			upstreams[i] = hangingUpstream(t, arrivals[i])
			continue
		}
		contentType := c.contentType
		if contentType == "" && c.body != "" {
			contentType = "application/json"
		}
		upstreams[i] = countingRESTUpstream(t, c.status, c.body, contentType, c.delay, arrivals[i])
	}
	return startFailedReplyRouter(t, restWrite, upstreams...)(), arrivals
}

// requireSentOnce asserts every upstream received the write exactly once: a write is never sent again
// (MAG-5232), whatever its copies answered.
func requireSentOnce(t *testing.T, arrivals []*atomic.Int32) {
	t.Helper()
	for i, count := range arrivals {
		require.EqualValues(t, 1, count.Load(), "upstream %d received the write %d times", i+1, count.Load())
	}
}

// No copy was accepted and at least one may have run: the client gets the router's OUTCOME_UNKNOWN
// reply, HTTP 500, with Part I's sentence, not a node's reply (MAG-5256 Expected 1, 2 and 5). Every
// 5xx is read by its status, whatever its body: an all-503 Horizon write used to forward Horizon's
// reply, which reads as "failed" and gets a new transaction signed. So are a 429 (a gateway can
// throttle after it passed the write on), a bare 404, 405, 409 or 410, a 3xx, a 2xx HTML page, and a
// copy that never answered. A refusal by status, or a bare caller status, beside any of them is still
// unknown: a refusal or a 400 that arrives first no longer hides a sibling's duplicate.
func TestRESTWrite_UnknownOutcomeIsTheRoutersReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const (
		tryAgainLater = `{"type":"https://stellar.org/horizon-errors/timeout","title":"Timeout","status":503,"extras":{"tx_status":"TRY_AGAIN_LATER"}}`
		notFound      = `{"code":5,"message":"Not Found","details":[]}`
		duplicate     = `{"status":409,"title":"Transaction Already Submitted"}`
		forbidden     = `{"message":"forbidden"}`
		page          = "<html><body>Just a moment...</body></html>"
		// A bare caller status that cannot tell "sequence already used" from a refusal.
		badSeq = `{"title":"Transaction Failed","status":400,"extras":{"result_codes":{"transaction":"tx_bad_seq"}}}`
		// Cosmos's "sequence already used": the node's refusal under a 200 (tx_response.code 32).
		seqUsedIn200 = `{"tx_response":{"code":32,"codespace":"sdk","raw_log":"account sequence mismatch, expected 5, got 4: incorrect account sequence","txhash":"ABC"}}`
		later        = 100 * time.Millisecond
	)
	for _, c := range []struct {
		name   string
		copies []restCopy
	}{
		{"every copy 503 with the node's JSON", []restCopy{{status: 503, body: tryAgainLater}, {status: 503, body: tryAgainLater}}},
		{"every copy 500 in plain text", []restCopy{{status: 500, body: "internal error", contentType: "text/plain"}, {status: 500, body: "internal error", contentType: "text/plain"}}},
		// A JSON 500 whose body names a missing route or a disallowed method is read by its status too:
		// no row reads those words, so no row claims the 500 as the node's answer.
		{"every copy a JSON 500 that names a missing route", []restCopy{{status: 500, body: `{"message":"route not found"}`}, {status: 500, body: `{"message":"route not found"}`}}},
		{"every copy a JSON 500 that names a disallowed method", []restCopy{{status: 500, body: `{"message":"method not allowed"}`}, {status: 500, body: `{"message":"method not allowed"}`}}},
		// A row reads the Cosmos gateway's 500 for bytes that do not decode as the chain's refusal
		// (MAG-6471), but a write holds it from the node's answer under that 500
		// (common.RESTWriteAnswerHeldUnderAStatus): read by its status, as before the row, until the
		// chain's REST write rows read it.
		{"every copy the Cosmos gateway's 500 for bytes that do not decode", []restCopy{{status: 500, body: cosmosGatewayDecodeRefusal}, {status: 500, body: cosmosGatewayDecodeRefusal}}},
		{"every copy 502 with a page", []restCopy{{status: 502, body: page, contentType: "text/html"}, {status: 502, body: page, contentType: "text/html"}}},
		{"every copy 429", []restCopy{{status: 429, body: `{"message":"slow down"}`}, {status: 429, body: `{"message":"slow down"}`}}},
		{"every copy a bare 404", []restCopy{{status: 404, body: notFound}, {status: 404, body: notFound}}},
		{"every copy a bare 405", []restCopy{{status: 405, body: `{"message":"method not allowed"}`}, {status: 405, body: `{"message":"method not allowed"}`}}},
		{"every copy a bare 409", []restCopy{{status: 409, body: duplicate}, {status: 409, body: duplicate}}},
		{"every copy a bare 410", []restCopy{{status: 410, body: `{"message":"gone"}`}, {status: 410, body: `{"message":"gone"}`}}},
		{"every copy a 3xx", []restCopy{{status: 300, body: `{"message":"choose"}`}, {status: 300, body: `{"message":"choose"}`}}},
		{"every copy a 2xx HTML page", []restCopy{{status: 200, body: page, contentType: "text/html"}, {status: 200, body: page, contentType: "text/html"}}},
		{"a 403 beside a 503", []restCopy{{status: 403, body: forbidden}, {status: 503, body: tryAgainLater}}},
		{"a 403 beside a 429", []restCopy{{status: 403, body: forbidden}, {status: 429, body: `{"message":"slow down"}`}}},
		{"a 403 first, then a sibling's duplicate", []restCopy{{status: 403, body: forbidden}, {status: 409, body: duplicate, delay: later}}},
		// A bare caller status beside a copy that may have run is unknown, whichever arrives first
		// (Avi, 2026-12-06): a 400 saying the sequence is used, beside a sibling's 503, 409 or 429, is
		// most likely that sibling holding the transaction. Every copy a bare 400 is forwarded:
		// TestRESTWrite_ACallerStatusOrA2xxAnswerIsForwardedAsToday.
		{"a bare 400 first, then a sibling's 503", []restCopy{{status: 400, body: badSeq}, {status: 503, body: tryAgainLater, delay: later}}},
		{"a sibling's 503 first, then a bare 400", []restCopy{{status: 503, body: tryAgainLater}, {status: 400, body: badSeq, delay: later}}},
		{"a bare 400 first, then a sibling's duplicate", []restCopy{{status: 400, body: badSeq}, {status: 409, body: duplicate, delay: later}}},
		{"a sibling's duplicate first, then a bare 400", []restCopy{{status: 409, body: duplicate}, {status: 400, body: badSeq, delay: later}}},
		{"a bare 400 first, then a sibling's 429", []restCopy{{status: 400, body: badSeq}, {status: 429, body: `{"message":"slow down"}`, delay: later}}},
		{"a sibling's 429 first, then a bare 400", []restCopy{{status: 429, body: `{"message":"slow down"}`}, {status: 400, body: badSeq, delay: later}}},
		{"a bare 400 beside a copy that never answered", []restCopy{{status: 400, body: `{"code":3,"message":"invalid transaction"}`}, {hang: true}}},
		// The node's refusal under a 200 beside a copy that may have run is unknown too (Avi,
		// 2026-12-08): Cosmos answers "account sequence mismatch" (code 32) under a 200, never a bare
		// 400. Every copy so is forwarded: TestRESTWrite_ACallerStatusOrA2xxAnswerIsForwardedAsToday.
		{"a code-32 200 first, then a sibling's 503", []restCopy{{status: 200, body: seqUsedIn200}, {status: 503, body: tryAgainLater, delay: later}}},
		{"a sibling's 503 first, then a code-32 200", []restCopy{{status: 503, body: tryAgainLater}, {status: 200, body: seqUsedIn200, delay: later}}},
		{"a code-32 200 first, then a sibling's duplicate", []restCopy{{status: 200, body: seqUsedIn200}, {status: 409, body: duplicate, delay: later}}},
		{"a code-32 200 first, then a sibling's 429", []restCopy{{status: 200, body: seqUsedIn200}, {status: 429, body: `{"message":"slow down"}`, delay: later}}},
		{"a code-32 200 first, then a sibling's HTML 200", []restCopy{{status: 200, body: seqUsedIn200}, {status: 200, body: page, contentType: "text/html", delay: later}}},
		{"a code-32 200 beside a copy that never answered", []restCopy{{status: 200, body: seqUsedIn200}, {hang: true}}},
		{"every copy slower than the write budget", []restCopy{{hang: true}, {hang: true}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read, arrivals := sendRESTWrite(t, c.copies...)
			requireRESTUnknownWrite(t, read)
			requireSentOnce(t, arrivals)
		})
	}
}

// Every copy refused by status, 401, 402 or 403: the client gets a node's refusal as it came, its
// status and its body, with Router-Write-Outcome: rejected (MAG-5256 Expected 1 and 3).
func TestRESTWrite_RejectedByStatusIsTheNodesReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const refused = `{"message":"refused"}`
	// A body a route phrase is in: the status decides a write's 401, 402 or 403 whatever the body says
	// (MAG-5256 Expected 1).
	const routePhrase = `{"message":"route not found"}`
	for _, c := range []struct {
		name     string
		statuses []int
		body     string
	}{
		{"every copy 401", []int{401, 401}, refused},
		{"every copy 402", []int{402, 402}, refused},
		{"every copy 403", []int{403, 403}, refused},
		{"a 401 and a 403", []int{401, 403}, refused},
		{"every copy 403 with a route phrase", []int{403, 403}, routePhrase},
		{"every copy 401 with a route phrase", []int{401, 401}, routePhrase},
	} {
		t.Run(c.name, func(t *testing.T) {
			copies := make([]restCopy, len(c.statuses))
			for i, status := range c.statuses {
				copies[i] = restCopy{status: status, body: c.body}
			}
			read, arrivals := sendRESTWrite(t, copies...)
			require.Contains(t, c.statuses, read.status, read.body)
			require.JSONEq(t, c.body, read.body, "the node's reply as it came")
			require.Equal(t, writeOutcomeRejected, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.NotEmpty(t, read.guid)
			requireSentOnce(t, arrivals)
		})
	}
}

// A bare REST caller status, and the node's own JSON under a 2xx, go back as the node sent them, with
// no Router-Write-Outcome, while the chain's REST write rows have not shipped (MAG-5256 Expected 1, 3
// and 4): the status cannot tell "insufficient funds" from "sequence already used", and a client told
// "rejected" after its transaction landed signs again.
func TestRESTWrite_ACallerStatusOrA2xxAnswerIsForwardedAsToday(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const (
		badSeq     = `{"title":"Transaction Failed","status":400,"extras":{"result_codes":{"transaction":"tx_bad_seq"}}}`
		unprocessd = `{"message":"unprocessable"}`
		// A Cosmos broadcast the node refused inside its 200 (tx_response.code, MAG-5451).
		refusedIn200 = `{"tx_response":{"code":13,"codespace":"sdk","raw_log":"insufficient fee","txhash":"ABC"}}`
	)
	for _, c := range []struct {
		name   string
		status int
		body   string
	}{
		{"every copy a bare 400", 400, badSeq},
		{"every copy a bare 422", 422, unprocessd},
		{"every copy the node's refusal under a 200", 200, refusedIn200},
		{"every copy Cosmos's sequence mismatch under a 200", 200, `{"tx_response":{"code":32,"codespace":"sdk","raw_log":"account sequence mismatch, expected 5, got 4: incorrect account sequence","txhash":"ABC"}}`},
	} {
		t.Run(c.name, func(t *testing.T) {
			read, arrivals := sendRESTWrite(t, restCopy{status: c.status, body: c.body}, restCopy{status: c.status, body: c.body})
			require.Equal(t, c.status, read.status, read.body)
			require.JSONEq(t, c.body, read.body, "the node's reply as it came")
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "no outcome until the chain's REST write rows ship")
			requireSentOnce(t, arrivals)
		})
	}
}

// An answer that the transaction is already in a mempool, under a 200 (Cosmos's code 19, "tx already
// in mempool"), keeps main's handling beside a copy that may have run too, as a JSON-RPC answer under
// a 2xx does (MAG-5232 test 10): it does not tell the client to sign again, and is not read as unknown
// (Avi's 2026-12-08 rule covers a refusal under a 2xx). gRPC reads the same code 19 as accepted.
func TestRESTWrite_AnAlreadyInMempoolAnswerUnderA200KeepsMainsHandling(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const inMempool = `{"tx_response":{"code":19,"codespace":"sdk","raw_log":"tx already in mempool","txhash":"ABC"}}`
	for _, c := range []struct {
		name   string
		copies []restCopy
	}{
		{"every copy", []restCopy{{status: 200, body: inMempool}, {status: 200, body: inMempool}}},
		{"first, then a sibling's 503", []restCopy{{status: 200, body: inMempool}, {status: 503, body: `{"message":"down"}`, delay: 100 * time.Millisecond}}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read, arrivals := sendRESTWrite(t, c.copies...)
			require.NotEqual(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "body=%s", read.body)
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, inMempool, read.body, "the node's answer as it came")
			requireSentOnce(t, arrivals)
		})
	}
}

// The same already-in-mempool answer keeps main's handling beside a copy that met a redirect the
// router does not follow (MAG-6236), as it does beside a 503: the redirected copy may have run, but
// that alone does not make the write unknown here. The client gets the node's answer as it came, with
// no Router-Write-Outcome, and relay_end files that answer (node_error, CHAIN_TX_ALREADY_KNOWN).
// Beside a copy whose connection closed after the write went out, the write is unknown, as on main.
func TestRESTWrite_AnAlreadyInMempoolAnswerBesideARedirectKeepsMainsHandling(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	ends := captureRelayEnds(t)
	const inMempool = `{"tx_response":{"code":19,"codespace":"sdk","raw_log":"tx already in mempool","txhash":"ABC"}}`
	var targetHits atomic.Int32
	target := countingRESTUpstream(t, http.StatusOK, `{"tx_response":{"code":0,"txhash":"ABC"}}`, "application/json", 0, &targetHits)
	offSite := strings.Replace(target, "127.0.0.1", "localhost", 1) + "/moved"
	redirecting := func(status int, location string) func(*atomic.Int32) string {
		return func(arrivals *atomic.Int32) string { return redirectingUpstream(t, status, location, arrivals) }
	}
	// closing reads the write, then closes the connection without an answer.
	closing := func(arrivals *atomic.Int32) string {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			arrivals.Add(1)
			_, _ = io.ReadAll(r.Body)
			dropConnection(w, r)
		}))
		t.Cleanup(upstream.Close)
		return upstream.URL
	}
	for _, c := range []struct {
		name    string
		sibling func(arrivals *atomic.Int32) string
		unknown bool
	}{
		{"beside a 302 to the url's own host", redirecting(http.StatusFound, "/moved"), false},
		{"beside a 303 to the url's own host", redirecting(http.StatusSeeOther, "/moved"), false},
		{"beside a 301 to the url's own host", redirecting(http.StatusMovedPermanently, "/moved"), false},
		{"beside a 307 to another site", redirecting(http.StatusTemporaryRedirect, offSite), false},
		{"control: beside a 503", func(arrivals *atomic.Int32) string {
			return countingRESTUpstream(t, http.StatusServiceUnavailable, `{"message":"down"}`, "application/json", 0, arrivals)
		}, false},
		{"control: beside a connection closed after the write went out", closing, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var first, second atomic.Int32
			seen := len(ends())
			read := startFailedReplyRouter(t, restWrite,
				countingRESTUpstream(t, http.StatusOK, inMempool, "application/json", 0, &first), c.sibling(&second))()
			require.EqualValues(t, 1, first.Load(), "the write goes to every provider once")
			require.EqualValues(t, 1, second.Load(), "the write goes to every provider once")
			require.Zero(t, targetHits.Load(), "the place a write's redirect points to is never asked")
			var events []string
			require.Eventually(t, func() bool {
				events = newRelayEndsSince(ends, seen)
				return len(events) > 0
			}, 5*time.Second, 10*time.Millisecond, "the write's relay_end line is written")
			require.Len(t, events, 1, "one relay_end per request")
			require.Contains(t, events[0], `"GUID":"`+read.guid+`"`)
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(events[0]), &event))
			if c.unknown {
				requireRESTUnknownWrite(t, read)
				require.Equal(t, "write_unknown", event["outcome"], "relay_end=%s", events[0])
				return
			}
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, inMempool, read.body, "the node's answer as it came")
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "no outcome until the chain's REST write rows ship")
			require.Equal(t, "node_error", event["outcome"], "relay_end=%s", events[0])
			require.Equal(t, common.RouterErrorChainTxAlreadyKnown.Name, event["error_code"], "relay_end=%s", events[0])
		})
	}
}

// Accepted beats everything (MAG-5256 Expected 5): a copy the chain took is the reply, whatever its
// siblings answered or how fast, and an accepted write carries no outcome header while the chain's
// write rows have not shipped (Expected 3).
func TestRESTWrite_AcceptedBeatsEveryOtherCopy(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const accepted = `{"tx_response":{"code":0,"txhash":"ABC"}}`
	for _, c := range []struct {
		name    string
		sibling restCopy
	}{
		{"beside a 503", restCopy{status: 503, body: `{"message":"down"}`}},
		{"beside a 403 that arrived first", restCopy{status: 403, body: `{"message":"refused"}`}},
		{"beside a 429", restCopy{status: 429, body: `{"message":"slow down"}`}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read, arrivals := sendRESTWrite(t, c.sibling, restCopy{status: 200, body: accepted, delay: 100 * time.Millisecond})
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, accepted, read.body)
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			requireSentOnce(t, arrivals)
		})
	}
}

// Transport proof that no byte left the router: HTTP 502, NO_PROVIDER_ANSWER, write_outcome:
// not_sent, and a sentence that says the transaction was not sent (MAG-5256 Expected 1 and 3).
func TestRESTWrite_NotSentWhenEveryPortRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	read := startFailedReplyRouter(t, restWrite, refusingUpstream(t), refusingUpstream(t))()
	reply := requireRESTRouterWriteReply(t, read, http.StatusBadGateway, chainlib.RouterReplyNoProviderAnswer, writeOutcomeNotSent)
	require.Equal(t, "No provider answered - this transaction was not sent.", reply.Error.Message)
}

// A REST write the router refuses for what the request says is not sent, and its reply says so
// (MAG-5256), under the router error the REST listener names the refusal with (MAG-5255): a
// router-providers-block that excludes every provider is the listener's 400 REQUEST_REFUSED, and a pin
// on a provider the same request blocks is PROVIDER_UNAVAILABLE, the router's reply that the
// transaction was not sent. No provider is asked.
func TestRESTWrite_ARequestTheRouterRefusesIsNotSent(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	t.Run("a router-providers-block that excludes every provider", func(t *testing.T) {
		readEvents := captureRelayEnds(t)
		seen := len(readEvents())
		var first, second atomic.Int32
		iface := restWrite
		iface.headers = map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1,upstream-2"}
		read := startFailedReplyRouter(t, iface,
			countingRESTUpstream(t, http.StatusOK, `{}`, "", 0, &first), countingRESTUpstream(t, http.StatusOK, `{}`, "", 0, &second))()
		require.Equal(t, http.StatusBadRequest, read.status, read.body)
		var reply restRouterWriteReply
		require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
		require.Equal(t, chainlib.RouterReplyRequestRefused.Name, reply.Error.Code)
		require.Equal(t, "The request's router-providers-block excludes every provider that could serve this request.", reply.Error.Message)
		require.Equal(t, read.guid, reply.Error.Data["guid"])
		require.Equal(t, writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		require.Zero(t, first.Load()+second.Load(), "no provider is asked")
		// relay_end logs the status the client got, the listener's 400 (MAG-5255), never a 503 the
		// client did not get.
		events := newRelayEndsSince(readEvents, seen)
		require.Len(t, events, 1)
		require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"))
		require.EqualValues(t, http.StatusBadRequest, relayEndField(t, events[0], "status"), "relay_end=%s", events[0])
		// The caller's error names the refusal, and the write's outcome sits beside it.
		require.Equal(t, common.RouterErrorUserInvalidRequest.Name, relayEndField(t, events[0], "error_code"), "relay_end=%s", events[0])
		require.Equal(t, writeOutcomeNotSent, relayEndField(t, events[0], "write_outcome"), "relay_end=%s", events[0])
	})
	t.Run("a pin on a provider the request blocks", func(t *testing.T) {
		var hits atomic.Int32
		iface := restWrite
		iface.headers = map[string]string{
			common.SELECT_PROVIDER_HEADER_NAME:           "upstream-1",
			common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "upstream-1",
		}
		read := startFailedReplyRouter(t, iface, countingRESTUpstream(t, http.StatusOK, `{}`, "", 0, &hits))()
		reply := requireRESTRouterWriteReply(t, read, http.StatusInternalServerError, chainlib.RouterReplyProviderUnavailable, writeOutcomeNotSent)
		require.Equal(t, providerUnavailableNotSentMessage, reply.Error.Message)
		require.Zero(t, hits.Load(), "no provider is asked")
	})
}

// A write ignores router-relay-timeout (MAG-5256 Expected 7; Part I): every request here asks for a
// 300 ms attempt window, and the copy that answers after it is still the write's answer, not a
// timeout the client would read as "failed" or "unknown".
func TestRESTWrite_IgnoresTheRelayTimeout(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const accepted = `{"tx_response":{"code":0,"txhash":"ABC"}}`
	read, arrivals := sendRESTWrite(t, restCopy{status: 200, body: accepted, delay: 3 * failedReplyRelayTimeout})
	require.Equal(t, http.StatusOK, read.status, read.body)
	require.JSONEq(t, accepted, read.body)
	requireSentOnce(t, arrivals)
}

// Masked mode keeps the unknown reply's sentence and fields: they are the advice the client acts on.
func TestRESTWrite_MaskedModeKeepsTheUnknownReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	previous := metrics.ReturnMaskedErrors
	metrics.ReturnMaskedErrors = "true"
	t.Cleanup(func() { metrics.ReturnMaskedErrors = previous })
	read, _ := sendRESTWrite(t, restCopy{status: 503, body: `{"message":"down"}`}, restCopy{status: 503, body: `{"message":"down"}`})
	requireRESTUnknownWrite(t, read)
}

// relay_end logs the outcome the client was told and, on each copy that failed with a reply, the
// node's reason: its status and the first 200 bytes of its body (MAG-5256 Expected 8 and 9). The
// attempt's message is the router's reading, which can be one generic text for every such reply.
func TestRESTWrite_RelayEndLogsTheOutcomeAndTheNodesReason(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	read := captureRelayEnds(t)
	long := `{"message":"` + strings.Repeat("x", 300) + `"}`
	const page = "<html><body><h1>503 Service Unavailable</h1></body></html>"
	type reason struct {
		status float64
		text   string
	}
	for _, c := range []struct {
		name        string
		copies      []restCopy
		wantOutcome any // nil: the event has no write_outcome
		wantStatus  float64
		wantReasons []reason // one per copy, in any order
	}{
		{
			// A node error: the 503 the REST sender reads as the node's reply. The long body keeps its
			// first 200 bytes.
			"unknown: every copy 503",
			[]restCopy{{status: 503, body: `{"message":"down"}`}, {status: 503, body: long}},
			writeOutcomeUnknown, 500,
			[]reason{{503, `{"message":"down"}`}, {503, long[:relayEndNodeReasonLimit]}},
		},
		{
			// A failed attempt: the sender fails the copy on a 502, keeping its body beside the status.
			"unknown: every copy 502",
			[]restCopy{{status: 502, body: `{"message":"bad gateway"}`}, {status: 502, body: `{"message":"bad gateway"}`}},
			writeOutcomeUnknown, 500,
			[]reason{{502, `{"message":"bad gateway"}`}, {502, `{"message":"bad gateway"}`}},
		},
		{
			"unknown: every copy an HTML 503",
			[]restCopy{{status: 503, body: page, contentType: "text/html"}, {status: 503, body: page, contentType: "text/html"}},
			writeOutcomeUnknown, 500,
			[]reason{{503, page}, {503, page}},
		},
		{
			"rejected: every copy 403",
			[]restCopy{{status: 403, body: `{"message":"refused"}`}, {status: 403, body: `{"message":"refused"}`}},
			writeOutcomeRejected, 403,
			[]reason{{403, `{"message":"refused"}`}, {403, `{"message":"refused"}`}},
		},
		{
			"forwarded: every copy a bare 400",
			[]restCopy{{status: 400, body: `{"code":3,"message":"invalid transaction"}`}, {status: 400, body: `{"code":3,"message":"invalid transaction"}`}},
			nil, 400,
			[]reason{{400, `{"code":3,"message":"invalid transaction"}`}, {400, `{"code":3,"message":"invalid transaction"}`}},
		},
	} {
		t.Run(c.name, func(t *testing.T) {
			seen := len(read())
			_, _ = sendRESTWrite(t, c.copies...)
			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1)
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(events[0]), &event))
			require.Equal(t, c.wantOutcome, event["write_outcome"], "relay_end=%s", events[0])
			require.EqualValues(t, c.wantStatus, event["status"], "relay_end=%s", events[0])
			attempts, ok := event["attempts"].([]any)
			require.True(t, ok, "relay_end=%s", events[0])
			require.Len(t, attempts, len(c.copies))
			var got []reason
			for _, raw := range attempts {
				attempt, ok := raw.(map[string]any)
				require.True(t, ok, "attempt=%v", raw)
				status, ok := attempt["node_status"].(float64)
				require.True(t, ok, "every copy failed with a reply: attempt=%v", attempt)
				text, ok := attempt["node_reason"].(string)
				require.True(t, ok, "attempt=%v", attempt)
				got = append(got, reason{status, text})
			}
			require.ElementsMatch(t, c.wantReasons, got, "relay_end=%s", events[0])
		})
	}
}

// The node's own verdict, which a chain row claims under its status and the registry flags as the
// node's answer, goes back as it came, with no Router-Write-Outcome, when no copy may have run, as a
// flagged JSON-RPC verdict does (MAG-5256): Aptos refuses a transaction its mempool will not take with
// 507 mempool_is_full (TestAptosMempoolRefusalBlamesNoEndpoint pins the reply and the scoring). Beside
// a copy that may have run, the outcome is unknown.
func TestRESTWrite_AChainClaimedVerdictIsForwardedOnlyWhenNoCopyMayHaveRun(t *testing.T) {
	rand.InitRandomSeed()
	optimizer := func() routersession.ProviderOptimizer {
		return provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "APT1")
	}
	t.Run("every copy 507 mempool_is_full", func(t *testing.T) {
		var hits atomic.Int64
		result, _, err := submitToAptosNodes(t, optimizer(),
			aptosNode(t, http.StatusInsufficientStorage, aptosMempoolFull, &hits),
			aptosNode(t, http.StatusInsufficientStorage, aptosMempoolFull, &hits))
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, http.StatusInsufficientStorage, result.StatusCode)
		require.Equal(t, aptosMempoolFull, string(result.Reply.Data))
		require.False(t, hasWriteOutcomeHeader(result), "the node's verdict goes back with no Router-Write-Outcome")
		require.Equal(t, int64(2), hits.Load())
	})
	t.Run("507 mempool_is_full beside a 503", func(t *testing.T) {
		var hits atomic.Int64
		result, _, err := submitToAptosNodes(t, optimizer(),
			aptosNode(t, http.StatusInsufficientStorage, aptosMempoolFull, &hits),
			aptosNode(t, http.StatusServiceUnavailable, `{"message":"no healthy upstream"}`, &hits))
		require.Error(t, err)
		require.NotNil(t, result)
		requireUnknownWriteResult(t, result)
		require.Equal(t, int64(2), hits.Load())
	})
}

// A REST write copy that failed with no reply was not sent only on the transport's proof that the
// server never received it (MAG-5256): a dial that failed before a connection opened or a DNS
// failure, read from the error's type, or Go's HTTP/2 transport refusing a stream above the server's
// GOAWAY (MAG-5487). An error classified from any other text, or a network unreachable on a
// connection that was already open, may have run. A JSON-RPC write still reads such copies by protocolErrorEvidence, which takes the
// text's classification.
func TestRESTTransportEvidence(t *testing.T) {
	for _, c := range []struct {
		name string
		err  error
		want copyEvidence
	}{
		{"a dial refused", &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}, copyNotSent},
		{"a dial to an unreachable network", &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ENETUNREACH)}, copyNotSent},
		{"a DNS failure", &net.DNSError{Err: "no such host", Name: "node.example", IsNotFound: true}, copyNotSent},
		{"a write on an open connection to an unreachable network", &net.OpError{Op: "write", Net: "tcp", Err: os.NewSyscallError("write", syscall.ENETUNREACH)}, copyMayHaveRun},
		{"connection refused, known from text alone", errors.New(`Post "http://node.example": dial tcp: connection refused`), copyMayHaveRun},
		{"a dial that timed out", &net.OpError{Op: "dial", Net: "tcp", Err: os.ErrDeadlineExceeded}, copyMayHaveRun},
		{"a connection reset", &net.OpError{Op: "read", Net: "tcp", Err: os.NewSyscallError("read", syscall.ECONNRESET)}, copyMayHaveRun},
		// Go's HTTP/2 transport's own words for a stream above the GOAWAY's last stream id, which the
		// server never received (MAG-5487), and for a stream it took and then reset or cut off.
		{"a GOAWAY for a stream the server never received", errors.New(`Post "https://node.example/": http2: Transport received GOAWAY from server ErrCode:ENHANCE_YOUR_CALM`), copyNotSent},
		{"a GOAWAY that closed the connection with the stream in flight", errors.New(`Post "https://node.example/": http2: server sent GOAWAY and closed the connection; LastStreamID=1, ErrCode=ENHANCE_YOUR_CALM, debug=""`), copyMayHaveRun},
		{"a stream reset to slow down", errors.New(`Post "https://node.example/": stream error: stream ID 3; ENHANCE_YOUR_CALM; received from peer`), copyMayHaveRun},
		{"a throttle with no status", common.StatusCodeError429, copyMayHaveRun},
		// A server answered with a redirect, then the redirect's dial was refused or its name did not
		// resolve: that server had the write.
		{"a refused dial after a redirect", fmt.Errorf("http request failed: %w: %w", routersession.ErrFailedAfterRedirect,
			&net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}), copyMayHaveRun},
		{"a DNS failure after a redirect", fmt.Errorf("http request failed: %w: %w", routersession.ErrFailedAfterRedirect,
			&net.DNSError{Err: "no such host", Name: "node.example", IsNotFound: true}), copyMayHaveRun},
	} {
		t.Run(c.name, func(t *testing.T) {
			protocolError := relaycore.RelayError{Err: c.err, RouterError: common.DetectConnectionError(c.err)}
			require.Equal(t, c.want, restTransportEvidence(protocolError))
		})
	}
	// JSON-RPC and Tendermint RPC read a copy that failed with no reply by its classification
	// (protocolErrorEvidence): a refused dial is not sent, unless it was a redirect's.
	refused := &net.OpError{Op: "dial", Net: "tcp", Err: os.NewSyscallError("connect", syscall.ECONNREFUSED)}
	require.Equal(t, copyNotSent, protocolErrorEvidence(relaycore.RelayError{Err: refused, RouterError: common.RouterErrorConnectionRefused}))
	afterRedirect := fmt.Errorf("http request failed: %w: %w", routersession.ErrFailedAfterRedirect, refused)
	require.Equal(t, copyMayHaveRun, protocolErrorEvidence(relaycore.RelayError{Err: afterRedirect, RouterError: common.RouterErrorConnectionRefused}))
}

// retryAfterUpstream answers every request with status, body and a Retry-After of 7 seconds, and
// counts the requests.
func retryAfterUpstream(t *testing.T, status int, body string, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrivals.Add(1)
		w.Header().Set("Retry-After", "7")
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// The router's own reply to a write carries no node's Retry-After, on any interface (the shared
// builder, clientFacingWriteReply): a hint to send again contradicts "look it up before signing
// anything new". A node's own reply that goes back as it came keeps it.
func TestWrite_TheRoutersReplyCarriesNoRetryAfter(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, c := range []struct {
		name      string
		iface     failedReplyInterface
		upstreams func(t *testing.T) []string
	}{
		{"rest: every copy 503", restWrite, func(t *testing.T) []string {
			var a, b atomic.Int32
			body := `{"extras":{"tx_status":"TRY_AGAIN_LATER"}}`
			return []string{retryAfterUpstream(t, http.StatusServiceUnavailable, body, &a), retryAfterUpstream(t, http.StatusServiceUnavailable, body, &b)}
		}},
		{"rest: every copy 429", restWrite, func(t *testing.T) []string {
			var a, b atomic.Int32
			body := `{"message":"slow down"}`
			return []string{retryAfterUpstream(t, http.StatusTooManyRequests, body, &a), retryAfterUpstream(t, http.StatusTooManyRequests, body, &b)}
		}},
		// The node's answer under a 200, beside a copy that never answered: main's handling makes it
		// unknown, and the router's reply is built on that answer, Retry-After and all.
		{"jsonrpc: a node's answer under a 200 beside a silent copy", evmWrite, func(t *testing.T) []string {
			var a atomic.Int32
			return []string{retryAfterUpstream(t, http.StatusOK, `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"nonce too low"}}`, &a), hangingUpstream(t, nil)}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, c.iface, c.upstreams(t)...)()
			require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "body=%s", read.body)
			require.Empty(t, read.header.Get("Retry-After"), "the router's unknown reply asks for no retry")
		})
	}
	t.Run("rest: a node's refusal goes back with its own Retry-After", func(t *testing.T) {
		var a, b atomic.Int32
		read := startFailedReplyRouter(t, restWrite, retryAfterUpstream(t, http.StatusForbidden, `{"message":"refused"}`, &a), retryAfterUpstream(t, http.StatusForbidden, `{"message":"refused"}`, &b))()
		require.Equal(t, http.StatusForbidden, read.status, read.body)
		require.Equal(t, writeOutcomeRejected, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		require.Equal(t, "7", read.header.Get("Retry-After"))
	})
}

// encodedUpstream answers every request with status and body labelled with contentEncoding, a coding
// the router does not inflate (it inflates a lone gzip only), so the label stays on the reply's
// headers, and counts the requests.
func encodedUpstream(t *testing.T, status int, contentEncoding string, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrivals.Add(1)
		w.Header().Set("Content-Encoding", contentEncoding)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte{0x1b, 0x0b, 0x00, 0xf8, 0x25, 0x14, 0x82})
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// The router's own reply to a write carries no node's Content-Encoding, on any interface: the router
// writes plain JSON, and a node's br or deflate label on it would have the client decode that JSON as
// compressed bytes. A lone gzip is inflated by the sender, which drops its headers; a br, a deflate or
// a stacked coding keeps its label on a node's reply forwarded as it came (common.TransportReplyHeaders),
// but no reply the router builds itself has been seen to inherit it, which this pins. The shared builder
// (clientFacingWriteReply, routerReplyDropsHeader) drops the label too, should a path ever carry it.
func TestWrite_TheRoutersReplyCarriesNoNodeContentEncoding(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, c := range []struct {
		name   string
		iface  failedReplyInterface
		status int
		coding string
	}{
		{"rest: every copy a br 503", restWrite, http.StatusServiceUnavailable, "br"},
		{"rest: every copy a gzip-then-br 503", restWrite, http.StatusServiceUnavailable, "gzip, br"},
		{"jsonrpc: every copy a deflate 503", evmWrite, http.StatusServiceUnavailable, "deflate"},
		{"jsonrpc: every copy a br 200", evmWrite, http.StatusOK, "br"},
	} {
		t.Run(c.name, func(t *testing.T) {
			var a, b atomic.Int32
			read := startFailedReplyRouter(t, c.iface,
				encodedUpstream(t, c.status, c.coding, &a), encodedUpstream(t, c.status, c.coding, &b))()
			require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "body=%q", read.body)
			require.Empty(t, read.header.Get("Content-Encoding"), "the router's JSON is not the node's encoded bytes")
			require.True(t, json.Valid([]byte(read.body)), "the client reads the router's reply as it came: %q", read.body)
		})
	}
}

// The router's REST write reply names the transaction's hash when the chain has a formula (MAG-5256
// Expected 2; ticket 5257 computes it): the sentence names it and error.data.tx_hash carries it, beside
// write_outcome and the guid. Without a hash, the sentence tells the client how to get it.
func TestRESTWriteOutcomeReply_NamesTheHash(t *testing.T) {
	const hash = "0xabc123"
	unknown := writeVerdict{outcome: writeOutcomeUnknown}
	status, body := restWriteOutcomeReply(unknown, nil, 2, hash, "42")
	require.Equal(t, http.StatusInternalServerError, status)
	var reply restRouterWriteReply
	require.NoError(t, json.Unmarshal(body, &reply), string(body))
	require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Name, reply.Error.Code)
	require.Equal(t, "Status unknown - this transaction may have been broadcast. Look up "+hash+" before signing anything new.", reply.Error.Message)
	require.Equal(t, hash, reply.Error.Data["tx_hash"])
	require.Equal(t, writeOutcomeUnknown, reply.Error.Data["write_outcome"])
	require.Equal(t, "42", reply.Error.Data["guid"])

	_, body = restWriteOutcomeReply(unknown, nil, 2, "", "42")
	var noHash restRouterWriteReply
	require.NoError(t, json.Unmarshal(body, &noHash), string(body))
	require.NotContains(t, noHash.Error.Data, "tx_hash", "an empty field is left out")
	require.Equal(t, "Status unknown - this transaction may have been broadcast. Look up this transaction by the hash of your signed bytes before signing anything new.", noHash.Error.Message)
}

// A REST write that was not sent gets the router error the REST listener names its cause with
// (MAG-5255's table), under that error's status, with the not-sent sentence (MAG-5256). A
// router-providers-block that excludes every provider never reaches this reply: the listener refuses
// it first (TestRESTWrite_ARequestTheRouterRefusesIsNotSent).
func TestRESTNotSentWriteReply(t *testing.T) {
	for _, c := range []struct {
		name       string
		cause      error
		dispatched int
		wantCode   chainlib.RouterReplyCode
		wantStatus int
		wantText   string
	}{
		{"the pinned provider cannot be asked", routersession.SelectedProviderUnavailableError, 0, chainlib.RouterReplyProviderUnavailable, 500, providerUnavailableNotSentMessage},
		{"the pinned provider has already failed", routersession.SelectedProviderAlreadyFailedError, 0, chainlib.RouterReplyProviderUnavailable, 500, providerUnavailableNotSentMessage},
		{"no provider in the pool", routersession.PairingListEmptyError, 0, chainlib.RouterReplyNoProviders, 503, noProvidersNotSentMessage},
		{"every endpoint disabled", routersession.AllProviderEndpointsDisabledError, 0, chainlib.RouterReplyNoProviders, 503, noProvidersNotSentMessage},
		{"every endpoint behind the chain tip", routersession.ConsistencyPreValidationError, 0, chainlib.RouterReplyNoProviders, 503, noProvidersNotSentMessage},
		{"the budget ran out before dispatch", context.DeadlineExceeded, 0, chainlib.RouterReplyNoProviderAnswer, 504, noProviderAnswerNotSentMessage},
		{"every copy refused its connection", errors.New("dial tcp: connection refused"), 2, chainlib.RouterReplyNoProviderAnswer, 502, noProviderAnswerNotSentMessage},
		{"copies went out, then the pool emptied", routersession.PairingListEmptyError, 2, chainlib.RouterReplyNoProviderAnswer, 502, noProviderAnswerNotSentMessage},
	} {
		t.Run(c.name, func(t *testing.T) {
			code, status, message := restNotSentWriteReply(c.cause, c.dispatched)
			require.Equal(t, c.wantCode, code)
			require.Equal(t, c.wantStatus, status)
			require.Equal(t, c.wantText, message)
		})
	}
}

// Each router code a REST write's reply carries gets the status the REST listener answers that router
// error with (MAG-5255's table).
func TestRESTWriteReplyStatus(t *testing.T) {
	for code, want := range map[chainlib.RouterReplyCode]int{
		chainlib.RouterReplyOutcomeUnknown:      http.StatusInternalServerError,
		chainlib.RouterReplyNoProviderAnswer:    http.StatusBadGateway,
		chainlib.RouterReplyNoProviders:         http.StatusServiceUnavailable,
		chainlib.RouterReplyProviderUnavailable: http.StatusInternalServerError,
		chainlib.RouterReplyRequestRefused:      http.StatusBadRequest,
	} {
		require.Equal(t, want, restWriteReplyStatus(code), code.Name)
	}
}

// readRESTWriteCopy reads each copy by its status while the chain's REST write rows do not act
// (MAG-5256 Expected 1), and by the rows once they do (Expected 4): then only a row that refuses the
// write makes a copy refused, and a caller status or a 2xx JSON body no row reads may have run.
func TestReadRESTWriteCopy(t *testing.T) {
	const json400 = `{"type":"transaction_failed","extras":{"result_codes":{"transaction":"tx_bad_seq"}}}`
	for _, c := range []struct {
		status       int
		body         string
		slot         bool // the results manager flagged the reply as saying the slot is used
		claimed      bool // a chain row claimed the reply and the registry flags its verdict
		wantAnswer   jsonRPCAnswer
		wantEvidence copyEvidence
	}{
		{401, `{}`, false, false, notTheNodesAnswer, copyRefused},
		{402, ``, false, false, notTheNodesAnswer, copyRefused},
		{403, `<html>forbidden</html>`, false, false, notTheNodesAnswer, copyRefused},
		{429, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{400, json400, false, false, nodesVerdictUnderStatus, copyMayHaveRun},
		{422, `{}`, false, false, nodesVerdictUnderStatus, copyMayHaveRun},
		{431, ``, false, false, nodesVerdictUnderStatus, copyMayHaveRun},
		{200, `{"tx_response":{"code":13}}`, false, false, restRefusalUnder2xx, copyMayHaveRun},
		{200, `"a string is JSON too"`, false, false, restRefusalUnder2xx, copyMayHaveRun},
		{200, `<html>challenge</html>`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{404, `{"code":5}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{405, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{407, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{408, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{409, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{410, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{451, `{}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{302, ``, false, false, notTheNodesAnswer, copyMayHaveRun},
		{500, `{"code":2}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{503, `{"extras":{"tx_status":"TRY_AGAIN_LATER"}}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		{507, `{"error_code":"mempool_is_full"}`, false, false, notTheNodesAnswer, copyMayHaveRun},
		// A reply that says the slot is used keeps main's handling under a status the registry names,
		// and not under one that may have reached the node, a 429, or a refusal.
		{503, `{"code":32,"message":"account sequence mismatch"}`, true, false, slotUsedUnderStatus, copyMayHaveRun},
		{400, `{"code":32,"message":"account sequence mismatch"}`, true, false, slotUsedUnderStatus, copyMayHaveRun},
		{502, `{"code":32,"message":"account sequence mismatch"}`, true, false, notTheNodesAnswer, copyMayHaveRun},
		{429, `{"code":32,"message":"account sequence mismatch"}`, true, false, notTheNodesAnswer, copyMayHaveRun},
		{403, `{"code":32,"message":"account sequence mismatch"}`, true, false, notTheNodesAnswer, copyRefused},
		{200, `{"tx_response":{"code":32}}`, true, false, restRefusalUnder2xx, copyMayHaveRun},
		// The node's own verdict a chain row claimed (Aptos's 507 mempool_is_full) keeps main's
		// handling: forwarded when no copy may have run. A refusal by status still comes first.
		{507, `{"error_code":"mempool_is_full"}`, false, true, nodesVerdictUnderStatus, copyMayHaveRun},
		{500, `{"code":9,"message":"is not available, lowest height is 10"}`, false, true, nodesVerdictUnderStatus, copyMayHaveRun},
		{403, `{"error_code":"mempool_is_full"}`, false, true, notTheNodesAnswer, copyRefused},
	} {
		t.Run(fmt.Sprintf("no rows/%d %s", c.status, c.body), func(t *testing.T) {
			answer, evidence := readRESTWriteCopy(restWriteReply{status: c.status, body: []byte(c.body), slotAlreadyUsed: c.slot, nodesVerdict: c.claimed}, nil)
			require.Equal(t, c.wantAnswer, answer)
			if answer == notTheNodesAnswer {
				require.Equal(t, c.wantEvidence, evidence)
			}
		})
	}

	// With the rows on, a refusal row decides what the statuses leave to it: a caller status or a 2xx
	// JSON body no row reads may have run. No row overrides 401, 402 and 403 (refused), a 429 or a
	// status that may have reached the node (may have run), or the slot-already-used flag
	// (common/slot_already_used.go): a refusal row on the same words never makes those copies refused.
	withStage(t, common.SpecRowsStageAll)
	const chainID = "RESTWRITEROWS"
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID}})
	policy := common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		WriteRows:     []string{spectypes.APIInterfaceRest},
		Rows: []*spectypes.ErrorRow{
			{
				ID: "bad-seq", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
				Status: json.RawMessage("400"), Contains: "tx_bad_seq", Class: spectypes.ErrorClassC2,
				Write: spectypes.ErrorWriteRefusedIt, Source: "s",
			},
			{
				ID: "seq-mismatch", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
				Contains: "account sequence mismatch", Class: spectypes.ErrorClassC2,
				Write: spectypes.ErrorWriteRefusedIt, Source: "s",
			},
		},
	}, true)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy(chainID, policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	require.True(t, policy.WriteRowsAct(spectypes.APIInterfaceRest))
	rows := &restWriteRows{policy: policy, scope: common.ChainScopeOf(chainID), method: common.ErrorRowMethod(spectypes.APIInterfaceRest, http.MethodPost, "/transactions")}
	const seqMismatch = `{"code":32,"message":"account sequence mismatch, expected 7, got 6"}`
	for _, c := range []struct {
		status       int
		body         string
		slot         bool
		wantAnswer   jsonRPCAnswer
		wantEvidence copyEvidence
	}{
		{400, json400, false, notTheNodesAnswer, copyRefused},
		{400, `{"extras":{"result_codes":{"transaction":"tx_insufficient_fee"}}}`, false, notTheNodesAnswer, copyMayHaveRun},
		{200, `{"tx_response":{"code":13}}`, false, notTheNodesAnswer, copyMayHaveRun},
		{403, `{}`, false, notTheNodesAnswer, copyRefused},
		{503, `{}`, false, notTheNodesAnswer, copyMayHaveRun},
		// The refusal row reads these words, and still decides none of these copies.
		{502, seqMismatch, false, notTheNodesAnswer, copyMayHaveRun},
		{504, seqMismatch, false, notTheNodesAnswer, copyMayHaveRun},
		{429, seqMismatch, false, notTheNodesAnswer, copyMayHaveRun},
		{503, seqMismatch, true, slotUsedUnderStatus, copyMayHaveRun},
		{500, seqMismatch, true, slotUsedUnderStatus, copyMayHaveRun},
		{400, seqMismatch, true, slotUsedUnderStatus, copyMayHaveRun},
	} {
		t.Run(fmt.Sprintf("rows/%d slot=%v %s", c.status, c.slot, c.body), func(t *testing.T) {
			answer, evidence := readRESTWriteCopy(restWriteReply{status: c.status, body: []byte(c.body), slotAlreadyUsed: c.slot}, rows)
			require.Equal(t, c.wantAnswer, answer)
			if answer == notTheNodesAnswer {
				require.Equal(t, c.wantEvidence, evidence)
			}
		})
	}
}

// A 2xx the router read as the node's error is restRefusalUnder2xx, java-tron's servlet error
// included; one it read as the transaction already being in a mempool (CHAIN_TX_ALREADY_KNOWN) is answerUnder2xx
// (MAG-5256, Avi 2026-12-08). A refusal by status still comes first.
func TestReadRESTWriteCopy_ARefusalOrAnAlreadyKnownAnswerUnderA2xx(t *testing.T) {
	for _, c := range []struct {
		name       string
		reply      restWriteReply
		wantAnswer jsonRPCAnswer
	}{
		{"cosmos code 32", restWriteReply{status: 200, body: []byte(`{"tx_response":{"code":32}}`), slotAlreadyUsed: true}, restRefusalUnder2xx},
		{"java-tron servlet error", restWriteReply{status: 200, body: []byte(`{"Error":"class org.tron.core.exception.BadItemException : sig error"}`)}, restRefusalUnder2xx},
		{"cosmos code 19", restWriteReply{status: 200, body: []byte(`{"tx_response":{"code":19}}`), alreadyKnown: true}, answerUnder2xx},
		{"an already-known verdict under a 400", restWriteReply{status: 400, body: []byte(`{"code":19}`), alreadyKnown: true}, nodesVerdictUnderStatus},
		{"an already-known verdict under a 403", restWriteReply{status: 403, body: []byte(`{"code":19}`), alreadyKnown: true}, notTheNodesAnswer},
	} {
		t.Run(c.name, func(t *testing.T) {
			answer, _ := readRESTWriteCopy(c.reply, nil)
			require.Equal(t, c.wantAnswer, answer)
		})
	}
	require.True(t, alreadyKnownVerdict(common.RouterErrorChainTxAlreadyKnown))
	require.False(t, alreadyKnownVerdict(nil))
	require.False(t, alreadyKnownVerdict(common.RouterErrorChainTxReplacementUnderpriced))
}

// redirectingUpstream answers every request with status and a Location of location, and counts the
// requests: a server that received the write and sent the client on.
func redirectingUpstream(t *testing.T, status int, location string, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrivals.Add(1)
		w.Header().Set("Location", location)
		w.WriteHeader(status)
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// A copy whose server received the write and answered with a redirect, and whose next hop then failed
// to connect, may have run: the dial that failed was the redirect's, not the request's (MAG-5256). Go's
// client follows a 303 (as a GET) and a 307 or 308 (with the body), so the error the relay ends with
// is a refused dial, the same error as a copy that never left the router. Every copy so: the outcome
// is unknown, never "not sent", on REST, JSON-RPC and Tendermint RPC alike.
func TestWrite_ARedirectThenAFailedDialMayHaveRun(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, c := range []struct {
		name    string
		iface   failedReplyInterface
		status  int
		unknown func(t *testing.T, read failedReplyClientRead)
	}{
		{"rest: every copy 303", restWrite, http.StatusSeeOther, requireRESTUnknownWrite},
		{"rest: every copy 307", restWrite, http.StatusTemporaryRedirect, requireRESTUnknownWrite},
		{"jsonrpc: every copy 307", evmWrite, http.StatusTemporaryRedirect, func(t *testing.T, read failedReplyClientRead) {
			requireUnknownWrite(t, read, `77`, evmRawTxKeccak(t))
		}},
		{"jsonrpc: every copy 303", evmWrite, http.StatusSeeOther, func(t *testing.T, read failedReplyClientRead) {
			requireUnknownWrite(t, read, `77`, evmRawTxKeccak(t))
		}},
		{"tendermintrpc: every copy 307", tendermintPostWrite, http.StatusTemporaryRedirect, func(t *testing.T, read failedReplyClientRead) {
			requireUnknownWrite(t, read, `77`, "")
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			dead := refusingUpstream(t) + "/moved"
			var first, second atomic.Int32
			read := startFailedReplyRouter(t, c.iface,
				redirectingUpstream(t, c.status, dead, &first), redirectingUpstream(t, c.status, dead, &second))()
			require.NotEqual(t, writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "body=%s", read.body)
			c.unknown(t, read)
			require.EqualValues(t, 1, first.Load(), "the first server received the write")
			require.EqualValues(t, 1, second.Load(), "the second server received the write")
		})
	}
}

// relay_end never carries a REST write's signed bytes (MAG-5256; Part I R-L logs), even when a node's
// reply echoes them: not in node_reason, not in an attempt's message, not in the event's error. Each
// node here refuses the transaction under a 400 or a 503 and writes it back. node_reason is the
// reply's first 200 bytes, redacted before the cut: a transaction that the cut would split leaves no
// piece of itself either.
func TestRESTWrite_RelayEndWithholdsTheSignedBytes(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	read := captureRelayEnds(t)
	for _, c := range []struct {
		name   string
		signed string
		status int
		pad    int // characters of the node's reason before the echo
	}{
		{"a 400 that echoes a short tx", "dHg=SIGNEDBYTES", http.StatusBadRequest, 0},
		{"a 400 that echoes the tx", "CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K", http.StatusBadRequest, 0},
		{"a 503 that echoes the tx", "CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K", http.StatusServiceUnavailable, 0},
		// The echo starts at byte 180: the 200-byte cut would keep 20 of its 52 characters.
		{"a 400 that echoes the tx across the cut", "CpIBCo8BChwvY29zbW9zLmJhbmsudjFiZXRhMS5Nc2dTZW5kEm8K", http.StatusBadRequest, 123},
	} {
		t.Run(c.name, func(t *testing.T) {
			iface := writeIface("rest", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/txs",
				`{"tx_bytes":"`+c.signed+`","mode":"BROADCAST_MODE_SYNC"}`)
			iface.jsonRpcShape, iface.restShape = false, true
			echo := `{"code":3,"message":"invalid transaction` + strings.Repeat(".", c.pad) + `","transaction":"` + c.signed + `"}`
			var first, second atomic.Int32
			seen := len(read())
			_ = startFailedReplyRouter(t, iface,
				countingRESTUpstream(t, c.status, echo, "", 0, &first), countingRESTUpstream(t, c.status, echo, "", 0, &second))()
			events := newRelayEndsSince(read, seen)
			require.Len(t, events, 1)
			require.NotContains(t, events[0], c.signed, "relay_end=%s", events[0])
			for start := 0; start+16 <= len(c.signed); start++ {
				require.NotContains(t, events[0], c.signed[start:start+16], "a piece of the signed bytes: relay_end=%s", events[0])
			}
			require.Contains(t, events[0], `"node_reason"`, "relay_end=%s", events[0])
			require.Contains(t, events[0], "[REDACTED:", "relay_end=%s", events[0])
			require.Contains(t, events[0], "invalid transaction", "the node's reason stays: relay_end=%s", events[0])
		})
	}
}

// A write whose server answered with a 301, 302 or 303 may have run, whatever comes after
// (MAG-5256). On GraphQL the answer comes from the redirect's target: Go sent the target a GET
// without the body, so its 401 or 403 does not refuse the transaction the first server had, and its
// 200 is not that server's acceptance. A REST write follows no 301, 302 or 303 (MAG-5254: only its
// own site's 307 or 308), and a JSON-RPC write follows no redirect at all (MAG-5248 item 7, rulebook
// R-A), so their targets are never asked. Either way the outcome is unknown, never
// rejected, forwarded or accepted: every stateful request is marked a write (sendForInterface),
// whatever its interface.
func TestWrite_AnAnswerAfterARedirectThatChangedTheRequestMayHaveRun(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	rest := requireRESTUnknownWrite
	jsonrpc := func(t *testing.T, read failedReplyClientRead) { requireUnknownWrite(t, read, `77`, evmRawTxKeccak(t)) }
	// GraphQL's unknown write is its own HTTP 200 reply, write_outcome in the error's extensions
	// (MAG-5122). Main read the redirect's target as the copy's answer: accepted after a 302 to a
	// 200, rejected after a 303 to a 403.
	graphQLWrite := failedReplyInterface{
		name: "graphql", chainID: "SUI", apiInterface: spectypes.APIInterfaceGraphQL, parser: suiGraphQLWriteParser,
		method: http.MethodPost, path: "/", graphQLShape: true,
		body: `{"query":"mutation { executeTransaction(transactionDataBcs: \"x\", signatures: [\"y\"]) { digest } }"}`,
	}
	graphql := func(t *testing.T, read failedReplyClientRead) {
		require.Equal(t, http.StatusOK, read.status, read.body)
		require.Equal(t, writeOutcomeUnknown, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), read.body)
		require.Contains(t, read.body, `"write_outcome":"unknown"`, read.body)
	}
	for _, c := range []struct {
		name         string
		iface        failedReplyInterface
		redirect     int
		targetStatus int
		targetBody   string
		unknown      func(t *testing.T, read failedReplyClientRead)
		followed     bool // false on REST, which follows no 301, 302 or 303 (MAG-5254), and on JSON-RPC, which follows none (MAG-5248)
	}{
		{"rest: 303 to a 403", restWrite, http.StatusSeeOther, http.StatusForbidden, `{"message":"forbidden"}`, rest, false},
		{"rest: 302 to a 200", restWrite, http.StatusFound, http.StatusOK, `{"tx_response":{"code":0,"txhash":"ABC"}}`, rest, false},
		{"rest: 301 to a 401", restWrite, http.StatusMovedPermanently, http.StatusUnauthorized, `{"message":"unauthorized"}`, rest, false},
		{"jsonrpc: 303 to a 200", evmWrite, http.StatusSeeOther, http.StatusOK, `{"jsonrpc":"2.0","id":77,"result":"0xabc"}`, jsonrpc, false},
		{"graphql: 302 to a 200", graphQLWrite, http.StatusFound, http.StatusOK, `{"data":{"executeTransaction":{"digest":"D1"}}}`, graphql, true},
		{"graphql: 303 to a 403", graphQLWrite, http.StatusSeeOther, http.StatusForbidden, `{"message":"forbidden"}`, graphql, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			var first, second, target atomic.Int32
			targetURL := countingRESTUpstream(t, c.targetStatus, c.targetBody, "application/json", 0, &target)
			read := startFailedReplyRouter(t, c.iface,
				redirectingUpstream(t, c.redirect, targetURL, &first), redirectingUpstream(t, c.redirect, targetURL, &second))()
			c.unknown(t, read)
			require.EqualValues(t, 1, first.Load(), "the first server received the write")
			require.EqualValues(t, 1, second.Load(), "the second server received the write")
			if c.followed {
				require.EqualValues(t, 2, target.Load(), "each copy's redirect reached the target")
			} else {
				require.Zero(t, target.Load(), "a REST write follows no 301, 302 or 303 (MAG-5254), a JSON-RPC write no redirect (MAG-5248)")
			}
		})
	}
}

// A write whose server answered with a 307 or a 308 is read by the answer of the redirect's target,
// as a direct reply (MAG-5256; a write follows a same-site 307 or 308, MAG-5254, Avi 2026-12-08): Go
// sent the target the same method and body, and the server that redirected says it did not take the
// request. A 200 is accepted, a 401 or 403 rejected, a 503 may have run. A JSON-RPC write follows no
// redirect, a 307 or 308 included (MAG-5248 item 7, rulebook R-A: "The router follows no redirect, on
// any interface"): the redirect is the copy's reply, which may have run, and the target is never asked.
func TestWrite_AnAnswerAfterA307Or308IsTheWritesOwn(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const accepted = `{"tx_response":{"code":0,"txhash":"ABC"}}`
	for _, c := range []struct {
		name         string
		iface        failedReplyInterface
		redirect     int
		targetStatus int
		targetBody   string
		check        func(t *testing.T, read failedReplyClientRead, targetBody string)
	}{
		{"rest: 307 to a 200", restWrite, http.StatusTemporaryRedirect, http.StatusOK, accepted, func(t *testing.T, read failedReplyClientRead, body string) {
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, body, read.body, "the target's acceptance is the reply")
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "an accepted write carries no outcome until the rows ship")
		}},
		{"rest: 308 to a 403", restWrite, http.StatusPermanentRedirect, http.StatusForbidden, `{"message":"forbidden"}`, func(t *testing.T, read failedReplyClientRead, body string) {
			require.Equal(t, http.StatusForbidden, read.status, read.body)
			require.JSONEq(t, body, read.body, "the target's refusal as it came")
			require.Equal(t, writeOutcomeRejected, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		}},
		{"rest: 307 to a 401", restWrite, http.StatusTemporaryRedirect, http.StatusUnauthorized, `{"message":"unauthorized"}`, func(t *testing.T, read failedReplyClientRead, body string) {
			require.Equal(t, http.StatusUnauthorized, read.status, read.body)
			require.Equal(t, writeOutcomeRejected, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		}},
		{"rest: 307 to a 503", restWrite, http.StatusTemporaryRedirect, http.StatusServiceUnavailable, `{"message":"down"}`, func(t *testing.T, read failedReplyClientRead, _ string) {
			requireRESTUnknownWrite(t, read)
		}},
		{"jsonrpc: 307 to a 200, not followed", evmWrite, http.StatusTemporaryRedirect, http.StatusOK, `{"jsonrpc":"2.0","id":77,"result":"0xabc"}`, func(t *testing.T, read failedReplyClientRead, _ string) {
			requireUnknownWrite(t, read, `77`, evmRawTxKeccak(t))
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			var first, second, target atomic.Int32
			var targetURL string
			if c.iface.apiInterface == spectypes.APIInterfaceJsonRPC {
				// A JSON-RPC node answers under the id it was sent, the router's own (ticket 5279).
				echoing := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
					target.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(c.targetStatus)
					_, _ = w.Write([]byte(c.targetBody))
				}))
				t.Cleanup(echoing.Close)
				targetURL = echoing.URL
			} else {
				targetURL = countingRESTUpstream(t, c.targetStatus, c.targetBody, "application/json", 0, &target)
			}
			read := startFailedReplyRouter(t, c.iface,
				redirectingUpstream(t, c.redirect, targetURL, &first), redirectingUpstream(t, c.redirect, targetURL, &second))()
			c.check(t, read, c.targetBody)
			require.LessOrEqual(t, target.Load(), int32(2), "each copy reached the target at most once")
			if c.iface.apiInterface == spectypes.APIInterfaceJsonRPC {
				require.Zero(t, target.Load(), "a JSON-RPC write follows no redirect (MAG-5248)")
			}
		})
	}
}

// No log line carries a REST write's signed bytes, --debug-relays level included (MAG-5256): not the
// listener's line with the request's body, not the sender's "REST response contains error" line with
// the node's echo, not relay_end or an attempt's failure line. Each node refuses the transaction and
// writes it back, under a 400 and under a 503. The body is JSON, a form, or bytes that are neither: an
// Aptos BCS write, opaque by its Content-Type, and a raw CBOR write with no Content-Type, opaque because
// it is not valid UTF-8. Those two hold a long run of printable characters outside base64's alphabet,
// which a JSON log line would print as it came and the run rule does not match, so only the
// length-only rule keeps them out.
func TestRESTWrite_NoLogLineCarriesTheSignedBytes(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	utils.EnableDebugLogBuffer(5000)
	t.Cleanup(utils.DisableDebugLogBuffer)
	raw := make([]byte, 120)
	for i := range raw {
		raw[i] = byte(i*13 + 5)
	}
	signed := base64.StdEncoding.EncodeToString(raw)
	require.True(t, strings.ContainsAny(signed, "+/"), "setup: the signed bytes have a + or a /, which a form encodes")
	// printable is the part of a binary body a JSON log line prints as it came: no quote, no
	// backslash and no character of base64's alphabet, so no rule for text takes it out.
	const punctuation = "!#$%&()*,-.:;<>?@[]^_{|}~"
	printable := make([]byte, 120)
	for i := range printable {
		printable[i] = punctuation[(i*7+3)%len(punctuation)]
	}
	cbor := append(append([]byte{0x84, 0xa4, 0x00}, printable...), 0xff, 0xfe)
	// A JSON body, and a form (Stellar's tx=<envelope>), whose %2B and %2F would split the bytes into
	// pieces too short for a run of base64 to match; a BCS and a CBOR body, neither JSON nor a form.
	for _, body := range []struct{ name, text, contentType, secret string }{
		{"json", `{"tx_bytes":"` + signed + `","mode":"BROADCAST_MODE_SYNC"}`, "application/json", signed},
		{"form", "tx=" + url.QueryEscape(signed), "application/x-www-form-urlencoded", signed},
		{"bcs", string(printable), "application/x.aptos.signed_transaction+bcs", string(printable)},
		{"cbor", string(cbor), "", string(printable)},
	} {
		echo := `{"code":3,"message":"invalid transaction ` + body.secret + `"}`
		if body.name == "bcs" || body.name == "cbor" {
			echo = `{"code":3,"message":"invalid transaction ` + body.text + `"}`
		}
		iface := writeIface("rest", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodPost, "/cosmos/tx/v1beta1/txs", body.text)
		iface.jsonRpcShape, iface.restShape = false, true
		iface.headers = map[string]string{"Content-Type": body.contentType}
		for _, status := range []int{http.StatusBadRequest, http.StatusServiceUnavailable} {
			t.Run(body.name+"/"+http.StatusText(status), func(t *testing.T) {
				utils.ClearDebugLogBuffer()
				var first, second atomic.Int32
				_ = startFailedReplyRouter(t, iface,
					countingRESTUpstream(t, status, echo, "", 0, &first), countingRESTUpstream(t, status, echo, "", 0, &second))()
				logged := ""
				for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 0) {
					logged += string(line) + "\n"
				}
				require.Contains(t, logged, `"event":"relay_end"`, "setup: relay_end is in the ring")
				require.Contains(t, logged, "REST response contains error", "setup: the sender's line is in the ring")
				require.Contains(t, logged, "http in/out", "setup: the listener's line is in the ring")
				for start := 0; start+16 <= len(body.secret); start++ {
					require.NotContains(t, logged, body.secret[start:start+16], "a piece of the signed bytes reached a log line")
				}
			})
		}
	}
}

// A span records a REST or GraphQL request's body without its long base64 or hex runs, a write's
// signed bytes among them (MAG-5122, MAG-5256); another interface's as it came.
func TestTraceableRequestBody(t *testing.T) {
	raw := make([]byte, 120)
	for i := range raw {
		raw[i] = byte(i*13 + 5)
	}
	signed := base64.StdEncoding.EncodeToString(raw)
	body := `{"tx_bytes":"` + signed + `"}`
	for _, apiInterface := range []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL} {
		traced := traceableRequestBody(apiInterface, body, nil)
		require.NotContains(t, traced, signed, apiInterface)
		require.Contains(t, traced, "[REDACTED:", apiInterface)
	}
	require.Equal(t, body, traceableRequestBody(spectypes.APIInterfaceJsonRPC, body, nil))
	// A REST form (Stellar's tx=<envelope>) loses its bytes too, its %2B and %2F inside the run.
	require.True(t, strings.ContainsAny(signed, "+/"), "setup: the signed bytes have a + or a /")
	traced := traceableRequestBody(spectypes.APIInterfaceRest, "tx="+url.QueryEscape(signed), nil)
	for start := 0; start+16 <= len(signed); start++ {
		require.NotContains(t, traced, signed[start:start+16], "a piece of the signed bytes is in the span")
	}
	// A REST body that is neither JSON nor a form is recorded as its length only: by its
	// Content-Type (Aptos's BCS), or, with none, because it is not valid UTF-8 (raw CBOR).
	printable := strings.Repeat("!#$%&()*,-.:;<>?@[]^_{|}~", 5)
	bcs := []pairingtypes.Metadata{{Name: "Content-Type", Value: "application/x.aptos.signed_transaction+bcs"}}
	require.Equal(t, "[REDACTED:125]", traceableRequestBody(spectypes.APIInterfaceRest, printable, bcs))
	require.Equal(t, "[REDACTED:127]", traceableRequestBody(spectypes.APIInterfaceRest, "\x84"+printable+"\xff", nil))
	require.Equal(t, printable, traceableRequestBody(spectypes.APIInterfaceRest, printable, nil), "valid UTF-8 with no Content-Type is text")
}
