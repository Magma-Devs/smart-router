package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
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
// the guid Router-Guid carries, the outcome header, and no hash on a chain without a formula.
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
	// This chain's REST submit has no hash formula on this branch: no header and no field.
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

// countingUpstream answers every request with status and body after delay, and counts the requests.
func countingUpstream(t *testing.T, status int, body, contentType string, delay time.Duration, arrivals *atomic.Int32) string {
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
		upstreams[i] = countingUpstream(t, c.status, c.body, contentType, c.delay, arrivals[i])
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
// copy that never answered. A refusal by status beside any of them is still unknown: a refusal that
// arrives first no longer hides a sibling's duplicate.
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
	)
	for _, c := range []struct {
		name   string
		copies []restCopy
	}{
		{"every copy 503 with the node's JSON", []restCopy{{status: 503, body: tryAgainLater}, {status: 503, body: tryAgainLater}}},
		{"every copy 500 in plain text", []restCopy{{status: 500, body: "internal error", contentType: "text/plain"}, {status: 500, body: "internal error", contentType: "text/plain"}}},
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
		{"a 403 first, then a sibling's duplicate", []restCopy{{status: 403, body: forbidden}, {status: 409, body: duplicate, delay: 100 * time.Millisecond}}},
		{"a bare 400 beside a copy that never answered", []restCopy{{status: 400, body: `{"code":3,"message":"invalid transaction"}`}, {hang: true}}},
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
	for _, c := range []struct {
		name     string
		statuses []int
	}{
		{"every copy 401", []int{401, 401}},
		{"every copy 402", []int{402, 402}},
		{"every copy 403", []int{403, 403}},
		{"a 401 and a 403", []int{401, 403}},
	} {
		t.Run(c.name, func(t *testing.T) {
			copies := make([]restCopy, len(c.statuses))
			for i, status := range c.statuses {
				copies[i] = restCopy{status: status, body: refused}
			}
			read, arrivals := sendRESTWrite(t, copies...)
			require.Contains(t, c.statuses, read.status, read.body)
			require.JSONEq(t, refused, read.body, "the node's reply as it came")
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
			countingUpstream(t, http.StatusOK, `{}`, "", 0, &first), countingUpstream(t, http.StatusOK, `{}`, "", 0, &second))()
		require.Equal(t, http.StatusBadRequest, read.status, read.body)
		var reply restRouterWriteReply
		require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
		require.Equal(t, chainlib.RouterReplyRequestRefused.Name, reply.Error.Code)
		require.Equal(t, "The request's router-providers-block excludes every provider of this router.", reply.Error.Message)
		require.Equal(t, read.guid, reply.Error.Data["guid"])
		require.Equal(t, writeOutcomeNotSent, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		require.Zero(t, first.Load()+second.Load(), "no provider is asked")
		// The router made no reply of its own: relay_end logs no status, as for a pin on a name the
		// router does not have, never a 503 the client did not get.
		events := newRelayEndsSince(readEvents, seen)
		require.Len(t, events, 1)
		require.Equal(t, relayOutcomeRejectedBeforeDispatch, relayEndField(t, events[0], "outcome"))
		require.EqualValues(t, 0, relayEndField(t, events[0], "status"), "relay_end=%s", events[0])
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
		read := startFailedReplyRouter(t, iface, countingUpstream(t, http.StatusOK, `{}`, "", 0, &hits))()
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
	for _, c := range []struct {
		name        string
		copies      []restCopy
		wantOutcome any // nil: the event has no write_outcome
		wantStatus  float64
		wantReasons map[float64]string
	}{
		{
			"unknown: every copy 503",
			[]restCopy{{status: 503, body: `{"message":"down"}`}, {status: 503, body: long}},
			writeOutcomeUnknown, 500,
			map[float64]string{503: ""},
		},
		{
			"rejected: every copy 403",
			[]restCopy{{status: 403, body: `{"message":"refused"}`}, {status: 403, body: `{"message":"refused"}`}},
			writeOutcomeRejected, 403,
			map[float64]string{403: `{"message":"refused"}`},
		},
		{
			"forwarded: every copy a bare 400",
			[]restCopy{{status: 400, body: `{"code":3,"message":"invalid transaction"}`}, {status: 400, body: `{"code":3,"message":"invalid transaction"}`}},
			nil, 400,
			map[float64]string{400: `{"code":3,"message":"invalid transaction"}`},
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
			for _, raw := range attempts {
				attempt, ok := raw.(map[string]any)
				require.True(t, ok, "attempt=%v", raw)
				status, ok := attempt["node_status"].(float64)
				require.True(t, ok, "every copy failed with a reply: attempt=%v", attempt)
				want, known := c.wantReasons[status]
				require.True(t, known, "attempt=%v", attempt)
				reason, ok := attempt["node_reason"].(string)
				require.True(t, ok, "attempt=%v", attempt)
				require.LessOrEqual(t, len(reason), relayEndNodeReasonLimit)
				if want != "" {
					require.Equal(t, want, reason)
				}
			}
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
// (MAG-5255's table), under that error's status, with the not-sent sentence (MAG-5256).
func TestRESTNotSentWriteReply(t *testing.T) {
	blocked := fmt.Errorf("%w: %w", routersession.ProvidersBlockedByCallerError, routersession.PairingListEmptyError)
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
		{"the selection lock outlived the budget", routersession.ContextDoneNoNeedToLockSelectionError, 0, chainlib.RouterReplyNoProviderAnswer, 504, noProviderAnswerNotSentMessage},
		{"every copy refused its connection", errors.New("dial tcp: connection refused"), 2, chainlib.RouterReplyNoProviderAnswer, 502, noProviderAnswerNotSentMessage},
		{"copies went out, then the pool emptied", routersession.PairingListEmptyError, 2, chainlib.RouterReplyNoProviderAnswer, 502, noProviderAnswerNotSentMessage},
		// Answered by the listener's refusal before this reply is made (SendParsedRelay); were it made,
		// it would name the empty pool.
		{"a router-providers-block that excludes every provider", blocked, 0, chainlib.RouterReplyNoProviders, 503, noProvidersNotSentMessage},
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
		{400, json400, false, false, restReplyAsToday, copyMayHaveRun},
		{422, `{}`, false, false, restReplyAsToday, copyMayHaveRun},
		{431, ``, false, false, restReplyAsToday, copyMayHaveRun},
		{200, `{"tx_response":{"code":13}}`, false, false, restReplyAsToday, copyMayHaveRun},
		{200, `"a string is JSON too"`, false, false, restReplyAsToday, copyMayHaveRun},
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
		{200, `{"tx_response":{"code":32}}`, true, false, restReplyAsToday, copyMayHaveRun},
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

	// With the rows on, a refusal row decides; a caller status or a 2xx JSON body no row reads may
	// have run; and 401, 402 and 403 stay refusals by status.
	withStage(t, common.SpecRowsStageAll)
	const chainID = "RESTWRITEROWS"
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID}})
	policy := common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		WriteRows:     []string{spectypes.APIInterfaceRest},
		Rows: []*spectypes.ErrorRow{{
			ID: "bad-seq", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
			Status: json.RawMessage("400"), Contains: "tx_bad_seq", Class: spectypes.ErrorClassC2,
			Write: spectypes.ErrorWriteRefusedIt, Source: "s",
		}},
	}, true)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy(chainID, policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	require.True(t, policy.WriteRowsAct(spectypes.APIInterfaceRest))
	rows := &restWriteRows{policy: policy, scope: common.ChainScopeOf(chainID), method: common.ErrorRowMethod(spectypes.APIInterfaceRest, http.MethodPost, "/transactions")}
	for _, c := range []struct {
		status       int
		body         string
		wantEvidence copyEvidence
	}{
		{400, json400, copyRefused},
		{400, `{"extras":{"result_codes":{"transaction":"tx_insufficient_fee"}}}`, copyMayHaveRun},
		{200, `{"tx_response":{"code":13}}`, copyMayHaveRun},
		{403, `{}`, copyRefused},
		{503, `{}`, copyMayHaveRun},
	} {
		t.Run(fmt.Sprintf("rows/%d %s", c.status, c.body), func(t *testing.T) {
			answer, evidence := readRESTWriteCopy(restWriteReply{status: c.status, body: []byte(c.body)}, rows)
			require.Equal(t, notTheNodesAnswer, answer, "with the rows on, no reply goes back as today")
			require.Equal(t, c.wantEvidence, evidence)
		})
	}
}
