package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// it was sent under.
type recordingUpstream struct {
	url    string
	mu     sync.Mutex
	posts  [][]string // the methods of each request, in order
	idsGot []string   // every id it was sent under, as raw JSON
	// status, when set, is the HTTP status of a request holding that method, with an empty body.
	status map[string]int
}

func newRecordingUpstream(t *testing.T, result func(method string) string) *recordingUpstream {
	t.Helper()
	upstream := &recordingUpstream{status: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		parsed := gjson.ParseBytes(body)
		requests := []gjson.Result{parsed}
		if parsed.IsArray() {
			requests = parsed.Array()
		}
		var methods []string
		var replies []string
		upstream.mu.Lock()
		for _, request := range requests {
			method := request.Get("method").String()
			methods = append(methods, method)
			if id := request.Get("id"); id.Exists() {
				upstream.idsGot = append(upstream.idsGot, id.Raw)
				replies = append(replies, `{"jsonrpc":"2.0","id":`+id.Raw+`,"result":`+result(method)+`}`)
			}
		}
		upstream.posts = append(upstream.posts, methods)
		for _, method := range methods {
			if status, ok := upstream.status[method]; ok {
				upstream.mu.Unlock()
				w.WriteHeader(status)
				return
			}
		}
		upstream.mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		if parsed.IsArray() {
			_, _ = w.Write([]byte("[" + joinStrings(replies, ",") + "]"))
			return
		}
		if len(replies) == 1 {
			_, _ = w.Write([]byte(replies[0]))
		}
	}))
	t.Cleanup(server.Close)
	upstream.url = server.URL
	return upstream
}

func joinStrings(values []string, separator string) string {
	out := ""
	for i, value := range values {
		if i > 0 {
			out += separator
		}
		out += value
	}
	return out
}

// requestsHolding is how many requests this upstream got that hold method, and how many times method
// came in all of them.
func (u *recordingUpstream) requestsHolding(method string) (requests, times int) {
	u.mu.Lock()
	defer u.mu.Unlock()
	for _, methods := range u.posts {
		held := false
		for _, m := range methods {
			if m == method {
				times++
				held = true
			}
		}
		if held {
			requests++
		}
	}
	return requests, times
}

// postsOf is a copy of the methods of each request this upstream got.
func (u *recordingUpstream) postsOf() [][]string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([][]string(nil), u.posts...)
}

// recordedAnswers are the answers every recording upstream gives, by method, for the interfaces
// of batchInterfaces: a read's, and a write's the router reads as accepted.
func recordedAnswer(method string) string {
	switch method {
	case "eth_sendRawTransaction":
		return `"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"`
	case "broadcast_tx_sync":
		return `{"code":0,"data":"","log":"","codespace":"","hash":"ABCD"}`
	case "eth_chainId":
		return `"0x1"`
	case "status":
		return `{"node_info":{"network":"cosmoshub-4"}}`
	default:
		return `null`
	}
}

// MAG-5279 item 2: the router sends a request upstream under an id it assigns, a plain integer, never
// the caller's, and the caller gets its own id back byte for byte.
func TestUpstreamID_TheNodeSeesTheRoutersIDAndTheCallerGetsItsOwnBack(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	for _, callerID := range []string{`"caller-1"`, `123456789012345678901234567890`, `1.50`, `null`} {
		t.Run(callerID, func(t *testing.T) {
			upstream := newRecordingUpstream(t, recordedAnswer)
			iface := failedReplyInterfaces()[0]
			iface.body = `{"jsonrpc":"2.0","id":` + callerID + `,"method":"eth_chainId","params":[]}`
			read := startFailedReplyRouter(t, iface, upstream.url)()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, `{"jsonrpc":"2.0","id":`+callerID+`,"result":"0x1"}`, read.body, "the caller's id, byte for byte")
			upstream.mu.Lock()
			defer upstream.mu.Unlock()
			require.Len(t, upstream.idsGot, 1)
			_, err := strconv.ParseUint(upstream.idsGot[0], 10, 31)
			require.NoError(t, err, "the node is sent the router's id: %s", upstream.idsGot[0])
		})
	}
}

// MAG-5279 item 2, ticket test 2: a provider that answers under an id the router did not send is at
// fault (Part I §1, C5). Its endpoint is struck, and relay_end files the attempt under
// NODE_MALFORMED_REPLY, the verdict endpoint health reads (R-B). A read is asked of another provider, and
// the client gets that provider's answer under its own id. A batch is never asked again (R-O; stop
// reason BatchDisabled), so its client gets the node's reply (Part IV §3.7: "If any provider replied,
// the client gets that reply"). An element under one of the router's ids gets its caller's id back.
// An element under an id the router did not send keeps that id, so no object is paired with the wrong
// request.
func TestUpstreamID_AReplyUnderAnotherIDIsTheProvidersFault(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	eth := ethJsonRPCParser(t)
	cases := []struct {
		name, body string
		// wrong is what the provider at fault answers to the body it was sent.
		wrong func(sent gjson.Result) string
		want  string
		// from is the provider whose reply the client gets; the peer is asked only when it answers.
		from string
	}{
		{
			"a single request",
			`{"jsonrpc":"2.0","id":"c","method":"eth_chainId","params":[]}`,
			func(gjson.Result) string { return `{"jsonrpc":"2.0","id":424242,"result":"0xbad"}` },
			`{"jsonrpc":"2.0","id":"c","result":"0x1"}`,
			"good",
		},
		{
			"a batch",
			`[{"jsonrpc":"2.0","id":"a","method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":"b","method":"eth_chainId","params":[]}]`,
			func(sent gjson.Result) string {
				return `[{"jsonrpc":"2.0","id":` + sent.Array()[0].Get("id").Raw + `,"result":"0x1"},{"jsonrpc":"2.0","id":424243,"result":"0xbad"}]`
			},
			`[{"jsonrpc":"2.0","id":"a","result":"0x1"},{"jsonrpc":"2.0","id":424243,"result":"0xbad"}]`,
			"wrong-ids",
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var wrongHits int
			var mu sync.Mutex
			wrong := func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				wrongHits++
				mu.Unlock()
				w.Header().Set("Content-Type", "application/json")
				w.Header().Set(keepIDsHeader, "true")
				_, _ = w.Write([]byte(tc.wrong(gjson.ParseBytes(body))))
			}
			good := newRecordingUpstream(t, recordedAnswer)
			server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				[]relayEndNode{{"wrong-ids", wrong}},
				[]relayEndNode{{"good", func(w http.ResponseWriter, r *http.Request) { proxyTo(w, r, good.url) }}})
			relayEnds := captureRelayEnds(t)
			guid := uint64(7500 + i)
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", tc.body)
			require.NoError(t, err)
			require.JSONEq(t, tc.want, string(result.Reply.Data))
			require.Equal(t, tc.from, result.ProviderInfo.ProviderAddress)
			mu.Lock()
			require.Equal(t, 1, wrongHits, "the provider that answered under another id was asked once")
			mu.Unlock()
			require.Equal(t, tc.from == "good", len(good.postsOf()) > 0, "only a read is asked of another provider")
			for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
				if endpoint.ProviderAddress == "wrong-ids" {
					require.Equal(t, uint64(1), endpoint.Endpoint.ConnectionRefusals, "the provider's endpoint is struck")
				}
			}
			require.Equal(t, common.RouterErrorNodeMalformedReply.Name, relayEndEventAttemptErrorCode(t, relayEndOfGUID(t, relayEnds, guid), "wrong-ids"),
				"relay_end files the attempt under the verdict endpoint health reads")
		})
	}
}

// A read that every provider answers under an id the router did not send gets the reply of one of
// them (Part IV §3.7), not the router's no-answer reply.
func TestUpstreamID_AReadEveryProviderAnswersUnderAnotherIDGetsANodesReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	hits := map[string]*atomic.Int32{"first": {}, "second": {}}
	wrong := func(name string) relayEndNode {
		return relayEndNode{name, func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			hits[name].Add(1)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set(keepIDsHeader, "true")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":424242,"result":"0xbad"}`))
		}}
	}
	server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		[]relayEndNode{wrong("first")}, []relayEndNode{wrong("second")})
	result, err := sendRelayEnd(t, server, 7510, relayEndShortWait, "", `{"jsonrpc":"2.0","id":"c","method":"eth_chainId","params":[]}`)
	require.NoError(t, err)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":424242,"result":"0xbad"}`, string(result.Reply.Data), "the node's reply, as it sent it")
	require.True(t, result.IsNodeError, "served as a node's error")
	for name, count := range hits {
		require.Equal(t, int32(1), count.Load(), "%s was asked once", name)
	}
}

// A write's copy answered under an id the router did not send stays a failed attempt: it may have run,
// and its reply cannot be read for the write's outcome. relay_end, the attempt's log line and
// smartrouter_errors_total file it under NODE_MALFORMED_REPLY, the verdict endpoint health reads (Part I
// R-B: one opinion per reply), not under one read from the error's text.
func TestUpstreamID_AWritesCopyUnderAnotherIDIsFiledAsEndpointHealthReadsIt(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	wrong := relayEndNode{"wrong-ids", func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(keepIDsHeader, "true")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":424242,"result":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"}`))
	}}
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), wrong)
	relayEnds := captureRelayEnds(t)
	const guid = 7530
	_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndWrite)
	require.Error(t, err, "the write's one copy did not pair")
	require.Equal(t, common.RouterErrorNodeMalformedReply.Name, relayEndEventAttemptErrorCode(t, relayEndOfGUID(t, relayEnds, guid), "wrong-ids"))
	for _, endpoint := range server.sessionManager.GetAllDirectRPCEndpoints() {
		require.Equal(t, uint64(1), endpoint.Endpoint.ConnectionRefusals, "the provider's endpoint is struck")
	}
}

// relayEndEventAttemptErrorCode is the error_code of the attempt asked of upstream in event, a decoded
// relay_end.
func relayEndEventAttemptErrorCode(t *testing.T, event map[string]any, upstream string) string {
	t.Helper()
	attempts, _ := event["attempts"].([]any)
	for _, attempt := range attempts {
		fields, _ := attempt.(map[string]any)
		if fields["upstream"] == upstream {
			code, _ := fields["error_code"].(string)
			return code
		}
	}
	require.Failf(t, "no attempt", "relay_end has no attempt asked of %s: %v", upstream, event["attempts"])
	return ""
}

// proxyTo forwards r to url and copies the answer back.
func proxyTo(w http.ResponseWriter, r *http.Request, url string) {
	response, err := http.Post(url, "application/json", r.Body)
	if err != nil {
		w.WriteHeader(http.StatusBadGateway)
		return
	}
	defer response.Body.Close()
	body, _ := io.ReadAll(response.Body)
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(response.StatusCode)
	_, _ = w.Write(body)
}

// MAG-5279 item 2, the cache: the router writes the caller's id back before the reply reaches the
// cache, and a read served from the cache comes back under the next caller's own id.
func TestUpstreamID_ACachedReadComesBackUnderTheNextCallersID(t *testing.T) {
	rand.InitRandomSeed()
	primary, _ := startCacheServerForTest(t)
	eth := ethJsonRPCParser(t)
	upstream := newRecordingUpstream(t, func(string) string { return `"0x10"` })
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
		relayEndNode{"node-1", func(w http.ResponseWriter, r *http.Request) { proxyTo(w, r, upstream.url) }})
	server.cache = primary
	read := func(id string) string {
		return `{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","0x1000000"],"id":` + id + `}`
	}
	first, err := sendRelayEnd(t, server, 7510, relayEndShortWait, "", read(`"first"`))
	require.NoError(t, err)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"first","result":"0x10"}`, string(first.Reply.Data))
	require.Eventually(t, func() bool {
		repeat, err := sendRelayEnd(t, server, 7511, relayEndShortWait, "", read(`987654321987654321987`))
		require.NoError(t, err)
		if repeat.CacheLookup.ServedTier != common.CacheTierPrimary {
			return false
		}
		require.Equal(t, `{"jsonrpc":"2.0","id":987654321987654321987,"result":"0x10"}`, string(repeat.Reply.Data), "the next caller's own id, byte for byte")
		return true
	}, 3*time.Second, 50*time.Millisecond, "the repeat is served from the cache")
}

// encodingJSONEchoUpstream answers each request under the id Go's encoding/json reads from it, as a
// go-ethereum node does: a member name is matched case-insensitively and the last match wins, so
// {"id":1,"ID":2} and {"id":1,"id":2} are both read as id 2. bodies records each body it got.
func encodingJSONEchoUpstream(t *testing.T, bodies *[]string, mu *sync.Mutex) func(http.ResponseWriter, *http.Request) {
	t.Helper()
	type gethRequest struct {
		ID     json.RawMessage `json:"id,omitempty"`
		Method string          `json:"method"`
	}
	reply := func(request gethRequest) string {
		return `{"jsonrpc":"2.0","id":` + string(request.ID) + `,"result":` + recordedAnswer(request.Method) + `}`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		mu.Lock()
		*bodies = append(*bodies, string(body))
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header().Set(keepIDsHeader, "true")
		var batch []gethRequest
		if json.Unmarshal(body, &batch) == nil {
			replies := make([]string, len(batch))
			for i, request := range batch {
				replies[i] = reply(request)
			}
			_, _ = w.Write([]byte("[" + joinStrings(replies, ",") + "]"))
			return
		}
		var single gethRequest
		_ = json.Unmarshal(body, &single)
		_, _ = w.Write([]byte(reply(single)))
	}
}

// MAG-5279 item 2: a request that holds more than one member a node may read as its id, a second "id"
// or one that differs only in case ("ID", "Id"), goes as the caller sent it: the router cannot tell
// which of them a node reads (Go's encoding/json, which go-ethereum uses, takes the last, matched
// case-insensitively), so it assigns none and does not pair the reply, as before this change: Part I's
// id check is for an id the router assigned. A batch with one such request goes whole as sent. The node's
// answer reaches the client and the provider is not at fault.
func TestUpstreamID_ARequestWithAnAmbiguousIDGoesAsTheCallerSentIt(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	eth := ethJsonRPCParser(t)
	cases := []struct {
		name, body, want string
	}{
		{
			"a case variant of id",
			`{"jsonrpc":"2.0","id":1,"ID":2,"method":"eth_chainId","params":[]}`,
			`{"jsonrpc":"2.0","id":2,"result":"0x1"}`,
		},
		{
			"id twice",
			`{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[],"id":2}`,
			`{"jsonrpc":"2.0","id":2,"result":"0x1"}`,
		},
		{
			"a batch with one such request",
			`[{"jsonrpc":"2.0","id":"a","Id":"z","method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":"b","method":"eth_chainId","params":[]}]`,
			`[{"jsonrpc":"2.0","id":"z","result":"0x1"},{"jsonrpc":"2.0","id":"b","result":"0x1"}]`,
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			var bodies []string
			var mu sync.Mutex
			server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				relayEndNode{"geth", encodingJSONEchoUpstream(t, &bodies, &mu)})
			result, err := sendRelayEnd(t, server, uint64(7520+i), relayEndShortWait, "", tc.body)
			require.NoError(t, err, "the node's answer is not read as a reply under another id")
			require.JSONEq(t, tc.want, string(result.Reply.Data))
			require.Equal(t, "geth", result.ProviderInfo.ProviderAddress)
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{tc.body}, bodies, "the request goes as the caller sent it, asked once")
		})
	}
}

// MAG-5279 item 2: a batch that holds an element with an id and no method goes as the caller sent it,
// with no router id, as main's batch check reads it (common.JSONRPCBatchReplyMismatch,
// batchIDsReadOtherwise). go-ethereum reads such an element as a response to a call of its own and
// answers nothing for it (rpc/handler.go, handleResponses), so under the router's ids its reply would
// hold fewer elements than the ids sent. A read batch and a batch that holds a write alike: the
// node gets the caller's bytes, once per request, the client gets the node's reply, and no provider is
// struck.
func TestUpstreamID_ABatchWithAnElementThatHasAnIDAndNoMethodGoesAsTheCallerSentIt(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	const response = `{"jsonrpc":"2.0","id":"a","result":"0x1"}`
	for _, tc := range []struct{ name, request string }{
		{"a read batch", "[" + response + `,{"jsonrpc":"2.0","id":"b","method":"eth_chainId","params":[]}]`},
		{"a batch that holds a write", "[" + response + `,{"jsonrpc":"2.0","id":"b","method":"eth_sendRawTransaction","params":["0x00"]}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 50)
			var bodies []string
			var mu sync.Mutex
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				mu.Lock()
				bodies = append(bodies, string(body))
				mu.Unlock()
				var calls []struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
				}
				if err := json.Unmarshal(body, &calls); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				replies := []string{}
				for _, call := range calls {
					if call.Method != "" {
						replies = append(replies, `{"jsonrpc":"2.0","id":`+string(call.ID)+`,"result":"0x1"}`)
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
			}))
			t.Cleanup(upstream.Close)
			iface := failedReplyInterfaces()[0]
			iface.body = tc.request
			send, endpoints := startFailedReplyRouterWithEndpoints(t, iface, upstream.URL)
			for range 3 {
				read := send()
				require.Equal(t, http.StatusOK, read.status, "the node's status: %s", read.body)
				require.JSONEq(t, `[{"jsonrpc":"2.0","id":"b","result":"0x1"}]`, read.body, "the node's reply as it came")
			}
			time.Sleep(100 * time.Millisecond)
			require.Zero(t, endpoints[0].ConnectionRefusals, "no strike")
			mu.Lock()
			defer mu.Unlock()
			require.Equal(t, []string{tc.request, tc.request, tc.request}, bodies, "the batch goes whole, as the caller sent it, once per request")
		})
	}
}

// gethIDRuleUpstream answers as go-ethereum's JSON-RPC server answers a request or a batch, element by
// element: one whose id is an object or an array is no call (rpc/json.go, hasValidID: "len(msg.ID) > 0
// && msg.ID[0] != '{' && msg.ID[0] != '['"), answered -32600 "invalid request" under null without
// running it (rpc/handler.go); any other is run, eth_sendRawTransaction counted in runs, and answered
// under its id as sent. bodies records every body it got.
func gethIDRuleUpstream(t *testing.T, runs *atomic.Int32, bodies *[]string, mu *sync.Mutex) string {
	t.Helper()
	answer := func(call gjson.Result) string {
		id := call.Get("id").Raw
		if id == "" || id[0] == '{' || id[0] == '[' {
			return `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`
		}
		method := call.Get("method").String()
		if method == "eth_sendRawTransaction" {
			runs.Add(1)
		}
		return `{"jsonrpc":"2.0","id":` + id + `,"result":` + recordedAnswer(method) + `}`
	}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		// Recorded once the copy is answered, a write in it counted in runs: a test that waits for a
		// copy's body reads that copy's runs too.
		defer func() {
			mu.Lock()
			*bodies = append(*bodies, string(body))
			mu.Unlock()
		}()
		w.Header().Set("Content-Type", "application/json")
		parsed := gjson.ParseBytes(body)
		if !parsed.IsArray() {
			_, _ = w.Write([]byte(answer(parsed)))
			return
		}
		answers := []string{}
		for _, call := range parsed.Array() {
			answers = append(answers, answer(call))
		}
		_, _ = w.Write([]byte("[" + strings.Join(answers, ",") + "]"))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// MAG-5279 item 2: a write whose id JSON-RPC 2.0 does not allow (an object, an array) goes as the
// caller sent it. go-ethereum refuses such a request without running it, so main sent no copy of the
// transaction a node ran; under a router id every provider ran it and the client read accepted.
func TestUpstreamID_AWriteWhoseIDJSONRPCDoesNotAllowGoesAsTheCallerSentIt(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, id := range []string{`{"a":1}`, `[1]`} {
		t.Run(id, func(t *testing.T) {
			var runs [2]atomic.Int32
			var bodies []string
			var mu sync.Mutex
			body := `{"jsonrpc":"2.0","id":` + id + `,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
			read := startFailedReplyRouter(t, writeIface("geth id rule", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", body),
				gethIDRuleUpstream(t, &runs[0], &bodies, &mu), gethIDRuleUpstream(t, &runs[1], &bodies, &mu))()
			require.Zero(t, runs[0].Load()+runs[1].Load(), "no node ran the write: %s", read.body)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`, read.body, "the node's refusal, as on main")
			require.NotEqual(t, writeOutcomeAccepted, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			mu.Lock()
			defer mu.Unlock()
			require.NotEmpty(t, bodies)
			for _, got := range bodies {
				require.Equal(t, body, got, "the request goes as the caller sent it")
			}
		})
	}
}

// MAG-5279 item 2: a batch that holds a write and a read, and a request whose id the router does not
// replace (a second "id", or one JSON-RPC does not allow), goes whole, as the caller sent it, as on
// main. Split, the part that held that request went with no id of the router's: a write a node ran and
// accepted was read as no answer, so every provider was at fault and the write's outcome unknown.
func TestUpstreamID_ABatchWithAnIDTheRouterDoesNotReplaceGoesWhole(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const read = `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`
	write := func(id string) string {
		return `{"jsonrpc":"2.0",` + id + `,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
	}
	hash := recordedAnswer("eth_sendRawTransaction")
	readAnswer := `{"jsonrpc":"2.0","id":1,"result":` + recordedAnswer("eth_chainId") + `}`
	for _, tc := range []struct {
		name, body string
		runs       int32
		reply      string
	}{
		{
			name: "a write under an object id, which the node refuses", body: "[" + read + "," + write(`"id":{"a":1}`) + "]", runs: 0,
			reply: "[" + readAnswer + `,{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}]`,
		},
		{
			name: "a write under a boolean id, which the node runs", body: "[" + read + "," + write(`"id":true`) + "]", runs: 2,
			reply: "[" + readAnswer + `,{"jsonrpc":"2.0","id":true,"result":` + hash + `}]`,
		},
		{
			name: "a write with a second id", body: "[" + read + "," + write(`"id":2,"ID":3`) + "]", runs: 2,
			reply: "[" + readAnswer + `,{"jsonrpc":"2.0","id":2,"result":` + hash + `}]`,
		},
		{
			name: "a read with a second id", body: `[{"jsonrpc":"2.0","id":1,"Id":4,"method":"eth_chainId","params":[]},` + write(`"id":2`) + "]", runs: 2,
			reply: "[" + readAnswer + `,{"jsonrpc":"2.0","id":2,"result":` + hash + `}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var runs [2]atomic.Int32
			var bodies []string
			var mu sync.Mutex
			send, endpoints := startFailedReplyRouterWithTiers(t, writeIface("geth id rule", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "/", tc.body),
				[]string{gethIDRuleUpstream(t, &runs[0], &bodies, &mu), gethIDRuleUpstream(t, &runs[1], &bodies, &mu)}, nil)
			got := send()
			// The client's reply can come back before the other provider's copy reaches it: the write
			// goes to every provider, and the first answer is served.
			require.Eventually(t, func() bool {
				mu.Lock()
				defer mu.Unlock()
				return len(bodies) >= 2
			}, 10*time.Second, 5*time.Millisecond, "one copy of the batch to each provider: %s", got.body)
			for i, endpoint := range endpoints {
				require.Zero(t, endpoint.ConnectionRefusals, "provider %d is not at fault: %s", i+1, got.body)
			}
			require.Equal(t, tc.runs, runs[0].Load()+runs[1].Load(), "the write runs as the node reads its id")
			require.Equal(t, http.StatusOK, got.status, got.body)
			require.JSONEq(t, tc.reply, got.body, "the node's reply, as on main")
			mu.Lock()
			defer mu.Unlock()
			require.Len(t, bodies, 2, "one copy of the batch to each provider")
			for _, sent := range bodies {
				require.Equal(t, tc.body, sent, "the batch goes whole, as the caller sent it")
			}
		})
	}
}
