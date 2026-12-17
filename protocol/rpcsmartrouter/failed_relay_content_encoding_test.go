package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/valyala/fasthttp"
)

// encodedNodeAnswer is a node's failed answer: its body as it is sent, and the lines of the
// Content-Encoding it is sent in, under status (503 when zero) with Retry-After retryAfter ("" for
// none).
type encodedNodeAnswer struct {
	body       []byte
	codings    []string
	status     int
	retryAfter string
}

// TestJSONRPCListener_AnEncodedFailedAnswerGoesBackInItsCodingOrDecoded sends a read through the
// real JSON-RPC listener, the router and the direct sender to a node that answers 503 or 429 in a
// content coding though it was asked for identity, as in MAG-6466. Over HTTP the client gets the
// node's bytes in the node's coding when nothing in them is masked, and the body decoded and masked,
// without the coding, when a part is; with the node's Retry-After either way. A WebSocket frame has
// no header to name a coding, so it carries the body decoded. A body in a coding the router cannot
// decode cannot be masked: neither transport forwards it, and the client gets the router's
// NO_PROVIDER_ANSWER, but for a 429, which goes back over HTTP as the node's 429 with its Retry-After
// and no body. A coding the router does not know on a body that is JSON as it came is read as none.
func TestJSONRPCListener_AnEncodedFailedAnswerGoesBackInItsCodingOrDecoded(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed() // ListenToMessages draws message seeds from it
	}
	const (
		syncing  = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node is syncing"}}`
		slowDown = `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"slow down"}}`
		// urlEcho repeats the url the node was called on (MAG-4863).
		urlEcho = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rejected by https://node.example/v2/0123456789abcdef0123456789abcdef"}}`
	)
	brotli := func(body []byte) []byte { return fasthttp.AppendBrotliBytes(nil, body) }
	gzipped := func(body []byte) []byte { return fasthttp.AppendGzipBytes(nil, body) }

	var mu sync.Mutex
	var answer encodedNodeAnswer
	node := func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		mu.Lock()
		current := answer
		mu.Unlock()
		w.Header().Set("Content-Type", "application/json")
		w.Header()["Content-Encoding"] = current.codings
		if current.retryAfter != "" {
			w.Header().Set("Retry-After", current.retryAfter)
		}
		status := current.status
		if status == 0 {
			status = http.StatusServiceUnavailable
		}
		w.WriteHeader(status)
		_, _ = w.Write(current.body)
	}
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), relayEndNode{"node-a", node})

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	endpoint := &routersession.RPCEndpoint{NetworkAddress: "127.0.0.1:0", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, HealthCheckPath: common.DEFAULT_HEALTH_PATH}
	listener := chainlib.NewJrpcChainListener(ctx, endpoint, server, nil, logs, nil, NewNoOpWSSubscriptionManager("ETH1", spectypes.APIInterfaceJsonRPC))
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	address := listener.GetListeningAddress()

	for _, tc := range []struct {
		name   string
		answer encodedNodeAnswer
		// decoded is the body decoded and masked, as a frame carries it; "" for the router's own reply.
		decoded string
		// masked is set when a part was masked: the HTTP reply goes out decoded, without the coding.
		masked bool
		// inNoCoding is set when the body is read as it came: the HTTP reply goes out without the coding.
		inNoCoding bool
	}{
		{name: "br, nothing masked", answer: encodedNodeAnswer{body: brotli([]byte(syncing)), codings: []string{"br"}, retryAfter: "120"}, decoded: syncing},
		{name: "gzip then br, nothing masked", answer: encodedNodeAnswer{body: brotli(gzipped([]byte(syncing))), codings: []string{"gzip, br"}}, decoded: syncing},
		// Two lines are one list: the client is told both codings, in their order.
		{name: "gzip then br on two lines, nothing masked", answer: encodedNodeAnswer{body: brotli(gzipped([]byte(syncing))), codings: []string{"gzip", "br"}}, decoded: syncing},
		{name: "br, a secret masked", answer: encodedNodeAnswer{body: brotli([]byte(urlEcho)), codings: []string{"br"}, retryAfter: "120"}, decoded: utils.RedactSecrets(urlEcho), masked: true},
		{name: "a 429 in br, nothing masked", answer: encodedNodeAnswer{body: brotli([]byte(slowDown)), codings: []string{"br"}, status: http.StatusTooManyRequests, retryAfter: "7"}, decoded: slowDown},
		{name: "a coding the router does not know, on JSON as it came", answer: encodedNodeAnswer{body: []byte(syncing), codings: []string{"x-custom"}}, decoded: syncing, inNoCoding: true},
		{name: "a coding the router cannot decode", answer: encodedNodeAnswer{body: []byte("\x1f\x9d\x90\x7b\x00"), codings: []string{"compress"}, retryAfter: "120"}},
		{name: "a 429 the router cannot decode", answer: encodedNodeAnswer{body: []byte("\x1f\x9d\x90\x7b\x00"), codings: []string{"compress"}, status: http.StatusTooManyRequests, retryAfter: "7"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			answer = tc.answer
			mu.Unlock()

			t.Run("HTTP", func(t *testing.T) {
				// A 429 holds the node off (docs/RATE-LIMIT-HOLDOFF.md): each request asks a node no
				// earlier case held off.
				withFreshRelayHoldoff(t)
				req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+"/", bytes.NewBufferString(relayEndRead))
				require.NoError(t, err)
				req.Header.Set("Content-Type", "application/json")
				// The reply as it is on the wire: the listener compresses nothing, and the client decodes
				// nothing.
				req.Header.Set("Accept-Encoding", "identity")
				response, err := http.DefaultClient.Do(req)
				require.NoError(t, err)
				defer response.Body.Close()
				body, err := io.ReadAll(response.Body)
				require.NoError(t, err)
				status := tc.answer.status
				if status == 0 {
					status = http.StatusServiceUnavailable
				}
				switch {
				case tc.decoded == "" && status == http.StatusTooManyRequests:
					require.Equal(t, http.StatusTooManyRequests, response.StatusCode, "body: %q", body)
					require.Empty(t, body, "a body the router cannot decode is dropped")
					require.Empty(t, response.Header.Values("Content-Encoding"))
				case tc.decoded == "":
					require.Equal(t, http.StatusBadGateway, response.StatusCode, "body: %q", body)
					require.Equal(t, "NO_PROVIDER_ANSWER", gjson.GetBytes(body, "error.data.router_error").String(), "body: %q", body)
					require.Empty(t, response.Header.Values("Content-Encoding"))
					require.Empty(t, response.Header.Values("Retry-After"), "the router's own reply carries no node's Retry-After")
					return
				case tc.masked, tc.inNoCoding:
					require.Equal(t, status, response.StatusCode, "body: %q", body)
					require.Equal(t, tc.decoded, string(body), "the body goes back decoded and masked")
					require.NotContains(t, string(body), "0123456789abcdef0123456789abcdef")
					require.Empty(t, response.Header.Values("Content-Encoding"), "a body read in no coding goes in none")
					require.Equal(t, []string{"application/json"}, response.Header.Values("Content-Type"))
				default:
					require.Equal(t, status, response.StatusCode, "body: %q", body)
					require.Equal(t, tc.answer.body, body, "the body goes back as the node sent it")
					require.Equal(t, []string{strings.Join(tc.answer.codings, ", ")}, response.Header.Values("Content-Encoding"))
					require.Equal(t, []string{"application/json"}, response.Header.Values("Content-Type"))
				}
				if tc.answer.retryAfter == "" {
					require.Empty(t, response.Header.Values("Retry-After"))
				} else {
					require.Equal(t, []string{tc.answer.retryAfter}, response.Header.Values("Retry-After"), "the node's Retry-After, as it came")
				}
			})

			t.Run("WebSocket", func(t *testing.T) {
				withFreshRelayHoldoff(t)
				client, _, err := websocket.DefaultDialer.Dial("ws://"+address+"/ws", nil)
				require.NoError(t, err)
				defer client.Close()
				require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(relayEndRead)))
				require.NoError(t, client.SetReadDeadline(time.Now().Add(10*time.Second)))
				_, frame, err := client.ReadMessage()
				require.NoError(t, err)
				if tc.decoded == "" {
					require.Equal(t, "NO_PROVIDER_ANSWER", gjson.GetBytes(frame, "error.data.router_error").String(), "frame: %s", frame)
					return
				}
				require.Equal(t, tc.decoded, string(frame), "a frame carries the body decoded")
			})
		})
	}
}

// A Content-Encoding sent on two lines is one list of codings, in the order they were applied: the
// reply metadata keeps both, joined, so a forwarded body is not named by its first coding alone
// (MAG-6466). Every other header keeps its first value.
func TestConvertHTTPHeadersToMetadata_JoinsTheLinesOfContentEncoding(t *testing.T) {
	metadata := convertHTTPHeadersToMetadata(http.Header{
		"Content-Encoding": {"gzip", "br"},
		"Content-Type":     {"application/json"},
		"X-Node-Trace":     {"first", "second"},
	})
	values := map[string]string{}
	for _, md := range metadata {
		values[md.Name] = md.Value
	}
	require.Equal(t, map[string]string{
		"Content-Encoding": "gzip, br",
		"Content-Type":     "application/json",
		"X-Node-Trace":     "first",
	}, values)
	// One line is kept as it came.
	require.Equal(t, "br", convertHTTPHeadersToMetadata(http.Header{"Content-Encoding": {"br"}})[0].Value)
}

// TestRESTListener_AFailedAnswerKeepsItsRetryAfter sends reads through the real REST listener, the
// router and the direct sender to a node whose answer fails the relay (MAG-6466). The client gets the
// node's status and its Retry-After as it came (rulebook Part I R-A: "Retry-After is always on that
// list and is forwarded as is"): a 429's, in the node's coding when nothing was masked, and a 503's.
// A 429 whose body the router cannot decode goes back as the node's 429 with its Retry-After and no
// body: the router never stamps its own status over a node's throttle (R-K). A coding the router does
// not know on a body that is JSON as it came is read as none, and the body goes back with no coding.
// A JSON 503 in a coding stays a failed answer, decoded and masked: the check that serves a JSON 5xx
// as the node's own reply reads the bytes as they came, and served so it would go out unmasked.
func TestRESTListener_AFailedAnswerKeepsItsRetryAfter(t *testing.T) {
	rand.InitRandomSeed()
	const rateLimited = `{"code":8,"message":"rate limited"}`
	const urlEcho = `{"code":14,"message":"node is joining the network: https://node.example/v2/0123456789abcdef0123456789abcdef"}`
	replies := map[string]untypedNodeReply{
		"429-br": {
			status: http.StatusTooManyRequests, body: string(fasthttp.AppendBrotliBytes(nil, []byte(rateLimited))),
			headers: map[string][]string{"Content-Type": {"application/json"}, "Content-Encoding": {"br"}, "Retry-After": {"7"}},
		},
		"429-compress": {
			status: http.StatusTooManyRequests, body: "\x1f\x9d\x90\x6e\x00",
			headers: map[string][]string{"Content-Type": {"application/json"}, "Content-Encoding": {"compress"}, "Retry-After": {"Wed, 21 Oct 2026 07:28:00 GMT"}},
		},
		"503-text": {
			status: http.StatusServiceUnavailable, body: "node is busy",
			headers: map[string][]string{"Content-Type": {"text/plain"}, "Retry-After": {"120"}},
		},
		"502-x-custom-json": {
			status: http.StatusBadGateway, body: `{"error":"upstream is down"}`,
			headers: map[string][]string{"Content-Type": {"application/json"}, "Content-Encoding": {"x-custom"}},
		},
		"503-br-json-secret": {
			status: http.StatusServiceUnavailable, body: string(fasthttp.AppendBrotliBytes(nil, []byte(urlEcho))),
			headers: map[string][]string{"Content-Type": {"application/json"}, "Content-Encoding": {"br"}, "Retry-After": {"120"}},
		},
	}
	ctx, cancel := context.WithTimeout(context.Background(), 60*time.Second)
	defer cancel()
	parser, _, _, closeServer, endpoint, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			reply := replies[r.URL.Query().Get("reply")]
			for name, values := range reply.headers {
				w.Header()[name] = values
			}
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		}), nil, "../../", nil)
	require.NoError(t, err)
	defer closeServer()
	conn, err := routersession.NewDirectRPCConnection(ctx, endpoint.NodeUrls[0], 5, spectypes.APIInterfaceRest)
	require.NoError(t, err)
	defer conn.Close()
	provider := routersession.NewConsumerSessionWithProvider("rest-upstream", []*routersession.Endpoint{{
		NetworkAddress: endpoint.NodeUrls[0].Url, Enabled: true,
		DirectConnections: []routersession.DirectRPCConnection{conn},
	}}, 100000, 1, 1)
	provider.StaticProvider = true
	sessionManager, rpcEndpoint := createTestSessionManager("COSMOSHUB", spectypes.APIInterfaceRest)
	rpcEndpoint.NetworkAddress = "127.0.0.1:0"
	require.NoError(t, sessionManager.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	server := &RPCSmartRouterServer{
		chainParser: parser, sessionManager: sessionManager, listenEndpoint: rpcEndpoint,
		rpcSmartRouterLogs: logs, consistencyConfig: relaycore.DefaultConsistencyValidationConfig(),
	}
	listener := chainlib.NewRestChainListener(ctx, rpcEndpoint, server, nil, logs)
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, time.Second, time.Millisecond)

	for _, tc := range []struct {
		reply      string
		wantBody   string
		wantCoding []string
		// wantRetryAfter is the Retry-After the client reads; nil for none.
		wantRetryAfter []string
	}{
		{reply: "429-br", wantBody: replies["429-br"].body, wantCoding: []string{"br"}, wantRetryAfter: []string{"7"}},
		{reply: "429-compress", wantBody: "", wantRetryAfter: []string{"Wed, 21 Oct 2026 07:28:00 GMT"}},
		{reply: "503-text", wantBody: "node is busy", wantRetryAfter: []string{"120"}},
		{reply: "502-x-custom-json", wantBody: `{"error":"upstream is down"}`},
		{reply: "503-br-json-secret", wantBody: utils.RedactSecrets(urlEcho), wantRetryAfter: []string{"120"}},
	} {
		t.Run(tc.reply, func(t *testing.T) {
			// A 429 holds the node off (docs/RATE-LIMIT-HOLDOFF.md): each case asks a node no earlier
			// case held off.
			withFreshRelayHoldoff(t)
			req, err := http.NewRequestWithContext(ctx, http.MethodGet, "http://"+listener.GetListeningAddress()+untypedReplyPath+"?reply="+tc.reply, nil)
			require.NoError(t, err)
			req.Header.Set("Accept-Encoding", "identity")
			response, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			defer response.Body.Close()
			body, err := io.ReadAll(response.Body)
			require.NoError(t, err)
			require.Equal(t, replies[tc.reply].status, response.StatusCode, "body: %q", body)
			require.Equal(t, tc.wantBody, string(body))
			require.Equal(t, tc.wantCoding, response.Header.Values("Content-Encoding"))
			require.Equal(t, tc.wantRetryAfter, response.Header.Values("Retry-After"))
		})
	}
}

// MAG-6466: a node's answer whose body the router cannot decode is counted as the reply the client got,
// on the outcome counter as on relay_end. A 503 is not forwarded: the client gets the router's 502, and
// the request is the router's no-answer failure, not a provider fault the client never saw. A 429 is
// forwarded as the node's 429, and counted as the throttle it is.
func TestCustomerOutcome_AnUndecodableAnswerIsCountedAsTheReplyTheClientGot(t *testing.T) {
	rand.InitRandomSeed()
	eth := ethJsonRPCParser(t)
	undecodable := func(status int) http.HandlerFunc {
		return func(w http.ResponseWriter, r *http.Request) {
			_, _ = io.Copy(io.Discard, r.Body)
			w.Header().Set("Content-Type", "application/json")
			w.Header().Set("Content-Encoding", "compress")
			w.Header().Set("Retry-After", "7")
			w.WriteHeader(status)
			_, _ = w.Write([]byte("\x1f\x9d\x90\x7b\x00"))
		}
	}
	for i, tc := range []struct {
		name       string
		status     int
		want       counted
		wantStatus int
	}{
		{"a 503", http.StatusServiceUnavailable, counted{outcome: "router:NO_PROVIDER_ANSWER", notFound: "false"}, http.StatusBadGateway},
		{"a 429", http.StatusTooManyRequests, counted{outcome: "throttled", notFound: "false"}, http.StatusTooManyRequests},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			relayEnds := captureRelayEnds(t)
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, eth,
				relayEndNode{"node-a", undecodable(tc.status)}, relayEndNode{"node-b", undecodable(tc.status)}))
			// As sendCounted, under a guid of the test's own, to find the request's relay_end.
			guid := uint64(6466_000 + i)
			analytics := metrics.NewRelayAnalytics("acme", "ETH1", spectypes.APIInterfaceJsonRPC)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), outcomeEthWaitShort)
			result, err := server.SendRelay(ctx, "", relayEndRead, http.MethodPost, "acme", "", analytics, nil)
			cancel()
			counters.logs.AddMetricForHttp(analytics, err, nil)
			require.Error(t, err)
			require.Equal(t, tc.wantStatus, result.GetStatusCode(), "the status the client gets")
			counters.requireCountedOnce(t, tc.want)
			event := relayEndOfGUID(t, relayEnds, guid)
			require.EqualValues(t, tc.wantStatus, event["status"], "relay_end's status is the client's")
		})
	}
}

// senderVerdict is what a sender files a reply under: the flags its verdict sets, and whether its
// interface's own rows read the body (IsOwnVerdict).
type senderVerdict struct {
	nodeError, nonRetryable, unsupported, rateLimited, dataScope, capability, atFault, ownVerdict bool
	unscored                                                                                      common.UnscoredReply
}

func senderVerdictOf(result *common.RelayResult) senderVerdict {
	return senderVerdict{
		nodeError: result.IsNodeError, nonRetryable: result.IsNonRetryable, unsupported: result.IsUnsupportedMethod,
		rateLimited: result.IsRateLimited, dataScope: result.IsDataScope, capability: result.IsNodeCapability,
		atFault: result.IsNodeAtFault, unscored: result.Unscored, ownVerdict: result.IsOwnVerdict,
	}
}

// TestDirectRPCRelaySender_AFailedReplyIsClassifiedByItsDecodedBody (MAG-6466): a node's failed reply
// in a content coding under a 5xx or a 429 is classified by its decoded body on every HTTP interface,
// so it files the verdict the same reply files in no coding, and the reply keeps the bytes as they
// came. A 5xx whose own rows read the decoded body, a GraphQL one or a REST 500 the chain claims,
// keeps their verdict but is not served as the node's reply (IsOwnVerdict), which a reading of the
// bytes as they came decides. A 4xx other than a 429 is read as it came, as on main, since its
// verdict decides whether the reply is served as the node's own: in br the JSON-RPC 400 is no
// JSON-RPC reply, an unknown reply another provider is asked about, the verdict main files.
func TestDirectRPCRelaySender_AFailedReplyIsClassifiedByItsDecodedBody(t *testing.T) {
	ctx := context.Background()
	eth := ethJsonRPCParser(t)
	cosmos, _, _, closeCosmos, _, err := chainlibtest.CreateChainLibMocks(ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	require.NoError(t, err)
	if closeCosmos != nil {
		t.Cleanup(closeCosmos)
	}
	cosmosRead := func(t *testing.T) chainlib.ChainMessage {
		message, err := cosmos.ParseMsg(untypedReplyPath, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		return message
	}
	sui := outcomeSuiGraphQLReadParser(t)
	const graphQLRead = `{"query":"{ chainIdentifier }"}`
	for _, tc := range []struct {
		name    string
		message func(t *testing.T) chainlib.ChainMessage
		family  common.ChainFamily
		status  int
		body    string
		// want is the verdict in no coding; wantEncoded the verdict in a coding, want's when nil.
		want        senderVerdict
		wantEncoded *senderVerdict
	}{
		{
			name: "JSON-RPC, a caller's mistake under a 400",
			message: func(t *testing.T) chainlib.ChainMessage {
				message, err := eth.ParseMsg("", []byte(relayEndRead), http.MethodPost, nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err)
				return message
			},
			family: common.ChainFamilyEVM, status: http.StatusBadRequest,
			body:        `{"jsonrpc":"2.0","id":1,"error":{"code":-32602,"message":"invalid argument 0: hex string without 0x prefix"}}`,
			want:        senderVerdict{nodeError: true, nonRetryable: true},
			wantEncoded: &senderVerdict{nodeError: true, capability: true, unscored: common.UnscoredUnknown},
		},
		{
			name: "JSON-RPC, a rate limit under a 429",
			message: func(t *testing.T) chainlib.ChainMessage {
				message, err := eth.ParseMsg("", []byte(relayEndRead), http.MethodPost, nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err)
				return message
			},
			family: common.ChainFamilyEVM, status: http.StatusTooManyRequests,
			body: `{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"limit exceeded"}}`,
			want: senderVerdict{nonRetryable: true, rateLimited: true},
		},
		{
			name:    "REST, a caller's mistake the chain claims under a 500",
			message: cosmosRead,
			family:  common.ChainFamilyCosmosSDK, status: http.StatusInternalServerError,
			body:        `{"code":2,"message":"decoding bech32 failed: invalid checksum","details":[]}`,
			want:        senderVerdict{nodeError: true, nonRetryable: true, ownVerdict: true},
			wantEncoded: &senderVerdict{nodeError: true, nonRetryable: true},
		},
		{
			name: "GraphQL, a caller's mistake under a 503",
			message: func(t *testing.T) chainlib.ChainMessage {
				message, err := sui.ParseMsg("", []byte(graphQLRead), http.MethodPost, nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err)
				return message
			},
			status:      http.StatusServiceUnavailable,
			body:        `{"data":null,"errors":[{"message":"Unknown field","extensions":{"code":"GRAPHQL_VALIDATION_FAILED"}}]}`,
			want:        senderVerdict{nodeError: true, nonRetryable: true, ownVerdict: true},
			wantEncoded: &senderVerdict{nodeError: true, nonRetryable: true},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			send := func(t *testing.T, coding string, body []byte) *common.RelayResult {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					w.Header().Set("Content-Type", "application/json")
					if coding != "" {
						w.Header().Set("Content-Encoding", coding)
					}
					w.WriteHeader(tc.status)
					_, _ = w.Write(body)
				}))
				defer upstream.Close()
				conn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 1, "")
				require.NoError(t, err)
				sender := &DirectRPCRelaySender{directConnection: conn, endpointName: "encoded-upstream", chainFamily: tc.family}
				result, err := sender.SendDirectRelay(ctx, tc.message(t), 5*time.Second)
				require.NoError(t, err)
				require.Equal(t, tc.status, result.StatusCode)
				require.Equal(t, body, result.Reply.Data, "the reply keeps the bytes as they came")
				return result
			}
			require.Equal(t, tc.want, senderVerdictOf(send(t, "", []byte(tc.body))), "in no coding")
			want := tc.want
			if tc.wantEncoded != nil {
				want = *tc.wantEncoded
			}
			require.Equal(t, want, senderVerdictOf(send(t, "br", fasthttp.AppendBrotliBytes(nil, []byte(tc.body)))), "in br")
		})
	}
}

// twinStatusError is the status error the sender keeps for a node's failed answer: body under status,
// sent in br when coded, else in no coding. Either way the error's Body is the node's text, which
// every reading below reads.
func twinStatusError(t *testing.T, status int, body string, coded bool) *routersession.HTTPStatusError {
	t.Helper()
	header := http.Header{"Content-Type": {"application/json"}}
	sent := []byte(body)
	if coded {
		header.Set("Content-Encoding", "br")
		sent = fasthttp.AppendBrotliBytes(nil, sent)
	}
	httpErr := routersession.NewHTTPStatusError(status, fmt.Sprintf("%d %s", status, http.StatusText(status)), header, sent)
	require.Equal(t, body, string(httpErr.Body), "setup: the body every reading reads")
	return httpErr
}

// A failed answer sent in a coding is read as the same answer sent in none, its plain twin, by every
// reading of the sender's status error that gives a verdict or decides an endpoint's health. Each of
// these reads the error's Body, which is the decoded text (MAG-6466). A reading that decides which
// way a reply goes reads it as it came instead (relayInnerDirect's carriesNodeReply).

// A JSON-RPC 5xx carrying a not-found row is served as the node's answer whether it came in a coding
// or not, and the reply served is the same: the decoded text, masked, with no Content-Encoding, since
// notFoundNodeReply builds it from the error's Body.
func TestNotFoundAnswerInStatusError_ACodedReplyIsItsPlainTwin(t *testing.T) {
	const notFound = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage at https://node.example/v2/0123456789abcdef0123456789abcdef"},"id":7}`
	read := &mockChainMessage{api: &spectypes.Api{Name: "getBlock"}}
	var replies [2]*common.RelayResult
	for i, coded := range []bool{false, true} {
		err := classifyAndWrap(twinStatusError(t, http.StatusInternalServerError, notFound, coded), common.ChainFamilySolana, common.TransportJsonRPC)
		httpErr := notFoundAnswerInStatusError(err, common.ChainFamilySolana, relaycore.Stateless, read)
		require.NotNil(t, httpErr, "coded=%v: the node's not-found reply is the answer", coded)
		replies[i] = notFoundNodeReply(common.RelayResult{}, httpErr, common.AsRouterError(err), nil)
	}
	require.Equal(t, replies[0].StatusCode, replies[1].StatusCode)
	require.Equal(t, string(replies[0].Reply.Data), string(replies[1].Reply.Data))
	require.NotContains(t, string(replies[1].Reply.Data), "0123456789abcdef0123456789abcdef", "masked")
	require.Equal(t, replies[0].Reply.Metadata, replies[1].Reply.Metadata, "no Content-Encoding: the reply is the decoded text")
}

// A JSON-RPC read's 5xx carrying the node's own JSON-RPC error holds its strike whether it came in a
// coding or not; under a 502 it counts at once either way.
func TestReadFaultInServerErrorDocument_ACodedReplyIsItsPlainTwin(t *testing.T) {
	read := &mockChainMessage{api: &spectypes.Api{Name: "a_read"}}
	for _, c := range []struct {
		status int
		held   bool
	}{{http.StatusInternalServerError, true}, {http.StatusServiceUnavailable, true}, {http.StatusBadGateway, false}} {
		for _, coded := range []bool{false, true} {
			err := fmt.Errorf("relay failed: %w", twinStatusError(t, c.status, jsonRPCInternalError, coded))
			require.Equal(t, c.held, readFaultInServerErrorDocument(spectypes.APIInterfaceJsonRPC, read, err), "%d coded=%v", c.status, coded)
		}
	}
}

// A JSON-RPC write copy that failed on its status is read as the node's answer, or not, the same
// whether its reply came in a coding or not.
func TestProtocolErrorAnswer_ACodedReplyIsItsPlainTwin(t *testing.T) {
	const noMethod = `{"jsonrpc":"2.0","id":77,"error":{"code":-32601,"message":"Method not found"}}`
	scope := common.FamilyScope(common.ChainFamilyEVM)
	for _, c := range []struct {
		status int
		want   jsonRPCAnswer
	}{{http.StatusServiceUnavailable, nodesVerdictUnderStatus}, {http.StatusBadGateway, notTheNodesAnswer}} {
		for _, coded := range []bool{false, true} {
			statusErr := relaycore.RelayError{Err: fmt.Errorf("wrapped: %w", twinStatusError(t, c.status, noMethod, coded))}
			require.Equal(t, c.want, protocolErrorAnswer(statusErr, scope), "%d coded=%v", c.status, coded)
		}
	}
}

// A REST write copy that failed on its status is read by the chain's write rows, where they act, the
// same whether its reply came in a coding or not: the refusal row reads the node's text.
func TestReadRESTWriteCopy_ACodedReplyIsItsPlainTwin(t *testing.T) {
	withStage(t, common.SpecRowsStageAll)
	const chainID = "RESTWRITECODEDTWIN"
	common.RegisterChainFamilies(map[string]spectypes.Spec{chainID: {Index: chainID}})
	policy := common.NewChainErrorPolicy(chainID, &spectypes.ErrorsSection{
		SchemaVersion: spectypes.ErrorsSchemaVersion,
		WriteRows:     []string{spectypes.APIInterfaceRest},
		Rows: []*spectypes.ErrorRow{{
			ID: "seq-mismatch", Interface: spectypes.InterfaceList{spectypes.APIInterfaceRest},
			Contains: "account sequence mismatch", Class: spectypes.ErrorClassC2,
			Write: spectypes.ErrorWriteRefusedIt, Source: "s",
		}},
	}, true)
	require.NotNil(t, policy)
	common.RegisterChainErrorPolicy(chainID, policy)
	t.Cleanup(func() { common.RegisterChainErrorPolicy(chainID, nil) })
	rows := &restWriteRows{policy: policy, scope: common.ChainScopeOf(chainID), method: common.ErrorRowMethod(spectypes.APIInterfaceRest, http.MethodPost, "/transactions")}
	const seqMismatch = `{"code":32,"message":"account sequence mismatch, expected 7, got 6"}`
	for _, coded := range []bool{false, true} {
		// The protocol-error arm of writeVerdictFor reads the status error as this.
		httpErr := twinStatusError(t, http.StatusInternalServerError, seqMismatch, coded)
		answer, evidence := readRESTWriteCopy(restWriteReply{status: httpErr.StatusCode, body: httpErr.Body}, rows)
		require.Equal(t, notTheNodesAnswer, answer, "coded=%v", coded)
		require.Equal(t, copyRefused, evidence, "coded=%v: the refusal row reads the node's text", coded)
	}
}

// Every copy of a Sui write refused it under a 5xx (W6): the outcome is rejected and the client gets
// the node's refusal under its status, whether the copies answered in a coding or not. A coded copy
// fails on its status (relayInnerDirect reads which way it goes from the bytes as they came), so it is
// the status error's decoded Body that the write's readings read: unclearWriteOutcome reads it as a
// refusal, not as a copy that may have run, and settledGraphQLWriteOutcome as refused.
func TestGraphQLWrite_ACodedRefusalUnderA5xxIsItsPlainTwin(t *testing.T) {
	rand.InitRandomSeed()
	const refusedBcs = `{"data":null,"errors":[{"message":"Invalid BCS-encoded TransactionData: unexpected end of input","path":["executeTransaction"],"extensions":{"code":"BAD_USER_INPUT"}}]}`
	for _, status := range []int{http.StatusInternalServerError, http.StatusBadGateway} {
		for _, coding := range []string{"", "br"} {
			t.Run(fmt.Sprintf("%d coding=%q", status, coding), func(t *testing.T) {
				tc := suiWriteOf(t, suiEffectsQuery)
				chainParser := tc.parser(t)
				a := writeUpstream{name: "a-" + t.Name(), status: status, body: refusedBcs, encoding: coding}
				b := writeUpstream{name: "b-" + t.Name(), status: status, body: refusedBcs, encoding: coding}
				_, server := newTwoPrimaryWriteServer(t, tc, chainParser, [2]writeUpstream{a, b})

				result, _ := sendWrite(t, tc, chainParser, server)
				require.NotNil(t, result)
				require.Equal(t, writeOutcomeRejected, writeOutcomeHeader(t, result), "every copy refused it")
				require.Equal(t, status, result.StatusCode)
				served := result.Reply.GetData()
				if cf := result.GetClientFacing(); cf != nil {
					// The coded copies failed on their status: the reply is the status error's.
					served = cf.UpstreamBody
				}
				require.JSONEq(t, refusedBcs, string(served), "the node's refusal")
			})
		}
	}
}

// countedUpstreamInCoding answers every request with status and body, sent in coding when one is
// given, and counts the requests in arrivals.
func countedUpstreamInCoding(t *testing.T, status int, body, coding string, arrivals *atomic.Int32) string {
	t.Helper()
	sent := []byte(body)
	if coding == "br" {
		sent = fasthttp.AppendBrotliBytes(nil, sent)
	}
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		_, _ = io.Copy(io.Discard, r.Body)
		arrivals.Add(1)
		w.Header().Set("Content-Type", "application/json")
		if coding != "" {
			w.Header().Set("Content-Encoding", coding)
		}
		w.WriteHeader(status)
		_, _ = w.Write(sent)
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// malformedHashRowSection is an errors section whose REST read row reads a 404 that says "Invalid or
// malformed" as the caller's mistake.
const malformedHashRowSection = `{"schema_version": 1,
	"shapes": [{"id": "blockfrost.error", "interface": "rest", "code": "/status_code", "message": "/message",
		"source": "https://github.com/blockfrost/openapi/tree/v0.1.93/src/responses/errors"}],
	"rows": [{"id": "test.malformed_hash", "interface": "rest", "scope": "read", "status": 404, "code": 404,
		"contains": "Invalid or malformed", "error": "USER_INVALID_PARAMS", "source": "test"}]}`

// A 4xx other than a 429, and a 501, which the relay does not fail on by its status, is read as it
// came on every interface, as before MAG-6466: its reading decides whether the reply is served as the
// node's own (routersession.ReadDecodedUnder). The node that sends it is the only primary, so it is
// asked first, and a healthy node is the backup. In no coding the answer is the caller's mistake and
// the primary's answer is served; in br it is read as it came, which no row reads as the caller's
// mistake, so the client gets the healthy node's answer.
func TestA4xxInACodingBesideAHealthyNode_TheHealthyNodeAnswers(t *testing.T) {
	rand.InitRandomSeed()
	ifaces := map[string]failedReplyInterface{}
	for _, iface := range failedReplyInterfaces() {
		ifaces[iface.name] = iface
	}
	// REST reads a bare 4xx by its status (a 400 is the caller's mistake, a 404 is asked of another
	// provider), so its case is a 404 a chain row reads by its body, with the rows acting on reads.
	rest := failedReplyInterface{
		name: "rest", chainID: "CARDANO", apiInterface: spectypes.APIInterfaceRest, parser: cardanoRESTParser,
		method: http.MethodGet, path: "/blocks/100", restShape: true,
	}
	restRows := func(t *testing.T) {
		var section spectypes.ErrorsSection
		require.NoError(t, json.Unmarshal([]byte(malformedHashRowSection), &section))
		policy := common.NewChainErrorPolicy("CARDANO", &section, true)
		require.NotNil(t, policy)
		common.RegisterChainErrorPolicy("CARDANO", policy)
		t.Cleanup(func() { common.RegisterChainErrorPolicy("CARDANO", nil) })
		withStage(t, common.SpecRowsStageReads)
	}
	const graphQLMistake = `{"data":null,"errors":[{"message":"Unknown field","extensions":{"code":"GRAPHQL_VALIDATION_FAILED"}}]}`
	const graphQLAnswer = `{"data":{"chainIdentifier":"35834a8a"}}`
	for _, tc := range []struct {
		name    string
		iface   failedReplyInterface
		rows    func(t *testing.T)
		status  int
		body    string
		healthy string
	}{
		{
			name: "jsonrpc 400", iface: ifaces["jsonrpc"], status: http.StatusBadRequest,
			body:    `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"invalid argument 0: hex string without 0x prefix"}}`,
			healthy: `{"jsonrpc":"2.0","id":77,"result":"0x10"}`,
		},
		{
			name: "tendermintrpc 400", iface: ifaces["tendermintrpc"], status: http.StatusBadRequest,
			body:    `{"jsonrpc":"2.0","id":77,"error":{"code":-32602,"message":"Invalid params","data":"error converting json params to arguments"}}`,
			healthy: `{"jsonrpc":"2.0","id":77,"result":{"sync_info":{"latest_block_height":"16"}}}`,
		},
		{
			name: "rest 404", iface: rest, rows: restRows, status: http.StatusNotFound,
			body:    `{"error":"Not Found","message":"Invalid or malformed block hash.","status_code":404}`,
			healthy: `{"hash":"abc","height":100}`,
		},
		{name: "graphql 400", iface: ifaces["graphql"], status: http.StatusBadRequest, body: graphQLMistake, healthy: graphQLAnswer},
		{name: "graphql 501", iface: ifaces["graphql"], status: http.StatusNotImplemented, body: graphQLMistake, healthy: graphQLAnswer},
	} {
		for _, coding := range []string{"", "br"} {
			t.Run(fmt.Sprintf("%s coding=%q", tc.name, coding), func(t *testing.T) {
				if tc.rows != nil {
					tc.rows(t)
				}
				withFreshRelayHoldoff(t)
				var primaryAsked, backupAsked atomic.Int32
				primary := countedUpstreamInCoding(t, tc.status, tc.body, coding, &primaryAsked)
				backup := countedUpstreamInCoding(t, http.StatusOK, tc.healthy, "", &backupAsked)
				send, _ := startFailedReplyRouterWithTiers(t, tc.iface, []string{primary}, []string{backup})

				read := send()
				require.EqualValues(t, 1, primaryAsked.Load(), "the primary is asked first")
				if coding == "" {
					require.Equal(t, tc.status, read.status, "the primary's answer is served")
					require.Zero(t, backupAsked.Load(), "the backup is not asked")
					return
				}
				require.Equal(t, http.StatusOK, read.status, read.body)
				require.JSONEq(t, tc.healthy, read.body, "the client gets the healthy node's answer")
				require.EqualValues(t, 1, backupAsked.Load(), "the backup is asked")
			})
		}
	}
}
