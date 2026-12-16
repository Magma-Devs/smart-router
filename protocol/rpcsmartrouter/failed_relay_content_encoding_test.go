package rpcsmartrouter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/valyala/fasthttp"
)

// encodedNodeAnswer is a node's failed answer: its body as it is sent, and the lines of the
// Content-Encoding it is sent in.
type encodedNodeAnswer struct {
	body    []byte
	codings []string
}

// TestJSONRPCListener_AnEncodedFailedAnswerGoesBackInItsCodingOrDecoded sends a read through the
// real JSON-RPC listener, the router and the direct sender to a node that answers 503 in a content
// coding though it was asked for identity, as in MAG-6466. Over HTTP the client gets the node's
// bytes in the node's coding when nothing in them is masked, and the body decoded and masked,
// without the coding, when a secret is. A WebSocket frame has no header to name a coding, so it
// carries the body decoded. A body in a coding the router cannot decode cannot be masked: neither
// transport forwards it, and the client gets the router's NO_PROVIDER_ANSWER.
func TestJSONRPCListener_AnEncodedFailedAnswerGoesBackInItsCodingOrDecoded(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed() // ListenToMessages draws message seeds from it
	}
	const (
		syncing = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"node is syncing"}}`
		// leaking repeats the url the node was called on, key and all (MAG-4863).
		leaking = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"rejected by https://node.example/v2/0123456789abcdef0123456789abcdef"}}`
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
		w.WriteHeader(http.StatusServiceUnavailable)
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
		// masked is set when a secret was masked: the HTTP reply goes out decoded, without the coding.
		masked bool
	}{
		{name: "br, nothing masked", answer: encodedNodeAnswer{brotli([]byte(syncing)), []string{"br"}}, decoded: syncing},
		{name: "gzip then br, nothing masked", answer: encodedNodeAnswer{brotli(gzipped([]byte(syncing))), []string{"gzip, br"}}, decoded: syncing},
		// Two lines are one list: the client is told both codings, in their order.
		{name: "gzip then br on two lines, nothing masked", answer: encodedNodeAnswer{brotli(gzipped([]byte(syncing))), []string{"gzip", "br"}}, decoded: syncing},
		{name: "br, a secret masked", answer: encodedNodeAnswer{brotli([]byte(leaking)), []string{"br"}}, decoded: utils.RedactSecrets(leaking), masked: true},
		{name: "a coding the router cannot decode", answer: encodedNodeAnswer{[]byte("\x1f\x9d\x90\x7b\x00"), []string{"compress"}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			mu.Lock()
			answer = tc.answer
			mu.Unlock()

			t.Run("HTTP", func(t *testing.T) {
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
				switch {
				case tc.decoded == "":
					require.Equal(t, http.StatusBadGateway, response.StatusCode, "body: %q", body)
					require.Equal(t, "NO_PROVIDER_ANSWER", gjson.GetBytes(body, "error.data.router_error").String(), "body: %q", body)
					require.Empty(t, response.Header.Values("Content-Encoding"))
				case tc.masked:
					require.Equal(t, http.StatusServiceUnavailable, response.StatusCode, "body: %q", body)
					require.Equal(t, tc.decoded, string(body), "the body goes back decoded and masked")
					require.NotContains(t, string(body), "0123456789abcdef0123456789abcdef")
					require.Empty(t, response.Header.Values("Content-Encoding"), "a masked body is not in the node's coding")
					require.Equal(t, []string{"application/json"}, response.Header.Values("Content-Type"))
				default:
					require.Equal(t, http.StatusServiceUnavailable, response.StatusCode, "body: %q", body)
					require.Equal(t, tc.answer.body, body, "the body goes back as the node sent it")
					require.Equal(t, []string{strings.Join(tc.answer.codings, ", ")}, response.Header.Values("Content-Encoding"))
					require.Equal(t, []string{"application/json"}, response.Header.Values("Content-Type"))
				}
			})

			t.Run("WebSocket", func(t *testing.T) {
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
