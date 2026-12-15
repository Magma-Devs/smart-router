package rpcsmartrouter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
	"github.com/valyala/fasthttp"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// Every HTTP listener decodes a request body sent in a content coding once, within the body limit,
// before any route runs (chainlib's decodeRequestBody). End to end on each of the four listener types,
// through a real listener and router to an httptest node: the client's status and reply, and the bytes
// the node received. Each listener answers a refusal with fiber's error handler: the refusal's status,
// with its sentence as plain text.

// encodedBodyNode is a node that records the body and Content-Encoding of each request it receives,
// and answers each with reply.
type encodedBodyNode struct {
	mu        sync.Mutex
	bodies    []string
	encodings []string
}

func (n *encodedBodyNode) serve(t *testing.T, reply string) string {
	t.Helper()
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			body = []byte("read error: " + err.Error())
		}
		n.mu.Lock()
		n.bodies = append(n.bodies, string(body))
		n.encodings = append(n.encodings, r.Header.Get(fiber.HeaderContentEncoding))
		n.mu.Unlock()
		w.Header().Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
		_, _ = w.Write([]byte(reply))
	}))
	t.Cleanup(node.Close)
	return node.URL
}

// received returns what the node received since the last call.
func (n *encodedBodyNode) received() (bodies, encodings []string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	bodies, encodings = n.bodies, n.encodings
	n.bodies, n.encodings = nil, nil
	return bodies, encodings
}

// encodedBodyInterface is a listener under test, a request it relays (prefix, a field of fill bytes,
// suffix) and the node's reply.
type encodedBodyInterface struct {
	failedReplyInterface
	prefix, suffix string
	fill           string
	reply          string
}

// request is the interface's request with padding fill bytes in its field.
func (i encodedBodyInterface) request(padding int) []byte {
	return []byte(i.prefix + strings.Repeat(i.fill, padding) + i.suffix)
}

// encodedBodyInterfaces are the four HTTP listeners, each with a POST it relays.
func encodedBodyInterfaces() []encodedBodyInterface {
	byName := map[string]encodedBodyInterface{
		"jsonrpc": {
			prefix: `{"jsonrpc":"2.0","id":77,"method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000000","data":"0x`,
			suffix: `"},"latest"]}`, fill: "0", reply: `{"jsonrpc":"2.0","id":77,"result":"0x"}`,
		},
		"rest": {
			prefix: `{"tx_bytes":"`, suffix: `"}`, fill: "A",
			reply: `{"gas_info":{"gas_wanted":"0","gas_used":"0"},"result":{"data":"","log":"","events":[]}}`,
		},
		"tendermintrpc": {
			prefix: `{"jsonrpc":"2.0","id":77,"method":"abci_query","params":{"path":"/a","data":"`,
			suffix: `"}}`, fill: "0", reply: `{"jsonrpc":"2.0","id":77,"result":{"response":{"code":0}}}`,
		},
		"graphql": {
			prefix: `{"query":"{ chainIdentifier }","variables":{"pad":"`, suffix: `"}}`, fill: "a",
			reply: `{"data":{"chainIdentifier":"x"}}`,
		},
	}
	interfaces := make([]encodedBodyInterface, 0, len(byName))
	for _, iface := range failedReplyInterfaces() {
		encoded, ok := byName[iface.name]
		if !ok {
			continue
		}
		iface.method, iface.path = http.MethodPost, "/"
		if iface.name == "rest" {
			iface.path = "/cosmos/tx/v1beta1/simulate"
		}
		encoded.failedReplyInterface = iface
		interfaces = append(interfaces, encoded)
	}
	return interfaces
}

// startEncodedBodyListener serves iface through a real listener and router whose one provider is
// upstreamURL, and returns the listener's context and address.
func startEncodedBodyListener(t *testing.T, iface failedReplyInterface, upstreamURL string) (context.Context, string) {
	t.Helper()
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)

	parser := iface.parser(t)
	connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstreamURL}, 5, iface.apiInterface)
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	endpoint := &routersession.Endpoint{NetworkAddress: upstreamURL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
	provider := routersession.NewConsumerSessionWithProvider("upstream-1", []*routersession.Endpoint{endpoint}, 100000, 1, 1)
	provider.StaticProvider = true
	sessionManager, rpcEndpoint := createTestSessionManager(iface.chainID, iface.apiInterface)
	rpcEndpoint.NetworkAddress = "127.0.0.1:0"
	rpcEndpoint.HealthCheckPath = common.DEFAULT_HEALTH_PATH
	require.NoError(t, sessionManager.UpdateAllProviders(1, map[uint64]*routersession.ConsumerSessionsWithProvider{0: provider}, nil))
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	server := &RPCSmartRouterServer{
		chainParser: parser, sessionManager: sessionManager, listenEndpoint: rpcEndpoint,
		rpcSmartRouterLogs: logs,
		consistencyConfig:  relaycore.DefaultConsistencyValidationConfig(),
	}
	listener, err := chainlib.NewChainListener(ctx, rpcEndpoint, server, nil, logs, parser, nil, NewNoOpWSSubscriptionManager(iface.chainID, iface.apiInterface))
	require.NoError(t, err)
	go listener.Serve(ctx, common.ConsumerCmdFlags{})
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), 2*time.Second)
		defer shutdownCancel()
		_ = listener.Shutdown(shutdownCtx)
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, 3*time.Second, time.Millisecond)
	return ctx, listener.GetListeningAddress()
}

func gzipped(data []byte) []byte {
	return fasthttp.AppendGzipBytes(nil, data)
}

func TestRequestBodyDecode_EachListenerDecodesOnceWithinTheBodyLimit(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	const (
		codingUnsupported = "The router reads a request body sent in one Content-Encoding: gzip, deflate or br."
		notDecoded        = "The request body could not be decoded as its Content-Encoding says."
	)
	for _, iface := range encodedBodyInterfaces() {
		t.Run(iface.name, func(t *testing.T) {
			node := &encodedBodyNode{}
			ctx, address := startEncodedBodyListener(t, iface.failedReplyInterface, node.serve(t, iface.reply))
			// send sends body under encoding; what the node received before it is dropped, so a case reads
			// only its own request even after an earlier case failed.
			send := func(t *testing.T, body []byte, encoding string) (int, http.Header, string) {
				t.Helper()
				node.received()
				request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+address+iface.path, bytes.NewReader(body))
				require.NoError(t, err)
				request.Header.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSON)
				request.Header.Set(fiber.HeaderContentEncoding, encoding)
				request.Header.Set(common.RELAY_TIMEOUT_HEADER_NAME, "5s")
				response, err := http.DefaultClient.Do(request)
				require.NoError(t, err)
				defer response.Body.Close()
				read, err := io.ReadAll(response.Body)
				require.NoError(t, err)
				return response.StatusCode, response.Header, string(read)
			}
			plain := iface.request(2)

			t.Run("one gzip coding is relayed decoded", func(t *testing.T) {
				status, _, body := send(t, gzipped(plain), "gzip")
				require.Equal(t, http.StatusOK, status, body)
				bodies, encodings := node.received()
				require.Equal(t, []string{string(plain)}, bodies, "the node gets the decoded body, once")
				require.Equal(t, []string{""}, encodings)
			})

			t.Run("a body that decodes over the body limit", func(t *testing.T) {
				overTheLimit := iface.request(fiber.DefaultBodyLimit + 1 - len(iface.prefix) - len(iface.suffix))
				require.Len(t, overTheLimit, fiber.DefaultBodyLimit+1)
				status, _, body := send(t, gzipped(overTheLimit), "gzip")
				require.Equal(t, http.StatusRequestEntityTooLarge, status, body)
				require.Equal(t, fiber.ErrRequestEntityTooLarge.Message, body)
				bodies, _ := node.received()
				require.Empty(t, bodies, "nothing reaches the node")
			})

			for _, tc := range []struct {
				name     string
				body     []byte
				encoding string
				status   int
				sentence string
			}{
				{"stacked codings", gzipped(gzipped(plain)), "gzip, gzip", http.StatusUnsupportedMediaType, codingUnsupported},
				{"a coding the router does not decode", plain, "zstd", http.StatusUnsupportedMediaType, codingUnsupported},
				{"a body that does not decode", plain, "gzip", http.StatusBadRequest, notDecoded},
			} {
				t.Run(tc.name, func(t *testing.T) {
					status, header, body := send(t, tc.body, tc.encoding)
					require.Equal(t, tc.status, status, body)
					require.Equal(t, tc.sentence, body)
					if tc.status == http.StatusUnsupportedMediaType {
						require.Equal(t, "gzip, deflate, br", header.Get(fiber.HeaderAcceptEncoding))
					}
					bodies, _ := node.received()
					require.Empty(t, bodies, "nothing reaches the node")
				})
			}
		})
	}
}
