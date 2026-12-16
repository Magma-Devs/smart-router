package rpcsmartrouter

import (
	"bytes"
	"fmt"
	"io"
	"net/http"
	"strings"
	"sync"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
	"github.com/valyala/fasthttp"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// Every HTTP listener decodes a request body sent in a content coding once, within the body limit,
// before any route runs (chainlib's decodeRequestBody). End to end on each of the four listener types,
// through a real listener and router to an httptest node: the client's status and reply, and the bytes
// the node received.

// encodedBodyNode is a node that records the body and Content-Encoding of each request it receives,
// and answers each with reply, under the id it was sent (newIDEchoingServer).
type encodedBodyNode struct {
	mu        sync.Mutex
	bodies    []string
	encodings []string
}

func (n *encodedBodyNode) serve(t *testing.T, reply string) string {
	t.Helper()
	node := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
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

// underCallerIDs is each of bodies with the ids of request written back onto it. The router sends a
// JSON-RPC request under an id it assigns (MAG-5279), so the bytes a node received are compared with
// the caller's after that id is put back.
func underCallerIDs(request []byte, bodies []string) []string {
	restored := make([]string, len(bodies))
	for i, body := range bodies {
		restored[i] = string(echoRequestIDs(request, []byte(body)))
	}
	return restored
}

// encodedBodyInterface is a listener under test, a request it relays (prefix, a field of fill bytes,
// suffix), the node's reply, and the listener's refusal of a body over the body limit.
type encodedBodyInterface struct {
	failedReplyInterface
	prefix, suffix string
	fill           string
	reply          string
	tooLargeStatus int
	tooLarge       string
}

// request is the interface's request with padding fill bytes in its field.
func (i encodedBodyInterface) request(padding int) []byte {
	return []byte(i.prefix + strings.Repeat(i.fill, padding) + i.suffix)
}

// encodedBodyInterfaces are the four HTTP listeners. JSON-RPC, Tendermint RPC and REST answer a body
// over the limit with their own 400; the GraphQL listener has no reply of its own for what is refused
// before its routes run, so it gets the framework's 413, as it does for a raw body over the limit.
func encodedBodyInterfaces() []encodedBodyInterface {
	tooLarge := fmt.Sprintf("The request body is larger than the %d bytes the router accepts.", fiber.DefaultBodyLimit)
	byName := map[string]encodedBodyInterface{
		"jsonrpc": {
			prefix: `{"jsonrpc":"2.0","id":77,"method":"eth_call","params":[{"to":"0x0000000000000000000000000000000000000000","data":"0x`,
			suffix: `"},"latest"]}`, fill: "0", reply: `{"jsonrpc":"2.0","id":77,"result":"0x"}`,
			tooLargeStatus: http.StatusBadRequest, tooLarge: tooLarge,
		},
		"rest": {
			prefix: `{"tx_bytes":"`, suffix: `"}`, fill: "A",
			reply:          `{"gas_info":{"gas_wanted":"0","gas_used":"0"},"result":{"data":"","log":"","events":[]}}`,
			tooLargeStatus: http.StatusBadRequest, tooLarge: tooLarge,
		},
		"tendermintrpc": {
			prefix: `{"jsonrpc":"2.0","id":77,"method":"abci_query","params":{"path":"/a","data":"`,
			suffix: `"}}`, fill: "0", reply: `{"jsonrpc":"2.0","id":77,"result":{"response":{"code":0}}}`,
			tooLargeStatus: http.StatusBadRequest, tooLarge: tooLarge,
		},
		"graphql": {
			prefix: `{"query":"{ chainIdentifier }","variables":{"pad":"`, suffix: `"}}`, fill: "a",
			reply:          `{"data":{"chainIdentifier":"x"}}`,
			tooLargeStatus: http.StatusRequestEntityTooLarge, tooLarge: fiber.ErrRequestEntityTooLarge.Message,
		},
	}
	interfaces := make([]encodedBodyInterface, 0, len(byName))
	for _, iface := range failedReplyInterfaces() {
		encoded, ok := byName[iface.name]
		if !ok {
			continue
		}
		iface.method, iface.path = http.MethodPost, "/"
		if iface.restShape {
			iface.path = "/cosmos/tx/v1beta1/simulate"
		}
		encoded.failedReplyInterface = iface
		interfaces = append(interfaces, encoded)
	}
	return interfaces
}

// encodedBodyRefusal is the sentence of the listener's own refusal in body, after its shape is
// checked: REQUEST_REFUSED in the JSON-RPC error object or the REST envelope; on GraphQL, the
// framework's plain text.
func encodedBodyRefusal(t *testing.T, iface encodedBodyInterface, body string) string {
	t.Helper()
	switch {
	case iface.jsonRpcShape:
		require.Equal(t, "REQUEST_REFUSED", gjson.Get(body, "error.data.router_error").String(), body)
		return gjson.Get(body, "error.message").String()
	case iface.restShape:
		require.Equal(t, "REQUEST_REFUSED", gjson.Get(body, "error.code").String(), body)
		require.Equal(t, "REQUEST_REFUSED", gjson.Get(body, "error.data.router_error").String(), body)
		return gjson.Get(body, "error.message").String()
	default:
		return body
	}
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
			ctx, address, _ := startFailedReplyListener(t, iface.failedReplyInterface, node.serve(t, iface.reply))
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
				require.Equal(t, []string{string(plain)}, underCallerIDs(plain, bodies), "the node gets the decoded body, once")
				require.Equal(t, []string{""}, encodings)
			})

			t.Run("a body that decodes over the body limit", func(t *testing.T) {
				overTheLimit := iface.request(fiber.DefaultBodyLimit + 1 - len(iface.prefix) - len(iface.suffix))
				require.Len(t, overTheLimit, fiber.DefaultBodyLimit+1)
				status, _, body := send(t, gzipped(overTheLimit), "gzip")
				require.Equal(t, iface.tooLargeStatus, status, body)
				require.Equal(t, iface.tooLarge, encodedBodyRefusal(t, iface, body))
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
					require.Equal(t, tc.sentence, encodedBodyRefusal(t, iface, body))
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
