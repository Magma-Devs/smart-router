package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// countedUpstream answers every request with status and body, and counts the requests in arrivals.
func countedUpstream(t *testing.T, status int, body string, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrivals.Add(1)
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// A JSON-RPC or Tendermint RPC reply followed by other bytes is not the node's answer (MAG-5819).
// Under a 4xx the sender's validity pass does not run, so the scanner's verdict is the only one the
// body gets. A result with a tail is asked of as many upstreams as a web page under the same
// status, where a result alone ends the request at the first one. An error with a tail goes back
// without router-identified-node-error, which a JSON-RPC error alone carries. The client reads the
// upstream's status and bytes as they are in every 4xx and 5xx case. Under a 2xx and a 5xx the
// rows pin what this change leaves alone: a 2xx with a tail is refused by the sender's json.Valid
// as a web page is, and a 5xx fails the attempt on its status before the body is read. Driven
// through a real listener and router with two upstreams that answer alike.
func TestReplyFollowedByOtherBytes_IsNotTheNodesAnswer_MAG5819(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	// Three windows: a copy after the first goes out only with its whole attempt window inside what
	// is left of the budget (MAG-6428), so the budget leaves the next upstream's copy a window to spare.
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 3 * failedReplyRelayTimeout
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	const result = `{"jsonrpc":"2.0","id":77,"result":"0x10"}`
	const nodeError = `{"jsonrpc":"2.0","id":77,"error":{"code":-32601,"message":"the method does not exist"}}`
	const page = "<html><body>appended by a proxy</body></html>"

	for _, iface := range failedReplyInterfaces() {
		if !iface.jsonRpcShape {
			continue
		}
		t.Run(iface.name, func(t *testing.T) {
			// ask sends the interface's request to two upstreams that answer status and body, and
			// returns what the client read and how many upstreams were asked.
			ask := func(t *testing.T, status int, body string) (failedReplyClientRead, int32) {
				t.Helper()
				var arrivals atomic.Int32
				read := startFailedReplyRouter(t, iface,
					countedUpstream(t, status, body, &arrivals), countedUpstream(t, status, body, &arrivals))()
				return read, arrivals.Load()
			}
			// answer is ask for a reply the client reads as the upstream sent it.
			answer := func(t *testing.T, status int, body string) (failedReplyClientRead, int32) {
				t.Helper()
				read, asked := ask(t, status, body)
				require.Equal(t, status, read.status, "the upstream's status goes back as is")
				require.Equal(t, body, read.body, "the upstream's bytes go back as they are")
				return read, asked
			}

			t.Run("404 result followed by a page", func(t *testing.T) {
				_, pageAsked := answer(t, http.StatusNotFound, page)
				_, aloneAsked := answer(t, http.StatusNotFound, result)
				require.Equal(t, int32(1), aloneAsked, "a result alone is the answer: the first upstream ends the request")
				require.Greater(t, pageAsked, int32(1), "a web page is not an answer: the next upstream is asked")

				read, asked := answer(t, http.StatusNotFound, result+page)
				require.Equal(t, pageAsked, asked, "a result followed by a page is asked of as many upstreams as the page alone")
				require.Empty(t, read.nodeError)
			})
			t.Run("404 result followed by a newline", func(t *testing.T) {
				read, asked := answer(t, http.StatusNotFound, result+"\n")
				require.Equal(t, int32(1), asked, "whitespace after a reply is part of no value")
				require.Empty(t, read.nodeError)
			})
			// Under a 400 every body is asked of both upstreams, so the header is all the tail changes. (Not a
			// 403: a vendor's refusal never carries the header, whatever its body; MAG-5248 round 3.)
			t.Run("400 node error followed by a page", func(t *testing.T) {
				alone, aloneAsked := answer(t, http.StatusBadRequest, nodeError)
				require.Equal(t, "true", alone.nodeError, "a JSON-RPC error alone is the node's answer")
				require.Equal(t, int32(2), aloneAsked, "a 400 is asked of the next upstream")

				read, asked := answer(t, http.StatusBadRequest, nodeError+page)
				require.Empty(t, read.nodeError, "an error followed by a page is not a JSON-RPC reply")
				require.Equal(t, int32(2), asked, "the tail changes the header only, not how many upstreams are asked")
			})
			t.Run("400 node error followed by a newline", func(t *testing.T) {
				read, asked := answer(t, http.StatusBadRequest, nodeError+"\r\n")
				require.Equal(t, "true", read.nodeError, "whitespace after a reply is part of no value")
				require.Equal(t, int32(2), asked, "a 400 is asked of the next upstream")
			})
			// Under a 2xx the sender's json.Valid refuses a body with a tail before the scan reads it:
			// it is not the answer, as a web page alone is not, and the client gets the router's own
			// error, not the upstream's bytes.
			t.Run("200 result followed by a page", func(t *testing.T) {
				pageRead, pageAsked := ask(t, http.StatusOK, page)
				require.Equal(t, int32(2), pageAsked, "a web page is not an answer: the next upstream is asked")

				read, asked := ask(t, http.StatusOK, result+page)
				require.Equal(t, pageAsked, asked, "a result followed by a page is asked of as many upstreams as the page alone")
				require.Equal(t, pageRead.status, read.status, "the client gets what it gets for the page alone")
				require.NotEqual(t, result+page, read.body, "the body with a tail is not handed on as the answer")
				require.Empty(t, read.nodeError)
			})
			// Under a 5xx the attempt fails on its status before the body is read: every body is asked
			// of both upstreams, goes back as it is, and carries no node-error header, tail or not.
			t.Run("500 node error followed by a page", func(t *testing.T) {
				for _, body := range []string{nodeError, nodeError + page, result + page} {
					read, asked := answer(t, http.StatusInternalServerError, body)
					require.Equal(t, int32(2), asked, "a 500 is asked of the next upstream, body %q", body)
					require.Empty(t, read.nodeError, "body %q", body)
				}
			})
		})
	}
}
