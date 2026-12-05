package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// restReadUpstream answers every request with status, body and contentType, and counts the requests
// in arrivals.
func restReadUpstream(t *testing.T, status int, body, contentType string, arrivals *atomic.Int32) string {
	t.Helper()
	upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		arrivals.Add(1)
		if contentType != "" {
			w.Header().Set("Content-Type", contentType)
		}
		w.WriteHeader(status)
		_, _ = w.Write([]byte(body))
	}))
	t.Cleanup(upstream.Close)
	return upstream.URL
}

// blamed is how many times the relay path marked each endpoint unhealthy. Read after the request: the
// relay that wrote it is over.
func blamed(endpoints []*routersession.Endpoint) []uint64 {
	counts := make([]uint64, 0, len(endpoints))
	for _, endpoint := range endpoints {
		counts = append(counts, endpoint.ConnectionRefusals)
	}
	return counts
}

// A provider's reply to a REST read is read in rulebook Part V's order of checks (MAG-5254). Each case
// sends one read to two upstreams that answer alike, and counts the upstreams asked and the strikes
// against them: a reply that is not an answer from this provider asks the other one, and only a
// provider fault strikes the endpoint. Driven through a real listener and router.
func TestRESTRead_ProviderRepliesReadByTheChaptersOrder_MAG5254(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	rest := failedReplyInterfaces()[1]
	require.Equal(t, "rest", rest.name)
	unlisted := rest
	unlisted.path = "/no/such/route/17"

	// ask sends iface's request to two upstreams that answer alike, and returns what the client read,
	// how many upstreams were asked, and the strikes against each.
	ask := func(t *testing.T, iface failedReplyInterface, status int, body, contentType string) (failedReplyClientRead, int32, []uint64) {
		t.Helper()
		var arrivals atomic.Int32
		send, endpoints := startFailedReplyRouterWithEndpoints(t, iface,
			restReadUpstream(t, status, body, contentType, &arrivals), restReadUpstream(t, status, body, contentType, &arrivals))
		read := send()
		return read, arrivals.Load(), blamed(endpoints)
	}

	// Item 2: a 2xx that is not the node's answer, here a CDN's page, is a provider fault. Main served
	// the first page as the answer and asked no one else.
	t.Run("an HTML 200 asks the next provider and strikes the endpoint", func(t *testing.T) {
		const page = "<!DOCTYPE html><html><title>Just a moment...</title></html>"
		read, asked, strikes := ask(t, rest, http.StatusOK, page, "text/html")
		require.EqualValues(t, 2, asked, "the page is not an answer: the other provider is asked")
		require.Equal(t, []uint64{1, 1}, strikes, "each page is the provider's fault")
		require.Equal(t, page, read.body, "when every provider answers so, a provider's reply goes back")
		require.Empty(t, read.nodeError, "a page is not the node's answer")
	})

	// Item 1: any valid JSON value is an answer, a bare string included.
	t.Run("a bare JSON string under a 200 is the answer", func(t *testing.T) {
		read, asked, strikes := ask(t, rest, http.StatusOK, `"17"`, "application/json")
		require.EqualValues(t, 1, asked)
		require.Equal(t, []uint64{0, 0}, strikes)
		require.Equal(t, http.StatusOK, read.status)
		require.Equal(t, `"17"`, read.body)
	})

	// Item 4: a bare 409 cannot be served here. Main read every 409 as "transaction already known",
	// not retried.
	t.Run("a bare 409 asks the next provider without blame", func(t *testing.T) {
		read, asked, strikes := ask(t, rest, http.StatusConflict, `{"code":10,"message":"conflict"}`, "application/json")
		require.EqualValues(t, 2, asked)
		require.Equal(t, []uint64{0, 0}, strikes)
		require.Equal(t, http.StatusConflict, read.status, "the node's reply goes back as it came")
	})

	// Item 6: another bare 4xx cannot be served here either.
	t.Run("a 418 asks the next provider without blame", func(t *testing.T) {
		_, asked, strikes := ask(t, rest, http.StatusTeapot, `{"message":"teapot"}`, "application/json")
		require.EqualValues(t, 2, asked)
		require.Equal(t, []uint64{0, 0}, strikes)
	})

	// Item 8: a redirect is never followed. Main followed it, the url's headers with it, and served
	// whatever the place it pointed to answered.
	t.Run("a redirect is not followed: the next provider is asked and the endpoint struck", func(t *testing.T) {
		var targetHits, arrivals atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
			_, _ = w.Write([]byte(`{"elsewhere":true}`))
		}))
		t.Cleanup(target.Close)
		redirecting := func() string {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrivals.Add(1)
				http.Redirect(w, r, target.URL+r.URL.Path, http.StatusFound)
			}))
			t.Cleanup(upstream.Close)
			return upstream.URL
		}
		send, endpoints := startFailedReplyRouterWithEndpoints(t, rest, redirecting(), redirecting())
		read := send()
		require.Zero(t, targetHits.Load(), "the place a redirect points to is never asked")
		require.EqualValues(t, 2, arrivals.Load(), "the other provider is asked")
		require.Equal(t, []uint64{1, 1}, blamed(endpoints), "a url that redirects does not serve the interface as configured")
		require.Empty(t, read.header.Get("Location"), "the provider's redirect target never reaches the client")
	})

	// Item 5: on a path the spec does not list, a 404, 405 or 501 ends the request after the first
	// provider, and a 401, 402 or 403 asks another. Main asked a second provider on a 404 and ended
	// on a 403.
	t.Run("an unlisted path", func(t *testing.T) {
		for _, status := range []int{http.StatusNotFound, http.StatusMethodNotAllowed, http.StatusNotImplemented} {
			_, asked, _ := ask(t, unlisted, status, `{"message":"no route"}`, "application/json")
			require.EqualValues(t, 1, asked, "HTTP %d: the node does not serve the path; the first refusal is the answer", status)
		}
		for _, status := range []int{http.StatusUnauthorized, http.StatusPaymentRequired, http.StatusForbidden} {
			_, asked, strikes := ask(t, unlisted, status, `{"message":"method not allowed"}`, "application/json")
			require.EqualValues(t, 2, asked, "HTTP %d: the provider refuses the router; another may serve the path", status)
			require.Equal(t, []uint64{0, 0}, strikes, "HTTP %d", status)
		}
	})
	t.Run("a listed path's 404 still asks the next provider", func(t *testing.T) {
		_, asked, strikes := ask(t, rest, http.StatusNotFound, `{"code":5,"message":"not found"}`, "application/json")
		require.EqualValues(t, 2, asked)
		require.Equal(t, []uint64{0, 0}, strikes)
	})

	// Item 10: router-identified-node-error only on the node's JSON error document, never on a 401,
	// 402 or 403, and never on a page, text or an empty body.
	t.Run("the node-error header", func(t *testing.T) {
		for _, tc := range []struct {
			name        string
			status      int
			body        string
			contentType string
			header      string
		}{
			{"a 400 JSON error", http.StatusBadRequest, `{"code":3,"message":"invalid height"}`, "application/json", "true"},
			{"a 400 JSON array error", http.StatusBadRequest, `[{"kind":"permanent","id":"invalid"}]`, "application/json", "true"},
			{"a 400 plain text", http.StatusBadRequest, "invalid height", "text/plain", ""},
			{"a 400 empty body", http.StatusBadRequest, "", "", ""},
			{"a 404 HTML page", http.StatusNotFound, "<html><body>404</body></html>", "text/html", ""},
			{"a 403 JSON error", http.StatusForbidden, `{"message":"invalid api key"}`, "application/json", ""},
			{"a 401 JSON error", http.StatusUnauthorized, `{"message":"unauthorized"}`, "application/json", ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				read, _, _ := ask(t, rest, tc.status, tc.body, tc.contentType)
				require.Equal(t, tc.status, read.status, "the reply goes back as it came")
				require.Equal(t, tc.body, read.body)
				require.Equal(t, tc.header, read.nodeError)
			})
		}
	})
}
