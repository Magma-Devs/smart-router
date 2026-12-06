package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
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

	// Item 2: a 2xx that is not the node's answer is a provider fault only on a chain that declared
	// plain_text, and not on a method the list names. A read fault counts against a provider only
	// once another provider answered the same request; the read is still retried.
	const page = "<!DOCTYPE html><html><title>Just a moment...</title></html>"
	const answer = `{"block":{"header":{"height":"17"}}}`
	t.Run("an HTML 200 is the answer on a chain that declared no plain_text", func(t *testing.T) {
		read, asked, strikes := ask(t, rest, http.StatusOK, page, "text/html")
		require.EqualValues(t, 1, asked, "the page is the answer, as on main")
		require.Equal(t, []uint64{0, 0}, strikes)
		require.Equal(t, http.StatusOK, read.status)
		require.Equal(t, page, read.body)
	})
	t.Run("a chain that declared plain_text", func(t *testing.T) {
		optIn := func(t *testing.T, methods ...string) {
			t.Helper()
			common.RegisterChainPlainText(rest.chainID, &spectypes.ErrorsSection{SchemaVersion: 1, PlainText: append([]string{}, methods...)}, true)
			t.Cleanup(func() { common.RegisterChainPlainText(rest.chainID, nil, false) })
		}
		t.Run("an HTML 200 from every provider asks each and strikes none", func(t *testing.T) {
			optIn(t)
			read, asked, strikes := ask(t, rest, http.StatusOK, page, "text/html")
			require.EqualValues(t, 2, asked, "the page is not an answer: the other provider is asked")
			require.Equal(t, []uint64{0, 0}, strikes, "no provider answered the request")
			require.Equal(t, page, read.body, "a provider's reply goes back")
			require.Empty(t, read.nodeError, "a page is not the node's answer")
		})
		t.Run("an HTML 200 beside another provider's answer strikes the provider that sent it", func(t *testing.T) {
			optIn(t)
			withBackup := rest
			withBackup.backups = 1
			var pageArrivals, answerArrivals atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, withBackup,
				restReadUpstream(t, http.StatusOK, page, "text/html", &pageArrivals),
				restReadUpstream(t, http.StatusOK, answer, "application/json", &answerArrivals))
			read := send()
			require.EqualValues(t, 1, pageArrivals.Load())
			require.EqualValues(t, 1, answerArrivals.Load())
			require.Equal(t, http.StatusOK, read.status)
			require.JSONEq(t, answer, read.body, "the client gets the answer")
			require.Equal(t, []uint64{1, 0}, blamed(endpoints), "the provider that sent the page is struck once")
		})
		t.Run("a method the list names keeps an HTML 200 as its answer", func(t *testing.T) {
			optIn(t, "GET /cosmos/base/tendermint/v1beta1/blocks/{height}")
			read, asked, strikes := ask(t, rest, http.StatusOK, page, "text/html")
			require.EqualValues(t, 1, asked)
			require.Equal(t, []uint64{0, 0}, strikes)
			require.Equal(t, page, read.body)
		})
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

	// Item 8: a redirect is never followed, and nothing of it reaches the client: when every provider
	// redirects, the client gets the router's own 502. The fault counts against a provider only once
	// another provider answered the same request. Main followed it, the url's headers with it.
	t.Run("a redirect", func(t *testing.T) {
		var targetHits atomic.Int32
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
			_, _ = w.Write([]byte(`{"elsewhere":true}`))
		}))
		t.Cleanup(target.Close)
		redirecting := func(arrivals *atomic.Int32) string {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrivals.Add(1)
				http.Redirect(w, r, target.URL+r.URL.Path, http.StatusFound)
			}))
			t.Cleanup(upstream.Close)
			return upstream.URL
		}

		t.Run("from every provider is the router's 502 and strikes none", func(t *testing.T) {
			var arrivals atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, rest, redirecting(&arrivals), redirecting(&arrivals))
			read := send()
			require.Zero(t, targetHits.Load(), "the place a redirect points to is never asked")
			require.EqualValues(t, 2, arrivals.Load(), "the other provider is asked")
			require.Equal(t, []uint64{0, 0}, blamed(endpoints), "no provider answered the request")
			require.Equal(t, http.StatusBadGateway, read.status)
			require.Equal(t, "no answer from upstream: the url answered with a redirect, which the router does not follow",
				routerErrorMessage(t, rest, read.body))
			require.Empty(t, read.header.Get("Location"))
			require.NotContains(t, read.body, strings.TrimPrefix(target.URL, "http://"), "nothing the redirect pointed to reaches the client")
			require.Empty(t, read.nodeError)
		})
		t.Run("beside another provider's answer strikes the provider that sent it", func(t *testing.T) {
			withBackup := rest
			withBackup.backups = 1
			var redirects, answers atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, withBackup,
				redirecting(&redirects), restReadUpstream(t, http.StatusOK, answer, "application/json", &answers))
			read := send()
			require.EqualValues(t, 1, redirects.Load())
			require.EqualValues(t, 1, answers.Load())
			require.Zero(t, targetHits.Load())
			require.Equal(t, http.StatusOK, read.status)
			require.JSONEq(t, answer, read.body)
			require.Equal(t, []uint64{1, 0}, blamed(endpoints), "the provider that redirected is struck once")
		})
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
			{"a 429 JSON error", http.StatusTooManyRequests, `{"message":"slow down"}`, "application/json", ""},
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
