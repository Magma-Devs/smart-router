package rpcsmartrouter

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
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

// blamed is how many times the relay path marked each endpoint unhealthy. It reads each count under
// the endpoint's lock: a request that ended on its budget can leave an attempt that still strikes its
// endpoint after the client has the reply.
func blamed(endpoints []*routersession.Endpoint) []uint64 {
	counts := make([]uint64, 0, len(endpoints))
	for _, endpoint := range endpoints {
		counts = append(counts, endpoint.ConnectionRefusalCount())
	}
	return counts
}

// A provider's reply to a REST read is read in rulebook Part V's order of checks (MAG-5254). Each case
// sends one read to two upstreams that answer alike, and counts the upstreams asked and the strikes
// against them: a reply that is not an answer from this provider asks the other one, and only a
// provider fault strikes the endpoint. A strike for a JSON error body is held until another provider
// answers the same read (MAG-5867), so the rows that blame no endpoint for one also run beside a
// provider that answers, where a held strike would count. Driven through a real listener and router.
func TestRESTRead_ProviderRepliesReadByTheChaptersOrder_MAG5254(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	// Each attempt's window is the router-relay-timeout every request here asks for
	// (failedReplyRelayTimeout, 300 ms), and the request's budget is DefaultTimeout. The budget leaves
	// the backup its whole window after the first attempt's runs out. Under the race detector a loopback
	// upstream has taken 432 ms to reply; with a budget of one window, the request then ended just as
	// the backup was asked, and the backup never answered.
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 2 * time.Second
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
	// askBeside sends iface's request to one upstream that answers alike and, as a backup, one that
	// answers the read, and returns what the client read, how many times each was asked, and the
	// strikes against each.
	askBeside := func(t *testing.T, iface failedReplyInterface, status int, body, contentType string) (failedReplyClientRead, int32, int32, []uint64) {
		t.Helper()
		var arrivals, answered atomic.Int32
		send, endpoints := startFailedReplyRouterWithTiers(t, iface,
			[]string{restReadUpstream(t, status, body, contentType, &arrivals)},
			[]string{restReadUpstream(t, http.StatusOK, `{"block":{"header":{"height":"17"}}}`, "application/json", &answered)})
		read := send()
		return read, arrivals.Load(), answered.Load(), blamed(endpoints)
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
			require.Equal(t, http.StatusOK, read.status, "a provider's reply goes back with its status")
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

	// Item 6: another bare 4xx cannot be served here either. Its score is pinned by
	// TestRESTRead_ABare4xxIsNotScored_MAG5254.
	t.Run("a 418 asks the next provider without blame", func(t *testing.T) {
		_, asked, strikes := ask(t, rest, http.StatusTeapot, `{"message":"teapot"}`, "application/json")
		require.EqualValues(t, 2, asked)
		require.Equal(t, []uint64{0, 0}, strikes)
	})

	// Item 8: a read follows a redirect to the configured url's own site only (Avi, 2026-12-06): the
	// same hostname or a subdomain of it, the port ignored. A redirect anywhere else is not followed,
	// and nothing of it reaches the client: when every provider redirects so, the client gets the
	// router's own 502. A read fault counts against a provider only once another provider answered the
	// same request. Main followed any redirect, the url's headers with it.
	t.Run("a redirect", func(t *testing.T) {
		// target answers every request; onSite and offSite name it by the upstreams' own hostname and
		// by another one.
		var targetHits atomic.Int32
		var targetMu sync.Mutex
		var targetMethod, targetBody string
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			targetMu.Lock()
			targetMethod, targetBody = r.Method, string(body)
			targetMu.Unlock()
			targetHits.Add(1)
			_, _ = w.Write([]byte(answer))
		}))
		targetRequest := func() (string, string) {
			targetMu.Lock()
			defer targetMu.Unlock()
			return targetMethod, targetBody
		}
		t.Cleanup(target.Close)
		onSite := target.URL
		offSite := strings.Replace(target.URL, "127.0.0.1", "localhost", 1)
		redirecting := func(to string, status int, arrivals *atomic.Int32) string {
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				arrivals.Add(1)
				http.Redirect(w, r, to+r.URL.Path, status)
			}))
			t.Cleanup(upstream.Close)
			return upstream.URL
		}
		reset := func() {
			targetHits.Store(0)
			targetMu.Lock()
			targetMethod, targetBody = "", ""
			targetMu.Unlock()
		}

		t.Run("to the url's own host is followed, and the answer is served", func(t *testing.T) {
			reset()
			var arrivals atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, rest, redirecting(onSite, http.StatusFound, &arrivals), redirecting(onSite, http.StatusFound, &arrivals))
			read := send()
			require.EqualValues(t, 1, arrivals.Load(), "one provider asked")
			require.EqualValues(t, 1, targetHits.Load(), "the redirect is followed")
			require.Equal(t, http.StatusOK, read.status)
			require.JSONEq(t, answer, read.body)
			require.Equal(t, []uint64{0, 0}, blamed(endpoints))
		})
		t.Run("to another site from every provider is the router's 502 and strikes none", func(t *testing.T) {
			reset()
			var arrivals atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, rest, redirecting(offSite, http.StatusFound, &arrivals), redirecting(offSite, http.StatusFound, &arrivals))
			read := send()
			require.Zero(t, targetHits.Load(), "the place a redirect points to is never asked")
			require.EqualValues(t, 2, arrivals.Load(), "the other provider is asked")
			require.Equal(t, []uint64{0, 0}, blamed(endpoints), "no provider answered the request")
			require.Equal(t, http.StatusBadGateway, read.status)
			require.Equal(t, "No provider answered this request.",
				routerErrorMessage(t, rest, read.body))
			require.Empty(t, read.header.Get("Location"))
			require.NotContains(t, read.body, strings.TrimPrefix(offSite, "http://"), "nothing the redirect pointed to reaches the client")
			require.Empty(t, read.nodeError)
		})
		t.Run("to another site beside another provider's answer strikes the provider that sent it", func(t *testing.T) {
			reset()
			withBackup := rest
			withBackup.backups = 1
			var redirects, answers atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, withBackup,
				redirecting(offSite, http.StatusFound, &redirects), restReadUpstream(t, http.StatusOK, answer, "application/json", &answers))
			read := send()
			require.EqualValues(t, 1, redirects.Load())
			require.EqualValues(t, 1, answers.Load())
			require.Zero(t, targetHits.Load())
			require.Equal(t, http.StatusOK, read.status)
			require.JSONEq(t, answer, read.body)
			require.Equal(t, []uint64{1, 0}, blamed(endpoints), "the provider that redirected is struck once")
		})

		// A read the spec does not mark stateful but sends with a body (POST; java-tron's HTTP API reads
		// so) follows a 307 or 308 to its own host, which Go sends again with its method and body. A 302
		// would turn it into a GET without its body: it is followed nowhere (Avi, 2026-12-06: a read
		// follows its own site's redirects).
		post := rest
		post.method, post.path, post.body = http.MethodPost, "/cosmos/tx/v1beta1/simulate", `{"tx_bytes":"CpIBCo8B"}`
		t.Run("a POST read's 307 to the url's own host is followed, its body sent again", func(t *testing.T) {
			reset()
			var arrivals atomic.Int32
			read := startFailedReplyRouter(t, post, redirecting(onSite, http.StatusTemporaryRedirect, &arrivals), redirecting(onSite, http.StatusTemporaryRedirect, &arrivals))()
			require.EqualValues(t, 1, arrivals.Load(), "one provider asked")
			require.EqualValues(t, 1, targetHits.Load(), "the redirect is followed")
			method, body := targetRequest()
			require.Equal(t, http.MethodPost, method)
			require.JSONEq(t, post.body, body, "the hop carries the read's body")
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.JSONEq(t, answer, read.body)
		})
		t.Run("a POST read's 302 is followed nowhere and is no answer", func(t *testing.T) {
			reset()
			var arrivals atomic.Int32
			send, endpoints := startFailedReplyRouterWithEndpoints(t, post, redirecting(onSite, http.StatusFound, &arrivals), redirecting(onSite, http.StatusFound, &arrivals))
			read := send()
			require.Zero(t, targetHits.Load(), "the place the redirect points to is never asked")
			require.EqualValues(t, 2, arrivals.Load(), "the other provider is asked")
			require.Equal(t, []uint64{0, 0}, blamed(endpoints), "a read's redirect is held, and no provider answered the request")
			require.Equal(t, http.StatusBadGateway, read.status, read.body)
			require.Equal(t, "No provider answered this request.",
				routerErrorMessage(t, post, read.body))
		})

		// A write follows its own site's 307 or 308 only (Avi, 2026-12-08): Go sends it again with the
		// same method and body, and the server that answered it says it did not take it, so each copy reaches
		// the target once. A 301, 302 or 303 would turn it into a GET without its body, and a redirect
		// off the url's own site would send the signed transaction somewhere the operator did not
		// configure: neither is followed, and no 3xx reaches the client. Each copy's strike counts at
		// once, not held as a read's is (MAG-6236). The write reached the url, and a redirect, whatever
		// its status, does not prove the node behind it did not run the transaction first, so the copy
		// may have run and the client gets the router's unclear-write reply, never "no answer"
		// (MAG-6236; Avi, 2026-12-08, ticket 5256: a 301-303 hop stays "may have run"). relay_end
		// names the redirect: write_unknown, NODE_URL_REFUSED.
		write := rest
		write.method, write.path, write.body = http.MethodPost, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			t.Run(fmt.Sprintf("a write's %d to the url's own host is followed, its body sent again once", status), func(t *testing.T) {
				reset()
				var arrivals atomic.Int32
				read := startFailedReplyRouter(t, write, redirecting(onSite, status, &arrivals), redirecting(onSite, status, &arrivals))()
				// The client has its answer once the first copy is answered; the other copy runs on,
				// detached (relayContext), so wait for its hop rather than read the count at once.
				require.Eventually(t, func() bool { return arrivals.Load() == 2 && targetHits.Load() == 2 }, 5*time.Second, 10*time.Millisecond,
					"each copy reaches its provider and the place its redirect points to")
				require.EqualValues(t, 2, arrivals.Load(), "the write goes to every provider once")
				require.EqualValues(t, 2, targetHits.Load(), "each copy's redirect is followed once")
				method, body := targetRequest()
				require.Equal(t, http.MethodPost, method)
				require.JSONEq(t, write.body, body, "the hop carries the write's body")
				require.Equal(t, http.StatusOK, read.status, read.body)
				require.JSONEq(t, answer, read.body)
			})
		}
		for _, tc := range []struct {
			name   string
			to     string
			status int
		}{
			{"a write's 301 to the url's own host", onSite, http.StatusMovedPermanently},
			{"a write's 302 to the url's own host", onSite, http.StatusFound},
			{"a write's 303 to the url's own host", onSite, http.StatusSeeOther},
			{"a write's 303 to another site", offSite, http.StatusSeeOther},
			{"a write's 307 to another site", offSite, http.StatusTemporaryRedirect},
			{"a write's 308 to another site", offSite, http.StatusPermanentRedirect},
		} {
			t.Run(tc.name+" is followed nowhere and may have run", func(t *testing.T) {
				reset()
				ends := captureRelayEnds(t)
				var arrivals atomic.Int32
				send, endpoints := startFailedReplyRouterWithEndpoints(t, write, redirecting(tc.to, tc.status, &arrivals), redirecting(tc.to, tc.status, &arrivals))
				read := send()
				require.Zero(t, targetHits.Load(), "the place a write's redirect points to is never asked")
				require.EqualValues(t, 2, arrivals.Load(), "the write goes to every provider once")
				require.False(t, read.status >= 300 && read.status < 400, "no 3xx reaches the client, got %d", read.status)
				require.Empty(t, read.header.Get("Location"))
				// Every provider received the write and none answered it, so it may have run (MAG-5256,
				// MAG-6236): the client gets the router's unknown-write reply, not a 502. Its reason is the
				// router's log's (relay_end), not the client's.
				requireRESTUnknownWrite(t, read)
				require.Eventually(t, func() bool { return slices.Equal(blamed(endpoints), []uint64{1, 1}) }, 5*time.Second, 10*time.Millisecond,
					"each provider that redirected the write is struck at once, got %v", blamed(endpoints))
				guid, err := strconv.ParseUint(read.guid, 10, 64)
				require.NoError(t, err, "the reply's Router-Guid %q", read.guid)
				mine := `"GUID":"` + read.guid + `"`
				require.Eventually(t, func() bool {
					return slices.ContainsFunc(ends(), func(line string) bool { return strings.Contains(line, mine) })
				}, 5*time.Second, 10*time.Millisecond, "the write's relay_end line is written")
				var event map[string]any
				require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, ends(), guid)), &event))
				require.Equal(t, "write_unknown", event["outcome"])
				require.Equal(t, common.RouterErrorNodeURLRefused.Name, event["error_code"], "relay_end names the redirect that left the write open")
				reason, _ := event["error"].(string)
				require.Contains(t, reason, "a node's answer does not show whether the transaction ran", "relay_end carries the may-have-run reason")
				require.NotContains(t, reason, "ended without an answer")
			})
		}
		// A copy that may have run keeps the write open beside another node's refusal (Avi, 2026-12-08,
		// ticket 5256 decision 1: a refusal is forwarded only when no copy may have run).
		t.Run("a write's 302 beside another node's refusal leaves the write open", func(t *testing.T) {
			reset()
			var redirects, refusals atomic.Int32
			read := startFailedReplyRouter(t, write, redirecting(onSite, http.StatusFound, &redirects),
				restReadUpstream(t, http.StatusBadRequest, `{"code":3,"message":"tx parse error","details":[]}`, "application/json", &refusals))()
			require.EqualValues(t, 1, redirects.Load())
			require.EqualValues(t, 1, refusals.Load())
			require.Zero(t, targetHits.Load())
			requireRESTUnknownWrite(t, read)
			require.NotContains(t, read.body, "tx parse error", "the refusal is not forwarded while another copy may have run")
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
		// Only those three end it: a reply that cannot be served here, or that no row reads, is not
		// the node saying the path is not there.
		for _, status := range []int{http.StatusConflict, http.StatusTeapot, http.StatusMisdirectedRequest} {
			_, asked, _ := ask(t, unlisted, status, `{"message":"odd"}`, "application/json")
			require.EqualValues(t, 2, asked, "HTTP %d: another provider is asked", status)
		}
	})

	// A broadcast the spec does not list (a POST to Cosmos SDK's broadcast path on a chain whose spec
	// leaves it out) is no read: the unlisted-path rule above is a read's, so a 404 from one node does
	// not end it, as on main.
	t.Run("an unlisted broadcast", func(t *testing.T) {
		broadcast := rest
		broadcast.parser = cosmosHubWithoutBroadcastParser
		broadcast.method, broadcast.path, broadcast.body = http.MethodPost, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`
		for _, status := range []int{http.StatusNotFound, http.StatusTeapot} {
			_, asked, _ := ask(t, broadcast, status, `{"code":5,"message":"Not Found"}`, "application/json")
			require.EqualValues(t, 2, asked, "HTTP %d: every provider is asked", status)
		}
		// A broadcast is not stateful, so it has no unclear-write reply: when every provider redirects
		// it, the client gets the router's 502 as on main. Its strike is not held as a read's is: it
		// counts at once (MAG-6236).
		t.Run("a 302 to the url's own host is no answer, and its strike counts at once", func(t *testing.T) {
			var arrivals atomic.Int32
			redirect := func() string {
				upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					arrivals.Add(1)
					w.Header().Set("Location", "/elsewhere")
					w.WriteHeader(http.StatusFound)
				}))
				t.Cleanup(upstream.Close)
				return upstream.URL
			}
			send, endpoints := startFailedReplyRouterWithEndpoints(t, broadcast, redirect(), redirect())
			read := send()
			require.EqualValues(t, 2, arrivals.Load(), "every provider is asked")
			require.Equal(t, http.StatusBadGateway, read.status, read.body)
			require.Equal(t, "No provider answered this request.",
				routerErrorMessage(t, broadcast, read.body))
			require.Eventually(t, func() bool { return slices.Equal(blamed(endpoints), []uint64{1, 1}) }, 5*time.Second, 10*time.Millisecond,
				"each provider that redirected the broadcast is struck at once, got %v", blamed(endpoints))
		})
	})
	t.Run("a listed path's 404 still asks the next provider", func(t *testing.T) {
		_, asked, strikes := ask(t, rest, http.StatusNotFound, `{"code":5,"message":"not found"}`, "application/json")
		require.EqualValues(t, 2, asked)
		require.Equal(t, []uint64{0, 0}, strikes)
	})
	for _, tc := range []struct {
		name   string
		status int
		body   string
	}{
		{"a bare 409", http.StatusConflict, `{"code":10,"message":"conflict"}`},
		{"a 418", http.StatusTeapot, `{"message":"teapot"}`},
		{"a listed path's 404", http.StatusNotFound, `{"code":5,"message":"not found"}`},
	} {
		t.Run(tc.name+" beside a provider that answers blames no endpoint", func(t *testing.T) {
			read, asked, answered, strikes := askBeside(t, rest, tc.status, tc.body, "application/json")
			require.EqualValues(t, 1, asked)
			require.EqualValues(t, 1, answered, "the next provider is asked, and answers")
			require.Equal(t, http.StatusOK, read.status)
			require.Equal(t, []uint64{0, 0}, strikes)
		})
	}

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
			// A 5xx the relay fails by its status (a 502, a 504, a 5xx no row names) goes back from
			// the failed relay's client-facing verdict, not from a served reply: the same rule reads
			// the body the client gets.
			{"a 502 JSON error", http.StatusBadGateway, `{"message":"bad gateway"}`, "application/json", "true"},
			{"a 504 JSON error", http.StatusGatewayTimeout, `{"message":"upstream timed out"}`, "application/json", "true"},
			{"a 507 JSON error", http.StatusInsufficientStorage, `{"message":"insufficient storage"}`, "application/json", "true"},
			{"a 502 HTML page", http.StatusBadGateway, "<html><body>502 Bad Gateway</body></html>", "text/html", ""},
		} {
			t.Run(tc.name, func(t *testing.T) {
				read, _, _ := ask(t, rest, tc.status, tc.body, tc.contentType)
				require.Equal(t, tc.status, read.status, "the reply goes back as it came")
				require.Equal(t, tc.body, read.body)
				require.Equal(t, tc.header, read.nodeError)
			})
		}
		// A write whose every copy failed with a JSON 502 may have run: the client gets the router's
		// own unclear-write reply, which is no node's answer, so it carries no header.
		t.Run("a write's JSON 502 from every copy gets the router's reply, without it", func(t *testing.T) {
			write := rest
			write.method, write.path, write.body = http.MethodPost, "/cosmos/tx/v1beta1/txs", `{"tx_bytes":"CpIBCo8B","mode":"BROADCAST_MODE_SYNC"}`
			var arrivals atomic.Int32
			const gateway = `{"message":"bad gateway"}`
			read := startFailedReplyRouter(t, write, restReadUpstream(t, http.StatusBadGateway, gateway, "application/json", &arrivals),
				restReadUpstream(t, http.StatusBadGateway, gateway, "application/json", &arrivals))()
			require.Equal(t, http.StatusInternalServerError, read.status, read.body)
			require.NotEqual(t, gateway, read.body, "the router speaks: the write's outcome is unclear")
			require.Empty(t, read.nodeError)
		})
	})
}

// A REST read's 4xx no status row names, here a 418, is "cannot serve here" (MAG-5254 item 6): it was
// UNKNOWN_ERROR, retried and counted against the provider's availability, and is now
// NODE_UNRECOGNIZED_ERROR, retried and not counted. Since MAG-5248 round 3 it is not credited either:
// C3 is scored "none", the score untouched (rulebook Part I, the class table and the glossary), where
// the release used to sample a success. A spy on the optimizer sees what each release reports: no
// sample at all, and the error metric names the new verdict.
func TestRESTRead_ABare4xxIsNotScored_MAG5254(t *testing.T) {
	rand.InitRandomSeed()
	spy := &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB"),
	}
	var hits atomic.Int64
	reply := relayEndReply(http.StatusTeapot, `{"message":"teapot"}`, 0)
	counted := func(w http.ResponseWriter, r *http.Request) { hits.Add(1); reply(w, r) }
	server, urls := newRelayEndServerScoredBy(t, spy, "COSMOSHUB", spectypes.APIInterfaceRest,
		relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest),
		[]relayEndNode{{name: "teapot-a", handler: counted}, {name: "teapot-b", handler: counted}}, nil)
	for _, url := range urls {
		key := endpointtip.Key("COSMOSHUB", spectypes.APIInterfaceRest, url)
		endpointtip.Default().Set(key, endpointtip.Tip{Block: 26_500_000, ObservedAt: time.Now(), Source: endpointtip.SourcePoll}, time.Minute)
		t.Cleanup(func() { endpointtip.Default().Remove(key) })
	}
	var (
		mu    sync.Mutex
		named []string
	)
	common.SetErrorMetricsCallback(func(_ uint32, errorName, _ string, _ bool, chainID, _ string, _ common.ErrorSource) {
		if chainID == "COSMOSHUB" {
			mu.Lock()
			named = append(named, errorName)
			mu.Unlock()
		}
	})
	t.Cleanup(func() { common.SetErrorMetricsCallback(nil) })

	result := sendCosmosREST(t, server, 5_254_101, http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/17", "")
	require.Equal(t, http.StatusTeapot, result.StatusCode, "the node's reply goes back as it came")
	require.EqualValues(t, 2, hits.Load(), "the other provider is asked")
	// A release that scored the reply would sample within milliseconds (the success arm did, before
	// MAG-5248 round 3); a second is ample to see one.
	require.Never(t, func() bool { return spy.successes.Load()+spy.failures.Load()+spy.syncs.Load() > 0 }, time.Second, 10*time.Millisecond,
		"a release scored the provider (%d successes, %d failures, %d syncs)", spy.successes.Load(), spy.failures.Load(), spy.syncs.Load())
	mu.Lock()
	defer mu.Unlock()
	require.Contains(t, named, common.RouterErrorNodeUnrecognizedError.Name)
	require.NotContains(t, named, common.RouterErrorUnknown.Name)
}
