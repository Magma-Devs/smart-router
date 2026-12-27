package routersession

import (
	"context"
	"crypto/tls"
	"fmt"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	neturl "net/url"
	"strconv"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// redirectSites serves every hostname from one plain and one TLS test server, the way a connection
// dials them (redirectTestConnection). A request with ?to=<url> is answered 302 (or ?status=) to that url, one
// with ?hops=N redirects to itself N more times, and any other is answered 200 with the site that
// answered. Each request is counted by scheme and host.
type redirectSites struct {
	plain, tls *httptest.Server
	mu         sync.Mutex
	hits       map[string]int
	// seen is each site's last request: its query and headers, as the site received them.
	seen map[string]*http.Request
	// bodies is the body of each site's last request.
	bodies map[string]string
}

func newRedirectSites(t *testing.T) *redirectSites {
	t.Helper()
	sites := &redirectSites{hits: map[string]int{}, seen: map[string]*http.Request{}, bodies: map[string]string{}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		body, _ := io.ReadAll(r.Body)
		sites.mu.Lock()
		sites.hits[scheme+"://"+r.Host]++
		sites.seen[scheme+"://"+r.Host] = r.Clone(context.Background())
		sites.bodies[scheme+"://"+r.Host] = string(body)
		sites.mu.Unlock()
		if to := r.URL.Query().Get("to"); to != "" {
			status := http.StatusFound
			if code, err := strconv.Atoi(r.URL.Query().Get("status")); err == nil {
				status = code
			}
			http.Redirect(w, r, to, status)
			return
		}
		if hops, err := strconv.Atoi(r.URL.Query().Get("hops")); err == nil && hops > 0 {
			http.Redirect(w, r, fmt.Sprintf("%s://%s%s?hops=%d", scheme, r.Host, r.URL.Path, hops-1), http.StatusFound)
			return
		}
		_, _ = fmt.Fprintf(w, `{"answered_by":"%s://%s"}`, scheme, r.Host)
	})
	sites.plain = httptest.NewServer(handler)
	sites.tls = httptest.NewTLSServer(handler)
	t.Cleanup(sites.plain.Close)
	t.Cleanup(sites.tls.Close)
	return sites
}

func (s *redirectSites) hitsOn(site string) int {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.hits[site]
}

// bodyOn is the body of the last request site received.
func (s *redirectSites) bodyOn(site string) string {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.bodies[site]
}

// lastOn is the last request site received, nil when it received none.
func (s *redirectSites) lastOn(site string) *http.Request {
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.seen[site]
}

// redirectTestConnection is a REST direct connection to configured whose transport dials every host
// to sites: port 443 to the TLS server, any other to the plain one. Its redirect policy is the one
// every HTTP direct connection has.
func redirectTestConnection(t *testing.T, sites *redirectSites, configured string) HTTPDirectRPCDoer {
	t.Helper()
	return redirectTestConnectionTo(t, sites, common.NodeUrl{Url: configured})
}

// redirectTestConnectionTo is redirectTestConnection for a node url with its own auth config.
func redirectTestConnectionTo(t *testing.T, sites *redirectSites, nodeURL common.NodeUrl) HTTPDirectRPCDoer {
	t.Helper()
	connection, err := NewDirectRPCConnection(context.Background(), nodeURL, 1, "rest")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	httpConnection, ok := connection.(*HTTPDirectRPCConnection)
	require.True(t, ok)
	plainAddress, tlsAddress := sites.plain.Listener.Addr().String(), sites.tls.Listener.Addr().String()
	httpConnection.client.Transport = &http.Transport{
		DialContext: func(ctx context.Context, network, address string) (net.Conn, error) {
			_, port, _ := net.SplitHostPort(address)
			if port == "443" {
				return (&net.Dialer{}).DialContext(ctx, network, tlsAddress)
			}
			return (&net.Dialer{}).DialContext(ctx, network, plainAddress)
		},
		TLSClientConfig: &tls.Config{InsecureSkipVerify: true}, //nolint:gosec // a test server's own certificate
	}
	return httpConnection
}

// A REST read follows a redirect to the configured url's own host or a subdomain of it, http to https
// on it included, and nothing else (rulebook Part V row 11, MAG-5254). A redirect it does not follow is
// the reply, and the place it points to is never asked.
func TestDoHTTPRequest_ARESTReadFollowsARedirectToItsOwnSiteOnly(t *testing.T) {
	get := func(t *testing.T, doer HTTPDirectRPCDoer, url string, redirects RedirectPolicy) *HTTPDirectRPCResponse {
		t.Helper()
		response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodGet, URL: url, Redirects: redirects})
		require.NoError(t, err)
		return response
	}

	t.Run("a gateway's redirect to a subdomain of its own is followed", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		response := get(t, doer, "http://gateway.test/abc?to=http://abc123.gateway.test/abc", RedirectsSameSite)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.JSONEq(t, `{"answered_by":"http://abc123.gateway.test"}`, string(response.Body))
	})

	t.Run("the same host on another port is followed", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test:8080")
		response := get(t, doer, "http://gateway.test:8080/a?to=http://gateway.test:9090/b", RedirectsSameSite)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, 1, sites.hitsOn("http://gateway.test:9090"))
	})

	t.Run("http to https on the same host is followed", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		response := get(t, doer, "http://gateway.test/a?to=https://gateway.test/a", RedirectsSameSite)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.JSONEq(t, `{"answered_by":"https://gateway.test"}`, string(response.Body))
	})

	for _, tc := range []struct {
		name, configured, url, never string
	}{
		{"another site", "http://gateway.test", "http://gateway.test/a?to=http://elsewhere.test/a", "http://elsewhere.test"},
		{"a host that only ends like it", "http://gateway.test", "http://gateway.test/a?to=http://evilgateway.test/a", "http://evilgateway.test"},
		{"a parent of the configured host", "http://api.gateway.test", "http://api.gateway.test/a?to=http://gateway.test/a", "http://gateway.test"},
		{"https to http on the same host", "https://gateway.test", "https://gateway.test/a?to=http://gateway.test/a", "http://gateway.test"},
	} {
		t.Run(tc.name+" is not followed", func(t *testing.T) {
			sites := newRedirectSites(t)
			doer := redirectTestConnection(t, sites, tc.configured)
			response := get(t, doer, tc.url, RedirectsSameSite)
			require.Equal(t, http.StatusFound, response.StatusCode, "the redirect is the reply")
			require.Zero(t, sites.hitsOn(tc.never), "the place it points to is never asked")
		})
	}

	t.Run("ten hops on its own site are followed, the eleventh is not", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		require.Equal(t, http.StatusOK, get(t, doer, "http://gateway.test/h?hops=10", RedirectsSameSite).StatusCode)
		require.Equal(t, http.StatusFound, get(t, doer, "http://gateway.test/h?hops=11", RedirectsSameSite).StatusCode)
	})

	t.Run("a HEAD follows a redirect to a subdomain of its own", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodHead, URL: "http://gateway.test/abc?to=http://abc123.gateway.test/abc", Redirects: RedirectsSameSite})
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, 1, sites.hitsOn("http://abc123.gateway.test"))
	})

	// A read of another method than GET or HEAD (java-tron's HTTP API reads by POST) follows a 307 or
	// 308 to its own site, which Go sends again with its method and body. A 301, 302 or 303 would turn
	// it into a GET without its body, another request: it is not followed (Avi, 2026-12-06: a read
	// follows its own site's redirects).
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(fmt.Sprintf("a POST read's %d to its own site is followed, its method and body sent again", status), func(t *testing.T) {
			sites := newRedirectSites(t)
			doer := redirectTestConnection(t, sites, "http://tron.gateway.test")
			url := fmt.Sprintf("http://tron.gateway.test/wallet/getnowblock?status=%d&to=https://tron.gateway.test/wallet/getnowblock", status)
			response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodPost, URL: url, Body: []byte(`{"visible":true}`), ContentType: "application/json", Redirects: RedirectsSameSite})
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, response.StatusCode)
			hop := sites.lastOn("https://tron.gateway.test")
			require.NotNil(t, hop, "http to https on the same host is followed")
			require.Equal(t, http.MethodPost, hop.Method)
			require.Equal(t, `{"visible":true}`, sites.bodyOn("https://tron.gateway.test"), "the hop carries the read's body")
			require.Equal(t, "application/json", hop.Header.Get("Content-Type"))
		})
	}
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		t.Run(fmt.Sprintf("a POST read's %d is not followed, to its own site either", status), func(t *testing.T) {
			sites := newRedirectSites(t)
			doer := redirectTestConnection(t, sites, "http://tron.gateway.test")
			url := fmt.Sprintf("http://tron.gateway.test/wallet/getnowblock?status=%d&to=http://landed.tron.gateway.test/wallet/getnowblock", status)
			response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodPost, URL: url, Body: []byte(`{"visible":true}`), ContentType: "application/json", Redirects: RedirectsSameSite})
			require.NoError(t, err)
			require.Equal(t, status, response.StatusCode, "the redirect is the reply")
			require.Zero(t, sites.hitsOn("http://landed.tron.gateway.test"), "the place it points to is never asked")
		})
	}
	t.Run("a POST read follows a 307 and then a 308, and stops at a 302", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://tron.gateway.test")
		third := "http://c.tron.gateway.test/wallet/getnowblock?status=302&to=http://d.tron.gateway.test/wallet/getnowblock"
		second := "http://b.tron.gateway.test/wallet/getnowblock?status=308&to=" + neturl.QueryEscape(third)
		first := "http://tron.gateway.test/wallet/getnowblock?status=307&to=" + neturl.QueryEscape(second)
		response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodPost, URL: first, Body: []byte(`{}`), ContentType: "application/json", Redirects: RedirectsSameSite})
		require.NoError(t, err)
		require.Equal(t, http.StatusFound, response.StatusCode, "the 302 is the reply")
		require.Equal(t, 1, sites.hitsOn("http://b.tron.gateway.test"))
		require.Equal(t, 1, sites.hitsOn("http://c.tron.gateway.test"))
		require.Equal(t, `{}`, sites.bodyOn("http://c.tron.gateway.test"), "each followed hop carries the body")
		require.Zero(t, sites.hitsOn("http://d.tron.gateway.test"))
	})

	// A write follows its own site's 307 or 308 only (Avi, 2026-12-08): Go sends it again with the same
	// method and body, and the server that answered it says it did not take it, so the transaction
	// reaches the target once. A 301, 302 or 303 would turn it into a GET without its body, and a
	// redirect off the url's own site would send it somewhere the operator did not configure: neither
	// is followed.
	write := func(t *testing.T, doer HTTPDirectRPCDoer, method, url string) *HTTPDirectRPCResponse {
		t.Helper()
		response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: method, URL: url, Body: []byte(`{"tx":"00"}`), ContentType: "application/json", Redirects: RESTRedirects(false)})
		require.NoError(t, err)
		return response
	}
	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(fmt.Sprintf("a write's %d to its own site is followed, the same request sent once", status), func(t *testing.T) {
			sites := newRedirectSites(t)
			doer := redirectTestConnection(t, sites, "http://gateway.test")
			response := write(t, doer, http.MethodPost, fmt.Sprintf("http://gateway.test/tx?status=%d&to=https://landed.gateway.test/tx", status))
			require.Equal(t, http.StatusOK, response.StatusCode, "the target's answer is the reply")
			require.Equal(t, 1, sites.hitsOn("http://gateway.test"))
			require.Equal(t, 1, sites.hitsOn("https://landed.gateway.test"), "the target gets the write once")
			hop := sites.lastOn("https://landed.gateway.test")
			require.NotNil(t, hop)
			require.Equal(t, http.MethodPost, hop.Method)
			require.Equal(t, `{"tx":"00"}`, sites.bodyOn("https://landed.gateway.test"), "the hop carries the identical body")
		})
	}
	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther} {
		t.Run(fmt.Sprintf("a write's %d is not followed, to its own site either", status), func(t *testing.T) {
			sites := newRedirectSites(t)
			doer := redirectTestConnection(t, sites, "http://gateway.test")
			for _, method := range []string{http.MethodPost, http.MethodGet} {
				response := write(t, doer, method, fmt.Sprintf("http://gateway.test/tx?status=%d&to=http://landed.gateway.test/tx", status))
				require.Equal(t, status, response.StatusCode, "%s: the redirect is the reply", method)
			}
			require.Zero(t, sites.hitsOn("http://landed.gateway.test"), "the place it points to is never asked")
		})
	}
	t.Run("a write's 307 off its own site is not followed", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		response := write(t, doer, http.MethodPost, "http://gateway.test/tx?status=307&to=http://elsewhere.test/tx")
		require.Equal(t, http.StatusTemporaryRedirect, response.StatusCode, "the redirect is the reply")
		require.Zero(t, sites.hitsOn("http://elsewhere.test"), "the signed transaction goes nowhere the operator did not configure")
	})

	t.Run("a request with no policy of its own follows any redirect, as Go does", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		response := get(t, doer, "http://gateway.test/a?to=http://elsewhere.test/a", RedirectsFollowed)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, 1, sites.hitsOn("http://elsewhere.test"))
	})
}

// A followed same-site hop carries what the first request carried: the url's auth headers, which Go's
// client forwards to the same site, and its auth-query, which the router adds to the hop (MAG-5254).
// A redirect off the site is not followed, so nothing of the url reaches it.
func TestDoHTTPRequest_AFollowedHopCarriesTheURLsAuth(t *testing.T) {
	const query, header = "apikey=queryKEY", "headerKEY"
	nodeURL := common.NodeUrl{Url: "http://gateway.test", AuthConfig: common.AuthConfig{AuthQuery: query, AuthHeaders: map[string]string{"X-Api-Key": header}}}
	get := func(t *testing.T, doer HTTPDirectRPCDoer, url string) *HTTPDirectRPCResponse {
		t.Helper()
		response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodGet, URL: url, Redirects: RedirectsSameSite})
		require.NoError(t, err)
		return response
	}

	t.Run("a subdomain hop gets the auth header and the auth-query", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnectionTo(t, sites, nodeURL)
		require.Equal(t, http.StatusOK, get(t, doer, "http://gateway.test/abc?to=http://abc123.gateway.test/abc?page=2").StatusCode)
		first, hop := sites.lastOn("http://gateway.test"), sites.lastOn("http://abc123.gateway.test")
		require.NotNil(t, hop)
		require.Equal(t, "queryKEY", first.URL.Query().Get("apikey"), "the first request")
		require.Equal(t, header, hop.Header.Get("X-Api-Key"), "the hop gets the auth header")
		require.Equal(t, "queryKEY", hop.URL.Query().Get("apikey"), "the hop gets the auth-query")
		require.Equal(t, "2", hop.URL.Query().Get("page"), "beside the redirect's own query")
	})

	t.Run("a hop whose redirect keeps the auth-query does not get it twice", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnectionTo(t, sites, nodeURL)
		require.Equal(t, http.StatusOK, get(t, doer, "http://gateway.test/abc?to=http://abc123.gateway.test/abc?apikey=queryKEY").StatusCode)
		require.Equal(t, []string{"queryKEY"}, sites.lastOn("http://abc123.gateway.test").URL.Query()["apikey"])
	})

	t.Run("an off-site redirect reaches nothing", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnectionTo(t, sites, nodeURL)
		require.Equal(t, http.StatusFound, get(t, doer, "http://gateway.test/abc?to=http://elsewhere.test/abc").StatusCode)
		require.Nil(t, sites.lastOn("http://elsewhere.test"), "neither the auth header nor the auth-query leaves the site")
	})
}

// A followed hop gets each of the auth-query's parameters it does not already carry, once: a hop
// whose redirect kept one of a two-parameter auth-query gets only the other, not the kept one again.
func TestWithAuthQuery_AddsOnlyTheParametersAHopLacks(t *testing.T) {
	for _, c := range []struct {
		name, hop, authQuery, want string
	}{
		{"a hop with no query gets the auth-query", "https://a.test/x", "api_key=K", "https://a.test/x?api_key=K"},
		{"a hop that carries the key keeps its own", "https://a.test/x?api_key=K", "api_key=K", "https://a.test/x?api_key=K"},
		{"a hop with its own query gets the auth-query after it", "https://a.test/x?page=2", "api_key=K&project=P", "https://a.test/x?page=2&api_key=K&project=P"},
		{"a hop that kept one of two parameters gets only the other", "https://a.test/x?api_key=K", "api_key=K&project=P", "https://a.test/x?api_key=K&project=P"},
		{"a hop that kept the second of two gets only the first", "https://a.test/x?project=P", "api_key=K&project=P", "https://a.test/x?project=P&api_key=K"},
	} {
		t.Run(c.name, func(t *testing.T) {
			hop, err := neturl.Parse(c.hop)
			require.NoError(t, err)
			withAuthQuery(hop, c.authQuery)
			require.Equal(t, c.want, hop.String())
		})
	}
}
