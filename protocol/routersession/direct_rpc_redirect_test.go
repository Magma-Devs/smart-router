package routersession

import (
	"context"
	"crypto/tls"
	"fmt"
	"net"
	"net/http"
	"net/http/httptest"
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
}

func newRedirectSites(t *testing.T) *redirectSites {
	t.Helper()
	sites := &redirectSites{hits: map[string]int{}}
	handler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		scheme := "http"
		if r.TLS != nil {
			scheme = "https"
		}
		sites.mu.Lock()
		sites.hits[scheme+"://"+r.Host]++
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

// redirectTestConnection is a REST direct connection to configured whose transport dials every host
// to sites: port 443 to the TLS server, any other to the plain one. Its redirect policy is the one
// every HTTP direct connection has.
func redirectTestConnection(t *testing.T, sites *redirectSites, configured string) HTTPDirectRPCDoer {
	t.Helper()
	connection, err := NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: configured}, 1, "rest")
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

	t.Run("a write follows no redirect, to a subdomain of its own either", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
			url := fmt.Sprintf("http://gateway.test/tx?status=%d&to=http://landed.gateway.test/tx", status)
			response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodPost, URL: url, Body: []byte(`{"tx":"00"}`), ContentType: "application/json", Redirects: RedirectsNever})
			require.NoError(t, err)
			require.Equal(t, status, response.StatusCode, "the redirect is the reply")
		}
		require.Zero(t, sites.hitsOn("http://landed.gateway.test"), "the place a write's redirect points to is never asked")
	})

	t.Run("a request with no policy of its own follows any redirect, as Go does", func(t *testing.T) {
		sites := newRedirectSites(t)
		doer := redirectTestConnection(t, sites, "http://gateway.test")
		response := get(t, doer, "http://gateway.test/a?to=http://elsewhere.test/a", RedirectsFollowed)
		require.Equal(t, http.StatusOK, response.StatusCode)
		require.Equal(t, 1, sites.hitsOn("http://elsewhere.test"))
	})
}
