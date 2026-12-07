package chainlib

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// redirectTarget is a test node that answers every request 200 and keeps the last one it received.
type redirectTarget struct {
	*httptest.Server
	mu   sync.Mutex
	hits int
	last *http.Request
}

func newRedirectTarget(t *testing.T) *redirectTarget {
	t.Helper()
	target := &redirectTarget{}
	target.Server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		target.mu.Lock()
		target.hits++
		target.last = r.Clone(context.Background())
		target.mu.Unlock()
		_, _ = fmt.Fprint(w, `{"block":{"header":{"height":"17"}}}`)
	}))
	t.Cleanup(target.Close)
	return target
}

func (target *redirectTarget) received() (int, *http.Request) {
	target.mu.Lock()
	defer target.mu.Unlock()
	return target.hits, target.last
}

// redirectingOrigin is a configured url that answers every request with a 302 to to, the path kept.
func redirectingOrigin(t *testing.T, to string) *httptest.Server {
	t.Helper()
	origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, to+r.URL.Path, http.StatusFound)
	}))
	t.Cleanup(origin.Close)
	return origin
}

// A url's checks follow redirects as its relays do (rulebook Part V row 11, MAG-5254). The checks (boot
// verification, the spec re-verifier, `smart-router health`, `smart-router test`) send through the REST
// proxy, the relays through the direct connection: a read follows a redirect to the url's own site
// only, so a url that redirects off-site fails its checks as it fails every relay, and its auth
// header and auth-query never reach the other site. A request with no REST policy, as the GraphQL and
// Tendermint URI proxies send, follows redirects as its relay does.
func TestRestChainProxy_AChecksRedirectsAreTheRelays_MAG5254(t *testing.T) {
	const path = "/cosmos/base/tendermint/v1beta1/blocks/latest"
	auth := common.AuthConfig{AuthQuery: "apikey=queryKEY", AuthHeaders: map[string]string{"X-Api-Key": "headerKEY"}}
	parser := cosmosHubRESTParser(t, true)
	chainMessage, err := parser.ParseMsg(path, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	restMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	require.True(t, ok)
	require.True(t, restMessage.IsRead(), "the check's request is a read")

	// check sends the request as a check does, relay as a relay of the same read does.
	check := func(t *testing.T, nodeURL common.NodeUrl) (*RelayReplyWrapper, error) {
		t.Helper()
		proxy, err := NewRestChainProxy(context.Background(), 1, routersession.RPCProviderEndpoint{
			ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{nodeURL}, Name: "redirecting-node",
		}, parser)
		require.NoError(t, err)
		return proxy.SendNodeMsg(context.Background(), chainMessage)
	}
	relay := func(t *testing.T, nodeURL common.NodeUrl, policy routersession.RedirectPolicy) *routersession.HTTPDirectRPCResponse {
		t.Helper()
		connection, err := routersession.NewDirectRPCConnection(context.Background(), nodeURL, 1, spectypes.APIInterfaceRest)
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		doer, ok := connection.(routersession.HTTPDirectRPCDoer)
		require.True(t, ok)
		response, err := doer.DoHTTPRequest(context.Background(), routersession.HTTPRequestParams{Method: http.MethodGet, URL: nodeURL.Url + path, Redirects: policy})
		require.NoError(t, err)
		return response
	}
	// onLocalhost is target's address by the name localhost: another site than 127.0.0.1.
	onLocalhost := func(t *testing.T, target *redirectTarget) string {
		t.Helper()
		parsed, err := url.Parse(target.URL)
		require.NoError(t, err)
		return "http://localhost:" + parsed.Port()
	}

	t.Run("an off-site redirect fails the check as it fails the relay, and reaches nothing", func(t *testing.T) {
		elsewhere := newRedirectTarget(t)
		nodeURL := common.NodeUrl{Url: redirectingOrigin(t, onLocalhost(t, elsewhere)).URL, AuthConfig: auth}

		_, err := check(t, nodeURL)
		require.ErrorIs(t, err, routersession.ErrRedirectNotFollowed, "the check fails on the redirect")
		require.Equal(t, http.StatusFound, relay(t, nodeURL, routersession.RESTRedirects(true)).StatusCode, "the relay gets the redirect, which its sender reads as no answer")

		hits, _ := elsewhere.received()
		require.Zero(t, hits, "neither the check nor the relay reached the other site, its auth header and auth-query with it")
	})

	t.Run("a same-site redirect passes the check as it passes the relay, the url's auth carried", func(t *testing.T) {
		sameSite := newRedirectTarget(t) // 127.0.0.1 on another port: the hostname is the site
		nodeURL := common.NodeUrl{Url: redirectingOrigin(t, sameSite.URL).URL, AuthConfig: auth}

		reply, err := check(t, nodeURL)
		require.NoError(t, err)
		require.Equal(t, http.StatusOK, reply.StatusCode)
		_, hop := sameSite.received()
		require.NotNil(t, hop)
		require.Equal(t, "headerKEY", hop.Header.Get("X-Api-Key"), "the check's hop carries the auth header")
		require.Equal(t, "queryKEY", hop.URL.Query().Get("apikey"), "the check's hop carries the auth-query")

		require.Equal(t, http.StatusOK, relay(t, nodeURL, routersession.RESTRedirects(true)).StatusCode)
		hits, hop := sameSite.received()
		require.Equal(t, 2, hits, "the check and the relay each reached the site once")
		require.Equal(t, "queryKEY", hop.URL.Query().Get("apikey"), "the relay's hop carries the auth-query")
	})

	t.Run("a request with no REST policy follows an off-site redirect, as its relay does", func(t *testing.T) {
		elsewhere := newRedirectTarget(t)
		origin := redirectingOrigin(t, onLocalhost(t, elsewhere))
		request, err := http.NewRequestWithContext(context.Background(), http.MethodGet, origin.URL+path, nil)
		require.NoError(t, err)
		response, err := nodeHTTPClient().Do(request)
		require.NoError(t, err)
		_ = response.Body.Close()
		require.Equal(t, http.StatusOK, response.StatusCode, "the GraphQL and Tendermint URI proxies' client keeps Go's default")
		require.Equal(t, http.StatusOK, relay(t, common.NodeUrl{Url: origin.URL}, routersession.RedirectsFollowed).StatusCode)
		hits, _ := elsewhere.received()
		require.Equal(t, 2, hits)
	})
}
