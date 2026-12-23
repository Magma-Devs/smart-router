package chainlib

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// rootUnderKeyNode is a gateway that serves a chain's REST root under a key in its path and answers
// the root only with the trailing slash: GET <keyPath>/ is the node's root, and GET <keyPath> is the
// gateway's 404, as a gateway measured in production answers. It keeps every request line it gets.
func rootUnderKeyNode(t *testing.T, keyPath, root string) (server *httptest.Server, requestLines func() []string) {
	t.Helper()
	var mu sync.Mutex
	var lines []string
	server = httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		mu.Lock()
		lines = append(lines, r.RequestURI)
		mu.Unlock()
		w.Header().Set("Content-Type", common.JSONContentType)
		if r.URL.Path != keyPath+"/" {
			w.WriteHeader(http.StatusNotFound)
			_, _ = fmt.Fprint(w, `{"type":"https://example.com/problems/not_found","title":"Resource Missing","status":404}`)
			return
		}
		_, _ = fmt.Fprint(w, root)
	}))
	t.Cleanup(server.Close)
	return server, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return append([]string(nil), lines...)
	}
}

// TestRestChainProxy_TheRootPathKeepsItsSlashUnderTheNodeURLsPath_MAG6534 pins the root api "/" on a
// node url with a path: a provider's checks (the url's own REST proxy, which admission,
// re-verification and health send through) ask the node for "<url>/", so a gateway that answers the
// root only there keeps the provider. APT1 stands for every spec whose checks read "/" (APT1's
// chain-id and pruning, XLM's and BTC's chain-id): its root answers the node's index.
func TestRestChainProxy_TheRootPathKeepsItsSlashUnderTheNodeURLsPath_MAG6534(t *testing.T) {
	const keyPath = "/gateway/apt/rest/KEY"
	const aptosIndex = `{"chain_id":1,"epoch":"100","node_role":"full_node","oldest_block_height":"0","block_height":"1000000"}`
	ctx := context.Background()
	spec, apiInterface, err := fixture.LoadSpec("../../", "APT1", spectypes.APIInterfaceRest)
	require.NoError(t, err)
	parser, err := NewChainParser(apiInterface)
	require.NoError(t, err)
	parser.SetSpec(spec)

	t.Run("the sender asks for <url>/ and gets the root", func(t *testing.T) {
		chainMessage, err := parser.ParseMsg("/", nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		for _, tc := range []struct{ name, suffix, wantLine string }{
			{"a node url with a path", "", keyPath + "/"},
			{"a node url with a trailing slash", "/", keyPath + "/"},
			{"a node url with a query", "?network=mainnet", keyPath + "/?network=mainnet"},
		} {
			t.Run(tc.name, func(t *testing.T) {
				node, requestLines := rootUnderKeyNode(t, keyPath, aptosIndex)
				proxy, err := NewRestChainProxy(ctx, 1, routersession.RPCProviderEndpoint{
					ChainID: "APT1", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: node.URL + keyPath + tc.suffix}}, Name: "gateway",
				}, parser)
				require.NoError(t, err)
				reply, err := proxy.SendNodeMsg(ctx, chainMessage)
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, reply.StatusCode, "the root, not the gateway's 404")
				require.JSONEq(t, aptosIndex, string(reply.RelayReply.Data))
				require.Equal(t, []string{tc.wantLine}, requestLines(), "one request, on the root path under the key")
			})
		}
	})

	t.Run("the url passes the checks that read the root", func(t *testing.T) {
		node, requestLines := rootUnderKeyNode(t, keyPath, aptosIndex)
		endpoint := &routersession.RPCProviderEndpoint{
			ChainID: "APT1", ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{{Url: node.URL + keyPath}}, Name: "gateway",
		}
		router, err := GetChainRouter(ctx, 1, endpoint, parser)
		require.NoError(t, err)
		nodeURLRouter, err := NewNodeUrlRouterFactory(1, endpoint)
		require.NoError(t, err)
		fetcher := NewChainFetcher(ctx, &ChainFetcherOptions{ChainRouter: router, ChainParser: parser, Endpoint: endpoint, NodeUrlRouter: nodeURLRouter})

		require.NoError(t, fetcher.Validate(ctx), "chain-id and pruning read / and get the root")
		lines := requestLines()
		require.NotEmpty(t, lines)
		for _, line := range lines {
			require.Equal(t, keyPath+"/", line, "every check asks for the root under the key with its slash")
		}
	})
}
