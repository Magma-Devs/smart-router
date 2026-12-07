package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// TestRESTRelay_ClientPathNeverChangesTheUpstreamHost pins MAG-3970 above JoinURLPath: the
// real parser and the real REST sender, given a path that url.Parse reads as another host,
// send it to the configured node as a path, and the other host receives nothing. A sender
// that stopped joining through JoinURLPath would fail here, not only in the join's own test.
func TestRESTRelay_ClientPathNeverChangesTheUpstreamHost(t *testing.T) {
	ctx := context.Background()

	var otherHits atomic.Int32
	other := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		otherHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"served_by":"the other host"}`))
	}))
	t.Cleanup(other.Close)
	otherHost := strings.TrimPrefix(other.URL, "http://")

	type upstreamRequest struct{ host, requestURI string }
	received := make(chan upstreamRequest, 1)
	chainParser, _, _, closeServer, endpoint, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received <- upstreamRequest{host: r.Host, requestURI: r.RequestURI}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}),
		nil, "../../", nil,
	)
	require.NoError(t, err)
	t.Cleanup(closeServer)
	nodeHost := strings.TrimPrefix(endpoint.NodeUrls[0].Url, "http://")

	directConn, err := routersession.NewDirectRPCConnection(ctx, endpoint.NodeUrls[0], 5, "")
	require.NoError(t, err)
	sender := &DirectRPCRelaySender{directConnection: directConn, endpointName: "configured-node"}

	for _, tc := range []struct {
		name   string
		method string
		path   string
	}{
		{"network-path reference", http.MethodGet, "//" + otherHost},
		{"network-path reference with a query", http.MethodGet, "//" + otherHost + "?x=1"},
		{"network-path reference with userinfo", http.MethodGet, "//user:pass@" + otherHost},
		{"absolute URL", http.MethodGet, "http://" + otherHost + "/x"},
		{"write under a network-path reference", http.MethodPost, "//" + otherHost + "/cosmos/tx/v1beta1/txs"},
		// An encoded slash is decoded into the path (MAG-5259); it never makes the path an authority.
		{"encoded slashes before a host", http.MethodGet, "/%2F%2F" + otherHost},
		{"lowercase encoded slashes before a host, with a path", http.MethodGet, "/%2f%2f" + otherHost + "/x"},
		{"a scheme with encoded slashes", http.MethodGet, "/http:%2F%2F" + otherHost + "/x"},
		{"network-path reference with an encoded slash in its path", http.MethodGet, "//" + otherHost + "/a%2Fb"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var body []byte
			if tc.method == http.MethodPost {
				body = []byte(`{"tx_bytes":"AA==","mode":"BROADCAST_MODE_SYNC"}`)
			}
			chainMessage, err := chainParser.ParseMsg(tc.path, body, tc.method, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, result.StatusCode)

			select {
			case got := <-received:
				require.Equal(t, nodeHost, got.host, "the request must reach the configured node")
				require.True(t, strings.HasPrefix(got.requestURI, "/"), "the node must see a path, got %q", got.requestURI)
				require.Contains(t, got.requestURI, otherHost, "the authority in the client's path is sent as path text")
			case <-time.After(5 * time.Second):
				t.Fatalf("the configured node never received the relay; the other host was hit %d times", otherHits.Load())
			}
			require.Zero(t, otherHits.Load(), "no request may leave the configured node")
		})
	}
}

// TestRESTRelay_ClientPathAndQueryStayUnderTheNodeURL pins MAG-5699 above JoinURLPath, as the test
// above pins MAG-3970: the real parser and the real REST sender, given a node url with a path, a
// query and an auth-query of its own, send a client's path under the node url's path with its dot
// segments resolved, and send the node url's own parameters as configured whatever the client's
// query repeats. A client's encoded slash reaches the node decoded, as the parser read it (MAG-5259).
// received is what the node saw on the request line, auth-query included.
func TestRESTRelay_ClientPathAndQueryStayUnderTheNodeURL(t *testing.T) {
	ctx := context.Background()

	received := make(chan string, 1)
	chainParser, _, _, closeServer, endpoint, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received <- r.RequestURI
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}),
		nil, "../../", nil,
	)
	require.NoError(t, err)
	t.Cleanup(closeServer)

	nodeURL := endpoint.NodeUrls[0]
	nodeURL.Url += "/gateway/KEY?network=mainnet"
	nodeURL.AuthConfig.AuthQuery = "apikey=OPERATOR"
	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeURL, 5, "")
	require.NoError(t, err)
	sender := &DirectRPCRelaySender{directConnection: directConn, endpointName: "configured-node"}

	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{
			name: "dot segments stay under the node url's path",
			path: "/../../admin?x=1",
			want: "/gateway/KEY/admin?network=mainnet&x=1&apikey=OPERATOR",
		},
		{
			name: "percent-encoded dot segments stay under the node url's path",
			path: "/%2e%2e/%2E%2E/admin",
			want: "/gateway/KEY/admin?network=mainnet&apikey=OPERATOR",
		},
		{
			name: "dot segments inside a spec path are resolved in place",
			path: "/cosmos/bank/../bank/v1beta1/params",
			want: "/gateway/KEY/cosmos/bank/v1beta1/params?network=mainnet&apikey=OPERATOR",
		},
		{
			name: "a parameter the node url's query sets goes as configured",
			path: "/cosmos/bank/v1beta1/params?network=testnet&height=5",
			want: "/gateway/KEY/cosmos/bank/v1beta1/params?network=mainnet&height=5&apikey=OPERATOR",
		},
		{
			name: "a parameter the auth-query sets goes as configured",
			path: "/cosmos/bank/v1beta1/params?apikey=THEIRS&height=5",
			want: "/gateway/KEY/cosmos/bank/v1beta1/params?network=mainnet&height=5&apikey=OPERATOR",
		},
		{
			name: "a client's encoded slash reaches the node decoded, the path the parser matched (MAG-5259)",
			path: "/cosmos/bank/v1beta1/supply/ibc%2F27394FB0?x=1",
			want: "/gateway/KEY/cosmos/bank/v1beta1/supply/ibc/27394FB0?network=mainnet&x=1&apikey=OPERATOR",
		},
		{
			name: "encoded leading slashes are one slash, the host the configured one (MAG-5259)",
			path: "/%2F%2Fother.example",
			want: "/gateway/KEY/other.example?network=mainnet&apikey=OPERATOR",
		},
		{
			name: "an encoded slash that holds dot segments is resolved as a slash",
			path: "/cosmos/x/..%2F..%2Fadmin",
			want: "/gateway/KEY/admin?network=mainnet&apikey=OPERATOR",
		},
		{
			name: "a plain spec path keeps the node url's query and gets the auth-query",
			path: "/cosmos/bank/v1beta1/params",
			want: "/gateway/KEY/cosmos/bank/v1beta1/params?network=mainnet&apikey=OPERATOR",
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainMessage, err := chainParser.ParseMsg(tc.path, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, result.StatusCode)

			select {
			case got := <-received:
				require.Equal(t, tc.want, got)
			case <-time.After(5 * time.Second):
				t.Fatal("the configured node never received the relay")
			}
		})
	}
}

// TestRESTRelay_NodeURLPathKeepsItsEscapes pins the node url's own path on the wire (MAG-5259): its
// escapes, a trailing encoded slash included, reach the node as the JSON-RPC sender and the provider
// checks send them, while a client's encoded slash under it reaches the node decoded, as the parser
// matched it. The parser never reads the node url's path, so the router and the node read one path
// either way.
func TestRESTRelay_NodeURLPathKeepsItsEscapes(t *testing.T) {
	ctx := context.Background()

	received := make(chan string, 1)
	chainParser, _, _, closeServer, endpoint, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received <- r.RequestURI
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{}`))
		}),
		nil, "../../", nil,
	)
	require.NoError(t, err)
	t.Cleanup(closeServer)

	nodeURL := endpoint.NodeUrls[0]
	nodeURL.Url += "/gateway/K%41Y%2F"
	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeURL, 5, "")
	require.NoError(t, err)
	sender := &DirectRPCRelaySender{directConnection: directConn, endpointName: "configured-node"}

	for _, tc := range []struct {
		name string
		path string
		want string
	}{
		{"a spec path", "/cosmos/bank/v1beta1/params", "/gateway/K%41Y%2F/cosmos/bank/v1beta1/params"},
		{"a client path with an encoded slash", "/cosmos/bank/v1beta1/supply/ibc%2F27394FB0", "/gateway/K%41Y%2F/cosmos/bank/v1beta1/supply/ibc/27394FB0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainMessage, err := chainParser.ParseMsg(tc.path, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, result.StatusCode)

			select {
			case got := <-received:
				require.Equal(t, tc.want, got)
			case <-time.After(5 * time.Second):
				t.Fatal("the configured node never received the relay")
			}
		})
	}
}

// TestRESTRelay_EncodedLeadingSlashIsOneSlash pins MAG-5259 above the parser: the real parser and the
// real REST sender read a write under an encoded leading slash as the broadcast, and ask the node for
// the broadcast's path with one leading slash, the path the router matched.
func TestRESTRelay_EncodedLeadingSlashIsOneSlash(t *testing.T) {
	ctx := context.Background()

	received := make(chan string, 1)
	chainParser, _, _, closeServer, endpoint, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceRest,
		http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			received <- r.RequestURI
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"tx_response":{"code":0,"txhash":"AA"}}`))
		}),
		nil, "../../", nil,
	)
	require.NoError(t, err)
	t.Cleanup(closeServer)

	nodeURL := endpoint.NodeUrls[0]
	nodeURL.Url += "/gateway/KEY"
	directConn, err := routersession.NewDirectRPCConnection(ctx, nodeURL, 5, "")
	require.NoError(t, err)
	sender := &DirectRPCRelaySender{directConnection: directConn, endpointName: "configured-node"}

	for _, path := range []string{"/%2Fcosmos/tx/v1beta1/txs", "/%2f%2F/cosmos/tx/v1beta1/txs"} {
		t.Run(path, func(t *testing.T) {
			body := []byte(`{"tx_bytes":"AA==","mode":"BROADCAST_MODE_SYNC"}`)
			chainMessage, err := chainParser.ParseMsg(path, body, http.MethodPost, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			require.Equal(t, "/cosmos/tx/v1beta1/txs", chainMessage.GetApi().GetName(), "the broadcast's api")
			restMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
			require.True(t, ok)
			require.True(t, restMessage.Broadcast, "read as the broadcast")

			result, err := sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, result.StatusCode)
			select {
			case got := <-received:
				require.Equal(t, "/gateway/KEY/cosmos/tx/v1beta1/txs", got)
			case <-time.After(5 * time.Second):
				t.Fatal("the configured node never received the relay")
			}
		})
	}
}

// nodeURLPathRows are node urls whose path or query a join could change: escapes Go keeps as written
// and ones it encodes afresh, a trailing slash or encoded slash, and the node url's own query.
var nodeURLPathRows = []struct {
	basePath  string
	authQuery string
}{
	{basePath: ""},
	{basePath: "/gw/KEY"},
	{basePath: "/gw/KEY/"},
	{basePath: "/gw/K%2FEY"},
	{basePath: "/gw/KEY%2F"},
	{basePath: "/gw/K%2FEY|v1"},
	{basePath: "/gw/K%2FEY!(x)*[y]'"},
	{basePath: "/gw/{x}"},
	{basePath: "/gw/K%2F{x}"},
	{basePath: "/gw/a b%2F"},
	{basePath: "/gw/\u00c9%2F"},
	{basePath: "/gw/K%41Y"},
	{basePath: "/gw/KEY|%2F"},
	{basePath: "/gw/KEY?network=mainnet"},
	{basePath: "/gw/KEY/?network=mainnet"},
	{basePath: "/gw/KEY/?network=mainnet", authQuery: "apikey=K"},
}

// recordingNode is an httptest node that hands each request line it gets to requestLine.
func recordingNode(t *testing.T) (nodeURL string, requestLine func(t *testing.T) string) {
	t.Helper()
	received := make(chan string, 1)
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.RequestURI
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{}}`))
	}))
	t.Cleanup(node.Close)
	return node.URL, func(t *testing.T) string {
		t.Helper()
		select {
		case got := <-received:
			return got
		case <-time.After(5 * time.Second):
			t.Fatal("the node never received the request")
			return ""
		}
	}
}

// TestNodeURLPath_ChecksAndRelaysSendOneRequestLine pins MAG-5259 on a real request line: for each
// node url, a REST api sent the way a provider's checks send it (admission, re-verification and
// health dial the url's own chainlib proxy, chainlib.NewNodeUrlRouterFactory) and the way a relay
// sends it (DirectRPCRelaySender) reaches the node on the same request line, path and query alike,
// and so does the REST endpoint poller. A node is relayed on the path it was checked on. The JSON-RPC
// POST of the node url itself, which health and the JSON-RPC relay send, gives the same base path.
//
// The root api "/" (APT1's ledger info, which its chain-id and pruning checks read) is the node url's
// own path, its trailing literal slash dropped, as the relays sent it on main; the checks used to ask
// for "<url>/", or "<url>//" under a node url ending in "/".
func TestNodeURLPath_ChecksAndRelaysSendOneRequestLine(t *testing.T) {
	ctx := context.Background()
	nodeBase, requestLine := recordingNode(t)

	for _, tc := range []struct{ chainID, api string }{
		{"COSMOSHUB", "/cosmos/base/tendermint/v1beta1/blocks/latest"},
		{"APT1", "/"},
		{"APT1", "/accounts/0x1"},
	} {
		chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(
			ctx, tc.chainID, spectypes.APIInterfaceRest, http.NotFound, nil, "../../", nil,
		)
		require.NoError(t, err)
		t.Cleanup(closeServer)

		for _, row := range nodeURLPathRows {
			t.Run(tc.chainID+" "+tc.api+" "+row.basePath+" "+row.authQuery, func(t *testing.T) {
				nodeURL := common.NodeUrl{Url: nodeBase + row.basePath, AuthConfig: common.AuthConfig{AuthQuery: row.authQuery}}
				chainMessage, err := chainParser.ParseMsg(tc.api, nil, http.MethodGet, nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err)

				newCheckRouter, err := chainlib.NewNodeUrlRouterFactory(1, &routersession.RPCProviderEndpoint{
					ChainID: tc.chainID, ApiInterface: spectypes.APIInterfaceRest, NodeUrls: []common.NodeUrl{nodeURL},
				})
				require.NoError(t, err)
				checkRouter, err := newCheckRouter(ctx, nodeURL, chainParser)
				require.NoError(t, err)
				_, _, _, err = checkRouter.SendNodeMsg(ctx, chainMessage, nil)
				require.NoError(t, err)
				check := requestLine(t)

				conn, err := routersession.NewDirectRPCConnection(ctx, nodeURL, 5, "")
				require.NoError(t, err)
				t.Cleanup(func() { _ = conn.Close() })
				sender := &DirectRPCRelaySender{directConnection: conn, endpointName: "node"}
				_, err = sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
				require.NoError(t, err)
				relay := requestLine(t)

				// The REST endpoint poller itself, on the same connection: a POST custom message goes
				// to its path (EndpointPoller.doRESTRequest), so the request line is the poller's own.
				endpointPoller := endpointstate.NewEndpointPoller(
					&routersession.Endpoint{NetworkAddress: nodeURL.Url, Enabled: true}, conn, nil, tc.chainID, spectypes.APIInterfaceRest,
				)
				_, err = endpointPoller.CustomMessage(ctx, tc.api, []byte(`{}`), http.MethodPost, tc.api)
				require.NoError(t, err)
				poller := requestLine(t)

				_, err = conn.SendRequest(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"x"}`), nil)
				require.NoError(t, err)
				post := requestLine(t)

				t.Logf("node url %q auth-query %q api %q: check %q, relay %q, poller %q, JSON-RPC POST %q", row.basePath, row.authQuery, tc.api, check, relay, poller, post)
				require.Equal(t, relay, check, "a check and a relay send one request line")
				require.Equal(t, relay, poller, "the REST endpoint poller sends the relay's request line")
				postPath, _, _ := strings.Cut(post, "?")
				relayPath, _, _ := strings.Cut(relay, "?")
				want := strings.TrimSuffix(postPath, "/")
				if tc.api != "/" {
					want += tc.api
				} else if want == "" {
					want = "/"
				}
				require.Equal(t, want, relayPath, "under the path the JSON-RPC POST of the node url itself is sent on")
			})
		}
	}
}

// TestNodeURLPath_TendermintChecksAndRelaysSendOneRequestLine is the test above for a Tendermint RPC
// URI GET: a provider's checks (the url's own chainlib proxy) and a relay send it on one request line,
// and that line is the one expected without the join: the path of the JSON-RPC POST of the node url
// itself (net/http's own, which no join builds) with the URI's path under it, and the node url's
// query, then the URI's, then the auth-query.
func TestNodeURLPath_TendermintChecksAndRelaysSendOneRequestLine(t *testing.T) {
	ctx := context.Background()
	const uri = "block?height=5"
	nodeBase, requestLine := recordingNode(t)
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(
		ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, http.NotFound, nil, "../../", nil,
	)
	require.NoError(t, err)
	t.Cleanup(closeServer)

	for _, row := range nodeURLPathRows {
		t.Run(row.basePath+" "+row.authQuery, func(t *testing.T) {
			nodeURL := common.NodeUrl{Url: nodeBase + row.basePath, AuthConfig: common.AuthConfig{AuthQuery: row.authQuery}}
			chainMessage, err := chainParser.ParseMsg(uri, nil, "", nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)

			newCheckRouter, err := chainlib.NewNodeUrlRouterFactory(1, &routersession.RPCProviderEndpoint{
				ChainID: "COSMOSHUB", ApiInterface: spectypes.APIInterfaceTendermintRPC, NodeUrls: []common.NodeUrl{nodeURL},
			})
			require.NoError(t, err)
			checkRouter, err := newCheckRouter(ctx, nodeURL, chainParser)
			require.NoError(t, err)
			_, _, _, err = checkRouter.SendNodeMsg(ctx, chainMessage, nil)
			require.NoError(t, err)
			check := requestLine(t)

			conn, err := routersession.NewDirectRPCConnection(ctx, nodeURL, 5, "")
			require.NoError(t, err)
			t.Cleanup(func() { _ = conn.Close() })
			sender := &DirectRPCRelaySender{directConnection: conn, endpointName: "node"}
			_, err = sender.SendDirectRelay(ctx, chainMessage, 5*time.Second)
			require.NoError(t, err)
			relay := requestLine(t)

			_, err = conn.SendRequest(ctx, []byte(`{"jsonrpc":"2.0","id":1,"method":"status"}`), nil)
			require.NoError(t, err)
			post := requestLine(t)

			t.Logf("node url %q auth-query %q: check %q, relay %q, JSON-RPC POST %q", row.basePath, row.authQuery, check, relay, post)
			require.Equal(t, relay, check, "a check and a relay send one request line")
			postPath, _, _ := strings.Cut(post, "?")
			query := []string{}
			if _, nodeQuery, found := strings.Cut(row.basePath, "?"); found {
				query = append(query, nodeQuery)
			}
			query = append(query, "height=5")
			if row.authQuery != "" {
				query = append(query, row.authQuery)
			}
			require.Equal(t, strings.TrimSuffix(postPath, "/")+"/block?"+strings.Join(query, "&"), relay,
				"the URI under the path the JSON-RPC POST of the node url itself is sent on, the node url's query first")
		})
	}
}
