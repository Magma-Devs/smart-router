package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// MAG-5667, MAG-5587's reproduction: one provider with three node urls, B and C restricted to
// eth_call. Each of four methods is sent 12 times. eth_call reaches only B and C, every other
// method only A, whatever order the urls are listed in.

// methodNode is a fake ETH1 node that answers every method and counts each method it receives.
type methodNode struct {
	url  string
	mu   sync.Mutex
	seen map[string]int
}

func newMethodNode(t *testing.T) *methodNode {
	t.Helper()
	node := &methodNode{seen: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var request map[string]any
		_ = json.Unmarshal(raw, &request)
		method, _ := request["method"].(string)
		node.mu.Lock()
		node.seen[method]++
		node.mu.Unlock()
		answer := reply(upArchive, request)
		if _, failed := answer["error"]; failed {
			// The boot's checks get the archive node's answers; the methods under test get a result.
			answer = map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": "0x1"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(server.Close)
	node.url = server.URL
	return node
}

func (n *methodNode) counts() map[string]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return maps.Clone(n.seen)
}

func relayMethod(t *testing.T, server *RPCSmartRouterServer, method, params string) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode, method)
}

func TestNodeUrlMethodsListPartitionsRelaysByMethod(t *testing.T) {
	const address = `"0x1111111111111111111111111111111111111111"`
	params := map[string]string{
		"eth_call":                `[{"to":` + address + `,"data":"0x"},"latest"]`,
		"eth_getBalance":          `[` + address + `,"latest"]`,
		"eth_getCode":             `[` + address + `,"latest"]`,
		"eth_getTransactionCount": `[` + address + `,"latest"]`,
	}
	methods := []string{"eth_call", "eth_getBalance", "eth_getCode", "eth_getTransactionCount"}
	const perMethod = 12

	for _, order := range []struct {
		name string
		urls func(a, b, c common.NodeUrl) []common.NodeUrl
	}{
		{"A, then B and C with methods (run 1)", func(a, b, c common.NodeUrl) []common.NodeUrl { return []common.NodeUrl{a, b, c} }},
		{"B with methods first, then A, then C (run 4)", func(a, b, c common.NodeUrl) []common.NodeUrl { return []common.NodeUrl{b, a, c} }},
	} {
		t.Run(order.name, func(t *testing.T) {
			a, b, c := newMethodNode(t), newMethodNode(t), newMethodNode(t)
			server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{{
				Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc",
				NodeUrls: order.urls(
					common.NodeUrl{Url: a.url},
					common.NodeUrl{Url: b.url, Methods: []string{"eth_call"}},
					common.NodeUrl{Url: c.url, Methods: []string{"eth_call"}},
				),
			}}, nil, nil)
			before := [3]map[string]int{a.counts(), b.counts(), c.counts()}

			for range perMethod {
				for _, method := range methods {
					relayMethod(t, server, method, params[method])
				}
			}

			after := [3]map[string]int{a.counts(), b.counts(), c.counts()}
			got := map[string][3]int{}
			for _, method := range methods {
				got[method] = [3]int{
					after[0][method] - before[0][method],
					after[1][method] - before[1][method],
					after[2][method] - before[2][method],
				}
			}
			call := got["eth_call"]
			require.Zero(t, call[0], "A has no methods list, and eth_call goes to the urls that name it")
			require.Equal(t, perMethod, call[1]+call[2], "B and C take every eth_call between them")
			for _, method := range methods[1:] {
				require.Equal(t, [3]int{perMethod, 0, 0}, got[method], "[A, B, C] %s: B and C take only eth_call", method)
			}
		})
	}
}

// relayMethodStatus sends method through the listener with headers, as a client would, and returns
// the reply's HTTP status.
func relayMethodStatus(t *testing.T, server *RPCSmartRouterServer, method, params string, headers map[string]string) int {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":%s}`, method, params)
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	for name, value := range headers {
		request.Header.Set(name, value)
	}
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	return response.StatusCode
}

// switchOffURL takes the booted endpoint for url out of rotation, as repeated relay failures do.
func switchOffURL(t *testing.T, server *RPCSmartRouterServer, url string) *routersession.Endpoint {
	t.Helper()
	for _, direct := range server.sessionManager.GetAllDirectRPCEndpoints() {
		if direct.Endpoint.NetworkAddress != url {
			continue
		}
		for range routersession.MaxConsecutiveConnectionAttempts {
			direct.Endpoint.MarkUnhealthy(routersession.EndpointDisableUnreachable)
		}
		require.False(t, direct.Endpoint.IsEnabled())
		return direct.Endpoint
	}
	require.Failf(t, "no booted endpoint", "url %s", url)
	return nil
}

const methodsTestBalanceParams = `["0x1111111111111111111111111111111111111111","latest"]`

// 787-1, through the real boot: one provider, A with no list switched off, B restricted to
// eth_call. eth_getBalance has no url in rotation on the provider, and B keeps it unblocked. The
// last chance lends A, which answers (and its answer brings A back, as any lent url's does). Before,
// the client got HTTP 500 "No pairings available." and no node was asked.
func TestNodeUrlMethodsListLendsAMethodWhoseUrlsAreOut(t *testing.T) {
	a, b := newMethodNode(t), newMethodNode(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{{
		Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{{Url: a.url}, {Url: b.url, Methods: []string{"eth_call"}}},
	}}, nil, nil)
	catchAll := switchOffURL(t, server, a.url)
	beforeA, beforeB := a.counts()["eth_getBalance"], b.counts()["eth_getBalance"]
	require.False(t, catchAll.IsEnabled(), "premise: A is still off when the request arrives, so only a lend reaches it")

	require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getBalance", methodsTestBalanceParams, nil))
	require.Equal(t, beforeA+1, a.counts()["eth_getBalance"], "A is lent the request")
	require.Equal(t, beforeB, b.counts()["eth_getBalance"], "B takes only eth_call")
}

// 787-1 with stickiness, through the real boot: sessions are pinned while every url is up, then the
// first provider's url for eth_getBalance goes out. A session pinned to it moves to the second
// provider, as from a blocked provider. Before, every eth_getBalance of those sessions got HTTP 500.
func TestNodeUrlMethodsListMovesAStickySessionWhoseUrlsForTheMethodAreOut(t *testing.T) {
	const sessions = 16
	a, b, c := newMethodNode(t), newMethodNode(t), newMethodNode(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: a.url}, {Url: b.url, Methods: []string{"eth_call"}}}},
		{Name: "fakeprovider2", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: c.url}}},
	}, nil, nil)
	sticky := func(i int) map[string]string {
		return map[string]string{common.STICKINESS_HEADER_NAME: fmt.Sprintf("session-%d", i)}
	}
	beforeA := a.counts()["eth_getBalance"]
	for i := range sessions {
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getBalance", methodsTestBalanceParams, sticky(i)))
	}
	require.Positive(t, a.counts()["eth_getBalance"]-beforeA, "premise: some sessions are pinned to the first provider")

	switchOffURL(t, server, a.url)
	for i := range sessions {
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getBalance", methodsTestBalanceParams, sticky(i)), "session %d", i)
	}
}

// 787-2, through the real boot: the second provider's only url is restricted to eth_call, so it has
// no url for eth_getBalance at all. A sticky session is never pinned to it for eth_getBalance, and
// every request is served. Before, about half the sessions were pinned to it and failed both
// requests with HTTP 500.
func TestNodeUrlMethodsListNeverPinsAStickySessionWhereTheMethodHasNoUrl(t *testing.T) {
	const sessions = 16
	a, b := newMethodNode(t), newMethodNode(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: a.url}}},
		{Name: "fakeprovider2", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: b.url, Methods: []string{"eth_call"}}}},
	}, nil, nil)
	beforeB := b.counts()["eth_getBalance"]
	for i := range sessions {
		headers := map[string]string{common.STICKINESS_HEADER_NAME: fmt.Sprintf("session-%d", i)}
		for request := range 2 {
			require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getBalance", methodsTestBalanceParams, headers), "session %d, request %d", i, request)
		}
	}
	require.Equal(t, beforeB, b.counts()["eth_getBalance"], "the eth_call url never takes eth_getBalance")
}

// MAG-5857, through the real boot: a router-select-provider sent with
// router-select-provider-allow-retry: true names a first choice. When the named provider's only url
// lists other methods, the request goes to the rest of the pool and is answered. A strict selection
// of the same provider is refused, and neither node is asked.
func TestNodeUrlMethodsListAnAllowRetrySelectionFailsOverWhereTheMethodHasNoUrl(t *testing.T) {
	a, b := newMethodNode(t), newMethodNode(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: a.url}}},
		{Name: "fakeprovider2", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: b.url, Methods: []string{"eth_call"}}}},
	}, nil, nil)
	pin := map[string]string{common.SELECT_PROVIDER_HEADER_NAME: "fakeprovider2"}
	allowRetry := map[string]string{common.SELECT_PROVIDER_HEADER_NAME: "fakeprovider2", common.SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME: "true"}

	beforeA, beforeB := a.counts()["eth_getBalance"], b.counts()["eth_getBalance"]
	require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getBalance", methodsTestBalanceParams, allowRetry))
	require.Equal(t, beforeA+1, a.counts()["eth_getBalance"], "the rest of the pool answers")
	require.Equal(t, beforeB, b.counts()["eth_getBalance"], "the eth_call url never takes eth_getBalance")

	require.NotEqual(t, http.StatusOK, relayMethodStatus(t, server, "eth_getBalance", methodsTestBalanceParams, pin), "a strict selection is refused")
	require.Equal(t, beforeA+1, a.counts()["eth_getBalance"], "a strict selection is not served by another provider")
}

// MAG-5857, through the real boot: the second provider's only url lists eth_newFilter and
// eth_getFilterChanges. A sticky session that creates its filter there and then sends eth_blockNumber,
// which that provider has no url for, still reads its filter there: the eth_blockNumber is served by
// the other provider and the session keeps its node. When the session moved instead, every such
// session read its filter on the node that never created it.
func TestNodeUrlMethodsListAStickySessionReadsItsFilterWhereItCreatedIt(t *testing.T) {
	const sessions = 16
	a, b := newMethodNode(t), newMethodNode(t)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: a.url}}},
		{Name: "fakeprovider2", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: b.url, Methods: []string{"eth_newFilter", "eth_getFilterChanges"}}}},
	}, nil, nil)
	before := b.counts()
	for i := range sessions {
		headers := map[string]string{common.STICKINESS_HEADER_NAME: fmt.Sprintf("filter-session-%d", i)}
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_newFilter", `[{}]`, headers), "session %d", i)
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_blockNumber", `[]`, headers), "session %d", i)
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getFilterChanges", `["0x1"]`, headers), "session %d", i)
	}
	after := b.counts()
	created := after["eth_newFilter"] - before["eth_newFilter"]
	require.Positive(t, created, "premise: some sessions created their filter on the second provider")
	require.Equal(t, created, after["eth_getFilterChanges"]-before["eth_getFilterChanges"], "each of those sessions read its filter there")
}

// MAG-5857, through the real boot, with three providers that could take the session's other methods.
// The first provider's only url lists the filter methods, and the others' lists leave them out, so every
// session's eth_newFilter pins the first provider. Each session's eth_getBalance and
// eth_getTransactionCount, which the first provider has no url for, then all go to one node, its gap
// pin, and its filter is still read on the first provider. Sessions run one after another, so each
// node's counts show which node a session used. Served by ordinary selection each time, a session's
// reads scattered across the three.
func TestNodeUrlMethodsListAStickySessionsOtherMethodsGoToOneNode(t *testing.T) {
	const sessions, rounds = 8, 3
	filters, b, c, d := newMethodNode(t), newMethodNode(t), newMethodNode(t), newMethodNode(t)
	reads := []string{"eth_getBalance", "eth_getTransactionCount"}
	others := []*methodNode{b, c, d}
	providers := []*routersession.RPCStaticProviderEndpoint{
		{Name: "fakeprovider1", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: filters.url, Methods: []string{"eth_newFilter", "eth_getFilterChanges"}}}},
	}
	for i, node := range others {
		providers = append(providers, &routersession.RPCStaticProviderEndpoint{
			Name: fmt.Sprintf("fakeprovider%d", i+2), ChainID: "ETH1", ApiInterface: "jsonrpc",
			NodeUrls: []common.NodeUrl{{Url: node.url, Methods: reads}},
		})
	}
	server := bootETH1Endpoint(t, providers, nil, nil)
	readCounts := func() [3]int {
		var counts [3]int
		for i, node := range others {
			seen := node.counts()
			counts[i] = seen[reads[0]] + seen[reads[1]]
		}
		return counts
	}

	for i := range sessions {
		headers := map[string]string{common.STICKINESS_HEADER_NAME: fmt.Sprintf("gap-session-%d", i)}
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_newFilter", `[{}]`, headers), "session %d", i)
		before := readCounts()
		for range rounds {
			require.Equal(t, http.StatusOK, relayMethodStatus(t, server, reads[0], methodsTestBalanceParams, headers), "session %d", i)
			require.Equal(t, http.StatusOK, relayMethodStatus(t, server, reads[1], methodsTestBalanceParams, headers), "session %d", i)
		}
		after := readCounts()
		used := 0
		for node := range others {
			if delta := after[node] - before[node]; delta > 0 {
				used++
				require.Equal(t, 2*rounds, delta, "session %d: the node that took a read took them all", i)
			}
		}
		require.Equal(t, 1, used, "session %d: its reads went to one node", i)
		filterReads := filters.counts()["eth_getFilterChanges"]
		require.Equal(t, http.StatusOK, relayMethodStatus(t, server, "eth_getFilterChanges", `["0x1"]`, headers), "session %d", i)
		require.Equal(t, filterReads+1, filters.counts()["eth_getFilterChanges"], "session %d: the filter is read where it was created", i)
	}
}
