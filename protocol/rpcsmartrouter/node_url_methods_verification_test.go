package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// MAG-5861: a node url's `methods` list restricts the router's own traffic too. A url restricted
// to eth_call, whose node answers only eth_call, used to get eth_chainId, eth_getCode and
// eth_blockNumber at boot, fail verification and be dropped, so every eth_call went to the other
// url. Now the url takes its checks' verdicts from the provider's url that runs them, but for its
// own chain-id check, and gets no head polls while another url of the provider has them. These
// drive the real CreateSmartRouterEndpoint against fake nodes.

// listedNode is a fake ETH1 node that answers only the methods in `only` (every method when it
// is empty), as a node behind a method allowlist does, and counts each method it receives.
// Answers come from the per-url fakes' personality p (reply), with a result for any method p
// does not know. A method given a status (failWith) gets that bare HTTP status instead.
type listedNode struct {
	url    string
	mu     sync.Mutex
	seen   map[string]int
	status map[string]int
}

func newListedNode(t *testing.T, p string, only ...string) *listedNode {
	t.Helper()
	node := &listedNode{seen: map[string]int{}, status: map[string]int{}}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var request map[string]any
		_ = json.Unmarshal(raw, &request)
		method, _ := request["method"].(string)
		node.mu.Lock()
		node.seen[method]++
		status, fails := node.status[method]
		node.mu.Unlock()
		if fails {
			w.WriteHeader(status)
			return
		}
		var answer map[string]any
		switch {
		case len(only) > 0 && !slices.Contains(only, method):
			answer = map[string]any{"jsonrpc": "2.0", "id": request["id"], "error": map[string]any{"code": -32601, "message": "the method " + method + " does not exist/is not available"}}
		default:
			answer = reply(p, request)
			if _, failed := answer["error"]; failed {
				answer = map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": "0x1"}
			}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(server.Close)
	node.url = server.URL
	return node
}

// failWith makes the node answer method with a bare HTTP status.
func (n *listedNode) failWith(method string, status int) {
	n.mu.Lock()
	defer n.mu.Unlock()
	n.status[method] = status
}

func (n *listedNode) counts() map[string]int {
	n.mu.Lock()
	defer n.mu.Unlock()
	return maps.Clone(n.seen)
}

// others is every method the node received beside the ones named.
func (n *listedNode) others(named ...string) map[string]int {
	out := map[string]int{}
	for method, count := range n.counts() {
		if !slices.Contains(named, method) {
			out[method] = count
		}
	}
	return out
}

const ethCallParams = `[{"to":"0x1111111111111111111111111111111111111111","data":"0x"},"latest"]`

// The url restricted to eth_call is kept, gets no method its list leaves out but its own chain-id
// check, at boot or after, and takes every eth_call. Its node does not know eth_chainId, which
// costs the url nothing (Q156). Its other checks' verdicts are the sibling's, and the chain's head
// comes from the sibling's polls: the restricted url has no tracker of its own.
func TestNodeUrlMethodsListBootChecksTheRestrictedUrlAtItsSibling(t *testing.T) {
	sibling := newListedNode(t, upArchive)
	restricted := newListedNode(t, upArchive, "eth_call")
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{{
		Name: "listed-provider", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{
			{Url: restricted.url, Methods: []string{"eth_call"}},
			{Url: sibling.url},
		},
	}}, nil, nil)

	require.NotZero(t, sibling.counts()["eth_chainId"], "the sibling runs the provider's checks")
	require.Eventually(t, func() bool { return server.getLatestBlock() > 0 }, 10*time.Second, 20*time.Millisecond,
		"the chain's head comes from the sibling's polls")

	const calls = 10
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Equal(t, calls, restricted.counts()["eth_call"], "the restricted url is kept, and takes every eth_call")

	// The tracker reconcile and its first polls run within this.
	time.Sleep(time.Second)
	require.NotZero(t, restricted.counts()["eth_chainId"], "the url is asked its own chain: no other url answers for it")
	require.Empty(t, restricted.others("eth_call", "eth_chainId"), "no other method the url's list leaves out reaches it: no other check, no head poll")
	state, _, _ := server.endpointChainTrackerManager.GetTrackerState(restricted.url)
	require.Equal(t, endpointstate.EndpointChainTrackerNotTrackedByDesign, state, "the restricted url has no head poll of its own")
	_, tracked := server.endpointChainTrackerManager.GetTracker(sibling.url)
	require.True(t, tracked, "the sibling keeps its tracker")
}

// A restricted url with no other url in its provider entry to read the head is polled as any url
// is: the entry's head comes from nowhere else. Its node answers every method, as the docs ask of
// a url with a list, and the chain's head is the node's.
func TestNodeUrlMethodsListBootPollsTheRestrictedUrlWithNoSiblingReadingTheHead(t *testing.T) {
	restricted := newListedNode(t, upArchive)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{{
		Name: "listed-only-provider", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{{Url: restricted.url, Methods: []string{"eth_call", "eth_estimateGas"}}},
	}}, nil, nil)

	require.Eventually(t, func() bool {
		state, _, _ := server.endpointChainTrackerManager.GetTrackerState(restricted.url)
		return state == endpointstate.EndpointChainTrackerPolling
	}, 10*time.Second, 20*time.Millisecond, "the url has a tracker that polls")
	require.Eventually(t, func() bool { return server.getLatestBlock() > 0 }, 10*time.Second, 20*time.Millisecond,
		"the chain's head comes from the url's own polls")
	require.NotZero(t, restricted.counts()["eth_blockNumber"])
}

// With no url of the provider running the checks, the restricted url is asked them anyway, and its
// node, answering only eth_call, says it does not know eth_chainId, eth_getCode or eth_blockNumber.
// The rulebook fails only that method's route on such a reply (Q156), and the url's list already
// keeps those methods off it: the url stays in rotation for eth_call.
func TestNodeUrlMethodsListBootKeepsTheUrlWhoseNodeDoesNotKnowTheCheckMethods(t *testing.T) {
	restricted := newListedNode(t, upArchive, "eth_call")
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "listed-only-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{
			{Url: restricted.url, Methods: []string{"eth_call"}},
		}},
	}, nil, nil)

	require.NotZero(t, restricted.counts()["eth_chainId"], "with no sibling, the url is asked its checks itself")
	held, found := heldEndpoint(server, restricted.url)
	require.True(t, found, "the url is kept")
	require.False(t, held, "in rotation, not only a route's last url")

	const calls = 10
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Equal(t, calls, restricted.counts()["eth_call"])
}

// A restricted url with no sibling whose node answers eth_chainId with another chain's id fails
// chain-id and is refused, as before: a wrong chain id is a failure whatever the url's list says.
func TestNodeUrlMethodsListBootRefusesTheUrlWhoseNodeIsOnTheWrongChain(t *testing.T) {
	other := newListedNode(t, upArchive)
	restricted := newListedNode(t, upWrongChain)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "full-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: other.url}}},
		{Name: "listed-only-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{
			{Url: restricted.url, Methods: []string{"eth_call"}},
		}},
	}, nil, nil)

	require.NotZero(t, restricted.counts()["eth_chainId"])
	_, found := heldEndpoint(server, restricted.url)
	require.False(t, found, "refused")

	const calls = 10
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Zero(t, restricted.counts()["eth_call"])
	require.Equal(t, calls, other.counts()["eth_call"])
}

// A restricted url with no sibling whose node answers eth_chainId with an HTTP 500 has a chain-id
// verdict that decided nothing. The url is held, not refused (Q156: an inconclusive boot check
// admits the url as a step-4 candidate): as the chain's only url it still serves eth_call (Part I:
// no boot check removes the last provider that can serve a method).
func TestNodeUrlMethodsListBootHoldsTheUrlWhoseCheckDecidesNothing(t *testing.T) {
	restricted := newListedNode(t, upArchive)
	restricted.failWith("eth_chainId", http.StatusInternalServerError)
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "listed-only-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{
			{Url: restricted.url, Methods: []string{"eth_call"}},
		}},
	}, nil, nil)

	require.NotZero(t, restricted.counts()["eth_chainId"])
	held, found := heldEndpoint(server, restricted.url)
	require.True(t, found, "kept")
	require.True(t, held, "held out of rotation until chain-id passes")

	const calls = 10
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Equal(t, calls, restricted.counts()["eth_call"], "the route's last url serves")
}

// A url's chain is its own (MAG-5861): no url takes another url's chain-id verdict. A restricted
// url whose node answers another chain's id is refused, whatever its sibling answers and wherever
// the sibling sits in the provider's urls; a restricted url whose node answers the chain's id is
// kept, though its sibling is on another chain and refused.
func TestNodeUrlMethodsListBootAsksEveryUrlItsOwnChain(t *testing.T) {
	for _, restrictedFirst := range []bool{true, false} {
		for _, tc := range []struct {
			name                    string
			restrictedOn, siblingOn string
			restrictedKept          bool
		}{
			{"the restricted url on another chain", upWrongChain, upArchive, false},
			{"the sibling on another chain", upArchive, upWrongChain, true},
		} {
			name := tc.name + ", sibling second"
			if !restrictedFirst {
				name = tc.name + ", sibling first"
			}
			t.Run(name, func(t *testing.T) {
				other := newListedNode(t, upArchive)
				restricted := newListedNode(t, tc.restrictedOn)
				sibling := newListedNode(t, tc.siblingOn)
				urls := []common.NodeUrl{{Url: restricted.url, Methods: []string{"eth_call"}}, {Url: sibling.url}}
				if !restrictedFirst {
					slices.Reverse(urls)
				}
				server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
					{Name: "full-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: other.url}}},
					{Name: "listed-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: urls},
				}, nil, nil)

				require.NotZero(t, restricted.counts()["eth_chainId"], "the restricted url is asked its own chain")
				_, restrictedFound := heldEndpoint(server, restricted.url)
				_, siblingFound := heldEndpoint(server, sibling.url)
				require.Equal(t, tc.restrictedKept, restrictedFound, "the restricted url's own node decides")
				require.Equal(t, !tc.restrictedKept, siblingFound, "the sibling's own node decides")

				const calls = 10
				for range calls {
					relayMethod(t, server, "eth_call", ethCallParams)
				}
				if tc.restrictedKept {
					require.NotZero(t, restricted.counts()["eth_call"])
				} else {
					require.Zero(t, restricted.counts()["eth_call"], "refused: its node is on another chain")
				}
			})
		}
	}
}

// Re-verification refuses a restricted url with its sibling, on the sibling's grace, as it would
// a url asked the check itself. The provider's node loses its head after boot: the sibling's head
// read fails, and the restricted url, whose list leaves out eth_blockNumber, takes the sibling's
// pruning verdict, found in that very pass. The failed run is the sibling's alone (Rerun).
func TestNodeUrlMethodsListReverifyRefusesTheRestrictedUrlWithItsSibling(t *testing.T) {
	up := newFakeUpstreams(t)
	restricted, sibling := "/v/a/"+upArchive, "/v/b/"+upArchive
	provider := staticProvider("ETH1",
		common.NodeUrl{Url: up.httpURL(restricted), Methods: []string{"eth_call"}},
		common.NodeUrl{Url: up.httpURL(sibling)},
		common.NodeUrl{Url: up.httpURL("/v/c/" + upArchive)},
	)
	parser := liveParser(t, "ETH1", true)
	registry := newAdmissionRegistry()
	boot, err := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
	require.NoError(t, err)
	require.False(t, boot.URLRefused(0))
	registry.record(provider, boot)

	up.become(restricted, upNoHead)
	up.become(sibling, upNoHead)
	for pass := 1; pass <= reverifyDemoteThreshold; pass++ {
		admission, _ := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
		require.True(t, admission.URLRefused(0), "pass %d: the sibling's failure refuses the restricted url", pass)
		require.True(t, admission.URLRefusalRan(0), "pass %d: the sibling ran the check this pass", pass)
		require.False(t, admission.Rerun().URLRefused(0), "pass %d: the failed run is the sibling's", pass)
		registry.recordReverified(provider, admission)
		got := registry.admissionFor(provider)
		last := pass == reverifyDemoteThreshold
		require.Equal(t, last, got.URLRefused(1), "pass %d: the sibling, under its grace until the last pass", pass)
		require.Equal(t, last, got.URLRefused(0), "pass %d: the restricted url, on the sibling's grace", pass)
	}
	require.False(t, registry.admissionFor(provider).URLRefused(2), "the provider's healthy url stays")
	require.NotContains(t, up.methods("http", restricted), "eth_blockNumber", "the restricted url's head is never read")
}

// Re-verification leaves a url as it was on a check asked outside its methods list that decided
// nothing (Q156). Both urls' lists leave out eth_blockNumber, so neither runs the pruning check for
// the other, and each is asked it. One node's head read starts failing with -32000 after boot: a
// url the router had in rotation stays in rotation, unrefused and unstruck, and the check is run
// again on the backoff. A url boot held on the same verdict stays held.
func TestNodeUrlMethodsListReverifyKeepsTheUrlsStateOnAnUndecidedCheck(t *testing.T) {
	for _, tc := range []struct {
		name      string
		failsBoot bool
	}{
		{"in rotation at boot", false},
		{"held at boot", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstreams(t)
			path := "/n/a/" + upArchive
			if tc.failsBoot {
				path = "/n/a/" + upNoHead
			}
			provider := staticProvider("ETH1",
				common.NodeUrl{Url: up.httpURL(path), Methods: []string{"eth_call"}},
				common.NodeUrl{Url: up.httpURL("/n/b/" + upArchive), Methods: []string{"eth_call"}},
			)
			parser := liveParser(t, "ETH1", true)
			registry := newAdmissionRegistry()
			boot, err := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
			require.NoError(t, err)
			require.False(t, boot.URLRefused(0))
			require.Equal(t, tc.failsBoot, boot.URLHeld(0), "boot holds a url on an undecided check")
			registry.record(provider, boot)

			up.become(path, upNoHead)
			for pass := 1; pass <= reverifyDemoteThreshold+1; pass++ {
				admission, _ := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
				require.True(t, admission.URLHeld(0), "pass %d: the pass itself holds the url", pass)
				require.Contains(t, admission.Retries(), chainlib.CheckID{Name: "pruning"}, "pass %d: run again on the backoff", pass)
				registry.recordReverified(provider, admission)
				got := registry.admissionFor(provider)
				require.False(t, got.URLRefused(0), "pass %d: never refused on a check that decided nothing", pass)
				require.Equal(t, tc.failsBoot, got.URLHeld(0), "pass %d: the url keeps the state it had", pass)
			}
		})
	}
}
