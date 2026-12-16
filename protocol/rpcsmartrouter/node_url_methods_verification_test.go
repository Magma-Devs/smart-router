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
	"github.com/magma-Devs/smart-router/protocol/holdoff"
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
	// unknown are the methods the node answers with -32601 (forget).
	unknown map[string]bool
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
		forgotten := node.unknown[method]
		node.mu.Unlock()
		if fails {
			w.WriteHeader(status)
			return
		}
		var answer map[string]any
		switch {
		case len(only) > 0 && !slices.Contains(only, method), forgotten:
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

// forget makes the node answer method with -32601: it does not know the method.
func (n *listedNode) forget(method string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	if n.unknown == nil {
		n.unknown = map[string]bool{}
	}
	n.unknown[method] = true
	delete(n.status, method)
}

// answerAgain undoes failWith: the node answers method again.
func (n *listedNode) answerAgain(method string) {
	n.mu.Lock()
	defer n.mu.Unlock()
	delete(n.status, method)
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
// node, answering only eth_call and eth_chainId, says it does not know eth_getCode or
// eth_blockNumber. The rulebook fails only that method's route on such a reply (Q156), and the url's
// list already keeps those methods off it: the url, whose node told its chain, stays in rotation for
// eth_call.
func TestNodeUrlMethodsListBootKeepsTheUrlWhoseNodeDoesNotKnowTheCheckMethods(t *testing.T) {
	restricted := newListedNode(t, upArchive, "eth_call", "eth_chainId")
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "listed-only-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{
			{Url: restricted.url, Methods: []string{"eth_call"}},
		}},
	}, nil, nil)

	require.NotZero(t, restricted.counts()["eth_chainId"], "with no sibling, the url is asked its checks itself")
	require.NotZero(t, restricted.counts()["eth_getCode"])
	held, found := heldEndpoint(server, restricted.url)
	require.True(t, found, "the url is kept")
	require.False(t, held, "in rotation, not only a route's last url")

	const calls = 10
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Equal(t, calls, restricted.counts()["eth_call"])
}

// A node that answers only eth_call cannot tell its chain. With no other url in its provider entry
// to have told it, the url is refused, as it was before methods lists restricted the router's
// checks: its chain cannot be verified.
func TestNodeUrlMethodsListBootRefusesALoneUrlWhoseNodeCannotTellItsChain(t *testing.T) {
	other := newListedNode(t, upArchive)
	restricted := newListedNode(t, upArchive, "eth_call")
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		{Name: "full-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: other.url}}},
		{Name: "listed-only-provider", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{
			{Url: restricted.url, Methods: []string{"eth_call"}},
		}},
	}, nil, nil)

	require.NotZero(t, restricted.counts()["eth_chainId"], "asked its chain")
	_, found := heldEndpoint(server, restricted.url)
	require.False(t, found, "refused: its chain cannot be verified")

	const calls = 10
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Zero(t, restricted.counts()["eth_call"])
	require.Equal(t, calls, other.counts()["eth_call"])
}

// A node that answers only eth_call, in a provider entry whose other url is on another chain: no url
// of the entry told the chain, and the restricted url is refused with its sibling.
func TestNodeUrlMethodsListRefusesAUrlWhoseNodeCannotTellItsChainBesideAWrongChainSibling(t *testing.T) {
	restricted := newListedNode(t, upArchive, "eth_call")
	sibling := newListedNode(t, upWrongChain)
	provider := staticProvider("ETH1",
		common.NodeUrl{Url: restricted.url, Methods: []string{"eth_call"}},
		common.NodeUrl{Url: sibling.url},
	)
	admission, _ := validateProviderCollections(t.Context(), provider, liveParser(t, "ETH1", true), 20*time.Second)
	require.True(t, admission.URLRefused(0), "no url of the entry told the chain")
	require.ErrorContains(t, admission.URLRefusal(0), "its chain cannot be verified")
	require.True(t, admission.URLRefused(1), "on another chain")
}

// A restricted url whose sibling gives no verdict of its node, at boot, is asked the checks itself,
// by the rules of a check outside its list, and its own node decides: a node that answers every
// method is admitted, in rotation, as it would be with no list. The sibling cannot be dialed, its
// gateway answers 503, or it is on another chain and its other verdicts may be that chain's node's.
// A sibling whose checks decided nothing is held, a route's last url (Q156, MAG-6424); one on
// another chain is refused.
func TestNodeUrlMethodsListAsksTheRestrictedUrlItselfWhenItsSiblingGivesNoVerdict(t *testing.T) {
	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()
	every := []string{"eth_blockNumber", "eth_getBlockByNumber", "eth_getCode"}
	for _, tc := range []struct {
		name    string
		sibling func(t *testing.T) string
		// asked are the methods outside the restricted url's list it is asked: the checks whose
		// verdict it could not take, and the head read for the pruning check.
		asked []string
		// siblingHeld: the sibling's checks decided nothing, and it is held, not refused.
		siblingHeld bool
	}{
		{"the sibling is down", func(*testing.T) string { return closedURL }, every, true},
		{"the sibling's gateway answers 503", func(t *testing.T) string {
			gateway := newListedNode(t, upArchive)
			for _, method := range []string{"eth_chainId", "eth_blockNumber", "eth_getBlockByNumber", "eth_getCode"} {
				gateway.failWith(method, http.StatusServiceUnavailable)
			}
			return gateway.url
		}, every, true},
		// The sibling's node passed trustless-rpc, which the restricted url takes.
		{"the sibling's node fails its head read", func(t *testing.T) string {
			return newFakeUpstreams(t).httpURL("/s/" + upNoHead)
		}, []string{"eth_blockNumber", "eth_getBlockByNumber"}, true},
		{"the sibling is on another chain", func(t *testing.T) string { return newListedNode(t, upPrunedWrongChain).url }, every, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restricted := newListedNode(t, upArchive)
			provider := staticProvider("ETH1",
				common.NodeUrl{Url: restricted.url, Methods: []string{"eth_call"}},
				common.NodeUrl{Url: tc.sibling(t)},
			)
			admission, _ := validateProviderCollections(t.Context(), provider, liveParser(t, "ETH1", true), 20*time.Second)
			require.False(t, admission.URLRefused(0), "the restricted url's own node decides: %v", admission.URLRefusal(0))
			require.False(t, admission.URLHeld(0), "in rotation")
			require.Equal(t, !tc.siblingHeld, admission.URLRefused(1), "the sibling refused: %v", admission.URLRefusal(1))
			require.Equal(t, tc.siblingHeld, admission.URLHeld(1), "the sibling held")
			asked := restricted.others("eth_call", "eth_chainId")
			require.Equal(t, tc.asked, slices.Sorted(maps.Keys(asked)), "asked itself the checks it could not take")
		})
	}
}

// A sibling on another chain answers the archive check for that chain's node: the restricted url,
// whose own node is an ETH1 archive node, is asked the check itself and keeps archive.
func TestNodeUrlMethodsListKeepsArchiveOfARestrictedUrlBesideAWrongChainSibling(t *testing.T) {
	archiveNode := newListedNode(t, upArchive)
	wrong := newListedNode(t, upPrunedWrongChain)
	restricted := common.NodeUrl{Url: archiveNode.url, Methods: []string{"eth_call"}, Addons: []string{"archive"}}
	provider := staticProvider("ETH1", restricted, common.NodeUrl{Url: wrong.url, Addons: []string{"archive"}})
	admission, err := validateProviderCollections(t.Context(), provider, liveParser(t, "ETH1", true), 20*time.Second)
	require.NoError(t, err)
	require.False(t, admission.URLRefused(0))
	require.True(t, admission.URLRefused(1), "the sibling is on another chain")
	services, keep := admission.AdmittedServices(restricted)
	require.True(t, keep)
	require.Contains(t, services, "archive", "the archive verdict is the restricted url's own node's")
	require.NotZero(t, archiveNode.counts()["eth_getBlockByNumber"], "asked the archive check itself")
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
				if tc.siblingOn == upWrongChain {
					require.NotZero(t, restricted.counts()["eth_getCode"], "no verdict is taken from a sibling on another chain: the url is asked itself")
				}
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
// a url asked the check itself. The provider's node falls behind after boot: its head is below the
// pruning check's distance, and the restricted url, whose list leaves out eth_blockNumber, takes the
// sibling's pruning verdict, a wrong value its node gave in that very pass. The failed run is the
// sibling's alone (Rerun).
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

	up.become(restricted, upLowHead)
	up.become(sibling, upLowHead)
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

// Re-verification takes no verdict from a sibling whose node gave none: the restricted url is asked
// the check itself, and stays as its own node leaves it. After boot the sibling's gateway answers
// 503, or its node's head read fails; the restricted url's node answers every method, and the url
// stays in rotation, never refused. The sibling's checks decided nothing, so it keeps its place in
// rotation too (Q156, MAG-6424; it used to be refused on its grace).
func TestNodeUrlMethodsListReverifyAsksTheRestrictedUrlItselfWhenItsSiblingGivesNoVerdict(t *testing.T) {
	for _, tc := range []struct {
		name  string
		setup func(t *testing.T) (sibling string, fail func())
		asked []string
	}{
		{"the sibling's gateway answers 503", func(t *testing.T) (string, func()) {
			gateway := newListedNode(t, upArchive)
			return gateway.url, func() {
				for _, method := range []string{"eth_chainId", "eth_blockNumber", "eth_getBlockByNumber", "eth_getCode"} {
					gateway.failWith(method, http.StatusServiceUnavailable)
				}
			}
		}, []string{"eth_blockNumber", "eth_getBlockByNumber", "eth_getCode"}},
		// The sibling's node still passes trustless-rpc, which the restricted url takes.
		{"the sibling's node fails its head read", func(t *testing.T) (string, func()) {
			up := newFakeUpstreams(t)
			path := "/s/" + upArchive
			return up.httpURL(path), func() { up.become(path, upNoHead) }
		}, []string{"eth_blockNumber", "eth_getBlockByNumber"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			restricted := newListedNode(t, upArchive)
			siblingURL, fail := tc.setup(t)
			provider := staticProvider("ETH1",
				common.NodeUrl{Url: restricted.url, Methods: []string{"eth_call"}},
				common.NodeUrl{Url: siblingURL},
			)
			parser := liveParser(t, "ETH1", true)
			registry := newAdmissionRegistry()
			boot, err := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
			require.NoError(t, err)
			require.False(t, boot.URLRefused(0))
			require.Empty(t, restricted.others("eth_call", "eth_chainId"), "at boot the sibling's verdicts are taken")
			registry.record(provider, boot)

			fail()
			for pass := 1; pass <= reverifyDemoteThreshold; pass++ {
				admission, _ := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
				require.False(t, admission.URLRefused(0), "pass %d: %v", pass, admission.URLRefusal(0))
				require.False(t, admission.URLHeld(0), "pass %d", pass)
				registry.recordReverified(provider, admission)
			}
			got := registry.admissionFor(provider)
			require.False(t, got.URLRefused(0), "the restricted url's own node answers")
			require.False(t, got.URLRefused(1), "the sibling is not refused: its checks decided nothing")
			require.False(t, got.URLHeld(1), "and keeps its place in rotation")
			require.Equal(t, tc.asked, slices.Sorted(maps.Keys(restricted.others("eth_call", "eth_chainId"))), "asked itself the checks it could not take")
		})
	}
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

// A url a re-verification pass holds on a check outside its methods list that decided nothing keeps
// the state the relay path left it in (Q156): one the relay path disabled gets no fresh health budget
// from the pass. A url that passed does.
func TestNodeUrlMethodsListReverifyLeavesAHeldUrlDisabled(t *testing.T) {
	parser := liveParser(t, "ETH1", true)
	heldNode := newListedNode(t, upArchive)
	heldNode.failWith("eth_getCode", http.StatusServiceUnavailable)
	passingNode := newListedNode(t, upArchive)
	held := staticProvider("ETH1", common.NodeUrl{Url: heldNode.url, Methods: []string{"eth_call"}})
	held.Name = "held"
	passing := staticProvider("ETH1", common.NodeUrl{Url: passingNode.url})
	passing.Name = "passing"
	probe := func(provider *routersession.RPCStaticProviderEndpoint) reverifyProbe {
		started := time.Now()
		admission, err := validateProviderCollections(t.Context(), provider, parser, 20*time.Second)
		require.NoError(t, err)
		return reverifyProbe{provider: provider, admission: admission, validated: true, started: started}
	}
	heldProbe, passingProbe := probe(held), probe(passing)
	require.Equal(t, []int{0}, heldProbe.admission.HeldUndecidedURLs(), "trustless-rpc, asked outside the url's list, decided nothing")
	require.Empty(t, passingProbe.admission.HeldUndecidedURLs())

	disabled := func(name, url string) (*routersession.ConsumerSessionsWithProvider, *routersession.Endpoint) {
		endpoint := &routersession.Endpoint{NetworkAddress: url, Enabled: false, ConnectionRefusals: routersession.MaxConsecutiveConnectionAttempts}
		session := routersession.NewConsumerSessionWithProvider(name, []*routersession.Endpoint{endpoint}, 100, uint64(1), int64(1))
		session.StaticProvider = true
		return session, endpoint
	}
	heldSession, heldEndpoint := disabled(held.Name, heldNode.url)
	passingSession, passingEndpoint := disabled(passing.Name, passingNode.url)
	resetReverifiedHealth(&chainReverifyInputs{chainParser: parser}, reverifyTierStatic,
		map[uint64]*routersession.ConsumerSessionsWithProvider{0: heldSession, 1: passingSession},
		[]reverifyProbe{heldProbe, passingProbe})
	require.False(t, heldEndpoint.IsUsable(), "a check that decided nothing resurrects nothing")
	require.Equal(t, routersession.MaxConsecutiveConnectionAttempts, heldEndpoint.ConnectionRefusals)
	require.True(t, passingEndpoint.IsUsable(), "the url that passed is reset")
}

// A restricted url waits on its sibling before it is asked the checks it could not take. A sibling
// that holds every request until the pass's deadline leaves the restricted url no time to be asked
// them: they decided nothing, since the url only waited, and the url is held as a route's last url
// until a retry asks them, not refused as a url whose own checks the deadline cut off.
func TestNodeUrlMethodsListHoldsARestrictedUrlWhoseSiblingHangsPastTheDeadline(t *testing.T) {
	restricted := newListedNode(t, upArchive)
	up := newFakeUpstreams(t)
	provider := staticProvider("ETH1",
		common.NodeUrl{Url: restricted.url, Methods: []string{"eth_call"}},
		common.NodeUrl{Url: up.httpURL("/s/" + upHang)},
	)
	admission, _ := validateProviderCollections(t.Context(), provider, liveParser(t, "ETH1", true), 2*time.Second)
	require.False(t, admission.URLRefused(0), "%v", admission.URLRefusal(0))
	require.True(t, admission.URLHeld(0), "held until a retry asks the checks")
	require.Equal(t, []int{0}, admission.HeldUndecidedURLs())
	require.Empty(t, restricted.others("eth_call", "eth_chainId"), "the deadline came before the url was asked them")
}

// reverifyListedProvider runs three re-verification passes on provider, recording into admissions,
// and returns the admission after each pass.
func reverifyListedProvider(t *testing.T, provider *routersession.RPCStaticProviderEndpoint, admissions *admissionRegistry, before func(pass int)) []func(index int) (refused, held bool) {
	t.Helper()
	inputs := &chainReverifyInputs{
		chainParser:                liveParser(t, "ETH1", true),
		rpcEndpoint:                &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"},
		convertProvidersToSessions: fakeConvert,
		configuredStatic:           []*routersession.RPCStaticProviderEndpoint{provider},
		recordAdmission:            admissions.record,
		recordReverifiedAdmission:  admissions.recordReverified,
		admissionFor:               admissions.admissionFor,
		rateLimitHoldoff:           holdoff.NewRegistry(),
	}
	var passes []func(index int) (refused, held bool)
	for pass := 1; pass <= 3; pass++ {
		before(pass)
		active := map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}
		probeAndApplyReverification(t.Context(), inputs, active, reverifyTierStatic, 100)
		admission := admissions.admissionFor(provider)
		passes = append(passes, func(index int) (bool, bool) { return admission.URLRefused(index), admission.URLHeld(index) })
	}
	return passes
}

// A pass whose check outside the url's list decided nothing keeps the url as it was, its strikes
// included. A url on the wrong chain is struck at pass 1 and kept under the grace; pass 2 answers
// eth_chainId with an HTTP 500, which decided nothing; pass 3 finds the wrong chain again, its
// second strike, and refuses it, as main refuses at the second failed pass. Both urls of the
// provider are restricted to eth_call, so each is asked its own checks, and the provider keeps a
// url in rotation, which the url grace needs.
func TestNodeUrlMethodsListReverificationKeepsTheStrikesThroughAPassThatDecidedNothing(t *testing.T) {
	wrongChain := newListedNode(t, upWrongChain)
	healthy := newListedNode(t, upArchive)
	provider := staticProvider("ETH1",
		common.NodeUrl{Url: wrongChain.url, Methods: []string{"eth_call"}},
		common.NodeUrl{Url: healthy.url, Methods: []string{"eth_call"}},
	)
	passes := reverifyListedProvider(t, provider, newAdmissionRegistry(), func(pass int) {
		switch pass {
		case 2:
			wrongChain.failWith("eth_chainId", http.StatusInternalServerError)
		case 3:
			wrongChain.answerAgain("eth_chainId")
		}
	})
	refused, _ := passes[0](0)
	require.False(t, refused, "pass 1: the first strike, kept under the grace")
	refused, held := passes[1](0)
	require.False(t, refused, "pass 2 decided nothing")
	require.False(t, held, "pass 2 keeps the url as it was")
	refused, _ = passes[2](0)
	require.True(t, refused, "pass 3: the second strike refuses it")
	refused, _ = passes[2](1)
	require.False(t, refused, "the other url serves throughout")
}

// A url refused at re-verification stays refused through a later pass whose check outside its list
// decides nothing (Q156: "the URL keeps its state"), as main keeps it refused. The url on the wrong
// chain is struck at pass 1, refused at pass 2, and answers eth_chainId with an HTTP 500 at pass 3;
// it is not let back as a route's last url.
func TestNodeUrlMethodsListReverificationKeepsARefusedUrlRefusedThroughAPassThatDecidedNothing(t *testing.T) {
	wrongChain := newListedNode(t, upWrongChain)
	healthy := newListedNode(t, upArchive)
	provider := staticProvider("ETH1",
		common.NodeUrl{Url: wrongChain.url, Methods: []string{"eth_call"}},
		common.NodeUrl{Url: healthy.url, Methods: []string{"eth_call"}},
	)
	asked := 0
	passes := reverifyListedProvider(t, provider, newAdmissionRegistry(), func(pass int) {
		if pass == 3 {
			asked = wrongChain.counts()["eth_chainId"]
			wrongChain.failWith("eth_chainId", http.StatusInternalServerError)
		}
	})
	refused, _ := passes[1](0)
	require.True(t, refused, "setup: refused at pass 2, its second strike")
	require.Greater(t, wrongChain.counts()["eth_chainId"], asked, "pass 3 asked the url its chain again")
	refused, held := passes[2](0)
	require.True(t, refused, "pass 3 decided nothing: the url stays refused")
	require.False(t, held)
	refused, held = passes[2](1)
	require.False(t, refused, "the other url serves throughout")
	require.False(t, held)
}
