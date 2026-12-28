package rpcsmartrouter

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// MAG-6848: a url is judged by blocks the chain could have reached. These tests play a pod against a
// real ChainState, and keep each url's stall evidence with the monitor's own rule
// (EndpointObservation.NoteAnsweredBlock) and the ceiling ChainState gives it.

const (
	ethPoll  = 6 * time.Second
	ethBlock = 12 * time.Second
	ethGrace = 72 * time.Second // 6 block times
	ethBase  = int64(20_000_000)
	// absurdBlock is what a Sui GraphQL url once answered in place of its height (MAG-4373).
	absurdBlock = int64(6_238_095_088)
)

// ethPod plays an ETH1 pod: 12 s blocks, an outlier limit of 100 blocks. Every url answers every 6 s,
// the consensus tick runs once a block, mid-block, and the head-stall step runs after every poll.
type ethPod struct {
	clk   *manualClock
	rpcss *RPCSmartRouterServer
	eps   []*routersession.EndpointWithDirectConnection
	obs   stallObs
	last  map[string]int64
	snap  map[string]endpointstate.EndpointObservation
	at    time.Duration
}

func newEthPod(urls ...string) *ethPod {
	clk := &manualClock{t: time.Unix(1_758_784_000, 0)}
	cs := chainstate.NewWithClock("ETH1", chainstate.DefaultConfig(ethBlock), clk.now)
	p := &ethPod{
		clk: clk, rpcss: &RPCSmartRouterServer{chainState: cs}, obs: stallObs{},
		last: map[string]int64{}, snap: map[string]endpointstate.EndpointObservation{},
	}
	for _, url := range urls {
		p.eps = append(p.eps, ep(url, "vendor-"+url, true))
	}
	return p
}

// poll plays one poll: every url in heads answers its block, then the consensus tick (once a block)
// and the head-stall step.
func (p *ethPod) poll(heads map[string]int64) headStallResult {
	p.at += ethPoll
	p.clk.advance(ethPoll)
	for _, e := range p.eps {
		url := e.Endpoint.NetworkAddress
		block, answered := heads[url]
		if !answered {
			continue
		}
		ceiling, _ := p.rpcss.chainState.GetAnswerCeiling()
		obs := p.obs[url]
		obs.NoteAnsweredBlock(block, ceiling, p.clk.now(), true)
		p.obs[url] = obs
		p.rpcss.onTipObservation(url, block, p.last[url] == block)
		p.rpcss.onEndpointAnswer(url, block)
		p.last[url] = block
		p.snap[url] = endpointstate.EndpointObservation{LatestBlock: block, ObservedAt: p.clk.now()}
	}
	if p.at%ethBlock == ethPoll {
		p.rpcss.chainState.Recompute(consensusObservations(p.snap, p.rpcss.excludedFromConsensus))
	}
	return runHeadStallStep(p.eps, p.obs.get, p.rpcss.headStallChainTip(false), stallN, ethGrace, p.clk.now(), false,
		nil, &p.rpcss.headStall, nil)
}

// pollFor plays d of polls, with the heads each poll's chain head gives.
func (p *ethPod) pollFor(d time.Duration, heads func(head int64) map[string]int64) (res headStallResult) {
	for end := p.at + d; p.at < end; {
		step := p.poll(heads(p.head()))
		res.added += step.added
		res.removed += step.removed
		res.kept += step.kept
		res.released += step.released
	}
	return res
}

func (p *ethPod) head() int64 { return ethBase + int64(p.at/ethBlock) }

// A url answers a block far above the chain once, goes back to the real head, then freezes. It is
// marked like any frozen url, and the two urls at the head stay in rotation.
func TestHeadStall_AURLThatOnceAnsweredFarTooHighIsMarkedWhenItFreezes(t *testing.T) {
	const liar, h1, h2 = "https://once-lied", "https://honest-1", "https://honest-2"
	allAtHead := func(head int64) map[string]int64 { return map[string]int64{liar: head, h1: head, h2: head} }

	for name, before := range map[string]time.Duration{
		"after the tip was checked":            5 * time.Minute,
		"as the pod's first answer, unchecked": 0,
	} {
		t.Run(name, func(t *testing.T) {
			p := newEthPod(liar, h1, h2)
			require.Equal(t, headStallResult{}, p.pollFor(before, allAtHead))
			head := p.head()
			require.Equal(t, headStallResult{}, p.poll(map[string]int64{liar: absurdBlock, h1: head, h2: head}))
			require.Equal(t, headStallResult{}, p.pollFor(3*time.Minute, allAtHead), "back at the head, nothing is stuck")

			frozenOn := p.head() - 3
			res := p.pollFor(5*time.Minute, func(head int64) map[string]int64 {
				return map[string]int64{liar: frozenOn, h1: head, h2: head}
			})
			require.Equal(t, headStallResult{added: 1}, res, "marked once, and it stays out (highest block seen %d)", p.obs[liar].HighestBlockSeen)
			require.True(t, p.rpcss.headStall.isStalled(liar))
			require.False(t, p.rpcss.headStall.isStalled(h1))
			require.False(t, p.rpcss.headStall.isStalled(h2))

			require.Equal(t, headStallResult{removed: 1}, p.pollFor(time.Minute, allAtHead), "and it comes back when it moves")
		})
	}
}

// A frozen node that answers two frozen blocks in turn, as Solana does with its confirmed and its
// finalized slot, is marked once and does not come back on the higher of the two, whatever it
// answered before it froze.
func TestHeadStall_AURLThatOnceLiedAndAlternatesIsMarkedOnce(t *testing.T) {
	const liar, h1, h2 = "https://once-lied", "https://honest-1", "https://honest-2"
	p := newEthPod(liar, h1, h2)
	p.pollFor(5*time.Minute, func(head int64) map[string]int64 { return map[string]int64{liar: head, h1: head, h2: head} })
	head := p.head()
	p.poll(map[string]int64{liar: absurdBlock, h1: head, h2: head})

	confirmed, finalized, polls := head, head-2, 0
	res := p.pollFor(10*time.Minute, func(head int64) map[string]int64 {
		polls++
		block := confirmed
		if polls%2 == 0 {
			block = finalized
		}
		return map[string]int64{liar: block, h1: head, h2: head}
	})
	require.Equal(t, headStallResult{added: 1}, res)
	require.True(t, p.rpcss.headStall.isStalled(liar))
}

// A url that is out can recover further ahead of the tip than an answer may be: the two urls that
// hold the tip are syncing, far behind the chain. It votes on no tip while it is out, so nothing but
// its own answer can bring it back. It comes back at once and is not marked again.
func TestHeadStall_AURLThatRecoversFarAheadOfALaggingTipComesBack(t *testing.T) {
	const stuck, s1, s2 = "https://recovers", "https://syncing-1", "https://syncing-2"
	p := newEthPod(stuck, s1, s2)
	p.pollFor(5*time.Minute, func(head int64) map[string]int64 { return map[string]int64{stuck: head, s1: head, s2: head} })
	frozenOn := p.head()
	res := p.pollFor(5*time.Minute, func(head int64) map[string]int64 {
		return map[string]int64{stuck: frozenOn, s1: head, s2: head}
	})
	require.Equal(t, headStallResult{added: 1}, res)

	const lag = 5_000
	ceiling, ok := p.rpcss.chainState.GetAnswerCeiling()
	require.True(t, ok)
	require.Greater(t, p.head()+lag, ceiling, "the url's real head is past what the tip allows")
	res = p.pollFor(10*time.Minute, func(head int64) map[string]int64 {
		return map[string]int64{stuck: head + lag, s1: head, s2: head}
	})
	require.Equal(t, headStallResult{removed: 1}, res, "back once, and never marked while it answers its own head")
	require.False(t, p.rpcss.headStall.isStalled(stuck))
	require.Equal(t, frozenOn, p.obs[stuck].HighestBlockSeen, "no answer past the ceiling is taken as its highest block")
}

// A stuck url that answers one absurd block comes back on it, as nothing tells that answer from a
// recovery, and is out again at its next answer.
func TestHeadStall_AStuckURLThatLiesIsOutAgainAtItsNextAnswer(t *testing.T) {
	const stuck, h1, h2 = "https://stuck", "https://honest-1", "https://honest-2"
	p := newEthPod(stuck, h1, h2)
	p.pollFor(5*time.Minute, func(head int64) map[string]int64 { return map[string]int64{stuck: head, h1: head, h2: head} })
	frozenOn := p.head()
	frozen := func(head int64) map[string]int64 { return map[string]int64{stuck: frozenOn, h1: head, h2: head} }
	require.Equal(t, headStallResult{added: 1}, p.pollFor(5*time.Minute, frozen))

	head := p.head()
	require.Equal(t, headStallResult{removed: 1}, p.poll(map[string]int64{stuck: absurdBlock, h1: head, h2: head}))
	require.Equal(t, headStallResult{added: 1}, p.poll(frozen(p.head())))
	require.Equal(t, headStallResult{}, p.pollFor(5*time.Minute, frozen))
	require.True(t, p.rpcss.headStall.isStalled(stuck))
}

// movingHeadUpstream is an ETH1 node whose eth_blockNumber answers head.
func movingHeadUpstream(t *testing.T, head *atomic.Int64) string {
	t.Helper()
	served := fleetTestUpstream(t)
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var call struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if json.Unmarshal(body, &call) == nil && call.Method == "eth_blockNumber" {
			w.Header().Set("Content-Type", "application/json")
			_, _ = fmt.Fprintf(w, `{"jsonrpc":"2.0","id":%s,"result":"0x%x"}`, call.ID, head.Load())
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(body))
		served.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(node.Close)
	return node.URL
}

// A served listener's monitor takes the ceiling from the listener's own tip: this holds the
// AnswerCeiling wiring in ServeRPCRequests.
func TestAServedListenerDoesNotTakeAnAbsurdAnswerAsTheHighestBlock(t *testing.T) {
	head := &atomic.Int64{}
	head.Store(ethBase)
	url := movingHeadUpstream(t, head)
	rpsr, key := bootRefusalTestEndpoint(t, &routersession.RPCStaticProviderEndpoint{
		Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{{Url: url, SkipVerifications: []string{"chain-id", "pruning"}}},
	})
	monitor := rpsr.rpcServers[key].endpointChainTrackerManager
	require.Eventually(t, func() bool {
		state, _, _ := monitor.GetTrackerState(url)
		return state == endpointstate.EndpointChainTrackerPolling
	}, 10*time.Second, 20*time.Millisecond, "the listener tracks the url")
	poll := func(block int64) endpointstate.EndpointObservation {
		head.Store(block)
		obs, polled, err := monitor.PollNow(t.Context(), url)
		require.NoError(t, err)
		require.True(t, polled)
		return obs
	}

	require.Equal(t, ethBase+1, poll(ethBase+1).HighestBlockSeen, "an advance, which checks the tip")
	obs := poll(absurdBlock)
	require.Equal(t, absurdBlock, obs.LastAnsweredBlock)
	require.Equal(t, ethBase+1, obs.HighestBlockSeen)
	require.Equal(t, ethBase+2, poll(ethBase+2).HighestBlockSeen)
}
