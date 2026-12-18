package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A chain whose only provider is served by a url held for checks that decided nothing (its node's
// gateway answers 503) has no url in rotation: its serving tier reads 0, and its held checks are
// retried whole on the dark cadence, as a chain with nothing in the pairing retries its providers, not
// on each check's own backoff (MAG-6424). That backoff is for a degraded chain, where a retry buys
// redundancy; on this one every second of delay is downtime. Before, the chain counted as dark only
// with no provider paired at all, and its held checks waited 30 s, doubling to 15 min.
//
// The intervals are shortened in production's ratio (shortenRetryIntervals): the dark cadence's 2 s
// doubling to 3 min runs 10 ms doubling to 500 ms, a check's own 30 s doubling to 15 min runs 150 ms
// doubling to 4.5 s. Over the outage, the check's own backoff would leave a gap above a second
// between attempts (150, 300, 600, then 1200 ms); the dark cadence never waits more than 500 ms.
func TestVerificationRetries_AChainServedOnlyByHeldURLsRetriesOnTheDarkCadence(t *testing.T) {
	shortenRetryIntervals(t)
	up := newFakeUpstreams(t)
	var down atomic.Bool
	down.Store(true)
	var mu sync.Mutex
	var asked []time.Time
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if down.Load() {
			mu.Lock()
			asked = append(asked, time.Now())
			mu.Unlock()
			http.Error(w, "Node temporarily unavailable", http.StatusServiceUnavailable)
			return
		}
		up.serveHTTP(w, r)
	}))
	t.Cleanup(node.Close)
	url := node.URL + "/dark/" + upArchive

	rpsr, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json",
		[]*routersession.RPCStaticProviderEndpoint{{Name: "only", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: url}}}}, nil, nil)
	key := (&routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}).Key()
	held, found := heldEndpoint(server, url)
	require.True(t, found && held, "boot holds the url and pairs its provider, a route's last url")
	dark, _, _, _ := rpsr.nextVerificationRetry(key, rpsr.retryScheduleFor(key))
	require.True(t, dark, "no url is in rotation: the chain is dark")
	require.Eventually(t, func() bool {
		state := getVerificationDebugState(t, rpsr)
		return len(state.Chains) == 1 && state.Chains[0].Dark != nil
	}, 5*time.Second, 10*time.Millisecond, "/debug/verification shows the dark cadence")

	const outage = 4 * time.Second
	time.Sleep(outage)
	mu.Lock()
	hits := append([]time.Time(nil), asked...)
	mu.Unlock()
	// The requests one pass sends come within milliseconds of each other: a pause longer than 50 ms
	// starts the next attempt.
	var attempts []time.Time
	for _, hit := range hits {
		if len(attempts) == 0 || hit.Sub(attempts[len(attempts)-1]) > 50*time.Millisecond {
			attempts = append(attempts, hit)
		}
	}
	gaps := make([]time.Duration, 0, len(attempts))
	for i := 1; i < len(attempts); i++ {
		gaps = append(gaps, attempts[i].Sub(attempts[i-1]).Round(time.Millisecond))
	}
	t.Logf("%d attempts in the outage, apart by %v", len(attempts), gaps)
	require.GreaterOrEqual(t, len(attempts), 8, "the held checks are retried on the dark cadence")
	for i := 1; i < len(attempts); i++ {
		require.Less(t, attempts[i].Sub(attempts[i-1]), 900*time.Millisecond,
			"attempt %d came %v after the one before: not the dark cadence's 500 ms at most", i, attempts[i].Sub(attempts[i-1]))
	}

	down.Store(false)
	require.Eventually(t, func() bool {
		held, found := heldEndpoint(server, url)
		return found && !held
	}, 5*time.Second, 10*time.Millisecond, "the url enters rotation on the dark pass after its node recovers")
	require.Eventually(t, func() bool {
		state := getVerificationDebugState(t, rpsr)
		return len(state.Chains) == 1 && state.Chains[0].Dark == nil
	}, 5*time.Second, 10*time.Millisecond, "and the chain is dark no more")
}
