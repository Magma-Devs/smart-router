package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-6269: the boot check and re-verification are paths a refusal arrives on too (rulebook Part I
// R-I: "Alert on the first refusal per provider per chain, on every path - a client request, a boot
// check, a re-verification, a poll, a probe"). Driven through the real CreateSmartRouterEndpoint,
// whose boot checks run before the listener's refusal path exists.

// bootRefusalTestEndpoint runs the real CreateSmartRouterEndpoint for an ETH1 JSON-RPC endpoint with
// the given primaries, and returns the router and the listener's key.
func bootRefusalTestEndpoint(t *testing.T, primaries ...*routersession.RPCStaticProviderEndpoint) (*RPCSmartRouter, string) {
	t.Helper()
	rand.InitRandomSeed()
	// The fake upstreams are HTTP only, as the helm chart's --skip-websocket-verification allows.
	prevSkipWS := chainlib.SkipWebsocketVerificationDefault
	chainlib.SkipWebsocketVerificationDefault = true
	t.Cleanup(func() { chainlib.SkipWebsocketVerificationDefault = prevSkipWS })
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rpsr := createTestRPCSmartRouter()
	rpsr.reverifyInputs = make(map[string]*chainReverifyInputs)
	endpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc", NetworkAddress: "127.0.0.1:0"}
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	rpsr.smartRouterMetricsManager = metricsManager // as Start sets it, before any endpoint
	logs, err := metrics.NewRPCConsumerLogs(metricsManager, nil, nil)
	require.NoError(t, err)
	options := &rpcSmartRouterStartOptions{
		rpcEndpoints:        []*routersession.RPCEndpoint{endpoint},
		strategy:            provideroptimizer.StrategyBalanced,
		cmdFlags:            common.ConsumerCmdFlags{StaticSpecPaths: []string{"../../specs/ethereum.json"}},
		staticProvidersList: primaries,
	}
	require.NoError(t, rpsr.CreateSmartRouterEndpoint(ctx, endpoint, make(chan error, 1), &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{},
		map[string]*sync.Mutex{"ETH1": {}}, options, "test-router", logs, nil, metricsManager, nil))
	return rpsr, endpoint.Key()
}

// keyedUpstream answers as fleetTestUpstream while its key is good, and 401 {"error":"invalid api
// key"} to everything once it is not.
func keyedUpstream(t *testing.T, keyGood *atomic.Bool) string {
	t.Helper()
	served := fleetTestUpstream(t)
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !keyGood.Load() {
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
			return
		}
		served.Config.Handler.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	return srv.URL
}

// pairedURLsOf is the urls of provider the listener's pairing holds.
func pairedURLsOf(server *RPCSmartRouterServer, provider string) []string {
	var urls []string
	for _, ep := range server.directRPCEndpoints() {
		if ep.ProviderAddress == provider {
			urls = append(urls, ep.Endpoint.NetworkAddress)
		}
	}
	return urls
}

// "Given a new URL of a healthy provider has a wrong key, answers its boot check 401 and its probe is
// refused, Then only that URL is ejected; the provider's other URLs stay in rotation, and the refusal
// alert fires once." The boot check took the url out of rotation, and the url's verification retry
// stands in for its probe (refusal_path.go): the retry is refused, so the episode escalates, once.
// When the key is fixed, the next pass admits the url, the pairing has it again, and the episode
// holds it by its endpoint.
func TestCheckRefusals_ANewURLWithAWrongKeyAtBoot_MAG6269(t *testing.T) {
	captured := captureLogs(t)
	keyGood := &atomic.Bool{}
	good, wrongKey := fleetTestUpstream(t).URL, keyedUpstream(t, keyGood)
	provider := &routersession.RPCStaticProviderEndpoint{
		Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc", KeyOwner: routersession.KeyOwnerMagma,
		NodeUrls: []common.NodeUrl{
			{Url: good, SkipVerifications: []string{"chain-id", "pruning"}},
			{Url: wrongKey, SkipVerifications: []string{"chain-id", "pruning"}},
		},
	}
	rpsr, key := bootRefusalTestEndpoint(t, provider)
	server := rpsr.rpcServers[key]
	require.NotNil(t, server)

	require.Equal(t, []string{good}, pairedURLsOf(server, "A"), "only the url with the wrong key is out; the provider's other url serves")
	lines := accessRefusedLines(t, captured)
	require.Len(t, lines, 1, "one refusal: the boot check's, of the url with the wrong key")
	require.Equal(t, "boot", lines[0]["source"])
	require.Equal(t, "401", lines[0]["status"])
	require.Equal(t, "A", lines[0]["provider"])
	require.Equal(t, metrics.URLFingerprint(wrongKey), lines[0]["url"])
	require.Equal(t, false, lines[0]["probe"])
	require.Equal(t, routersession.KeyOwnerMagma, lines[0]["key_owner"])
	require.Contains(t, lines[0]["reply_head"], "invalid api key")
	require.NotContains(t, lines[0], "method", "a boot check is no client request")
	open, escalated := episodeOf(server.refusals, "A")
	require.True(t, open, "the alert fires on the boot check's refusal")
	require.False(t, escalated)

	// The url's verification retry is its probe: refused, so the alert escalates.
	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	lines = accessRefusedLines(t, captured)
	require.Len(t, lines, 2)
	require.Equal(t, "reverify", lines[1]["source"])
	open, escalated = episodeOf(server.refusals, "A")
	require.True(t, open)
	require.True(t, escalated, "a refused retry of a url a check holds out escalates, as a refused probe does")
	require.Equal(t, []string{good}, pairedURLsOf(server, "A"))

	// The key is fixed: the next pass admits the url, and the episode holds it by its endpoint again.
	keyGood.Store(true)
	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	require.ElementsMatch(t, []string{good, wrongKey}, pairedURLsOf(server, "A"), "the url is back in the pairing")
	require.Len(t, accessRefusedLines(t, captured), 2, "an answered pass is no refusal")
	server.refusals.expire()
	server.refusals.mu.Lock()
	held := server.refusals.episodes["A"].urls[wrongKey]
	require.NotNil(t, held)
	require.False(t, held.byCheck, "the pairing has the url again")
	require.True(t, held.answered, "the pass the node answered answers the refusal")
	require.NotNil(t, held.endpoint)
	server.refusals.mu.Unlock()
}

// The control: a provider whose urls all serve opens no episode and writes no access_refused line,
// and the boot check of a url that answers 503 is no refusal: it is not counted, and opens nothing.
// The 503 decided nothing about the node, so the url is held, a route's last url (Q156, MAG-6424).
func TestCheckRefusals_ABootCheckThatIsNotARefusal_MAG6269(t *testing.T) {
	captured := captureLogs(t)
	down := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		http.Error(w, "Node temporarily unavailable", http.StatusServiceUnavailable)
	}))
	t.Cleanup(down.Close)
	provider := &routersession.RPCStaticProviderEndpoint{
		Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{
			{Url: fleetTestUpstream(t).URL, SkipVerifications: []string{"chain-id", "pruning"}},
			{Url: down.URL, SkipVerifications: []string{"chain-id", "pruning"}},
		},
	}
	rpsr, key := bootRefusalTestEndpoint(t, provider)
	server := rpsr.rpcServers[key]
	require.Len(t, pairedURLsOf(server, "A"), 2, "the 503 url decided nothing: it is held, not refused")
	held, found := heldEndpoint(server, down.URL)
	require.True(t, found && held, "held out of rotation until its checks pass")
	require.Empty(t, accessRefusedLines(t, captured))
	open, _ := episodeOf(server.refusals, "A")
	require.False(t, open)
}

// episodeOf says whether provider has an open episode on rp, and whether it escalated.
func episodeOf(rp *refusalPath, provider string) (open, escalated bool) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	episode := rp.episodes[provider]
	if episode == nil {
		return false, false
	}
	return true, episode.escalated
}

// A refusal episode stays open through a re-verification that decided nothing about the url: its node,
// which refused the router's wrong key at boot, now answers 503. The pass holds the url for checks that
// decided nothing and lists it Undecided for the refusal path (RouterRefusals), which answers no refusal
// on it: the url keeps the state it had (Q156, MAG-6424), still refused and out of the pairing, and the
// episode stays as it was. Read as an answer, the 503 would have closed the episode on a node that never
// took the key.
func TestCheckRefusals_AReverificationThatDecidesNothingKeepsTheEpisodeOpen(t *testing.T) {
	captureLogs(t)
	var answer atomic.Int32
	answer.Store(http.StatusUnauthorized)
	served := fleetTestUpstream(t)
	flaky := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		switch answer.Load() {
		case http.StatusUnauthorized:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
		case http.StatusServiceUnavailable:
			http.Error(w, "Node temporarily unavailable", http.StatusServiceUnavailable)
		default:
			served.Config.Handler.ServeHTTP(w, r)
		}
	}))
	t.Cleanup(flaky.Close)
	good := fleetTestUpstream(t).URL
	provider := &routersession.RPCStaticProviderEndpoint{
		Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc", KeyOwner: routersession.KeyOwnerMagma,
		NodeUrls: []common.NodeUrl{
			{Url: good, SkipVerifications: []string{"chain-id", "pruning"}},
			{Url: flaky.URL, SkipVerifications: []string{"chain-id", "pruning"}},
		},
	}
	rpsr, key := bootRefusalTestEndpoint(t, provider)
	server := rpsr.rpcServers[key]
	require.NotNil(t, server)
	open, _ := episodeOf(server.refusals, "A")
	require.True(t, open, "setup: the boot check's 401 opens the episode")

	answer.Store(http.StatusServiceUnavailable)
	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	open, _ = episodeOf(server.refusals, "A")
	require.True(t, open, "a pass that decided nothing about the url answers nothing")
	server.refusals.mu.Lock()
	held := server.refusals.episodes["A"].urls[flaky.URL]
	require.NotNil(t, held)
	byCheck, answered := held.byCheck, held.answered
	server.refusals.mu.Unlock()
	require.True(t, byCheck, "still held out by the check that refused it")
	require.False(t, answered, "the 503 answers no refusal")
	require.Equal(t, []string{good}, pairedURLsOf(server, "A"), "and the url keeps its state: refused, out of the pairing")
}
