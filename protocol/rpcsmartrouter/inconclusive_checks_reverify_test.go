package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A check passes on the node's answer with the spec's value, and fails on another value or on the
// node saying it does not know the method. Any other reply decided nothing about the node, and the
// url keeps its rotation state (rulebook Part I, R-Q "Checks", Q156). These tests run the router's
// own verification against fake nodes, at boot, at re-verification and in the retry of a provider
// out of the pairing (MAG-6424).

// reverifyInputsFor is the re-verification of an ETH1 JSON-RPC listener whose primaries are
// providers, its admissions kept in admissions, as CreateSmartRouterEndpoint wires it.
func reverifyInputsFor(t *testing.T, admissions *admissionRegistry, providers ...*routersession.RPCStaticProviderEndpoint) *chainReverifyInputs {
	t.Helper()
	return &chainReverifyInputs{
		chainParser:                liveParser(t, "ETH1", true),
		rpcEndpoint:                &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"},
		convertProvidersToSessions: fakeConvert,
		configuredStatic:           providers,
		recordAdmission:            admissions.record,
		recordReverifiedAdmission:  admissions.recordReverified,
		admissionFor:               admissions.admissionFor,
		rateLimitHoldoff:           holdoff.NewRegistry(),
	}
}

// bootAdmitted verifies provider as boot does, and records what it admits.
func bootAdmitted(t *testing.T, admissions *admissionRegistry, provider *routersession.RPCStaticProviderEndpoint) {
	t.Helper()
	admission, err := validateProviderCollections(t.Context(), provider, liveParser(t, "ETH1", true), 20*time.Second)
	require.NoError(t, err)
	admissions.record(provider, admission)
}

// A node a gateway reports down (521) on the chain-id check at boot decided nothing about itself:
// its url is held, not refused, and as the chain's only url it still serves, a route's last url.
// It used to be refused like a node of another chain, which left the chain with nothing to serve.
func TestBoot_AUrlWhoseCheckAGatewayAnswers521IsHeldAndServes(t *testing.T) {
	node := newListedNode(t, upArchive)
	node.failWith("eth_chainId", 521)
	gatewayDown := func() *routersession.RPCStaticProviderEndpoint {
		return &routersession.RPCStaticProviderEndpoint{Name: "gateway-down", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: node.url}}}
	}

	// The admission is read first: a url refused here leaves the chain without a provider, and the
	// boot below would wait for a pairing that never comes instead of failing.
	admission, err := validateProviderCollections(t.Context(), gatewayDown(), liveParser(t, "ETH1", true), 20*time.Second)
	require.NoError(t, err)
	require.True(t, admission.URLHeldUndecided(0), "held for a check that decided nothing, not refused (%v)", admission.URLRefusal(0))
	require.NotZero(t, node.counts()["eth_chainId"])

	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{gatewayDown()}, nil, nil)
	held, found := heldEndpoint(server, node.url)
	require.True(t, found, "admitted")
	require.True(t, held, "held out of rotation until chain-id passes")

	const calls = 5
	for range calls {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Equal(t, calls, node.counts()["eth_call"], "the route's last url serves")
}

// The twin of TestApplyReverification_RateLimitNeverDemotes for a check that decided nothing: a
// gateway's 521 for a node that is down, or a check that runs out of time, says nothing about
// whether the node serves. However many passes it lasts, the provider stays paired, its demote count
// does not move, and its url is neither refused nor held: it keeps its place in rotation. Each such
// pass used to be a failure, and the second in a row demoted the provider.
func TestApplyReverification_ACheckThatDecidedNothingNeverDemotes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		cycles int
		// node is the provider's one url, fail turns its chain-id check into one that decides
		// nothing, and asked counts the eth_chainId requests it received.
		node func(t *testing.T) (url string, fail func(), asked func() int)
	}{
		{"a gateway answers 521", 10, func(t *testing.T) (string, func(), func() int) {
			node := newListedNode(t, upArchive)
			return node.url, func() { node.failWith("eth_chainId", 521) }, func() int { return node.counts()["eth_chainId"] }
		}},
		{"the check runs out of time", 2 * reverifyDemoteThreshold, func(t *testing.T) (string, func(), func() int) {
			shortenVerifyDeadlines(t, time.Second)
			up := newFakeUpstreams(t)
			const path = "/dn/a/node"
			up.become(path, upArchive)
			return up.httpURL(path), func() { up.become(path, upChainHang) }, func() int { return count(up.methods("http", path), "eth_chainId") }
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			url, fail, asked := tc.node(t)
			provider := staticProvider("ETH1", common.NodeUrl{Url: url})
			admissions := newAdmissionRegistry()
			bootAdmitted(t, admissions, provider)
			inputs := reverifyInputsFor(t, admissions, provider)

			fail()
			atBoot := asked()
			got := runCycles(t, inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}, tc.cycles)
			require.GreaterOrEqual(t, asked()-atBoot, tc.cycles, "every pass asked the check")
			require.Contains(t, got, provider.Name, "the provider stays paired")
			require.Empty(t, inputs.demoteFailStreak, "its demote count does not move")
			admission := admissions.admissionFor(provider)
			require.False(t, admission.URLRefused(0), "its url is not refused: %v", admission.URLRefusal(0))
			require.False(t, admission.URLHeld(0), "and keeps its place in rotation")
		})
	}
}

// The twin of TestApplyReverification_RateLimitDoesNotPromote: a provider out of the pairing whose
// pass decided nothing (a gateway's 521 on its chain-id check) gave no evidence that it serves. It
// is not brought back on it, and nothing is recorded for it.
func TestApplyReverification_ACheckThatDecidedNothingDoesNotPromote(t *testing.T) {
	node := newListedNode(t, upArchive)
	node.failWith("eth_chainId", 521)
	provider := staticProvider("ETH1", common.NodeUrl{Url: node.url})
	admissions := newAdmissionRegistry()
	inputs := reverifyInputsFor(t, admissions, provider)
	var converted []string
	inputs.convertProvidersToSessions = func(p []*routersession.RPCStaticProviderEndpoint) map[uint64]*routersession.ConsumerSessionsWithProvider {
		for _, ep := range p {
			converted = append(converted, ep.Name)
		}
		return fakeConvert(p)
	}

	got := runCycles(t, inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{}, 3)
	require.GreaterOrEqual(t, node.counts()["eth_chainId"], 3, "every pass asked the check")
	require.Empty(t, got, "a pass that decided nothing is not evidence of health")
	require.Empty(t, converted, "the provider is not promoted on it")
	require.False(t, admissions.admissionFor(provider).Verified(), "and keeps the admission it had: none")
	require.Empty(t, inputs.demoteFailStreak)
}

// The retry of a provider out of the pairing reads a pass that decided nothing as the full pass
// does: every url it would serve from is held for a check that decided nothing, which is no
// evidence that it serves. It stays out, nothing is recorded for it, and its checks wait on the
// backoff.
func TestVerificationRetries_ARetryThatDecidedNothingKeepsTheProviderOut(t *testing.T) {
	node := newListedNode(t, upArchive)
	node.failWith("eth_chainId", 521)
	provider := staticProvider("ETH1", common.NodeUrl{Url: node.url})
	admissions := newAdmissionRegistry()
	inputs := reverifyInputsFor(t, admissions, provider)
	inputs.retries = newRetrySchedule()
	admission, err := validateProviderCollections(t.Context(), provider, inputs.chainParser, 20*time.Second)
	require.NoError(t, err, "the url is held, not refused")
	require.True(t, admission.DecidedNothing())

	batch := failedTierProbes{probes: []reverifyProbe{{provider: provider, admission: admission, started: time.Now()}}}
	recovered, stillFailed := batch.applyLocked(inputs, inputs.rpcEndpoint, reverifyTierStatic, true)
	require.Empty(t, recovered, "not brought back on a pass that decided nothing")
	require.Equal(t, []*routersession.RPCStaticProviderEndpoint{provider}, stillFailed)
	require.False(t, admissions.admissionFor(provider).Verified(), "nothing is recorded for it")
	require.Contains(t, inputs.retries.checksOf(reverifyTierStatic, provider.Name), chainlib.CheckID{Name: "chain-id"},
		"chain-id waits on the backoff")
}

// An add-on check that decided nothing at re-verification leaves the add-on as the last admission
// had it: debug, admitted at boot, stays admitted, whatever the number of passes, while its check
// meets a gateway's 503, and the provider stays paired. Once the node answers that it does not know
// the method, the check failed, and debug is refused.
func TestReverify_AnAddonCheckThatDecidedNothingKeepsTheAddon(t *testing.T) {
	node := newListedNode(t, upDebug)
	provider := staticProvider("ETH1", common.NodeUrl{Url: node.url, Addons: []string{"debug"}})
	admissions := newAdmissionRegistry()
	bootAdmitted(t, admissions, provider)
	require.Empty(t, admissions.admissionFor(provider).Refused(), "boot admitted debug")
	inputs := reverifyInputsFor(t, admissions, provider)
	var counted []string
	inputs.countFailedCheck = func(_ reverifyTier, _ string, failure metrics.ProviderVerificationFailure) {
		counted = append(counted, failure.Check)
	}
	active := map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}

	node.failWith("debug_getRawHeader", http.StatusServiceUnavailable)
	for pass := 1; pass <= 2*reverifyDemoteThreshold; pass++ {
		active, _, _ = probeAndApplyReverification(t.Context(), inputs, active, reverifyTierStatic, uint64(100+pass))
		require.Empty(t, admissions.admissionFor(provider).Refused(), "pass %d: debug keeps its place", pass)
	}
	require.GreaterOrEqual(t, node.counts()["debug_getRawHeader"], 1+2*reverifyDemoteThreshold, "every pass asked the check")
	require.Contains(t, collectNames(active), provider.Name, "the provider stays paired")
	require.Empty(t, counted, "no failed check run is counted")

	node.forget("debug_getRawHeader")
	active, _, _ = probeAndApplyReverification(t.Context(), inputs, active, reverifyTierStatic, 200)
	require.Equal(t, []chainlib.RefusedService{{Service: "debug", Check: "enabled"}}, admissions.admissionFor(provider).Refused(),
		"a node that does not know the method fails the check")
	require.Contains(t, collectNames(active), provider.Name, "and keeps serving without debug")
	require.Equal(t, []string{"enabled"}, counted, "a failed run")
}

// A check the node refuses (a 401, or a 402, which carries no check reason of its own) is never a
// check that decided nothing (MAG-6424). At boot the url is refused, not held, and the refusal path
// opens the provider's episode; at re-verification the url is refused too, and the path counts the
// refusal and keeps the episode open: the url is left out for the refusal itself, as the path
// expects of a check's refusal (ticket 6269).
func TestCheckRefusals_ACheckTheNodeRefusesIsNeverHeld_MAG6424(t *testing.T) {
	for _, statusCode := range []int{http.StatusUnauthorized, http.StatusPaymentRequired} {
		t.Run(http.StatusText(statusCode), func(t *testing.T) {
			t.Run("at boot", func(t *testing.T) {
				good, refusing := newListedNode(t, upArchive), newListedNode(t, upArchive)
				refusing.failWith("eth_chainId", statusCode)
				rpsr, key := bootRefusalTestEndpoint(t, &routersession.RPCStaticProviderEndpoint{
					Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: good.url}, {Url: refusing.url}},
				})
				server := rpsr.rpcServers[key]
				require.NotNil(t, server)
				require.NotZero(t, refusing.counts()["eth_chainId"])
				require.Equal(t, []string{good.url}, pairedURLsOf(server, "A"), "the refusing url is refused, not held")
				_, found := heldEndpoint(server, refusing.url)
				require.False(t, found)
				open, _ := episodeOf(server.refusals, "A")
				require.True(t, open, "the refusal path saw the boot check's refusal")
			})
			t.Run("at re-verification", func(t *testing.T) {
				good, refusing := newListedNode(t, upArchive), newListedNode(t, upArchive)
				provider := staticProvider("ETH1", common.NodeUrl{Url: good.url}, common.NodeUrl{Url: refusing.url})
				provider.Name = "A"
				admissions := newAdmissionRegistry()
				bootAdmitted(t, admissions, provider)
				inputs := reverifyInputsFor(t, admissions, provider)
				m := newFakeRefusalMetrics()
				rp, clock := newTestRefusalPath(m, nil, nil)
				sink := newCheckRefusalSink()
				sink.attach(rp)

				refusing.failWith("eth_chainId", statusCode)
				ctx := withCheckRefusalSink(common.WithErrorSource(t.Context(), common.ErrorSourceReverify), sink)
				active := map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}
				// A url that newly fails keeps its place for a grace of passes (MAG-2445), refused once
				// the grace runs out; it is held at none of them.
				for pass := 1; pass <= reverifyDemoteThreshold; pass++ {
					active, _, _ = probeAndApplyReverification(ctx, inputs, active, reverifyTierStatic, uint64(100+pass))
					require.False(t, admissions.admissionFor(provider).URLHeld(1), "pass %d: never held", pass)
				}
				require.Contains(t, collectNames(active), provider.Name, "its other url serves")
				require.True(t, admissions.admissionFor(provider).URLRefused(1), "the refusing url is refused")
				require.Equal(t, reverifyDemoteThreshold, m.counted(refusalSourceReverify), "the refusal path counted each pass's refusal")
				clock.Advance(time.Hour)
				rp.expire()
				require.Contains(t, m.series(), "A/unknown/open", "left out for the refusal itself: the episode stays open")
			})
		})
	}
}

// A pass whose checks on a url decided nothing (a 5xx, a timeout: the check holds the url, which keeps
// the state it had, Q156) is no answer to the url's refusal, as a rate-limited pass is not: the episode
// stays open, even with the url in the pairing. Read as a pass that admitted the url, it would answer
// the refusal and end the episode after the quiet window (MAG-6424, ticket 6269).
func TestCheckRefusals_APassThatDecidedNothingAnswersNothing_MAG6424(t *testing.T) {
	m := newFakeRefusalMetrics()
	endpoint, conn := refusalTestEndpoint(t, "https://a.example/key")
	var paired []*routersession.EndpointWithDirectConnection
	rp, clock := newTestRefusalPath(m, &fakeProber{answer: func() error { return nil }}, func() []*routersession.EndpointWithDirectConnection { return paired })
	rp.observeChecks(bootPassOf(checkRefusalOf(endpoint.NetworkAddress, true, http.StatusUnauthorized)))

	undecided := checkRefusalOf(endpoint.NetworkAddress, false, 0)
	undecided.Undecided = true
	rp.observeChecks(checkPass{source: refusalSourceReverify, provider: "A", keyOwner: routersession.KeyOwnerCustomer, urls: []chainlib.URLRouterRefusal{undecided}})
	paired = []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerCustomer}}
	clock.Advance(time.Hour)
	rp.expire()
	require.Equal(t, []string{"A/customer/open"}, m.series(), "a pass that decided nothing answers nothing: the episode stays open")
}

// A url held at boot for a check that decided nothing, whose node then answers another chain's id at
// re-verification, keeps its place under the url grace (MAG-2445) for its first failed pass: held,
// out of rotation, and refused on its second. The grace keeps a serving url in rotation; it used to
// put a held url in rotation too, for a whole pass, while its node answered another chain.
func TestReverify_AHeldURLThatFailsItsCheckStaysHeldUnderTheGrace(t *testing.T) {
	serving := newListedNode(t, upArchive)
	wrong := newListedNode(t, upWrongChain)
	wrong.failWith("eth_chainId", http.StatusServiceUnavailable)
	rpsr, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
		Name: "P", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: serving.url}, {Url: wrong.url}},
	}}, nil, nil)
	held, found := heldEndpoint(server, wrong.url)
	require.True(t, found)
	require.True(t, held, "a 503 decided nothing: the url is held at boot")

	wrong.answerAgain("eth_chainId")
	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	held, found = heldEndpoint(server, wrong.url)
	require.True(t, found, "kept under the grace for its first failed pass")
	require.True(t, held, "kept where it was: out of rotation")
	held, _ = heldEndpoint(server, serving.url)
	require.False(t, held)

	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	require.Equal(t, []string{serving.url}, pairedURLsOf(server, "P"), "refused on its second failed pass")
}

// A url held at boot whose node then refuses the router at re-verification (401) is refused by the
// check, and the url grace keeps it held for that first failed pass. The pairing still has it, held:
// that is no pass admitting it, so the refusal path keeps it out for its refusal and the episode
// open. It used to read the held url as back in the pairing and end the episode at the next cycle,
// as a url held out by a check, while the url refused; the second pass then opened it again.
func TestReverify_AHeldURLThatRefusesTheRouterKeepsItsEpisodeOpenUnderTheGrace(t *testing.T) {
	serving := newListedNode(t, upArchive)
	refusing := newListedNode(t, upArchive)
	refusing.failWith("eth_chainId", http.StatusServiceUnavailable)
	rpsr, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
		Name: "P", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: serving.url}, {Url: refusing.url}},
	}}, nil, nil)
	held, _ := heldEndpoint(server, refusing.url)
	require.True(t, held, "a 503 decided nothing: the url is held at boot")

	refusing.failWith("eth_chainId", http.StatusUnauthorized)
	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	held, found := heldEndpoint(server, refusing.url)
	require.True(t, found && held, "kept held under the grace for its first failed pass")
	server.refusals.expire()
	open, escalated := episodeOf(server.refusals, "P")
	require.True(t, open, "held for the grace, not admitted: still out for its refusal")
	require.False(t, escalated)

	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	server.refusals.expire()
	require.Equal(t, []string{serving.url}, pairedURLsOf(server, "P"), "refused on its second failed pass")
	open, escalated = episodeOf(server.refusals, "P")
	require.True(t, open)
	require.True(t, escalated, "the second refused check escalates, as a refused retry does")
}

// switchingNode is a fake ETH1 node whose answers a test switches: an archive node, one whose
// eth_chainId answers a bare 503, or one that refuses every request with a 401.
type switchingNode struct {
	url  string
	mode atomic.Int32
}

const (
	nodeServes int32 = iota
	nodeChainID503
	nodeRefuses
)

func newSwitchingNode(t *testing.T, mode int32) *switchingNode {
	t.Helper()
	node := &switchingNode{}
	node.mode.Store(mode)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		raw, _ := io.ReadAll(r.Body)
		var request map[string]any
		_ = json.Unmarshal(raw, &request)
		method, _ := request["method"].(string)
		switch node.mode.Load() {
		case nodeRefuses:
			w.WriteHeader(http.StatusUnauthorized)
			_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
			return
		case nodeChainID503:
			if method == "eth_chainId" {
				w.WriteHeader(http.StatusServiceUnavailable)
				return
			}
		}
		answer := reply(upArchive, request)
		if _, failed := answer["error"]; failed {
			answer = map[string]any{"jsonrpc": "2.0", "id": request["id"], "result": "0x1"}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(answer)
	}))
	t.Cleanup(server.Close)
	node.url = server.URL
	return node
}

// A url held at boot for a check that decided nothing is still enabled: lent as a route's last url,
// and probed. When its node refuses a client's request, the refusal is counted, the probe sent at
// once is refused too, and the url is ejected for the refusal: the episode opens and escalates, and
// it stays open while the url refuses, held or not. It used to end at the next probe cycle, the
// hold read as the url being out for another reason. A pass the node answers brings the url back in
// rotation, no longer held; once the url answered and no refusal came for the quiet window, the
// episode ends.
func TestRefusalPath_AHeldURLThatRefusesAClient_MAG6424(t *testing.T) {
	captured := captureLogs(t)
	node := newSwitchingNode(t, nodeChainID503)
	rpsr, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
		Name: "P", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: node.url}},
	}}, nil, nil)
	held, found := heldEndpoint(server, node.url)
	require.True(t, found && held, "a 503 decided nothing: the provider's only url is admitted held")

	node.mode.Store(nodeRefuses)
	require.Equal(t, http.StatusUnauthorized, relayMethodStatus(t, server, "eth_call", ethCallParams, nil), "the held url serves the route as its last url")
	server.refusals.probes.Wait()
	var sources []string
	for _, line := range accessRefusedLines(t, captured) {
		sources = append(sources, fmt.Sprint(line["source"]))
	}
	require.Equal(t, []string{refusalSourceClient, refusalSourceProbe}, sources, "the client's refusal is counted, and so is the probe's")
	var endpoint *routersession.Endpoint
	for _, ep := range server.sessionManager.GetAllDirectRPCEndpoints() {
		if ep.Endpoint.NetworkAddress == node.url {
			endpoint = ep.Endpoint
		}
	}
	require.NotNil(t, endpoint)
	snapshot := endpoint.HealthSnapshot()
	require.False(t, snapshot.Enabled)
	require.Equal(t, routersession.EndpointDisableAccessRefused, snapshot.DisableReason, "ejected for the refusal")
	server.refusals.expire()
	open, escalated := episodeOf(server.refusals, "P")
	require.True(t, open, "held or not, the url is out for its refusal")
	require.True(t, escalated)

	node.mode.Store(nodeServes)
	rpsr.verifyAndUpdateEpochForTest(context.Background(), rpsr.epochTimer.GetCurrentEpoch())
	held, found = heldEndpoint(server, node.url)
	require.True(t, found)
	require.False(t, held, "a pass the node answered ends the hold")
	var current *routersession.Endpoint
	for _, ep := range server.sessionManager.GetAllDirectRPCEndpoints() {
		if ep.Endpoint.NetworkAddress == node.url {
			current = ep.Endpoint
		}
	}
	require.NotNil(t, current)
	snapshot = current.HealthSnapshot()
	require.True(t, snapshot.Enabled, "back in rotation: the pairing the pass made has the url enabled")
	require.True(t, snapshot.Usable)
	require.Empty(t, snapshot.DisableReason)
	require.Empty(t, snapshot.StateReasons, "and out for nothing")
	server.refusals.expire()
	open, _ = episodeOf(server.refusals, "P")
	require.True(t, open, "not yet answered and quiet")

	server.refusals.observePoll(node.url, nil)
	server.refusals.mu.Lock()
	server.refusals.episodes["P"].lastRefusal = server.refusals.now().Add(-server.refusals.quietWindow)
	server.refusals.mu.Unlock()
	server.refusals.expire()
	open, _ = episodeOf(server.refusals, "P")
	require.False(t, open, "answered, and quiet for the window: the episode ends")
}
