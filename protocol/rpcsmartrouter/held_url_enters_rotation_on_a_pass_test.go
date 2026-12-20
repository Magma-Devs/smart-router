package rpcsmartrouter

import (
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// A url held out of rotation has not passed its checks: it is asked only as a route's last url. A
// url is in rotation once it "has passed its boot check and has not failed its latest
// re-verification" (rulebook Part I, R-Q "In rotation"): its way in is a pass, and a check it then
// fails outright decides against it. These tests hold a url at boot for a check that decided
// nothing (MAG-6424), then let its node fail a check outright at a re-verification.

// reverifyHeldOnce runs one re-verification of provider, paired: the full pass, or with retry the
// retry of what its boot pass left to retry (boot.Retries), the rest kept from boot, as the retry
// loop runs it.
func reverifyHeldOnce(t *testing.T, inputs *chainReverifyInputs, provider *routersession.RPCStaticProviderEndpoint, boot chainlib.ProviderAdmission, retry bool) {
	t.Helper()
	active := map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}
	if !retry {
		probeAndApplyReverification(t.Context(), inputs, active, reverifyTierStatic, 101)
		return
	}
	probes := probeReverification(t.Context(), inputs, []*routersession.RPCStaticProviderEndpoint{provider},
		map[string][]chainlib.CheckID{provider.Name: boot.Retries()}, map[string]chainlib.ProviderAdmission{provider.Name: boot})
	applyReverification(inputs, active, reverifyTierStatic, 101, probes)
}

// A url held at boot whose node then fails a check outright is refused by that pass, the full one
// or the retry of the held check: no grace. The url grace (MAG-2445) keeps a url that serves in
// rotation serving through a failing pass; a held url serves no rotation, and the grace used to drop
// the refusal with nothing to put the hold back, so the url entered rotation on the check it failed:
// a node of another chain, one that does not know the chain-id method, or one far behind the chain
// then answered the chain's clients.
func TestReverification_AHeldURLThatFailsACheckIsRefusedAtOnce(t *testing.T) {
	for _, tc := range []struct {
		name string
		// node holds the url at boot for a check that decided nothing.
		node    func(t *testing.T) heldNode
		retried bool
	}{
		{"its node says it does not know the chain-id method, full pass", heldOnA521ThenUnknownMethod, false},
		{"its node says it does not know the chain-id method, retry of the held check", heldOnA521ThenUnknownMethod, true},
		{"its node comes back on another chain, full pass", heldOnNoHeadThen(upWrongChain), false},
		{"its node comes back far behind the chain, full pass", heldOnNoHeadThen(upLowHead), false},
		{"its node comes back far behind the chain, retry of the held check", heldOnNoHeadThen(upLowHead), true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := tc.node(t)
			admissions := newAdmissionRegistry()
			bootAdmitted(t, admissions, node.provider)
			boot := admissions.admissionFor(node.provider)
			require.True(t, boot.URLHeldUndecided(node.index), "setup: held at boot for a check that decided nothing (%v)", boot.URLRefusal(node.index))
			inputs := reverifyInputsFor(t, admissions, node.provider)
			inputs.retries = newRetrySchedule()

			node.fail()
			reverifyHeldOnce(t, inputs, node.provider, boot, tc.retried)
			after := admissions.admissionFor(node.provider)
			require.True(t, after.URLRefused(node.index), "refused by the pass whose check it failed: held=%v", after.URLHeld(node.index))
			require.False(t, after.URLHeld(node.index))
			require.False(t, admissions.striking(node.provider), "refused at once, under no grace")
		})
	}
}

// heldNode is a provider with a url boot holds for a check that decided nothing.
type heldNode struct {
	provider *routersession.RPCStaticProviderEndpoint
	index    int    // the held url's position
	fail     func() // its node fails a check outright from now on
}

// heldOnA521ThenUnknownMethod is a provider whose second url's node a gateway reports down (521) on the
// chain-id check at boot, and which then says it does not know the method.
func heldOnA521ThenUnknownMethod(t *testing.T) heldNode {
	t.Helper()
	good, flaky := newListedNode(t, upArchive), newListedNode(t, upArchive)
	flaky.failWith("eth_chainId", 521)
	return heldNode{
		provider: staticProvider("ETH1", common.NodeUrl{Url: good.url}, common.NodeUrl{Url: flaky.url}),
		index:    1,
		fail:     func() { flaky.forget("eth_chainId") },
	}
}

// heldOnNoHeadThen is a provider whose first url's node fails its head read with an error reply at
// boot (the checks measured from the head decided nothing), and which then answers as personality.
func heldOnNoHeadThen(personality string) func(t *testing.T) heldNode {
	return func(t *testing.T) heldNode {
		t.Helper()
		up := newFakeUpstreams(t)
		const flakyPath, goodPath = "/hr/a/flaky", "/hr/a/good"
		up.become(flakyPath, upNoHead)
		up.become(goodPath, upArchive)
		return heldNode{
			provider: staticProvider("ETH1", common.NodeUrl{Url: up.httpURL(flakyPath)}, common.NodeUrl{Url: up.httpURL(goodPath)}),
			index:    0,
			fail:     func() { up.become(flakyPath, personality) },
		}
	}
}

// A pass that asks a held url nothing that decides keeps it held: here the pass runs out while its
// node holds the head read, and the checks the deadline then cut off refuse the url without a strike
// (MAG-3950). It used to drop that refusal under the grace and let the url into rotation; refusing it
// would take it out of the route it serves as last url on no evidence. It keeps its state (Q156).
func TestReverification_AHeldURLThePassCutsOffStaysHeld(t *testing.T) {
	up := newFakeUpstreams(t)
	const flakyPath, goodPath = "/hc/a/flaky", "/hc/a/good"
	up.become(flakyPath, upNoHead)
	up.become(goodPath, upArchive)
	provider := staticProvider("ETH1", common.NodeUrl{Url: up.httpURL(flakyPath)}, common.NodeUrl{Url: up.httpURL(goodPath)})
	admissions := newAdmissionRegistry()
	bootAdmitted(t, admissions, provider)
	require.True(t, admissions.admissionFor(provider).URLHeldUndecided(0), "setup: held at boot")
	inputs := reverifyInputsFor(t, admissions, provider)
	inputs.retries = newRetrySchedule()

	shortenVerifyDeadlines(t, time.Second)
	up.become(flakyPath, upHeadHang)
	probes := probeReverification(t.Context(), inputs, inputs.configuredFor(reverifyTierStatic), nil, nil)
	require.Len(t, probes, 1)
	require.True(t, probes[0].admission.URLRefused(0), "setup: the pass refuses it on checks the deadline cut off")
	require.False(t, probes[0].admission.URLRefusalRan(0), "setup: which is no strike")
	applyReverification(inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}, reverifyTierStatic, 101, probes)

	after := admissions.admissionFor(provider)
	require.True(t, after.URLHeld(0), "still held, a route's last url")
	require.False(t, after.URLRefused(0))
	require.True(t, after.URLHeldUndecided(0), "for the checks that decided nothing that held it")
}

// End to end, through the real CreateSmartRouterEndpoint and one full re-verification pass
// (reverifyChain): a url held at boot whose node comes back on another chain answers none of the
// chain's clients. It used to enter rotation on that pass and answer the next relays.
func TestReverifyChain_AHeldURLOnAnotherChainAnswersNoClient(t *testing.T) {
	up := newFakeUpstreams(t)
	const flakyPath, goodPath = "/ac/a/flaky", "/ac/a/good"
	up.become(flakyPath, upNoHead)
	up.become(goodPath, upArchive)
	provider := &routersession.RPCStaticProviderEndpoint{
		Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc",
		// The held url first in config order, where selection tries it first once it is in rotation.
		NodeUrls: []common.NodeUrl{{Url: up.httpURL(flakyPath)}, {Url: up.httpURL(goodPath)}},
	}
	rpsr, key := bootRefusalTestEndpoint(t, provider)
	server := rpsr.rpcServers[key]
	require.NotNil(t, server)
	held, found := heldEndpoint(server, up.httpURL(flakyPath))
	require.True(t, found && held, "setup: held at boot")

	up.become(flakyPath, upWrongChain)
	rpsr.reverifyChain(t.Context(), key)
	_, found = heldEndpoint(server, up.httpURL(flakyPath))
	require.False(t, found, "refused: the pairing builds nothing for it")

	flakyBefore, goodBefore := count(up.methods("http", flakyPath), "eth_call"), count(up.methods("http", goodPath), "eth_call")
	for range 30 {
		relayMethod(t, server, "eth_call", ethCallParams)
	}
	require.Zero(t, count(up.methods("http", flakyPath), "eth_call")-flakyBefore, "another chain's node answers no client")
	require.Equal(t, 30, count(up.methods("http", goodPath), "eth_call")-goodBefore, "the url that passed serves them")
}

// A provider served only by urls held for checks that decided nothing serves no rotation either: a
// pass it fails on what it ran demotes it at once. The provider grace (MAG-2445) keeps a provider that
// serves in rotation paired through reverifyDemoteThreshold-1 failing passes; a held-only provider kept
// under it went on answering the chain's clients from a node the pass had just found on another
// chain. A provider in rotation keeps its grace.
func TestApplyReverification_AProviderServedOnlyByHeldURLsThatFailsIsDemotedAtOnce(t *testing.T) {
	require.Equal(t, 2, reverifyDemoteThreshold, "setup: the grace keeps a failing provider paired one pass")
	for _, tc := range []struct {
		name string
		boot string // its only url's node at boot
		// heldOnly is whether boot serves the provider only from that url held.
		heldOnly bool
	}{
		{"served only by a url held at boot: demoted at once", upNoHead, true},
		{"served by a url in rotation: kept one pass under the grace", upArchive, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstreams(t)
			const path = "/hp/a/node"
			up.become(path, tc.boot)
			provider := staticProvider("ETH1", common.NodeUrl{Url: up.httpURL(path)})
			admissions := newAdmissionRegistry()
			bootAdmitted(t, admissions, provider)
			require.Equal(t, tc.heldOnly, admissions.admissionFor(provider).ServesOnlyUndecided(), "setup")
			inputs := reverifyInputsFor(t, admissions, provider)
			inputs.retries = newRetrySchedule()

			up.become(path, upWrongChain)
			active := map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}
			next, demoted, _ := probeAndApplyReverification(t.Context(), inputs, active, reverifyTierStatic, 101)
			streak := inputs.demoteFailStreak[retryKey(reverifyTierStatic, provider.Name)]
			if tc.heldOnly {
				require.Len(t, demoted, 1, "demoted by the pass whose check it failed")
				require.Empty(t, next)
				require.Zero(t, streak, "a demotion clears the streak")
				return
			}
			require.Empty(t, demoted)
			require.Contains(t, collectNames(next), provider.Name)
			require.Equal(t, 1, streak, "one strike under the grace")
		})
	}
}

// End to end: a chain's only provider, served by a url held at boot whose node comes back on another
// chain, is demoted by that pass (reverifyChain), and the chain's clients reach that node no more.
// Under the provider grace it stayed paired for the pass, and the other chain's node answered them as
// the route's last url.
func TestReverifyChain_AProviderServedOnlyByAHeldURLOnAnotherChainAnswersNoClient(t *testing.T) {
	up := newFakeUpstreams(t)
	const path = "/ao/a/node"
	up.become(path, upNoHead)
	provider := &routersession.RPCStaticProviderEndpoint{Name: "A", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL(path)}}}
	rpsr, key := bootRefusalTestEndpoint(t, provider)
	server := rpsr.rpcServers[key]
	require.NotNil(t, server)
	held, found := heldEndpoint(server, up.httpURL(path))
	require.True(t, found && held, "setup: held at boot")

	up.become(path, upWrongChain)
	rpsr.reverifyChain(t.Context(), key)
	before := count(up.methods("http", path), "eth_call")
	for range 10 {
		relayMethodStatus(t, server, "eth_call", ethCallParams, nil)
	}
	require.Zero(t, count(up.methods("http", path), "eth_call")-before, "another chain's node answers no client")
	rpsr.mu.Lock()
	_, paired := byName(rpsr.providerSessions[key])[provider.Name]
	rpsr.mu.Unlock()
	require.False(t, paired, "demoted by the pass")
}
