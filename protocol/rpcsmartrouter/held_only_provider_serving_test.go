package rpcsmartrouter

import (
	"context"
	"net/http"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// A provider admitted only on urls held for checks that decided nothing (a 5xx, a 404 on a wrong path,
// a timeout) stays in the pairing, each url a route's last (rulebook Q156), but nothing proves it
// serves. It is published as failing its verification (scope=provider) and counted out of the serving
// tier and the health seed, as it was when such a check refused it; what it routes is unchanged
// (MAG-6424).

// servingTierOf is the published smartrouter_endpoint_serving_tier of a listener, -1 when none is.
func servingTierOf(t *testing.T, spec, apiInterface string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() != "smartrouter_endpoint_serving_tier" {
			continue
		}
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			if labels["spec"] == spec && labels["apiInterface"] == apiInterface {
				return metric.GetGauge().GetValue()
			}
		}
	}
	return -1
}

// seriesOf is verificationFailedSeries for one provider of spec at scope=provider, without its
// provider. A provider with no websocket url also has its scope=service websocket series, which this
// change leaves alone.
func seriesOf(t *testing.T, spec, provider string) []string {
	t.Helper()
	var series []string
	for key := range verificationFailedSeries(t, spec) {
		name, rest, _ := strings.Cut(key, "|")
		if fields := strings.Split(rest, "|"); name == provider && fields[1] == metrics.VerificationScopeProvider {
			series = append(series, rest)
		}
	}
	return series
}

// Boot's serving tier, the health seed's input, counts a provider admitted only on held urls out, as
// it counted one such a check refused. An admission no pass produced counts in, as before.
func TestBootServing_AProviderAdmittedOnlyOnHeldURLsCountsOut(t *testing.T) {
	// node is one provider of one url: a node answering status to every request, or with 0 a node
	// that passes every check.
	type node struct {
		name   string
		status int
	}
	for _, tc := range []struct {
		name                   string
		static, backup         []node
		wantTier, wantStatic   int
		wantHeldStatic, wantHB []string
	}{
		{"the only url answers 500", []node{{"down", 500}}, nil, metrics.ServingTierDark, 0, []string{"down"}, nil},
		{"every url answers 404, a wrong path", []node{{"wrong-path", 404}}, nil, metrics.ServingTierDark, 0, []string{"wrong-path"}, nil},
		{"a held primary beside a backup that passes", []node{{"down", 500}}, []node{{"spare", 0}}, metrics.ServingTierDegraded, 0, []string{"down"}, nil},
		{"a held primary beside a primary that passes", []node{{"down", 500}, {"up", 0}}, nil, metrics.ServingTierPrimary, 1, []string{"down"}, nil},
		{"a held backup", []node{{"up", 0}}, []node{{"down", 503}}, metrics.ServingTierPrimary, 1, nil, []string{"down"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstreams(t)
			admissions := newAdmissionRegistry()
			build := func(nodes []node) []*routersession.RPCStaticProviderEndpoint {
				var providers []*routersession.RPCStaticProviderEndpoint
				for _, n := range nodes {
					path := "/bs/" + n.name + "/" + upArchive
					if n.status != 0 {
						up.become(path, upAnswering+strconv.Itoa(n.status))
					}
					p := &routersession.RPCStaticProviderEndpoint{Name: n.name, ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL(path)}}}
					admission, err := validateProviderCollections(t.Context(), p, liveParser(t, "ETH1", true), 20*time.Second)
					require.NoError(t, err, "admitted: %s", p.Name)
					admissions.record(p, admission)
					providers = append(providers, p)
				}
				return providers
			}
			none := map[*routersession.RPCStaticProviderEndpoint]error{}
			serving := bootServingOf(build(tc.static), build(tc.backup), none, none, admissions.admissionFor)
			require.Equal(t, tc.wantTier, serving.tier())
			require.Equal(t, tc.wantStatic, serving.static)
			require.Equal(t, tc.wantHeldStatic, serving.heldStatic)
			require.Equal(t, tc.wantHB, serving.heldBackup)
		})
	}

	t.Run("an admission no pass produced serves", func(t *testing.T) {
		p := &routersession.RPCStaticProviderEndpoint{Name: "unrecorded", ChainID: "ETH1", ApiInterface: "jsonrpc"}
		serving := bootServingOf([]*routersession.RPCStaticProviderEndpoint{p}, nil, nil, nil, newAdmissionRegistry().admissionFor)
		require.Equal(t, metrics.ServingTierPrimary, serving.tier())
		require.Empty(t, serving.heldStatic)
	})
}

// End to end through the real CreateSmartRouterEndpoint: a chain whose only url answers 500, or 404
// to every request, boots with that url held. verification_end, the serving-tier gauge and the
// verification-failed series say it serves nothing proven, as they did when the check refused the
// url, while the url stays in the pairing and the chain's relays still reach it, a route's last url.
// Once its node heals, the retry of its held checks passes: the url enters rotation, the series
// clears and the tier is primary again.
func TestBoot_AChainServedOnlyByAHeldURLIsPublishedFailingAndStillRoutes(t *testing.T) {
	for _, tc := range []struct {
		name   string
		status int
	}{
		{"its node answers 500", http.StatusInternalServerError},
		{"its url answers 404 to every request", http.StatusNotFound},
	} {
		t.Run(tc.name, func(t *testing.T) {
			up := newFakeUpstreams(t) // first: it makes the one global log-level write the capture must follow
			read := captureVerificationEnd(t)
			const path = "/ho/a/node"
			up.become(path, upAnswering+strconv.Itoa(tc.status))
			url := up.httpURL(path)
			name := "held-only-" + strconv.Itoa(tc.status)
			provider := &routersession.RPCStaticProviderEndpoint{Name: name, ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: url}}}
			rpsr, key := bootRefusalTestEndpoint(t, provider)
			server := rpsr.rpcServers[key]
			require.NotNil(t, server)

			lines := read()
			require.Len(t, lines, 1)
			event := decodeVerificationEnd(t, lines[0])
			require.Equal(t, 1, event.PrimaryAdmitted, "admitted, its url held")
			require.Equal(t, "dark", event.ServingTier, "but nothing proves it serves")
			require.Equal(t, float64(metrics.ServingTierDark), servingTierOf(t, "ETH1", "jsonrpc"))
			require.Equal(t, []string{"static|provider||chain-id|Fail"}, seriesOf(t, "ETH1", name), "published failing the check that held its url")

			// What routes is Q156's: the provider is paired, its url held, and a relay still reaches it.
			held, found := heldEndpoint(server, url)
			require.True(t, found && held, "paired, its url held")
			before := count(up.methods("http", path), "eth_call")
			relayMethodStatus(t, server, "eth_call", ethCallParams, nil)
			require.Positive(t, count(up.methods("http", path), "eth_call")-before, "a route's last url is still asked")

			up.become(path, upArchive)
			rpsr.mu.Lock()
			inputs := rpsr.reverifyInputs[key]
			rpsr.mu.Unlock()
			retries := inputs.admissionFor(inputs.configuredStatic[0]).Retries()
			require.NotEmpty(t, retries, "setup: the held checks are on the retry")
			rpsr.retryPaired(context.Background(), key, inputs.configuredStatic, nil, dueChecks{reverifyTierStatic: {name: retries}}, true)

			held, found = heldEndpoint(server, url)
			require.True(t, found && !held, "the retry passed: in rotation")
			require.Equal(t, float64(metrics.ServingTierPrimary), servingTierOf(t, "ETH1", "jsonrpc"), "the tier is recomputed")
			require.Empty(t, seriesOf(t, "ETH1", name), "and the series clears")
		})
	}
}

// A held primary beside a backup that passes leaves the chain on its backups, as when the check
// refused the primary: degraded, and the primary published failing. It stays paired.
func TestBoot_AHeldPrimaryBesideAHealthyBackupIsDegraded(t *testing.T) {
	up := newFakeUpstreams(t) // first: it makes the one global log-level write the capture must follow
	read := captureVerificationEnd(t)
	const downPath = "/dg/a/node"
	up.become(downPath, upAnswering+"503")
	down := &routersession.RPCStaticProviderEndpoint{Name: "held-primary", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL(downPath)}}}
	spare := &routersession.RPCStaticProviderEndpoint{Name: "spare-backup", ChainID: "ETH1", ApiInterface: "jsonrpc", NodeUrls: []common.NodeUrl{{Url: up.httpURL("/dg/b/" + upArchive)}}}
	rpsr, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{down}, []*routersession.RPCStaticProviderEndpoint{spare}, nil)
	require.NotNil(t, server)

	event := decodeVerificationEnd(t, read()[0])
	require.Equal(t, "degraded", event.ServingTier)
	require.Equal(t, float64(metrics.ServingTierDegraded), servingTierOf(t, "ETH1", "jsonrpc"))
	require.Equal(t, []string{"static|provider||chain-id|Fail"}, seriesOf(t, "ETH1", down.Name))
	require.Empty(t, seriesOf(t, "ETH1", spare.Name))
	key := (&routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}).Key()
	rpsr.mu.Lock()
	_, paired := byName(rpsr.providerSessions[key])[down.Name]
	rpsr.mu.Unlock()
	require.True(t, paired, "the held primary stays paired")
}

// The publisher reads the admission alone: a provider in the pairing whose admission serves it only on
// held urls is published failing and counted out of the tier, and once a pass lets a url of it into
// rotation it is neither. A pass that asks a held url nothing that decides (a rate limit) keeps its
// hold as it was, read as it was: the series and the tier do not flap.
func TestPublishServingTier_AProviderServedOnlyByHeldURLs(t *testing.T) {
	const spec = "HELDONLYTIER"
	const chainKey = spec + "jsonrpc" // RPCEndpoint.Key()
	up := newFakeUpstreams(t)
	const one, two = "/ht/a/one", "/ht/a/two"
	up.become(one, upNoHead)
	up.become(two, upNoHead)
	provider := staticProvider("ETH1", common.NodeUrl{Url: up.httpURL(one)}, common.NodeUrl{Url: up.httpURL(two)})
	provider.Name = "held"
	admissions := newAdmissionRegistry()
	bootAdmitted(t, admissions, provider)
	require.True(t, admissions.admissionFor(provider).ServesOnlyUndecided(), "setup: both urls held at boot")
	inputs := reverifyInputsFor(t, admissions, provider)
	inputs.retries = newRetrySchedule()
	rpsr := newVerificationFailedRouter(t, spec, inputs)
	rpsr.providerSessions[chainKey] = sessionsFor(provider.Name)
	pass := func() {
		probeAndApplyReverification(t.Context(), inputs, map[uint64]*routersession.ConsumerSessionsWithProvider{0: makeSession(provider.Name)}, reverifyTierStatic, 101)
		rpsr.publishServingTierLocked(chainKey)
	}

	rpsr.publishServingTierLocked(chainKey)
	require.Equal(t, float64(metrics.ServingTierDark), servingTierOf(t, spec, "jsonrpc"))
	check := admissions.admissionFor(provider).HeldCheck()
	require.NotEmpty(t, check)
	held := []string{"static|provider||" + check + "|Fail"}
	require.Equal(t, held, seriesOf(t, spec, provider.Name))

	up.become(two, upThrottled)
	pass()
	after := admissions.admissionFor(provider)
	require.True(t, after.URLThrottled(1), "setup: the second url met only 429s")
	require.True(t, after.URLHeldUndecided(1), "and keeps its hold, read as it was")
	require.Equal(t, float64(metrics.ServingTierDark), servingTierOf(t, spec, "jsonrpc"), "no flap")
	require.Equal(t, held, seriesOf(t, spec, provider.Name), "the same series")

	up.become(one, upArchive)
	up.become(two, upArchive)
	pass()
	require.False(t, admissions.admissionFor(provider).ServesOnlyUndecided(), "setup: in rotation")
	require.Equal(t, float64(metrics.ServingTierPrimary), servingTierOf(t, spec, "jsonrpc"))
	require.Empty(t, seriesOf(t, spec, provider.Name))
}
