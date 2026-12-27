package rpcsmartrouter

import (
	"context"
	"os"
	"path/filepath"
	"sync"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/staticspec"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/magma-Devs/smart-router/utils/specfetcher"
)

const specSourceTestCommit = "5f5ed0b18c89ac5698847daa4e04e259920447fd"

// ethereumBundle is a bundled spec folder as the image build writes it: ETH1's spec and SPEC_COMMIT.
func ethereumBundle(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	contents, err := os.ReadFile("../../specs/ethereum.json")
	require.NoError(t, err)
	require.NoError(t, os.WriteFile(filepath.Join(dir, "ethereum.json"), contents, 0o600))
	require.NoError(t, os.WriteFile(filepath.Join(dir, speckeeper.SpecCommitFile), []byte(specSourceTestCommit+"\n"), 0o600))
	return dir
}

// bootEndpointOnSpecs is bootEndpoint with the bundled spec folder and sources given as the router's
// flags give them.
func bootEndpointOnSpecs(t *testing.T, bundledDir string, sources []string, primaries []*routersession.RPCStaticProviderEndpoint) *RPCSmartRouterServer {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	prevSkipWS := chainlib.SkipWebsocketVerificationDefault
	chainlib.SkipWebsocketVerificationDefault = true
	t.Cleanup(func() { chainlib.SkipWebsocketVerificationDefault = prevSkipWS })

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rpsr := createTestRPCSmartRouter()
	rpsr.reverifyInputs = make(map[string]*chainReverifyInputs)
	endpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, NetworkAddress: "127.0.0.1:0"}
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	logs, err := metrics.NewRPCConsumerLogs(metricsManager, nil, nil)
	require.NoError(t, err)
	options := &rpcSmartRouterStartOptions{
		rpcEndpoints:        []*routersession.RPCEndpoint{endpoint},
		strategy:            provideroptimizer.StrategyBalanced,
		cmdFlags:            common.ConsumerCmdFlags{StaticSpecPaths: sources, BundledSpecDir: bundledDir},
		staticProvidersList: primaries,
	}
	err = rpsr.CreateSmartRouterEndpoint(ctx, endpoint, make(chan error, 1), &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{},
		map[string]*sync.Mutex{"ETH1": {}}, options, "test-router", logs, nil, metricsManager, nil)
	require.NoError(t, err)
	server := rpsr.rpcServers[endpoint.Key()]
	require.NotNil(t, server)
	require.Eventually(t, func() bool { return server.GetListeningAddress() != "" }, 5*time.Second, 10*time.Millisecond)
	return server
}

func ethereumPrimary(t *testing.T) []*routersession.RPCStaticProviderEndpoint {
	u := newFakeUpstreams(t)
	return []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC,
		NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary-1/" + upArchive)}},
	}}
}

// PRD §6, §8.3: with no --use-static-spec the router boots on its bundled specs, where it refused to
// start before (MAG-5601).
func TestBootWithNoSpecSourceRunsOnTheBundle(t *testing.T) {
	bootEndpointOnSpecs(t, ethereumBundle(t), nil, ethereumPrimary(t))
}

// PRD §8.3: a source that fails as a whole leaves the bundle, and the endpoint boots on it.
func TestBootWithASourceThatFailsRunsOnTheBundle(t *testing.T) {
	bootEndpointOnSpecs(t, ethereumBundle(t), []string{filepath.Join(t.TempDir(), "nowhere")}, ethereumPrimary(t))
}

// Without a bundle, as outside the image, the router needs --use-static-spec, as before.
func TestBootWithNoBundleAndNoSourceRefusesToStart(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rpsr := createTestRPCSmartRouter()
	endpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC, NetworkAddress: "127.0.0.1:0"}
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	logs, err := metrics.NewRPCConsumerLogs(metricsManager, nil, nil)
	require.NoError(t, err)
	options := &rpcSmartRouterStartOptions{
		rpcEndpoints: []*routersession.RPCEndpoint{endpoint},
		strategy:     provideroptimizer.StrategyBalanced,
		cmdFlags:     common.ConsumerCmdFlags{BundledSpecDir: filepath.Join(t.TempDir(), "no-bundle")},
	}
	err = rpsr.CreateSmartRouterEndpoint(ctx, endpoint, make(chan error, 1), &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{},
		map[string]*sync.Mutex{"ETH1": {}}, options, "test-router", logs, nil, metricsManager, nil)
	require.ErrorContains(t, err, "needs --use-static-spec")
}

// specSourceSeries reads, from the default registry, smartrouter_spec_source_info's series for
// source, and the fallback gauge and counter by reason.
func specSourceSeries(t *testing.T, source string) (info map[string]float64, fallback, fallbackTotal map[string]float64) {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	info, fallback, fallbackTotal = map[string]float64{}, map[string]float64{}, map[string]float64{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			labels := map[string]string{}
			for _, pair := range metric.GetLabel() {
				labels[pair.GetName()] = pair.GetValue()
			}
			switch family.GetName() {
			case "smartrouter_spec_source_info":
				if labels["source"] == source {
					info[labels["kind"]+"/"+labels["commit"]] = metric.GetGauge().GetValue()
				}
			case "smartrouter_spec_source_fallback":
				fallback[labels["reason"]] = metric.GetGauge().GetValue()
			case "smartrouter_spec_source_fallback_total":
				fallbackTotal[labels["reason"]] = metric.GetCounter().GetValue()
			}
		}
	}
	return info, fallback, fallbackTotal
}

// PRD §5.6, §6: the router names the source it loaded and its commit, and whether its sources fell
// back, every reason written, zeros included. The counter is read as what this call added: the
// default registry outlives a test.
func TestPublishSpecSourceNamesTheBundleAndTheFallback(t *testing.T) {
	bundle := ethereumBundle(t)
	catalog, err := staticspec.LoadSpecCatalog(context.Background(), bundle, []string{filepath.Join(t.TempDir(), "nowhere")}, "", "")
	require.NoError(t, err)
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})

	_, _, before := specSourceSeries(t, bundle)
	publishSpecSource(metricsManager, catalog)

	info, fallback, total := specSourceSeries(t, bundle)
	require.Equal(t, map[string]float64{staticspec.SourceKindBundled + "/" + specSourceTestCommit: 1}, info)
	for _, reason := range specfetcher.SourceFallbackReasons {
		want := 0.0
		if reason == specfetcher.ReasonRefNotFound {
			want = 1
		}
		require.Contains(t, fallback, reason, "every reason is written at boot")
		require.Equal(t, want, fallback[reason], "smartrouter_spec_source_fallback reason=%s", reason)
		require.Equal(t, want, total[reason]-before[reason], "smartrouter_spec_source_fallback_total reason=%s", reason)
	}
}

// A source's URL is named without the user info or query a token could sit in.
func TestSourceLabelDropsUserInfoAndQuery(t *testing.T) {
	require.Equal(t, "https://gitlab.example.com/group/specs/-/tree/main", sourceLabel("https://oauth2:secret@gitlab.example.com/group/specs/-/tree/main?private_token=secret"))
	require.Equal(t, "/smart-router/specs", sourceLabel("/smart-router/specs"))
	require.Equal(t, "./local-overrides/", sourceLabel("./local-overrides/"))
}

// specRowsMayAct reads smartrouter_spec_rows_may_act from the default registry.
func specRowsMayAct(t *testing.T) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	for _, family := range families {
		if family.GetName() == "smartrouter_spec_rows_may_act" {
			require.Len(t, family.GetMetric(), 1, "one series per process")
			return family.GetMetric()[0].GetGauge().GetValue()
		}
	}
	t.Fatal("smartrouter_spec_rows_may_act is not registered")
	return 0
}

// PRD §5.4 (MAG-5609): the router says whether its spec rows may act: only when every source it loaded
// is pinned. A folder whose SPEC_COMMIT names a commit is pinned and one without is not, a bundle
// included.
func TestPublishSpecSourceSaysWhetherTheRowsMayAct(t *testing.T) {
	contents, err := os.ReadFile("../../specs/ethereum.json")
	require.NoError(t, err)
	folder := func(commit string) string {
		dir := t.TempDir()
		require.NoError(t, os.WriteFile(filepath.Join(dir, "ethereum.json"), contents, 0o600))
		if commit != "" {
			require.NoError(t, os.WriteFile(filepath.Join(dir, speckeeper.SpecCommitFile), []byte(commit+"\n"), 0o600))
		}
		return dir
	}
	noBundle := filepath.Join(t.TempDir(), "no-bundle")
	metricsManager := metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
	cases := []struct {
		name   string
		bundle string
		source string
		want   float64
	}{
		{"a pinned folder", noBundle, folder(specSourceTestCommit), 1},
		{"an unpinned folder", noBundle, folder(""), 0},
		{"a bundle with a pinned folder over it", ethereumBundle(t), folder(specSourceTestCommit), 1},
		{"a bundle with an unpinned folder over it", ethereumBundle(t), folder(""), 0},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			catalog, err := staticspec.LoadSpecCatalog(context.Background(), tc.bundle, []string{tc.source}, "", "")
			require.NoError(t, err)
			publishSpecSource(metricsManager, catalog)
			require.Equal(t, tc.want, specRowsMayAct(t))
		})
	}
}
