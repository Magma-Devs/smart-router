package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"
)

// Two of the three gates that stand before the write function, on routers booted the way the binary boots
// them. Each keeps a reply out of the cache and is counted under its own reason.

// bootedCounter reads a counter of a booted router, whose metrics are on the default registry: the
// sum of the family's series whose labels include want.
func bootedCounter(t *testing.T, family string, want map[string]string) float64 {
	t.Helper()
	families, err := prometheus.DefaultGatherer.Gather()
	require.NoError(t, err)
	total := 0.0
	for _, f := range families {
		if f.GetName() != family {
			continue
		}
		for _, metric := range f.GetMetric() {
			labels := map[string]string{}
			for _, label := range metric.GetLabel() {
				labels[label.GetName()] = label.GetValue()
			}
			matches := true
			for name, value := range want {
				matches = matches && labels[name] == value
			}
			if matches {
				total += metric.GetCounter().GetValue()
			}
		}
	}
	return total
}

// withAdditionalCacheMetrics boots the router as --additional-cache-metrics does.
func withAdditionalCacheMetrics(options *rpcSmartRouterStartOptions) {
	options.analyticsServerAddresses.AdditionalCacheMetrics = true
}

func TestCacheDecisions_AReplyServedWithoutItsExtension(t *testing.T) {
	archive := extensionslib.ArchiveExtension
	primaryCache, _ := startCacheServerForTest(t)
	u := newFakeUpstreams(t)
	server := bootArchiveBackupEndpoint(t, u.httpURL("/primary/"+upPruned), u.httpURL("/backup/"+upPruned), []string{archive}, primaryCache, withAdditionalCacheMetrics)
	require.NotNil(t, server.cacheFlights, "the router is built with its in-flight set")
	skipped := map[string]string{"spec": "ETH1", "method": "eth_getCode", "reason": common.CacheWriteSkipDegradedExtension}
	written := map[string]string{"spec": "ETH1", "method": "eth_getCode"}
	skippedBefore, writtenBefore := bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), bootedCounter(t, "smartrouter_cache_writes_total", written)

	response := relayGetCode(t, server, "latest", archive)

	require.Equal(t, archive, response.Header.Get(common.EXTENSION_UNAVAILABLE_HEADER_NAME), "the reply was served without archive")
	require.Equal(t, skippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped))
	require.Equal(t, writtenBefore, bootedCounter(t, "smartrouter_cache_writes_total", written))
}

// The winner of a cross-validated request is decided on once, after the round, and its two attempts
// not at all: one skip, not three.
func TestCacheDecisions_ACrossValidatedWinnerServedWithoutItsExtension(t *testing.T) {
	archive := extensionslib.ArchiveExtension
	primaryCache, _ := startCacheServerForTest(t)
	u := newFakeUpstreams(t)
	primary := func(name, path string, addons ...string) *routersession.RPCStaticProviderEndpoint {
		return &routersession.RPCStaticProviderEndpoint{
			Name: name, ChainID: "ETH1", ApiInterface: "jsonrpc",
			NodeUrls: []common.NodeUrl{{Url: u.httpURL(path), Addons: addons}},
		}
	}
	server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{
		primary("archive-1", "/archive-1/"+upArchive, archive),
		primary("archive-2", "/archive-2/"+upArchive, archive),
		primary("pruned-1", "/pruned-1/"+upPruned),
		primary("pruned-2", "/pruned-2/"+upPruned),
	}, nil, primaryCache, withAdditionalCacheMetrics)
	headers := map[string]string{
		common.EXTENSION_OVERRIDE_HEADER_NAME:              archive,
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "2",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
	}
	blocked := maps.Clone(headers)
	blocked[common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME] = "archive-1,archive-2"
	method := map[string]string{"spec": "ETH1", "method": "eth_getCode"}
	skipped := map[string]string{"spec": "ETH1", "method": "eth_getCode", "reason": common.CacheWriteSkipDegradedExtension}
	skippedBefore, allSkippedBefore := bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), bootedCounter(t, "smartrouter_cache_write_skipped_total", method)
	writtenBefore := bootedCounter(t, "smartrouter_cache_writes_total", method)

	response := relayGetCodeWithHeaders(t, server, "latest", blocked)

	require.Equal(t, "success", response.Header.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
	require.Equal(t, archive, response.Header.Get(common.EXTENSION_UNAVAILABLE_HEADER_NAME))
	require.Equal(t, skippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), "the winner is decided on once")
	require.Equal(t, allSkippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", method), "and its attempts are not")
	require.Equal(t, writtenBefore, bootedCounter(t, "smartrouter_cache_writes_total", method))

	// The control: the same request served by the archive nodes has its winner written, once.
	response = relayGetCodeWithHeaders(t, server, "latest", headers)
	require.Equal(t, "success", response.Header.Get(common.CROSS_VALIDATION_STATUS_HEADER_NAME))
	require.Empty(t, response.Header.Get(common.EXTENSION_UNAVAILABLE_HEADER_NAME))
	require.Equal(t, writtenBefore+1, bootedCounter(t, "smartrouter_cache_writes_total", method))
	require.Equal(t, allSkippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", method))
}

func TestCacheDecisions_AReplyFromAURLHeldOutOfRotation(t *testing.T) {
	u := newFakeUpstreams(t)
	_, server := bootEndpointRouter(t, "ETH1", "jsonrpc", "../../specs/ethereum.json", []*routersession.RPCStaticProviderEndpoint{{
		Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upArchive)}},
	}}, nil, &recordingCacheBackend{}, withAdditionalCacheMetrics)
	endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 1)
	endpoints[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
	require.False(t, endpoints[0].Endpoint.IsUsable(), "held out of rotation")
	skipped := map[string]string{"spec": "ETH1", "method": "eth_getBlockByNumber", "reason": common.CacheWriteSkipUnverifiedURL}
	written := map[string]string{"spec": "ETH1", "method": "eth_getBlockByNumber"}
	skippedBefore, writtenBefore := bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped), bootedCounter(t, "smartrouter_cache_writes_total", written)

	body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x%x",false]}`, int64(upLatest-10))
	response := relayBody(t, server, body)

	require.Equal(t, "primary-1", response.Header.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "the route's last url serves")
	require.Equal(t, skippedBefore+1, bootedCounter(t, "smartrouter_cache_write_skipped_total", skipped))
	require.Equal(t, writtenBefore, bootedCounter(t, "smartrouter_cache_writes_total", written))
}

// A router booted the way the binary boots it records the cache step of its requests with the flag
// it is started with: relay_end carries the cache object and the write is counted with
// --additional-cache-metrics, and neither without it.
func TestCacheDecisions_ABootedRouterFollowsTheFlag(t *testing.T) {
	for _, on := range []bool{false, true} {
		t.Run(flagged(on, "with the flag", "without the flag"), func(t *testing.T) {
			var configure []func(*rpcSmartRouterStartOptions)
			if on {
				configure = append(configure, withAdditionalCacheMetrics)
			}
			u := newFakeUpstreams(t)
			backend := &recordingCacheBackend{}
			server := bootArchiveBackupEndpoint(t, u.httpURL("/primary/"+upArchive), u.httpURL("/backup/"+upArchive), nil, backend, configure...)
			require.Equal(t, on, server.additionalCacheMetrics)
			require.Equal(t, on, server.cacheFlights != nil)
			written := map[string]string{"spec": "ETH1", "method": "eth_getCode"}
			writtenBefore, setsBefore := bootedCounter(t, "smartrouter_cache_writes_total", written), len(backend.recorded())
			events := captureRelayEnds(t)

			relayGetCode(t, server, "latest", "")

			var mine []string
			require.Eventually(t, func() bool {
				mine = mine[:0]
				for _, line := range events() {
					if strings.Contains(line, `"method":"eth_getCode"`) {
						mine = append(mine, line)
					}
				}
				return len(mine) == 1
			}, 3*time.Second, 10*time.Millisecond, "one relay_end for the request")
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(mine[0]), &event))
			require.Eventually(t, func() bool { return len(backend.recorded()) == setsBefore+1 }, 3*time.Second, 10*time.Millisecond, "the reply is written either way")
			if on {
				object, _ := event["cache"].(map[string]any)
				delete(object, "key")
				require.Equal(t, map[string]any{"lookup": "error", "key_kind": "latest", "write": "non_finalized"}, object)
			} else {
				require.NotContains(t, event, "cache")
			}
			require.Equal(t, writtenBefore+flagged(on, 1.0, 0.0), bootedCounter(t, "smartrouter_cache_writes_total", written))
		})
	}
}

// The command reads --additional-cache-metrics into the options Start builds the metrics manager
// from. It is off unless it is set.
func TestAnalyticsServerAddresses_ReadAdditionalCacheMetrics(t *testing.T) {
	command := CreateRPCSmartRouterCobraCommand()
	flag := command.Flags().Lookup(common.AdditionalCacheMetricsFlagName)
	require.NotNil(t, flag, "the command has the flag")
	require.Equal(t, "false", flag.DefValue)

	v := viper.New()
	require.NoError(t, v.BindPFlags(command.Flags()))
	require.False(t, analyticsServerAddressesFrom(v).AdditionalCacheMetrics, "off by default")
	require.NoError(t, command.Flags().Set(common.AdditionalCacheMetricsFlagName, "true"))
	require.True(t, analyticsServerAddressesFrom(v).AdditionalCacheMetrics, "on with the flag")
}

// configEffectiveFlag is the value config_effective wrote for flag in the log at logPath: the value
// the command's viper holds for it.
func configEffectiveFlag(t *testing.T, logPath, flag string) any {
	t.Helper()
	raw, err := os.ReadFile(logPath)
	require.NoError(t, err)
	for _, line := range strings.Split(string(raw), "\n") {
		var event struct {
			Event string         `json:"event"`
			Flags map[string]any `json:"flags"`
		}
		if json.Unmarshal([]byte(line), &event) == nil && event.Event == configEffectiveEvent {
			require.Contains(t, event.Flags, flag)
			return event.Flags[flag]
		}
	}
	require.Fail(t, "the log holds no config_effective event")
	return nil
}

// The router command takes --additional-cache-metrics on its command line or from its config file,
// and runs without it by default. config_effective writes the value the command's viper holds,
// which is the one the metrics manager and the RESP backend are built from.
func TestRouterCommand_AdditionalCacheMetrics(t *testing.T) {
	for _, tc := range []struct {
		name   string
		config string
		args   []string
		want   bool
	}{
		{name: "by default", want: false},
		{name: "on the command line", args: []string{"--" + common.AdditionalCacheMetricsFlagName}, want: true},
		{name: "in the config file", config: common.AdditionalCacheMetricsFlagName + ": true\n", want: true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubSpecLoads(t, avalancheCatalog(t), nil, nil)
			logPath := filepath.Join(t.TempDir(), "router.log")
			err := bootRouterCommandOn(t, logPath, tc.config+bootTestConfigStoppedInStart(), tc.args...)
			require.ErrorContains(t, err, "failed loading static spec")
			require.Equal(t, tc.want, configEffectiveFlag(t, logPath, common.AdditionalCacheMetricsFlagName))
		})
	}
}

// Start builds the router's metrics manager with the flag it is started with: a cache decision is
// counted with --additional-cache-metrics and not without it.
func TestStart_AdditionalCacheMetricsFollowTheFlag(t *testing.T) {
	rand.InitRandomSeed() // Start draws from it; run alone, nothing else has seeded it
	catalog := avalancheCatalog(t)
	for _, tc := range []struct {
		name string
		on   bool
		want float64
	}{
		{name: "without the flag", on: false, want: 0},
		{name: "with the flag", on: true, want: 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			stubSpecLoads(t, catalog, nil, nil)
			ctx, cancel := context.WithCancel(context.Background())
			t.Cleanup(cancel)
			rpsr := &RPCSmartRouter{}
			require.NoError(t, rpsr.Start(ctx, &rpcSmartRouterStartOptions{
				strategy:                 provideroptimizer.StrategyBalanced,
				cmdFlags:                 common.ConsumerCmdFlags{RelaysHealthIntervalFlag: time.Minute},
				analyticsServerAddresses: AnalyticsServerAddresses{AdditionalCacheMetrics: tc.on},
				specCatalog:              catalog,
			}))
			require.NotNil(t, rpsr.smartRouterMetricsManager)
			// A spec of this case's own: the default registry is the process's, and holds every other test's series.
			spec := "START-FLAG-" + strings.ToUpper(strings.ReplaceAll(tc.name, " ", "-"))
			rpsr.smartRouterMetricsManager.RecordCacheLookupBypassed(spec, "jsonrpc", "eth_call", common.CacheBypassNoBlock)
			rpsr.smartRouterMetricsManager.RecordCacheWriteSkipped(spec, "jsonrpc", "eth_call", common.CacheWriteSkipNoBlock)
			require.Equal(t, tc.want, bootedCounter(t, "smartrouter_cache_lookup_bypassed_total", map[string]string{"spec": spec}))
			require.Equal(t, tc.want, bootedCounter(t, "smartrouter_cache_write_skipped_total", map[string]string{"spec": spec}))
		})
	}
}
