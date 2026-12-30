package metrics

import (
	"fmt"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// additionalCacheMetricsManager is a manager on a registry of its own, as a router run with
// --additional-cache-metrics builds it.
func additionalCacheMetricsManager(t *testing.T) (*SmartRouterMetricsManager, *prometheus.Registry) {
	t.Helper()
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry, AdditionalCacheMetrics: true})
	require.NotNil(t, m)
	return m, registry
}

// recordEveryCacheDecision records, for each listener and method, every value of each cache
// decision family's enums.
func recordEveryCacheDecision(m *SmartRouterMetricsManager, listeners, methods int) {
	stores := []string{common.CacheStoreFinalized, common.CacheStoreNonFinalized}
	for l := range listeners {
		spec := fmt.Sprintf("SPEC%d", l)
		for i := range methods {
			method := fmt.Sprintf("eth_method%d", i)
			for _, key := range common.CacheKeyKinds {
				for _, store := range stores {
					m.RecordCacheWrite(spec, "jsonrpc", method, key, store)
				}
				for _, result := range common.CacheLookupResults {
					m.RecordCacheLookupResult(spec, "jsonrpc", method, key, result)
				}
			}
			for _, reason := range common.CacheBypassReasons {
				m.RecordCacheLookupBypassed(spec, "jsonrpc", method, reason)
			}
			for _, reason := range common.CacheWriteSkipReasons {
				m.RecordCacheWriteSkipped(spec, "jsonrpc", method, reason)
			}
			m.RecordCacheMissInFlight(spec, "jsonrpc", method)
			for _, spelling := range common.CacheSpellings {
				m.RecordCacheLookupSpelling(spec, "jsonrpc", method, spelling)
			}
			for _, share := range common.CacheHoldShares {
				for _, result := range common.CacheHoldResults {
					m.RecordCacheHoldReplay(spec, "jsonrpc", method, share, result)
				}
			}
		}
	}
}

// Each of the five recorders counts on its own family, under the labels it is given.
func TestCacheDecisionRecorders_CountByTheirLabels(t *testing.T) {
	m, _ := additionalCacheMetricsManager(t)

	m.RecordCacheWrite("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyFinalBlock, common.CacheStoreFinalized)
	m.RecordCacheWrite("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyFinalBlock, common.CacheStoreFinalized)
	m.RecordCacheWrite("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheStoreNonFinalized)
	m.RecordCacheLookupBypassed("ETH1", "jsonrpc", "eth_sendRawTransaction", common.CacheBypassStateful)
	m.RecordCacheLookupResult("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheLookupNotFound)
	m.RecordCacheLookupResult("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheLookupHit)
	m.RecordCacheMissInFlight("ETH1", "jsonrpc", "eth_getBalance")
	m.RecordCacheLookupSpelling("ETH1", "jsonrpc", "eth_getBalance", common.CacheSpellingEVMHexCase)
	m.RecordCacheLookupSpelling("ETH1", "jsonrpc", "eth_getBalance", common.CacheSpellingEVMHexCase)
	m.RecordCacheLookupSpelling("ETH1", "jsonrpc", "eth_blockNumber", common.CacheSpellingJSONRPCEmptyParams)
	m.RecordCacheHoldReplay("ETH1", "jsonrpc", "eth_getBalance", common.CacheHoldHalfBlock, common.CacheHoldChanged)

	read := func(vec *prometheus.CounterVec, labels ...string) float64 {
		return testutil.ToFloat64(vec.WithLabelValues(labels...))
	}
	require.Equal(t, 2.0, read(m.cacheWritesTotalMetric, "ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyFinalBlock, common.CacheStoreFinalized))
	require.Equal(t, 1.0, read(m.cacheWritesTotalMetric, "ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheStoreNonFinalized))
	require.Equal(t, 1.0, read(m.cacheLookupBypassedTotalMetric, "ETH1", "jsonrpc", "eth_sendRawTransaction", common.CacheBypassStateful))
	require.Equal(t, 1.0, read(m.cacheLookupResultsTotalMetric, "ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheLookupNotFound))
	require.Equal(t, 1.0, read(m.cacheLookupResultsTotalMetric, "ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheLookupHit))
	require.Equal(t, 1.0, read(m.cacheMissesInFlightTotalMetric, "ETH1", "jsonrpc", "eth_getBalance"))
	require.Equal(t, 2.0, read(m.cacheLookupSpellingsMetric, "ETH1", "jsonrpc", "eth_getBalance", common.CacheSpellingEVMHexCase))
	require.Equal(t, 1.0, read(m.cacheLookupSpellingsMetric, "ETH1", "jsonrpc", "eth_blockNumber", common.CacheSpellingJSONRPCEmptyParams))
	require.Equal(t, 1.0, read(m.cacheHoldReplayMetric, "ETH1", "jsonrpc", "eth_getBalance", common.CacheHoldHalfBlock, common.CacheHoldChanged))
}

// The method label is the bounded one every per-method family carries: a path a client made up
// keeps its route and loses its values.
func TestCacheDecisionRecorders_BoundTheMethodLabel(t *testing.T) {
	m, registry := additionalCacheMetricsManager(t)
	const path = "Default-/v1/accounts/0x00000000000000000000000000000000000000a1/transactions"
	const bounded = "Default-/v1/accounts/{}/transactions"

	m.RecordCacheWrite("APT1", "rest", path, common.CacheKeyLatest, common.CacheStoreNonFinalized)
	m.RecordCacheLookupBypassed("APT1", "rest", path, common.CacheBypassNoBlock)
	m.RecordCacheLookupResult("APT1", "rest", path, common.CacheKeyLatest, common.CacheLookupMiss)
	m.RecordCacheMissInFlight("APT1", "rest", path)
	m.RecordCacheWriteSkipped("APT1", "rest", path, common.CacheWriteSkipNoBlock)
	m.RecordCacheLookupSpelling("APT1", "rest", path, common.CacheSpellingRESTQuery)
	m.RecordCacheHoldReplay("APT1", "rest", path, common.CacheHoldHalfBlock, common.CacheHoldSame)

	families, err := registry.Gather()
	require.NoError(t, err)
	seen := map[string]string{}
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "method" {
					seen[family.GetName()] = label.GetValue()
				}
			}
		}
	}
	for _, family := range []string{
		"smartrouter_cache_writes_total", "smartrouter_cache_lookup_bypassed_total", "smartrouter_cache_lookup_results_total",
		"smartrouter_cache_misses_in_flight_total", "smartrouter_cache_write_skipped_total", "smartrouter_cache_lookup_spellings_total",
		"smartrouter_cache_hold_replay_total",
	} {
		require.Equal(t, bounded, seen[family], family)
	}
}

func TestCacheDecisionRecorders_NilSafe(t *testing.T) {
	var m *SmartRouterMetricsManager
	require.NotPanics(t, func() {
		m.RecordCacheWrite("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheStoreNonFinalized)
		m.RecordCacheLookupBypassed("ETH1", "jsonrpc", "eth_getBalance", common.CacheBypassForceRefresh)
		m.RecordCacheLookupResult("ETH1", "jsonrpc", "eth_getBalance", common.CacheKeyLatest, common.CacheLookupHit)
		m.RecordCacheMissInFlight("ETH1", "jsonrpc", "eth_getBalance")
		m.RecordCacheLookupSpelling("ETH1", "jsonrpc", "eth_getBalance", common.CacheSpellingEVMHexCase)
		m.RecordCacheHoldReplay("ETH1", "jsonrpc", "eth_getBalance", common.CacheHoldHalfBlock, common.CacheHoldSame)
		m.RecordCacheLatestHitAge("ETH1", "jsonrpc", time.Second)
	})
}

// The enums are closed and hold each value once, so a family's series are bounded by its lists.
func TestCacheDecisionEnums_HoldEachValueOnce(t *testing.T) {
	for name, values := range map[string][]string{
		"bypass reasons":     common.CacheBypassReasons,
		"lookup results":     common.CacheLookupResults,
		"key kinds":          common.CacheKeyKinds,
		"write skip reasons": common.CacheWriteSkipReasons,
		"spellings":          common.CacheSpellings,
		"hold shares":        common.CacheHoldShares,
		"hold results":       common.CacheHoldResults,
	} {
		seen := map[string]bool{}
		for _, value := range values {
			require.NotEmpty(t, value, name)
			require.False(t, seen[value], "%s lists %q twice", name, value)
			seen[value] = true
		}
	}
	require.Contains(t, common.CacheWriteSkipReasons, CacheWriteSkipReasonSize)
}

// The most the seven cache decision families can hold with --additional-cache-metrics: for each
// listener and method, every value of each family's enums. docs/METRICS.md states this bound and
// what a method reaches in practice.
func TestCacheDecisionSeries_AreBoundedByTheEnums(t *testing.T) {
	const listeners, methods = 3, 20
	m, registry := additionalCacheMetricsManager(t)
	before := countSeries(t, registry)
	recordEveryCacheDecision(m, listeners, methods)
	const keys, results, bypasses, skips, spellings, holds = 5, 9, 9, 25, 7, 3 * 5
	require.Len(t, common.CacheKeyKinds, keys)
	require.Len(t, common.CacheLookupResults, results)
	require.Len(t, common.CacheBypassReasons, bypasses)
	require.Len(t, common.CacheWriteSkipReasons, skips)
	require.Len(t, common.CacheSpellings, spellings)
	require.Equal(t, holds, len(common.CacheHoldShares)*len(common.CacheHoldResults))
	const perMethod = keys*2 + keys*results + bypasses + skips + 1 + spellings + holds
	require.Equal(t, 112, perMethod)
	require.Equal(t, listeners*methods*perMethod, countSeries(t, registry)-before)
}

// Without --additional-cache-metrics the manager exports none of the families the flag adds,
// and the family they share a write decision with counts reason=size alone: one series for each
// listener and method, whatever the cache decided.
func TestCacheDecisionSeries_WithoutTheFlag(t *testing.T) {
	const listeners, methods = 3, 20
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	before := countSeries(t, registry)
	recordEveryCacheDecision(m, listeners, methods)
	m.RecordCacheLatestHitAge("SPEC0", "jsonrpc", time.Second)
	require.Equal(t, listeners*methods, countSeries(t, registry)-before)

	families, err := registry.Gather()
	require.NoError(t, err)
	reasons := map[string]int{}
	for _, family := range families {
		switch family.GetName() {
		case "smartrouter_cache_writes_total", "smartrouter_cache_lookup_bypassed_total",
			"smartrouter_cache_lookup_results_total", "smartrouter_cache_misses_in_flight_total",
			"smartrouter_cache_lookup_spellings_total", "smartrouter_cache_hold_replay_total",
			"smartrouter_cache_latest_hit_age_milliseconds":
			require.Fail(t, "exported without the flag", family.GetName())
		case "smartrouter_cache_write_skipped_total":
			for _, metric := range family.GetMetric() {
				require.Equal(t, 1.0, metric.GetCounter().GetValue())
				for _, label := range metric.GetLabel() {
					if label.GetName() == "reason" {
						reasons[label.GetValue()]++
					}
				}
			}
		}
	}
	require.Equal(t, map[string]int{common.CacheWriteSkipSize: listeners * methods}, reasons)
}
