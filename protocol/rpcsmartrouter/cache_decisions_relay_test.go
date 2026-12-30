package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// Whole requests through a real router: with --additional-cache-metrics what its cache step decided
// is on the counters and on the request's relay_end, and without it on neither.

const (
	decisionTipHex  = "0x1312d00"
	decisionReceipt = `{"jsonrpc":"2.0","id":1,"result":{"transactionHash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060","blockNumber":"0x64","status":"0x1"}}`
	decisionBlock   = `{"jsonrpc":"2.0","id":1,"result":{"number":"0x64","hash":"0x88e96d4537bea4d9c05d12549907b32561d3bf31f45aae734cdc119f13406cb6"}}`
)

// cacheDecisionFamilies are the seven counters of what the cache step decided.
var cacheDecisionFamilies = []string{
	"smartrouter_cache_lookup_bypassed_total", "smartrouter_cache_lookup_results_total", "smartrouter_cache_misses_in_flight_total",
	"smartrouter_cache_writes_total", "smartrouter_cache_write_skipped_total", "smartrouter_cache_lookup_spellings_total",
	"smartrouter_cache_hold_replay_total",
}

// ethNode answers each JSON-RPC method with the reply given for it, a balance otherwise, after
// delay, and counts the requests it took.
func ethNode(replies map[string]string, delay time.Duration, taken *atomic.Int32) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		var request struct {
			Method string `json:"method"`
		}
		_ = json.Unmarshal(body, &request)
		if taken != nil {
			taken.Add(1)
		}
		reply, known := replies[request.Method]
		if !known {
			reply = decisionBalance
		}
		relayEndReply(http.StatusOK, reply, delay)(w, r)
	}
}

// valkeyCacheForTest is the router's RESP backend over an in-process server.
func valkeyCacheForTest(t *testing.T) (*performance.RespCache, *miniredis.Miniredis) {
	t.Helper()
	server := miniredis.RunT(t)
	store, err := redisstore.New(redisstore.Config{Addresses: []string{server.Addr()}})
	require.NoError(t, err)
	cache := performance.NewRespCache(store, core.DefaultPolicy())
	t.Cleanup(func() { _ = cache.Close() })
	return cache, server
}

// storedEntries is how many relay entries the server holds, told from the chain tips written beside
// them by the envelope's own field.
func storedEntries(server *miniredis.Miniredis) int {
	entries := 0
	for _, key := range server.Keys() {
		if value, err := server.Get(key); err == nil && strings.Contains(value, `"is_compressed"`) {
			entries++
		}
	}
	return entries
}

// additionalCacheMetricsOf makes server a router run with --additional-cache-metrics, the server and
// its metrics manager both, and returns metricsOf for it.
func additionalCacheMetricsOf(server *RPCSmartRouterServer) seriesReader {
	registry := prometheus.NewRegistry()
	server.setAdditionalCacheMetrics(true)
	server.smartRouterEndpointMetrics = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry, AdditionalCacheMetrics: true})
	return readerOf(registry)
}

// newCacheDecisionRouter is newCacheRouter run with --additional-cache-metrics, with metrics of its
// own.
func newCacheDecisionRouter(t *testing.T, backend performance.CacheBackend, primaries, backups []relayEndNode) (*RPCSmartRouterServer, seriesReader) {
	t.Helper()
	server := newCacheRouter(t, backend, primaries, backups)
	return server, additionalCacheMetricsOf(server)
}

// newCacheRouter is a real ETH1 router over nodes, with backend as its cache and a fresh chain tip,
// run as a router starts by default.
func newCacheRouter(t *testing.T, backend performance.CacheBackend, primaries, backups []relayEndNode) *RPCSmartRouterServer {
	t.Helper()
	server, urls := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), primaries, backups)
	// The tip store is process-wide and keyed by URL, so a port an earlier test used is cleared.
	for _, url := range urls {
		key := endpointtip.Key("ETH1", spectypes.APIInterfaceJsonRPC, url)
		endpointtip.Default().Remove(key)
		t.Cleanup(func() { endpointtip.Default().Remove(key) })
	}
	server.cache = backend
	server.chainState = freshTip("ETH1", decisionTip)
	return server
}

// cacheObjectOf is the cache object of the one relay_end written for guid, nil when it has none.
func cacheObjectOf(t *testing.T, lines []string, guid uint64) map[string]any {
	t.Helper()
	event := normalizeRelayEnd(t, onlyRelayEnd(t, lines, guid), true)
	object, _ := event["cache"].(map[string]any)
	return object
}

func balanceRequest(block string) string {
	return ethRequest("eth_getBalance", `["`+decisionAddress+`","`+block+`"]`)
}

// Every kind of key, on the RESP backend, which says what a lookup found. The lookup counter splits
// the same lookups smartrouter_cache_requests_total counts, the write counters every reply that
// reached the write decision, and each request's relay_end says the same of that one request.
func TestCacheDecisions_ByKeyKindOnTheRespBackend(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	node := ethNode(map[string]string{"eth_getTransactionReceipt": decisionReceipt, "eth_getBlockByNumber": decisionBlock}, 0, taken)
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", node}}, nil)
	events := captureRelayEnds(t)

	steps := []struct {
		name    string
		body    string
		want    map[string]any
		entries int // the entries the backend holds once the request's write landed
	}{
		{
			"the newest block", balanceRequest("latest"),
			map[string]any{"lookup": "not_found", "key_kind": "latest", "write": "non_finalized"},
			1,
		},
		{
			"the newest block again", balanceRequest("latest"),
			map[string]any{"lookup": "hit", "key_kind": "latest"},
			1,
		},
		{
			"a block far below the tip", ethRequest("eth_getBlockByNumber", `["0x64",false]`),
			map[string]any{"lookup": "not_found", "key_kind": "final_block", "write": "finalized"},
			2,
		},
		{
			"a block at the tip", balanceRequest(decisionTipHex),
			map[string]any{"lookup": "not_found", "key_kind": "recent_block", "write": "non_finalized"},
			3,
		},
		{
			"a receipt, keyed by its transaction", ethRequest("eth_getTransactionReceipt", `["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`),
			map[string]any{"lookup": "not_found", "key_kind": "identity", "write": "finalized"},
			4,
		},
		{
			"a block tag", balanceRequest("earliest"),
			map[string]any{"lookup": "not_found", "key_kind": "tag", "write": "skipped", "write_skip": "block_tag"},
			4,
		},
	}
	keys := map[string]string{}
	for i, step := range steps {
		guid := uint64(7300 + i)
		_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", step.body)
		require.NoError(t, err, step.name)
		require.Eventually(t, func() bool { return storedEntries(valkey) == step.entries }, 3*time.Second, 10*time.Millisecond, step.name)

		object := cacheObjectOf(t, events(), guid)
		key, isString := object["key"].(string)
		require.True(t, isString, "%s: the event carries the key's fingerprint", step.name)
		require.Len(t, key, 16, step.name)
		keys[step.name] = key
		delete(object, "key")
		_, hasAge := object["age_ms"]
		require.Equal(t, step.want["lookup"] == "hit", hasAge, "%s: a hit says how old its entry is", step.name)
		delete(object, "age_ms")
		require.Equal(t, step.want, object, step.name)
	}
	require.Equal(t, keys["the newest block"], keys["the newest block again"], "one request, one fingerprint, so a repeat is found by it")
	require.NotEqual(t, keys["the newest block"], keys["a block at the tip"], "another request, another fingerprint")
	require.Equal(t, int32(5), taken.Load(), "every request but the hit reached the node")

	for _, want := range []struct {
		method, key, result string
	}{
		{"eth_getBalance", "latest", "not_found"},
		{"eth_getBalance", "latest", "hit"},
		{"eth_getBlockByNumber", "final_block", "not_found"},
		{"eth_getBalance", "recent_block", "not_found"},
		{"eth_getTransactionReceipt", "identity", "not_found"},
		{"eth_getBalance", "tag", "not_found"},
	} {
		labels := map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "method": want.method, "key": want.key, "result": want.result}
		require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", labels), labels)
	}
	require.Equal(t, 6.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", nil))
	require.Equal(t, counterSum(t, read, "smartrouter_cache_requests_total", map[string]string{"cache_tier": "primary"}),
		counterSum(t, read, "smartrouter_cache_lookup_results_total", nil), "the family splits the lookups the request counter counts")
	require.Equal(t, counterSum(t, read, "smartrouter_cache_success_total", map[string]string{"cache_tier": "primary"}),
		counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"result": "hit"}))

	for _, want := range []struct {
		method, key, store string
	}{
		{"eth_getBalance", "latest", "non_finalized"},
		{"eth_getBlockByNumber", "final_block", "finalized"},
		{"eth_getBalance", "recent_block", "non_finalized"},
		{"eth_getTransactionReceipt", "identity", "finalized"},
	} {
		labels := map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "method": want.method, "key": want.key, "store": want.store}
		require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_writes_total", labels), labels)
	}
	require.Equal(t, 4.0, counterSum(t, read, "smartrouter_cache_writes_total", nil))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"method": "eth_getBalance", "reason": "block_tag"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", nil))
	require.Equal(t, float64(taken.Load()),
		counterSum(t, read, "smartrouter_cache_writes_total", nil)+counterSum(t, read, "smartrouter_cache_write_skipped_total", nil),
		"written and skipped add up to the replies a node gave")
	require.Empty(t, read(t, "smartrouter_cache_lookup_bypassed_total", nil))
	require.Empty(t, read(t, "smartrouter_cache_misses_in_flight_total", nil))

	// The hold replay counts once the write has returned.
	require.Eventually(t, func() bool {
		return counterSum(t, read, "smartrouter_cache_hold_replay_total", map[string]string{"result": "asked"}) == 3
	}, 3*time.Second, 5*time.Millisecond)
	// docs/METRICS.md states this count as what six requests over every kind of key leave.
	series := 0
	for _, family := range cacheDecisionFamilies {
		series += len(read(t, family, nil))
	}
	require.Equal(t, 14, series)
}

// A router started without --additional-cache-metrics caches as one started with it does and
// records none of it: no cache object on relay_end, nothing on the result, no request held as in
// flight, none of the families the flag adds. Of the write skips it counts the reply over the cap alone.
func TestCacheDecisions_WithoutTheFlag(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server := newCacheRouter(t, cache, []relayEndNode{{"node-a", ethNode(map[string]string{"eth_getBlockByNumber": decisionBlock}, 0, taken)}}, nil)
	read := metricsOf(server)
	events := captureRelayEnds(t)
	require.False(t, server.additionalCacheMetrics)
	require.Nil(t, server.cacheFlights, "a default router keeps no in-flight set")

	steps := []struct {
		name     string
		body     string
		capped   bool // --cache-max-entry-bytes is set below the reply
		servedBy string
		entries  int
	}{
		{"the newest block, looked up and written", balanceRequest("latest"), false, "node-a", 1},
		{"the newest block again, a hit", balanceRequest("latest"), false, relayEndCachedUpstream, 1},
		{"a block tag, looked up and not written", balanceRequest("earliest"), false, "node-a", 1},
		{"a method that names no block, not looked up", ethRequest("net_version", `[]`), false, "node-a", 1},
		{"a reply over the cap", ethRequest("eth_getBlockByNumber", `["0x64",false]`), true, "node-a", 1},
	}
	for i, step := range steps {
		guid := uint64(7460 + i)
		server.cacheMaxEntryBytes = 0
		if step.capped {
			server.cacheMaxEntryBytes = 16
		}
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", step.body)
		require.NoError(t, err, step.name)
		require.Eventually(t, func() bool { return storedEntries(valkey) == step.entries }, 3*time.Second, 10*time.Millisecond, step.name)

		var event map[string]any
		require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, events(), guid)), &event), step.name)
		require.Equal(t, step.servedBy, event["served_by"], step.name)
		require.NotContains(t, event, "cache", step.name)
		report := result.CacheLookup
		require.Empty(t, report.Bypass, step.name)
		require.Empty(t, report.PrimaryResult, step.name)
		require.Empty(t, report.KeyKind, step.name)
		require.False(t, report.HasKey, step.name)
		require.Equal(t, common.CacheWriteDecision{}, result.CacheWrite, step.name)
	}
	require.Equal(t, int32(4), taken.Load(), "every request but the hit reached the node")
	require.Nil(t, server.cacheFlights)

	for _, family := range []string{
		"smartrouter_cache_lookup_bypassed_total", "smartrouter_cache_lookup_results_total",
		"smartrouter_cache_misses_in_flight_total", "smartrouter_cache_writes_total", "smartrouter_cache_lookup_spellings_total",
	} {
		require.Empty(t, read(t, family, nil), family)
	}
	skipped := read(t, "smartrouter_cache_write_skipped_total", nil)
	require.Len(t, skipped, 1, "block_tag and no_block are not counted")
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"method": "eth_getBlockByNumber", "reason": "size"}))
	require.Equal(t, 4.0, counterSum(t, read, "smartrouter_cache_requests_total", map[string]string{"cache_tier": "primary"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_success_total", map[string]string{"cache_tier": "primary"}))
}

// A cache-be backend answers a lookup that serves nothing without saying why, so its result is miss.
func TestCacheDecisions_GrpcBackendMissSaysNoMore(t *testing.T) {
	rand.InitRandomSeed()
	primary, _ := startCacheServerForTest(t)
	server, read := newCacheDecisionRouter(t, primary, []relayEndNode{{"node-a", ethNode(nil, 0, nil)}}, nil)
	events := captureRelayEnds(t)

	_, err := sendRelayEnd(t, server, 7320, relayEndShortWait, "", balanceRequest("0x64"))
	require.NoError(t, err)

	object := cacheObjectOf(t, events(), 7320)
	delete(object, "key")
	require.Equal(t, map[string]any{"lookup": "miss", "key_kind": "final_block", "write": "finalized"}, object)
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"key": "final_block", "result": "miss"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", nil))
}

// A lookup the backend failed is an error, told apart from a miss, and the reply is still written.
func TestCacheDecisions_BackendErrorIsNotAMiss(t *testing.T) {
	rand.InitRandomSeed()
	server, read := newCacheDecisionRouter(t, &recordingCacheBackend{}, []relayEndNode{{"node-a", ethNode(nil, 0, nil)}}, nil)
	events := captureRelayEnds(t)

	_, err := sendRelayEnd(t, server, 7321, relayEndShortWait, "", balanceRequest("0x64"))
	require.NoError(t, err)

	object := cacheObjectOf(t, events(), 7321)
	delete(object, "key")
	require.Equal(t, map[string]any{"lookup": "error", "key_kind": "final_block", "write": "finalized"}, object)
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"result": "error"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_failed_total", map[string]string{"cache_tier": "primary", "outcome": "error"}))
}

// Each rule that keeps a request from asking the cache is counted under its own reason, once per
// batch the router sends: a write's broadcast and a cross-validated round, which go to several nodes,
// are one batch each. The request counter, which counts lookups, counts none of them.
func TestCacheDecisions_EveryBypassRuleIsCounted(t *testing.T) {
	rand.InitRandomSeed()
	header := func(name, value string) []pairingtypes.Metadata {
		return []pairingtypes.Metadata{{Name: name, Value: value}}
	}
	cases := []struct {
		name     string
		body     string
		metadata []pairingtypes.Metadata
		reason   string
		want     map[string]any
	}{
		{
			"a write", relayEndWrite, nil, common.CacheBypassStateful,
			map[string]any{"lookup": "bypassed", "bypass": "stateful", "write": "skipped", "write_skip": "stateful"},
		},
		{
			"a method whose answer belongs to one node", ethRequest("eth_accounts", `[]`), nil, common.CacheBypassNodeBound,
			map[string]any{"lookup": "bypassed", "bypass": "node_bound", "write": "skipped", "write_skip": "node_bound"},
		},
		{
			"a request that asks for a fresh answer", balanceRequest("0x64"), header(common.FORCE_CACHE_REFRESH_HEADER_NAME, "true"), common.CacheBypassForceRefresh,
			map[string]any{"lookup": "bypassed", "bypass": "force_refresh", "write": "skipped", "write_skip": "force_refresh"},
		},
		{
			"a request that excludes a node", balanceRequest("0x64"), header(common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME, "node-b"), common.CacheBypassNodeSteering,
			map[string]any{"lookup": "bypassed", "bypass": "node_steering", "write": "skipped", "write_skip": "node_exclusion"},
		},
		{
			"a request pinned to a node", balanceRequest("0x64"), header(common.SELECT_PROVIDER_HEADER_NAME, "node-a"), common.CacheBypassNodeSteering,
			map[string]any{"lookup": "bypassed", "bypass": "node_steering", "write": "skipped", "write_skip": "node_pin"},
		},
		{
			"a cross-validated request", balanceRequest("0x64"), relayEndCrossValidate(3, 2), common.CacheBypassCrossValidation,
			map[string]any{"lookup": "bypassed", "bypass": "cross_validation", "write": "finalized"},
		},
		{
			"a method that names no block", ethRequest("net_version", `[]`), nil, common.CacheBypassNoBlock,
			map[string]any{"lookup": "bypassed", "bypass": "no_block", "write": "skipped", "write_skip": "no_block"},
		},
	}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			cache, _ := valkeyCacheForTest(t)
			nodes := []relayEndNode{{"node-a", ethNode(nil, 0, nil)}, {"node-b", ethNode(nil, 0, nil)}, {"node-c", ethNode(nil, 0, nil)}}
			server, read := newCacheDecisionRouter(t, cache, nodes, nil)
			events := captureRelayEnds(t)
			guid := uint64(7340 + i)

			_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", tc.body, tc.metadata...)
			require.NoError(t, err)

			require.Equal(t, tc.want, cacheObjectOf(t, events(), guid))
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_bypassed_total", map[string]string{"reason": tc.reason}), "one per batch")
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_bypassed_total", nil), "and under no other reason")
			require.Empty(t, read(t, "smartrouter_cache_requests_total", nil), "no tier was asked")
			require.Empty(t, read(t, "smartrouter_cache_lookup_results_total", nil))
		})
	}
}

// The cache answers with a node error that is retried. The retry asks no cache again, under its own
// reason, and the reply the node then gives is written.
func TestCacheDecisions_RetryAfterACachedNodeError(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(map[string]string{"eth_getBlockByNumber": decisionBlock}, 0, nil)}}, nil)
	body := ethRequest("eth_getBlockByNumber", `["0x64",false]`)
	hashKey, _, err := ethProtocolMessage(t, server.chainParser, body, decisionTip).HashCacheRequest("ETH1")
	require.NoError(t, err)
	require.NoError(t, cache.SetEntry(context.Background(), &pairingtypes.RelayCacheSet{
		RequestHash: hashKey, ChainId: "ETH1", RequestedBlock: 100, SeenBlock: decisionTip,
		Response:         &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"header not found"}}`), LatestBlock: decisionTip},
		AverageBlockTime: int64(12 * time.Second), StatusCode: http.StatusOK,
	}))
	events := captureRelayEnds(t)

	result, err := sendRelayEnd(t, server, 7360, relayEndShortWait, "", body)
	require.NoError(t, err)
	require.JSONEq(t, decisionBlock, string(result.Reply.Data), "the node's answer is served")

	require.Equal(t, map[string]any{"lookup": "bypassed", "bypass": "cached_error_retry", "write": "finalized"}, cacheObjectOf(t, events(), 7360))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"key": "final_block", "result": "hit"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_bypassed_total", map[string]string{"reason": "cached_error_retry"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_bypassed_total", nil))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_requests_total", map[string]string{"cache_tier": "primary"}))
}

// A request whose key cannot be hashed asks no tier and is not written, each under key_error.
func TestCacheDecisions_AKeyThatCannotBeHashed(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 0, nil)}}, nil)
	msg := messageOverride{ProtocolMessage: ethProtocolMessage(t, server.chainParser, balanceRequest("0x64"), decisionTip), hashErr: errors.New("no hash")}
	ctx, cancel := context.WithTimeout(context.Background(), relayEndShortWait)
	defer cancel()

	result, err := server.SendParsedRelay(ctx, nil, msg)
	require.NoError(t, err)

	require.Equal(t, common.CacheBypassKeyError, result.CacheLookup.Bypass)
	require.Equal(t, common.CacheWriteDecision{Skip: common.CacheWriteSkipKeyError}, result.CacheWrite)
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_bypassed_total", map[string]string{"reason": "key_error"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"reason": "key_error"}))
	require.Empty(t, read(t, "smartrouter_cache_requests_total", nil))
}

// Three clients ask the same thing at once and none finds it in the cache. The router sends all
// three to a node, and counts the two that started while another was already on its way: the
// requests a router that joined identical requests would not have sent.
func TestCacheDecisions_MissesInFlight(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 700*time.Millisecond, taken)}}, nil)
	events := captureRelayEnds(t)
	body := balanceRequest("0x64")

	const clients = 3
	var wait sync.WaitGroup
	for i := range clients {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, err := sendRelayEnd(t, server, uint64(7380+i), relayEndShortWait, "", body)
			require.NoError(t, err)
		}()
	}
	wait.Wait()

	require.Equal(t, int32(clients), taken.Load(), "the router joins nothing: every request reached the node")
	labels := map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "method": "eth_getBalance"}
	require.Equal(t, float64(clients-1), counterSum(t, read, "smartrouter_cache_misses_in_flight_total", labels))
	inFlight, fingerprints := 0, map[string]bool{}
	for i := range clients {
		object := cacheObjectOf(t, events(), uint64(7380+i))
		require.Equal(t, "not_found", object["lookup"])
		key, isString := object["key"].(string)
		require.True(t, isString, "the event carries the key's fingerprint")
		fingerprints[key] = true
		if flying, present := object["in_flight"]; present {
			require.Equal(t, true, flying)
			inFlight++
		}
	}
	require.Equal(t, clients-1, inFlight, "relay_end marks the same requests")
	require.Len(t, fingerprints, 1, "and one fingerprint joins all three")
	require.Empty(t, server.cacheFlights.flying, "nothing is held once the requests ended")

	// One more, alone, once the first answer is in the cache or not: it finds nobody on the way.
	require.Eventually(t, func() bool { return storedEntries(valkey) >= 1 }, 3*time.Second, 10*time.Millisecond)
	_, err := sendRelayEnd(t, server, 7390, relayEndShortWait, "", balanceRequest("0x65"))
	require.NoError(t, err)
	require.NotContains(t, cacheObjectOf(t, events(), 7390), "in_flight")
	require.Equal(t, float64(clients-1), counterSum(t, read, "smartrouter_cache_misses_in_flight_total", nil))
	require.Empty(t, server.cacheFlights.flying)
}

// heldSecondary is a secondary tier that holds each lookup until all of the lookups it is told to
// expect wait on it, so they overlap, then answers every one of them: with reply, or with nothing
// when reply is "".
type heldSecondary struct {
	reply   string
	expect  int32
	waiting atomic.Int32
	release chan struct{}
}

func newHeldSecondary(reply string, expect int32) *heldSecondary {
	return &heldSecondary{reply: reply, expect: expect, release: make(chan struct{})}
}

func (s *heldSecondary) CacheActive() bool { return true }

func (s *heldSecondary) GetEntry(ctx context.Context, _ *pairingtypes.RelayCacheGet) (*pairingtypes.CacheRelayReply, error) {
	if s.waiting.Add(1) == s.expect {
		close(s.release)
	}
	select {
	case <-s.release:
	case <-ctx.Done():
		return nil, ctx.Err()
	}
	if s.reply == "" {
		return nil, errors.New("heldSecondary holds no entry")
	}
	return &pairingtypes.CacheRelayReply{Reply: &pairingtypes.RelayReply{Data: []byte(s.reply)}}, nil
}

// Requests the secondary tier serves never go to a provider, so they are not in flight beside each
// other: three at once, each missing the primary and served by the secondary, count nothing and
// mark nothing. The same three with a secondary that holds nothing reach the node and are counted.
func TestCacheDecisions_ServedBySecondaryIsNotInFlight(t *testing.T) {
	rand.InitRandomSeed()
	const clients = 3
	for i, tc := range []struct {
		name      string
		reply     string
		reachNode int32
		inFlight  int
	}{
		{"the secondary serves", decisionBalance, 0, 0},
		{"the secondary holds nothing", "", clients, clients - 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, _ := valkeyCacheForTest(t)
			taken := &atomic.Int32{}
			server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 700*time.Millisecond, taken)}}, nil)
			secondary := newHeldSecondary(tc.reply, clients)
			server.secondaryCache, server.secondaryCacheTimeout = secondary, 3*time.Second
			events := captureRelayEnds(t)
			first := uint64(7500 + 10*i)

			var wait sync.WaitGroup
			for client := range clients {
				wait.Add(1)
				go func() {
					defer wait.Done()
					_, err := sendRelayEnd(t, server, first+uint64(client), relayEndShortWait, "", balanceRequest("0x64"))
					require.NoError(t, err)
				}()
			}
			wait.Wait()

			require.Equal(t, int32(clients), secondary.waiting.Load(), "every request missed the primary and asked the secondary")
			require.Equal(t, tc.reachNode, taken.Load())
			require.Equal(t, float64(clients), counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"result": "not_found"}))
			require.Equal(t, float64(tc.inFlight), counterSum(t, read, "smartrouter_cache_misses_in_flight_total", nil))
			marked := 0
			for client := range clients {
				object := cacheObjectOf(t, events(), first+uint64(client))
				require.Equal(t, "not_found", object["lookup"])
				if _, present := object["in_flight"]; present {
					marked++
				}
			}
			require.Equal(t, tc.inFlight, marked, "relay_end marks the same requests")
			require.Empty(t, server.cacheFlights.flying)
		})
	}
}

// A relay that ends with a result no attempt made still says what its cache step did: the object
// is then that of the request's latest attempt, with no write decision, there being no reply to
// decide on.
func TestCacheDecisions_ARelayThatEndsWithoutAnAttemptsResult(t *testing.T) {
	rand.InitRandomSeed()
	differing := func(result string) relayEndNode {
		return relayEndNode{"node-" + result, relayEndReply(http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":"`+result+`"}`, 0)}
	}
	for i, tc := range []struct {
		name     string
		nodes    []relayEndNode
		timeout  time.Duration
		metadata []pairingtypes.Metadata
		want     map[string]any
	}{
		{
			name:    "the only node never answers and the relay runs out of time",
			nodes:   []relayEndNode{{"node-a", relayEndSilent}},
			timeout: 1500 * time.Millisecond,
			want:    map[string]any{"lookup": "not_found", "key_kind": "final_block"},
		},
		{
			name:     "a cross-validated round reaches no agreement",
			nodes:    []relayEndNode{differing("0x10"), differing("0x11"), differing("0x12")},
			timeout:  relayEndShortWait,
			metadata: relayEndCrossValidate(3, 2),
			want:     map[string]any{"lookup": "bypassed", "bypass": "cross_validation"},
		},
		{
			name:    "the only node refuses the connection",
			nodes:   []relayEndNode{{"node-a", nil}},
			timeout: relayEndShortWait,
			want:    map[string]any{"lookup": "not_found", "key_kind": "final_block"},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, _ := valkeyCacheForTest(t)
			server, read := newCacheDecisionRouter(t, cache, tc.nodes, nil)
			events := captureRelayEnds(t)
			guid := uint64(7540 + i)

			_, err := sendRelayEnd(t, server, guid, tc.timeout, "", balanceRequest("0x64"), tc.metadata...)
			require.Error(t, err)

			object := cacheObjectOf(t, events(), guid)
			delete(object, "key")
			require.Equal(t, tc.want, object)
			require.Empty(t, read(t, "smartrouter_cache_writes_total", nil))
			require.Empty(t, read(t, "smartrouter_cache_write_skipped_total", nil))
			require.Empty(t, server.cacheFlights.flying)
		})
	}
}

// The cache step of a batch runs before a provider is chosen for it, so a batch that finds no
// provider left has looked up and sent nothing: one request to one node that fails it is one send
// and more lookups than that, each of them counted.
func TestCacheDecisions_ABatchThatSendsNothingStillLooksUp(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	failing := func(w http.ResponseWriter, r *http.Request) {
		taken.Add(1)
		relayEndReply(http.StatusInternalServerError, relayEndNodeDown, 0)(w, r)
	}
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", failing}}, nil)
	events := captureRelayEnds(t)

	_, err := sendRelayEnd(t, server, 7560, relayEndShortWait, "", balanceRequest("0x64"))
	require.Error(t, err)

	require.Equal(t, int32(1), taken.Load(), "one send")
	lookups := counterSum(t, read, "smartrouter_cache_lookup_results_total", nil)
	require.Greater(t, lookups, 1.0, "the batches after it looked up and found no provider to send to")
	require.Equal(t, lookups, counterSum(t, read, "smartrouter_cache_requests_total", map[string]string{"cache_tier": "primary"}), "the lookups the router always counts")
	require.Empty(t, read(t, "smartrouter_cache_misses_in_flight_total", nil), "one request is never in flight beside itself")
	object := cacheObjectOf(t, events(), 7560)
	delete(object, "key")
	require.Equal(t, map[string]any{"lookup": "not_found", "key_kind": "final_block"}, object)
	require.Empty(t, server.cacheFlights.flying)
}

// One client request whose first attempt fails and whose retry answers ran two lookups, and is one
// request: it is never counted as in flight beside itself, and it leaves nothing held.
func TestCacheDecisions_ARetryIsNotAnotherRequest(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	server, read := newCacheDecisionRouter(t, cache,
		[]relayEndNode{{"node-a", nil}}, []relayEndNode{{"node-b", ethNode(nil, 0, nil)}})
	events := captureRelayEnds(t)

	_, err := sendRelayEnd(t, server, 7395, relayEndShortWait, "", balanceRequest("0x64"))
	require.NoError(t, err)

	object := cacheObjectOf(t, events(), 7395)
	delete(object, "key")
	require.Equal(t, map[string]any{"lookup": "not_found", "key_kind": "final_block", "write": "finalized"}, object)
	require.Equal(t, 2.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"result": "not_found"}), "each attempt looked up")
	require.Empty(t, read(t, "smartrouter_cache_misses_in_flight_total", nil))
	require.Empty(t, server.cacheFlights.flying)
}

// A router with no cache writes no cache object and counts nothing.
func TestCacheDecisions_NoCacheNoObject(t *testing.T) {
	rand.InitRandomSeed()
	server, read := newCacheDecisionRouter(t, nil, []relayEndNode{{"node-a", ethNode(nil, 0, nil)}}, nil)
	server.cache = nil
	events := captureRelayEnds(t)

	_, err := sendRelayEnd(t, server, 7396, relayEndShortWait, "", balanceRequest("0x64"))
	require.NoError(t, err)

	line := onlyRelayEnd(t, events(), 7396)
	require.NotContains(t, line, `"cache"`)
	for _, family := range cacheDecisionFamilies {
		require.Empty(t, read(t, family, nil), family)
	}
	require.Empty(t, server.cacheFlights.flying)
}

// The cache object as a reader of the log sees it, for a miss that is written and for a bypass.
func TestRelayEnd_CacheObject(t *testing.T) {
	rand.InitRandomSeed()
	for i, tc := range []struct {
		name string
		body string
	}{
		{"cache_miss_written", ethRequest("eth_getBlockByNumber", `["0x64",false]`)},
		{"cache_bypassed", ethRequest("eth_accounts", `[]`)},
	} {
		t.Run(tc.name, func(t *testing.T) {
			cache, _ := valkeyCacheForTest(t)
			server, _ := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(map[string]string{"eth_getBlockByNumber": decisionBlock}, 0, nil)}}, nil)
			events := captureRelayEnds(t)
			guid := uint64(7400 + i)
			ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
			defer cancel()
			_, err := server.SendRelay(ctx, "", tc.body, http.MethodPost, relayEndNoCustomerID, "", nil, nil)
			require.NoError(t, err)
			requireRelayEndGolden(t, tc.name, normalizeRelayEnd(t, onlyRelayEnd(t, events(), guid), false))
		})
	}
}
