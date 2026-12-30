package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// The in-flight merge inside one router process, on a real router over real HTTP nodes and a RESP
// store.

// echoNode answers every JSON-RPC call with result(call number, method) under the id it was sent,
// one element per call for a batch, after delay. taken counts HTTP requests.
func echoNode(result func(call int32, method string) string, delay time.Duration, taken *atomic.Int32) http.HandlerFunc {
	type call struct {
		ID     json.RawMessage `json:"id"`
		Method string          `json:"method"`
	}
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		number := taken.Add(1)
		answer := func(c call) string {
			return `{"jsonrpc":"2.0","id":` + string(c.ID) + `,"result":` + result(number, c.Method) + `}`
		}
		var reply string
		if strings.HasPrefix(strings.TrimSpace(string(body)), "[") {
			var calls []call
			_ = json.Unmarshal(body, &calls)
			parts := make([]string, len(calls))
			for i, c := range calls {
				parts[i] = answer(c)
			}
			reply = "[" + strings.Join(parts, ",") + "]"
		} else {
			var c call
			_ = json.Unmarshal(body, &c)
			reply = answer(c)
		}
		relayEndReply(http.StatusOK, reply, delay)(w, r)
	}
}

func constantResult(result string) func(int32, string) string {
	return func(int32, string) string { return result }
}

func requestWithID(id int, method, params string) string {
	return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"%s","params":%s}`, id, method, params)
}

func balanceWithID(id int, block string) string {
	return requestWithID(id, "eth_getBalance", `["`+decisionAddress+`","`+block+`"]`)
}

type mergeAnswer struct {
	result  *common.RelayResult
	err     error
	elapsed time.Duration
}

// sendTogether sends bodies at once, each as its own client request, and returns their answers in
// order. GUIDs start at firstGUID.
func sendTogether(t *testing.T, server *RPCSmartRouterServer, firstGUID uint64, bodies []string, metadata ...pairingtypes.Metadata) []mergeAnswer {
	t.Helper()
	answers := make([]mergeAnswer, len(bodies))
	var wait sync.WaitGroup
	for i, body := range bodies {
		wait.Add(1)
		go func() {
			defer wait.Done()
			start := time.Now()
			result, err := sendRelayEnd(t, server, firstGUID+uint64(i), relayEndShortWait, "", body, metadata...)
			answers[i] = mergeAnswer{result, err, time.Since(start)}
		}()
	}
	wait.Wait()
	return answers
}

// sendAfter sends body once delay has passed.
func sendAfter(t *testing.T, server *RPCSmartRouterServer, delay time.Duration, guid uint64, body string) mergeAnswer {
	t.Helper()
	time.Sleep(delay)
	start := time.Now()
	result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body)
	return mergeAnswer{result, err, time.Since(start)}
}

func replyID(t *testing.T, result *common.RelayResult) string {
	t.Helper()
	var reply struct {
		ID json.RawMessage `json:"id"`
	}
	require.NoError(t, json.Unmarshal(result.Reply.Data, &reply), string(result.Reply.Data))
	return string(reply.ID)
}

func replyResult(t *testing.T, result *common.RelayResult) string {
	t.Helper()
	var reply struct {
		Result json.RawMessage `json:"result"`
	}
	require.NoError(t, json.Unmarshal(result.Reply.Data, &reply), string(result.Reply.Data))
	return string(reply.Result)
}

// withoutGUID drops the one header that names the request itself.
func withoutGUID(metadata []pairingtypes.Metadata) []pairingtypes.Metadata {
	var kept []pairingtypes.Metadata
	for _, header := range metadata {
		if header.Name != common.GUID_HEADER_NAME {
			kept = append(kept, header)
		}
	}
	return kept
}

// mergeRouter is newCacheDecisionRouter run with --inflight-merge pod and wait.
func mergeRouter(t *testing.T, backend performance.CacheBackend, wait time.Duration, nodes ...relayEndNode) (*RPCSmartRouterServer, seriesReader) {
	t.Helper()
	server, read := newCacheDecisionRouter(t, backend, nodes, nil)
	server.setInflightMerge(inflightMergePod, wait)
	require.NotNil(t, server.inflightMerge)
	return server, read
}

// mergeOf is the merge object of the one relay_end written for guid, nil when it has none.
func mergeOf(t *testing.T, lines []string, guid uint64) map[string]any {
	t.Helper()
	event := normalizeRelayEnd(t, onlyRelayEnd(t, lines, guid), true)
	object, _ := event["merge"].(map[string]any)
	return object
}

// mergesCounted is smartrouter_inflight_merge_total for one ending on the pod layer.
func mergesCounted(t *testing.T, read seriesReader, ending string) float64 {
	t.Helper()
	return counterSum(t, read, "smartrouter_inflight_merge_total", map[string]string{"layer": common.CacheMergeLayerPod, "ending": ending})
}

// flightsOut is how many flights the router's table holds.
func flightsOut(server *RPCSmartRouterServer) int {
	server.inflightMerge.mu.Lock()
	defer server.inflightMerge.mu.Unlock()
	return len(server.inflightMerge.flights)
}

func keysHeld(server *RPCSmartRouterServer) int {
	server.inflightMerge.mu.Lock()
	defer server.inflightMerge.mu.Unlock()
	return len(server.inflightMerge.held)
}

// attemptWindowOf is the attempt window the router gives body.
func attemptWindowOf(t *testing.T, server *RPCSmartRouterServer, body string) time.Duration {
	t.Helper()
	message, err := server.chainParser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	_, window := server.GetProcessingTimeout(message)
	return window
}

var debugRelay = pairingtypes.Metadata{Name: common.DEBUG_RELAY, Value: "true"}

// Twenty identical reads at once make one provider call, and each caller gets the answer under its
// own id. Nineteen of them are named as a cache hit is, in the provider header, on relay_end and on
// the request counter, and say they were merged in fields of their own. Run it with -race: every
// waiter is served a reply the others are served too.
func TestInflightMerge_OneProviderCallEachCallerItsOwnID(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 400*time.Millisecond, taken)})
	events := captureRelayEnds(t)

	const clients = 20
	bodies := make([]string, clients)
	for i := range bodies {
		bodies[i] = balanceWithID(100+i, "0x64")
	}
	answers := sendTogether(t, server, 9000, bodies, debugRelay)

	require.Equal(t, int32(1), taken.Load(), "one provider call for all of them")
	merged, leader := 0, ""
	for i, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(100+i), replyID(t, answer.result), "each caller its own id")
		require.Equal(t, `"0x10"`, replyResult(t, answer.result))
		if answer.result.ProviderInfo.ProviderAddress != "" {
			leader = strconv.Itoa(9000 + i)
		}
	}
	require.NotEmpty(t, leader, "one request went to the provider")
	for i, answer := range answers {
		guid := 9000 + uint64(i)
		event := normalizeRelayEnd(t, onlyRelayEnd(t, events(), guid), true)
		provider, _ := replyHeader(answer.result.Reply.Metadata, common.PROVIDER_ADDRESS_HEADER_NAME)
		waited, _ := replyHeader(answer.result.Reply.Metadata, common.CACHE_MERGE_HEADER_NAME)
		tier, _ := replyHeader(answer.result.Reply.Metadata, common.CACHE_TIER_HEADER_NAME)
		if strconv.FormatUint(guid, 10) == leader {
			require.Equal(t, "node-a", provider)
			require.Equal(t, "node-a", event["served_by"])
			require.Equal(t, common.CacheMergeNone, waited)
			require.NotContains(t, event, "merge", "the leader waited on nobody")
			continue
		}
		merged++
		require.Equal(t, relayEndCachedUpstream, provider, "the provider header names a merged reply as a cache hit")
		require.Equal(t, relayEndCachedUpstream, event["served_by"], "and so does relay_end")
		require.Equal(t, "pod=served", waited)
		require.Equal(t, common.CacheTierNone, tier, "no tier's entry served it")
		lookups, _ := replyHeader(answer.result.Reply.Metadata, common.CACHE_OUTCOME_HEADER_NAME)
		require.Equal(t, "primary=miss,secondary=off", lookups, "and the outcome header reports the lookups it made")
		merge, _ := event["merge"].(map[string]any)
		require.Equal(t, common.CacheMergeLayerPod, merge["layer"])
		require.Equal(t, common.CacheMergeServed, merge["ending"])
		require.Equal(t, leader, merge["leader"], "the request it waited on")
		require.InDelta(t, 400, merge["wait_ms"], 300)
		require.Equal(t, common.CacheLookupNotFound, cacheObjectOf(t, events(), guid)["lookup"], "its own lookup found nothing")
	}
	require.Equal(t, clients-1, merged)
	require.Equal(t, float64(clients-1), mergesCounted(t, read, common.CacheMergeServed))
	require.Zero(t, counterSum(t, read, "smartrouter_inflight_merge_total", nil)-float64(clients-1), "and no other ending")
	waits := read(t, "smartrouter_inflight_merge_wait_milliseconds", map[string]string{"ending": common.CacheMergeServed})
	require.Len(t, waits, 1)
	require.Equal(t, uint64(clients-1), waits[0].GetHistogram().GetSampleCount())

	// No tier's hit: every request's own lookup is the miss it was.
	require.Zero(t, counterSum(t, read, "smartrouter_cache_success_total", nil))
	require.Equal(t, float64(clients), counterSum(t, read, "smartrouter_cache_failed_total", map[string]string{"cache_tier": common.CacheTierPrimary, "outcome": "miss"}))

	// The request counter's provider label, and what served each reply on the own-latency histogram.
	require.Equal(t, float64(clients-1), counterSum(t, read, "smartrouter_requests_total", map[string]string{"provider_address": relayEndCachedUpstream}))
	own := func(servedFrom string) uint64 {
		var count uint64
		for _, series := range read(t, "smartrouter_own_latency_milliseconds", map[string]string{"served_from": servedFrom}) {
			count += series.GetHistogram().GetSampleCount()
		}
		return count
	}
	require.Eventually(t, func() bool { return own(metrics.ServedFromMerged) == clients-1 }, 3*time.Second, 5*time.Millisecond)
	require.Equal(t, uint64(1), own(metrics.ServedFromProvider))
	require.Zero(t, own(metrics.ServedFromCache), "a merged reply is not timed as a cache hit")
	// The wait is the leader's provider's time, not the router's own.
	for _, series := range read(t, "smartrouter_own_latency_milliseconds", map[string]string{"served_from": metrics.ServedFromMerged}) {
		require.Less(t, series.GetHistogram().GetSampleSum()/float64(clients-1), 200.0)
	}

	require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond, "the leader's answer is written once")
	require.Eventually(t, func() bool { return flightsOut(server) == 0 }, 3*time.Second, 5*time.Millisecond, "nothing is held once the write returned")
	require.Zero(t, keysHeld(server))
}

// A merged reply is, body and headers, what a cache hit for the same request is a moment later.
func TestInflightMerge_MergedReplyEqualsTheCacheHit(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	node := func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Node-Says", "hello")
		w.Header().Set("Etag", "abc")
		echoNode(constantResult(`{"number":"0x64","hash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"}`), 300*time.Millisecond, taken)(w, r)
	}
	server, _ := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", node})
	body := func(id int) string { return requestWithID(id, "eth_getBlockByNumber", `["0x64",false]`) }

	answers := sendTogether(t, server, 9100, []string{body(1), body(2), body(3)})
	require.Equal(t, int32(1), taken.Load())
	require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)
	require.Eventually(t, func() bool { return flightsOut(server) == 0 }, 3*time.Second, 5*time.Millisecond)

	compared := 0
	for i, answer := range answers {
		require.NoError(t, answer.err)
		hit, err := sendRelayEnd(t, server, 9110+uint64(i), relayEndShortWait, "", body(i+1))
		require.NoError(t, err)
		require.Equal(t, common.CacheTierPrimary, hit.CacheLookup.ServedTier, "the later one is a hit on the stored entry")
		if answer.result.ProviderInfo.ProviderAddress != "" {
			continue // the leader: a live reply
		}
		compared++
		require.True(t, answer.result.CacheLookup.Merge.Served())
		require.Equal(t, string(hit.Reply.Data), string(answer.result.Reply.Data))
		require.Equal(t, withoutGUID(hit.Reply.Metadata), withoutGUID(answer.result.Reply.Metadata))
		require.Equal(t, hit.StatusCode, answer.result.StatusCode)
		require.Equal(t, hit.IsNodeError, answer.result.IsNodeError)
		require.Equal(t, hit.Reply.LatestBlock, answer.result.Reply.LatestBlock)
		require.Equal(t, hit.Finalized, answer.result.Finalized)
	}
	require.Equal(t, 2, compared)
	require.Equal(t, int32(1), taken.Load(), "and none of the later ones reached the node")
}

// With the merge off the router joins nothing: every request makes its own call, no event has a
// merge object, no reply has the merge header and the merge's metric families have no series.
func TestInflightMerge_OffJoinsNothing(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)}}, nil)
	server.setInflightMerge(inflightMergeOff, time.Second)
	require.Nil(t, server.inflightMerge)
	events := captureRelayEnds(t)

	answers := sendTogether(t, server, 9200, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")}, debugRelay)
	for i, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, "node-a", answer.result.ProviderInfo.ProviderAddress)
		require.Nil(t, mergeOf(t, events(), 9200+uint64(i)))
		_, present := replyHeader(answer.result.Reply.Metadata, common.CACHE_MERGE_HEADER_NAME)
		require.False(t, present)
	}
	require.Equal(t, int32(3), taken.Load())
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
	require.Empty(t, read(t, "smartrouter_inflight_merge_wait_milliseconds", nil))
	require.Empty(t, read(t, "smartrouter_inflight_merge_not_joined_total", nil))
}

// With a secondary tier active a merged reply names both lookups it made: a miss on each tier, no
// tier served it, and the merge header says what did.
func TestInflightMerge_AMergedReplyBesideASecondaryTier(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	otherZone, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, _ := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)})
	server.secondaryCache, server.secondaryCacheTimeout = otherZone, 3*time.Second
	answers := sendTogether(t, server, 9260, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")}, debugRelay)

	require.Equal(t, int32(1), taken.Load())
	merged := 0
	for _, answer := range answers {
		require.NoError(t, answer.err)
		provider, _ := replyHeader(answer.result.Reply.Metadata, common.PROVIDER_ADDRESS_HEADER_NAME)
		if provider != relayEndCachedUpstream {
			continue
		}
		merged++
		tier, _ := replyHeader(answer.result.Reply.Metadata, common.CACHE_TIER_HEADER_NAME)
		lookups, _ := replyHeader(answer.result.Reply.Metadata, common.CACHE_OUTCOME_HEADER_NAME)
		waited, _ := replyHeader(answer.result.Reply.Metadata, common.CACHE_MERGE_HEADER_NAME)
		require.Equal(t, common.CacheTierNone, tier)
		require.Equal(t, "primary=miss,secondary=miss", lookups)
		require.Equal(t, "pod=served", waited)
	}
	require.Equal(t, 2, merged)
}

// The merge needs the primary cache, whose write decides what may be shared. A router with the flag
// and only a secondary tier, which it reads and never writes, joins nothing: a request that waited
// there would wait for an answer no write shares.
func TestInflightMerge_WithoutAPrimaryCacheJoinsNothing(t *testing.T) {
	rand.InitRandomSeed()
	otherZone, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, nil, time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)})
	server.secondaryCache, server.secondaryCacheTimeout = otherZone, 3*time.Second
	answers := sendTogether(t, server, 9250, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")})
	for _, answer := range answers {
		require.NoError(t, answer.err)
		require.Less(t, answer.elapsed, 550*time.Millisecond, "nobody waited for another's call before making its own")
	}
	require.Equal(t, int32(3), taken.Load())
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
	require.Zero(t, flightsOut(server))
	require.Zero(t, keysHeld(server))
}

// An answer the cache never keeps (a null result) is shared with nobody: every caller's own call
// reaches the node, the waiters after the leader's, and the key is then held, so the next caller
// neither waits nor leads.
func TestInflightMerge_AnAnswerTheCacheDoesNotKeepIsNotShared(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	const delay = 300 * time.Millisecond
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`null`), delay, taken)})
	events := captureRelayEnds(t)
	body := func(id int) string {
		return requestWithID(id, "eth_getTransactionReceipt", `["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`)
	}

	answers := sendTogether(t, server, 9300, []string{body(1), body(2), body(3)})
	slow, waited := 0, 0
	for i, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(i+1), replyID(t, answer.result))
		require.Equal(t, `null`, replyResult(t, answer.result))
		require.Equal(t, "node-a", answer.result.ProviderInfo.ProviderAddress, "each one is a provider's answer")
		if answer.elapsed >= 2*delay {
			slow++
		}
		if merge := mergeOf(t, events(), 9300+uint64(i)); merge != nil {
			waited++
			require.Equal(t, common.CacheMergeNotShared, merge["ending"])
			require.Equal(t, "node-a", normalizeRelayEnd(t, onlyRelayEnd(t, events(), 9300+uint64(i)), true)["served_by"])
		}
	}
	require.Equal(t, int32(3), taken.Load(), "every caller's call reached the node")
	require.Equal(t, 2, slow, "the two that waited paid the leader's time on top of their own")
	require.Equal(t, 2, waited)
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeNotShared))
	require.Equal(t, 0, storedEntries(valkey))
	require.Equal(t, 1, keysHeld(server))

	// Inside the hold: straight to the node, neither waiting nor leading.
	start := time.Now()
	_, err := sendRelayEnd(t, server, 9310, relayEndShortWait, "", body(4))
	require.NoError(t, err)
	require.Less(t, time.Since(start), 2*delay)
	require.Nil(t, mergeOf(t, events(), 9310))
	require.Zero(t, flightsOut(server), "it did not lead either")
	require.Equal(t, float64(2), counterSum(t, read, "smartrouter_inflight_merge_total", nil))
}

// A read under a block tag the cache never writes neither leads nor waits.
func TestInflightMerge_ABlockTagNeitherLeadsNorWaits(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 200*time.Millisecond, taken)})
	for _, tag := range []string{"pending", "safe", "finalized", "earliest"} {
		taken.Store(0)
		answers := sendTogether(t, server, 9400, []string{balanceWithID(1, tag), balanceWithID(2, tag), balanceWithID(3, tag)})
		for _, answer := range answers {
			require.NoError(t, answer.err)
		}
		require.Equal(t, int32(3), taken.Load(), tag)
	}
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
	require.Zero(t, keysHeld(server), "a request that led nothing holds no key")
}

// Reads of latest that resolve to one tip share one call.
func TestInflightMerge_LatestAtOneTip(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)})
	answers := sendTogether(t, server, 9500, []string{balanceWithID(1, "latest"), balanceWithID(2, "latest"), balanceWithID(3, "latest")})
	for i, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(i+1), replyID(t, answer.result))
	}
	require.Equal(t, int32(1), taken.Load())
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
}

// A request whose caller has seen a newer block than the shared answer was taken at is not handed
// it, as a lookup would not hand it the stored entry: it goes to a provider.
func TestInflightMerge_AWaiterThatKnowsANewerBlock(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(func(call int32, _ string) string {
		return fmt.Sprintf(`"0x%d"`, call)
	}, 400*time.Millisecond, taken)})
	events := captureRelayEnds(t)
	// A block above the tip the leader knows: its answer says what a node at that tip had.
	ahead := fmt.Sprintf("0x%x", decisionTip+5)

	var leader, waiter mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		leader = sendAfter(t, server, 0, 9550, balanceWithID(1, ahead))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(100 * time.Millisecond)
		// The chain moved past the block, and this request's caller is told so.
		server.chainState.SetLatestBlock(decisionTip + 10)
		waiter = sendAfter(t, server, 0, 9551, balanceWithID(2, ahead))
	}()
	wait.Wait()
	require.NoError(t, leader.err)
	require.NoError(t, waiter.err)
	require.Equal(t, `"0x1"`, replyResult(t, leader.result))
	require.Equal(t, `"0x2"`, replyResult(t, waiter.result), "its own call's answer, taken after the block existed")
	require.Equal(t, "node-a", waiter.result.ProviderInfo.ProviderAddress)
	require.Equal(t, int32(2), taken.Load())
	merge := mergeOf(t, events(), 9551)
	require.Equal(t, common.CacheMergeFailedCheck, merge["ending"])
	require.Equal(t, "9550", merge["leader"])
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeFailedCheck))
	require.Zero(t, mergesCounted(t, read, common.CacheMergeServed))
}

// seenAheadCache is a store whose every lookup reports seen as the newest block the fleet has seen,
// as a store shared with a router that is ahead does.
type seenAheadCache struct {
	performance.CacheBackend
	seen int64
}

func (c *seenAheadCache) GetEntry(ctx context.Context, get *pairingtypes.RelayCacheGet) (*pairingtypes.CacheRelayReply, error) {
	reply, err := c.CacheBackend.GetEntry(ctx, get)
	if reply == nil {
		reply = &pairingtypes.CacheRelayReply{}
	}
	reply.SeenBlock = max(reply.SeenBlock, c.seen)
	return reply, err
}

// The newest block a waiter is held to is the one its own lookup came back with, which is the
// fleet's: an answer taken before a block the store knows of is not handed over for that block.
func TestInflightMerge_AWaiterWhoseLookupKnowsANewerBlock(t *testing.T) {
	rand.InitRandomSeed()
	store, _ := valkeyCacheForTest(t)
	cache := &seenAheadCache{CacheBackend: store, seen: decisionTip + 10}
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)})
	ahead := fmt.Sprintf("0x%x", decisionTip+5)

	answers := sendTogether(t, server, 9560, []string{balanceWithID(1, ahead), balanceWithID(2, ahead), balanceWithID(3, ahead)})
	for _, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, "node-a", answer.result.ProviderInfo.ProviderAddress)
	}
	require.Equal(t, int32(3), taken.Load())
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeFailedCheck))
	require.Zero(t, mergesCounted(t, read, common.CacheMergeServed))

	// Below the block the router itself knows, the same store serves the waiters.
	taken.Store(0)
	answers = sendTogether(t, server, 9570, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")})
	for _, answer := range answers {
		require.NoError(t, answer.err)
	}
	require.Equal(t, int32(1), taken.Load())
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
}

// A leader slower than the wait: the waiters stop waiting when it is up, go to the node themselves,
// and their relay_end says how long they waited. A request that arrives once the flight is that old
// does not wait at all.
func TestInflightMerge_ALeaderSlowerThanTheWait(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	const limit, delay = 200 * time.Millisecond, 900 * time.Millisecond
	server, read := mergeRouter(t, cache, limit, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), delay, taken)})
	events := captureRelayEnds(t)

	answers := sendTogether(t, server, 9600, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")})
	waited := 0
	for i, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(i+1), replyID(t, answer.result))
		require.Equal(t, "node-a", answer.result.ProviderInfo.ProviderAddress)
		require.Less(t, answer.elapsed, delay+limit+400*time.Millisecond, "a waiter loses the wait, no more")
		if merge := mergeOf(t, events(), 9600+uint64(i)); merge != nil {
			waited++
			require.Equal(t, common.CacheMergeWaitedOut, merge["ending"])
			require.InDelta(t, float64(limit.Milliseconds()), merge["wait_ms"], 80)
		}
	}
	require.Equal(t, int32(3), taken.Load())
	require.Equal(t, 2, waited)
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeWaitedOut))

	taken.Store(0)
	var late mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		_, err := sendRelayEnd(t, server, 9610, relayEndShortWait, "", balanceWithID(7, "0x65"))
		require.NoError(t, err)
	}()
	go func() {
		defer wait.Done()
		late = sendAfter(t, server, limit+100*time.Millisecond, 9611, balanceWithID(8, "0x65"))
	}()
	wait.Wait()
	require.NoError(t, late.err)
	require.Less(t, late.elapsed, delay+150*time.Millisecond)
	require.Nil(t, mergeOf(t, events(), 9611), "it joined nothing")
	require.Equal(t, float64(2), counterSum(t, read, "smartrouter_inflight_merge_total", nil))
}

// A request never waits longer than half its own attempt window, whatever --inflight-merge-wait
// says: its hedge still has a provider call to follow.
func TestInflightMerge_TheWaitIsAtMostHalfTheAttemptWindow(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, _ := mergeRouter(t, cache, time.Minute, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 0, taken)})
	window := attemptWindowOf(t, server, balanceWithID(1, "0x64"))
	require.Greater(t, window, 200*time.Millisecond)
	half := window / 2
	// The leader's node answers between half a window and a whole one: no hedge, and no share in time.
	slow := echoNode(constantResult(`"0x10"`), half+half/2, taken)
	server, _ = mergeRouter(t, cache, time.Minute, relayEndNode{"node-a", slow})
	events := captureRelayEnds(t)

	answers := sendTogether(t, server, 9650, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64")})
	waited := 0
	for i, answer := range answers {
		require.NoError(t, answer.err)
		if merge := mergeOf(t, events(), 9650+uint64(i)); merge != nil {
			waited++
			require.Equal(t, common.CacheMergeWaitedOut, merge["ending"])
			require.InDelta(t, float64(half.Milliseconds()), merge["wait_ms"], 100, "half of %s", window)
		}
	}
	require.Equal(t, 1, waited)
	require.Equal(t, int32(2), taken.Load())
}

// The leader's caller hangs up: the waiters are let go at once and go to the node themselves.
func TestInflightMerge_TheLeadersCallerHangsUp(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	const delay = 600 * time.Millisecond
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), delay, taken)})

	leaderGone := make(chan struct{})
	go func() {
		defer close(leaderGone)
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 9700), 150*time.Millisecond)
		defer cancel()
		_, _ = server.SendRelay(ctx, "", balanceWithID(1, "0x64"), http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	}()
	waiter := sendAfter(t, server, 40*time.Millisecond, 9701, balanceWithID(2, "0x64"))
	<-leaderGone
	require.NoError(t, waiter.err)
	require.Equal(t, "2", replyID(t, waiter.result))
	require.Equal(t, "node-a", waiter.result.ProviderInfo.ProviderAddress)
	require.Less(t, waiter.elapsed, delay+400*time.Millisecond, "it waited for the leader's 150 ms, not for the whole wait")
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeNotShared))
}

// A waiter whose own caller hangs up stops waiting, and the flight goes on for the others.
func TestInflightMerge_AWaitersCallerHangsUp(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 500*time.Millisecond, taken)})

	var leader, stays mergeAnswer
	var wait sync.WaitGroup
	wait.Add(3)
	go func() {
		defer wait.Done()
		leader = sendAfter(t, server, 0, 9750, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 9751), 100*time.Millisecond)
		defer cancel()
		_, _ = server.SendRelay(ctx, "", balanceWithID(2, "0x64"), http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	}()
	go func() {
		defer wait.Done()
		stays = sendAfter(t, server, 60*time.Millisecond, 9752, balanceWithID(3, "0x64"))
	}()
	wait.Wait()
	require.NoError(t, leader.err)
	require.NoError(t, stays.err)
	require.Equal(t, "3", replyID(t, stays.result))
	require.True(t, stays.result.CacheLookup.Merge.Served())
	require.Equal(t, int32(1), taken.Load(), "the one that left sent nothing")
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeCancelled))
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeServed))
}

// A reply over the size cap is not stored, and still answers the requests waiting on it. With
// nobody waiting the decision stops at the cap and the key is not held.
func TestInflightMerge_AReplyOverTheSizeCap(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	big := `"0x` + strings.Repeat("ab", 400) + `"`
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(big), 300*time.Millisecond, taken)})
	server.cacheMaxEntryBytes = 64
	events := captureRelayEnds(t)

	answers := sendTogether(t, server, 9800, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64"), balanceWithID(3, "0x64")})
	skips := 0
	for i, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(i+1), replyID(t, answer.result))
		require.Equal(t, big, replyResult(t, answer.result))
		if cacheObjectOf(t, events(), 9800+uint64(i))["write_skip"] == common.CacheWriteSkipSize {
			skips++
		}
	}
	require.Equal(t, int32(1), taken.Load(), "one provider call")
	require.Equal(t, 1, skips, "the leader's relay_end still says the reply was over the cap")
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeServed))
	require.Equal(t, float64(1), counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"reason": common.CacheWriteSkipSize}), "the skip is counted once")
	require.Equal(t, 0, storedEntries(valkey), "and nothing is stored")
	require.Zero(t, flightsOut(server), "nothing is kept past the flight")

	// The next request reaches the node. Nobody waits on it: its flight ends at the cap, unheld.
	_, err := sendRelayEnd(t, server, 9810, relayEndShortWait, "", balanceWithID(4, "0x64"))
	require.NoError(t, err)
	require.Equal(t, int32(2), taken.Load())
	require.Zero(t, flightsOut(server))
	require.Zero(t, keysHeld(server), "a reply that could have been shared is no reason to hold the key")
	require.Equal(t, float64(2), counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"reason": common.CacheWriteSkipSize}))
}

// A reply over the cap that the cache would not keep for another reason either, an empty list here,
// is shared with nobody.
func TestInflightMerge_OverTheCapAndNotAnAnswerTheCacheKeeps(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	padded := "[" + strings.Repeat(" ", 400) + "]"
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(padded), 300*time.Millisecond, taken)})
	server.cacheMaxEntryBytes = 64
	body := func(id int) string {
		return requestWithID(id, "eth_getLogs", `[{"fromBlock":"0x64","toBlock":"0x64"}]`)
	}
	// Alone, the decision stops at the cap: the checks that read the body are not run for a
	// request nobody waits on, and its key is not held.
	_, err := sendRelayEnd(t, server, 9890, relayEndShortWait, "", body(9))
	require.NoError(t, err)
	require.Zero(t, keysHeld(server))
	require.Zero(t, flightsOut(server))
	taken.Store(0)

	answers := sendTogether(t, server, 9900, []string{body(1), body(2), body(3)})
	for _, answer := range answers {
		require.NoError(t, answer.err)
	}
	require.Equal(t, int32(3), taken.Load(), "an empty result is one node's miss as easily as the chain's answer: every caller asks")
	require.Equal(t, float64(2), mergesCounted(t, read, common.CacheMergeNotShared))
	require.Equal(t, 1, keysHeld(server))
}

// slowSetCache holds every write for delay before it reaches the store.
type slowSetCache struct {
	performance.CacheBackend
	delay time.Duration
}

func (c *slowSetCache) SetEntry(ctx context.Context, set *pairingtypes.RelayCacheSet) error {
	time.Sleep(c.delay)
	return c.CacheBackend.SetEntry(ctx, set)
}

// Between the leader's answer and its write landing in the store, a new request finds neither a
// cache entry nor a flight out to a provider. The flight stays until the write returns, and
// answers it.
func TestInflightMerge_ARequestBetweenTheAnswerAndTheWrite(t *testing.T) {
	rand.InitRandomSeed()
	store, _ := valkeyCacheForTest(t)
	cache := &slowSetCache{CacheBackend: store, delay: 500 * time.Millisecond}
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 50*time.Millisecond, taken)})
	events := captureRelayEnds(t)

	_, err := sendRelayEnd(t, server, 9950, relayEndShortWait, "", balanceWithID(1, "0x64"))
	require.NoError(t, err)
	// The leader has its answer; the write is 500 ms from the store.
	result, err := sendRelayEnd(t, server, 9951, relayEndShortWait, "", balanceWithID(2, "0x64"))
	require.NoError(t, err)
	require.Equal(t, "2", replyID(t, result))
	require.Equal(t, int32(1), taken.Load(), "the second request is answered from the flight")
	merge := mergeOf(t, events(), 9951)
	require.Equal(t, common.CacheMergeServed, merge["ending"])
	require.Less(t, merge["wait_ms"], float64(100), "the answer was there: it did not wait for the write")

	// Once the write has returned the flight is gone and the store answers.
	require.Eventually(t, func() bool { return flightsOut(server) == 0 }, 3*time.Second, 5*time.Millisecond)
	result, err = sendRelayEnd(t, server, 9952, relayEndShortWait, "", balanceWithID(3, "0x64"))
	require.NoError(t, err)
	require.Equal(t, "3", replyID(t, result))
	require.Equal(t, common.CacheTierPrimary, result.CacheLookup.ServedTier)
	require.Equal(t, int32(1), taken.Load())
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeServed))
}

// hangingSetCache is the RESP backend, its lifetimes included, with every write held for delay.
type hangingSetCache struct {
	*performance.RespCache
	delay time.Duration
}

func (c *hangingSetCache) SetEntry(ctx context.Context, set *pairingtypes.RelayCacheSet) error {
	time.Sleep(c.delay)
	return c.RespCache.SetEntry(ctx, set)
}

// A store that hangs on the write does not have the answer handed out past the time the cache would
// serve it: once the entry's lifetime is over, the next request goes to a provider.
func TestInflightMerge_AWriteThatHangsPastTheEntrysLifetime(t *testing.T) {
	rand.InitRandomSeed()
	const lifetime = 400 * time.Millisecond
	entries, err := redisstore.New(redisstore.Config{Addresses: []string{miniredis.RunT(t).Addr()}})
	require.NoError(t, err)
	store := performance.NewRespCache(entries, core.Policy{Finalized: lifetime, NonFinalized: lifetime, NodeErrors: lifetime})
	t.Cleanup(func() { _ = store.Close() })
	cache := &hangingSetCache{RespCache: store, delay: 2 * time.Second}
	taken := &atomic.Int32{}
	server, _ := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 0, taken)})

	for id := range 2 {
		_, err := sendRelayEnd(t, server, uint64(9960+id), relayEndShortWait, "", balanceWithID(id, "0x64"))
		require.NoError(t, err)
	}
	require.Equal(t, int32(1), taken.Load(), "the flight answers while the entry would live")
	time.Sleep(lifetime)
	_, err = sendRelayEnd(t, server, 9963, relayEndShortWait, "", balanceWithID(3, "0x64"))
	require.NoError(t, err)
	require.Equal(t, int32(2), taken.Load(), "the write is still out, and the entry it carries would be gone")
}

// Identical batches share one call, and each caller's elements come back under its own ids.
func TestInflightMerge_ABatch(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, _ := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(func(_ int32, method string) string {
		if method == "eth_getBalance" {
			return `"0x10"`
		}
		return `{"number":"0x64"}`
	}, 300*time.Millisecond, taken)})
	batch := func(first int) string {
		return "[" + balanceWithID(first, "0x64") + "," + requestWithID(first+1, "eth_getBlockByNumber", `["0x64",false]`) + "]"
	}
	answers := sendTogether(t, server, 9960, []string{batch(10), batch(20), batch(30)})
	for i, answer := range answers {
		require.NoError(t, answer.err)
		var elements []struct {
			ID     int             `json:"id"`
			Result json.RawMessage `json:"result"`
		}
		require.NoError(t, json.Unmarshal(answer.result.Reply.Data, &elements), string(answer.result.Reply.Data))
		require.Len(t, elements, 2)
		require.Equal(t, (i+1)*10, elements[0].ID)
		require.Equal(t, `"0x10"`, string(elements[0].Result))
		require.Equal(t, (i+1)*10+1, elements[1].ID)
	}
	require.Equal(t, int32(1), taken.Load())
}

// Requests that differ in anything the key holds are not joined.
func TestInflightMerge_DifferentRequestsAreNotJoined(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 200*time.Millisecond, taken)})
	answers := sendTogether(t, server, 9970, []string{
		balanceWithID(1, "0x64"),
		balanceWithID(1, "0x65"),
		requestWithID(1, "eth_getBalance", `["0x0000000000000000000000000000000000000002","0x64"]`),
		requestWithID(1, "eth_getCode", `["`+decisionAddress+`","0x64"]`),
	})
	for _, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, "node-a", answer.result.ProviderInfo.ProviderAddress)
	}
	require.Equal(t, int32(4), taken.Load())
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
}

// A request the cache step skips takes no part, beside a flight for the same key: one that asks for
// a fresh answer, one steered to a node, one that is cross-validated.
func TestInflightMerge_ARequestTheCacheStepSkipsTakesNoPart(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	node := echoNode(constantResult(`"0x10"`), 300*time.Millisecond, taken)
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", node}, relayEndNode{"node-b", node})
	events := captureRelayEnds(t)
	skips := [][]pairingtypes.Metadata{
		nil, // the flight the others arrive beside
		{{Name: common.FORCE_CACHE_REFRESH_HEADER_NAME, Value: "true"}},
		{{Name: common.SELECT_PROVIDER_HEADER_NAME, Value: "node-b"}},
		relayEndCrossValidate(2, 2),
	}
	var wait sync.WaitGroup
	for i, metadata := range skips {
		wait.Add(1)
		go func() {
			defer wait.Done()
			if i > 0 {
				time.Sleep(50 * time.Millisecond)
			}
			_, err := sendRelayEnd(t, server, 9980+uint64(i), relayEndShortWait, "", balanceWithID(i+1, "0x64"), metadata...)
			require.NoError(t, err)
		}()
	}
	wait.Wait()
	require.Equal(t, int32(5), taken.Load(), "each of the three got its own answer, the cross-validated one from both nodes")
	for i := range skips {
		require.Nil(t, mergeOf(t, events(), 9980+uint64(i)))
	}
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
}

// A transaction lookup the router steers to the upstream that took its caller's write goes there:
// it neither waits for another upstream's answer nor leads.
func TestInflightMerge_AReadSteeredToItsWritesUpstreamTakesNoPart(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	const hash = "0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"
	receipt := `{"transactionHash":"` + hash + `","blockNumber":"0x64","status":"0x1"}`
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(receipt), 300*time.Millisecond, taken)})
	server.readYourWrites = newReadYourWrites(time.Minute)
	server.readYourWrites.pin([]string{rywTxHashKeyPrefix + hash}, "node-a")
	body := func(id int) string { return requestWithID(id, "eth_getTransactionReceipt", `["`+hash+`"]`) }

	answers := sendTogether(t, server, 9985, []string{body(1), body(2), body(3)})
	for _, answer := range answers {
		require.NoError(t, answer.err)
		require.Equal(t, "node-a", answer.result.ProviderInfo.ProviderAddress)
	}
	require.Equal(t, int32(3), taken.Load())
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
	require.Zero(t, flightsOut(server))
}

// A waiter that stopped waiting and went to a node which then hangs is still hedged: the wait is
// inside its first dispatch, so its hedge fires one attempt window after the request began, not
// one window after the wait ended.
func TestInflightMerge_AWaiterStillHedges(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	fast := echoNode(constantResult(`"0x10"`), 0, &atomic.Int32{})
	// The first two calls never answer, on whichever node they land; the third, a hedge, is answered.
	// They are the two requests' first calls: the waiter's leaves after limit, and a hedge after a
	// whole window. A call carries an id of the router's, so the node cannot tell whose it is.
	node := func(w http.ResponseWriter, r *http.Request) {
		if taken.Add(1) <= 2 {
			_, _ = io.Copy(io.Discard, r.Body)
			<-r.Context().Done()
			return
		}
		fast(w, r)
	}
	const limit = 300 * time.Millisecond
	server, _ := mergeRouter(t, cache, limit, relayEndNode{"node-a", node}, relayEndNode{"node-b", node})
	window := attemptWindowOf(t, server, balanceWithID(1, "0x64"))
	require.Greater(t, window, 2*limit, "premise: the waiter's first call leaves before a hedge")
	events := captureRelayEnds(t)

	var leader, waiter mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		leader = sendAfter(t, server, 0, 9990, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		waiter = sendAfter(t, server, 50*time.Millisecond, 9991, balanceWithID(2, "0x64"))
	}()
	wait.Wait()
	require.NoError(t, leader.err)
	require.NoError(t, waiter.err)
	require.Equal(t, "2", replyID(t, waiter.result))
	require.Equal(t, common.CacheMergeWaitedOut, mergeOf(t, events(), 9991)["ending"])
	// The leader's hedge answered first and was written, and the waiter's hedge, like every attempt,
	// began with a cache lookup: it found that entry and sent nothing.
	require.Equal(t, int32(3), taken.Load(), "the leader's two calls and the waiter's one")
	require.Equal(t, common.CacheLookupHit, cacheObjectOf(t, events(), 9991)["lookup"])
	require.InDelta(t, window.Seconds(), waiter.elapsed.Seconds(), 0.3, "one attempt window after the request began")
}

// Only a request's first dispatch joins. A leader whose provider fails is retried at once, and the
// retry goes to a provider: it does not wait on the flight its own request leads.
func TestInflightMerge_ALeadersRetryDoesNotWaitOnItsOwnFlight(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	answers := echoNode(constantResult(`"0x10"`), 0, &atomic.Int32{})
	node := func(w http.ResponseWriter, r *http.Request) {
		if taken.Add(1) == 1 {
			relayEndReply(http.StatusServiceUnavailable, `upstream unavailable`, 0)(w, r)
			return
		}
		answers(w, r)
	}
	server, read := mergeRouter(t, cache, 2*time.Second, relayEndNode{"node-a", node}, relayEndNode{"node-b", node})
	events := captureRelayEnds(t)

	start := time.Now()
	result, err := sendRelayEnd(t, server, 9995, relayEndShortWait, "", balanceWithID(1, "0x64"))
	elapsed := time.Since(start)
	require.NoError(t, err)
	require.Equal(t, "1", replyID(t, result))
	require.Equal(t, int32(2), taken.Load(), "the failed call and its retry")
	require.Less(t, elapsed, 500*time.Millisecond, "the retry went out at once")
	require.Nil(t, mergeOf(t, events(), 9995))
	require.Empty(t, read(t, "smartrouter_inflight_merge_total", nil))
}

// What the router says at startup. A cache server that is configured and down is not a router with no
// cache: the router connects to it in the background and merges from then on, so the line that says
// the flag merges nothing is for the router with no primary cache alone.
func TestInflightMergeWarnings(t *testing.T) {
	const none, notYet, asPod = "it merges nothing: ", "it merges nothing until ", "on its own process only, as with pod"
	for name, tc := range map[string]struct {
		mode, primary string
		connected     bool
		want          []string
	}{
		"off, no primary cache":             {inflightMergeOff, "", false, nil},
		"off, a cache server that is down":  {inflightMergeOff, performance.CacheEngineGRPC, false, nil},
		"pod, no primary cache":             {inflightMergePod, "", false, []string{none}},
		"pod, a cache server that is down":  {inflightMergePod, performance.CacheEngineGRPC, false, []string{notYet}},
		"pod, a cache server that is there": {inflightMergePod, performance.CacheEngineGRPC, true, nil},
		"pod, a RESP store":                 {inflightMergePod, performance.CacheEngineRESP, true, nil},

		"store, no primary cache":             {inflightMergeStore, "", false, []string{none}},
		"store, a cache server that is down":  {inflightMergeStore, performance.CacheEngineGRPC, false, []string{notYet, asPod}},
		"store, a cache server that is there": {inflightMergeStore, performance.CacheEngineGRPC, true, []string{asPod}},
		"store, a RESP store":                 {inflightMergeStore, performance.CacheEngineRESP, true, nil},
	} {
		t.Run(name, func(t *testing.T) {
			warnings := inflightMergeWarnings(tc.mode, tc.primary, tc.connected)
			require.Len(t, warnings, len(tc.want))
			for i, want := range tc.want {
				require.Contains(t, warnings[i], want)
			}
		})
	}
}

// --inflight-merge and --inflight-merge-wait as the router reads them at startup.
func TestInflightMergeFrom(t *testing.T) {
	read := func(set map[string]any) (string, time.Duration, error) {
		v := viper.New()
		v.SetDefault(common.InflightMergeFlagName, inflightMergeOff)
		v.SetDefault(common.InflightMergeWaitFlagName, defaultInflightMergeWait)
		for name, value := range set {
			v.Set(name, value)
		}
		return inflightMergeFrom(v)
	}
	mode, wait, err := read(nil)
	require.NoError(t, err)
	require.Equal(t, inflightMergeOff, mode)
	require.Equal(t, time.Second, wait)

	mode, wait, err = read(map[string]any{common.InflightMergeFlagName: " Pod ", common.InflightMergeWaitFlagName: "250ms"})
	require.NoError(t, err)
	require.Equal(t, inflightMergePod, mode)
	require.Equal(t, 250*time.Millisecond, wait)

	mode, _, err = read(map[string]any{common.InflightMergeFlagName: "STORE"})
	require.NoError(t, err)
	require.Equal(t, inflightMergeStore, mode)

	mode, _, err = read(map[string]any{common.InflightMergeFlagName: ""})
	require.NoError(t, err)
	require.Equal(t, inflightMergeOff, mode, "an empty value is off")

	for _, refused := range []map[string]any{
		{common.InflightMergeFlagName: "stores"},
		{common.InflightMergeFlagName: "on"},
		{common.InflightMergeFlagName: "true"},
		{common.InflightMergeWaitFlagName: "0s"},
		{common.InflightMergeWaitFlagName: "-1s"},
		{common.InflightMergeWaitFlagName: "soon"},
	} {
		_, _, err := read(refused)
		require.Error(t, err, "%v", refused)
		for name := range refused {
			require.ErrorContains(t, err, name)
		}
	}

	server := &RPCSmartRouterServer{}
	server.setInflightMerge(inflightMergeOff, time.Second)
	require.Nil(t, server.inflightMerge)
	server.setInflightMerge(inflightMergePod, 250*time.Millisecond)
	require.Equal(t, 250*time.Millisecond, server.inflightMerge.wait)
	ctx, seat := server.withMergeSeat(context.Background())
	require.Same(t, seat, mergeSeatFrom(ctx))
	server.setInflightMerge(inflightMergeOff, time.Second)
	ctx, seat = server.withMergeSeat(context.Background())
	require.Nil(t, seat)
	require.Nil(t, mergeSeatFrom(ctx))
}

// Both debug resets empty the merge table with the cache they clear: a key held after a leader
// that shared nothing leads again at once, where the hold alone would last up to 30 s.
func TestInflightMerge_TheDebugResetsEmptyTheTable(t *testing.T) {
	for _, path := range []string{"/debug/reset-all", "/debug/reset-cache"} {
		t.Run(path, func(t *testing.T) {
			server := &RPCSmartRouterServer{listenEndpoint: &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc"}}
			server.setInflightMerge(inflightMergePod, time.Second)
			key := mergeKey{hash: "held", block: 100}
			flight, role := server.inflightMerge.join(key, "1", time.Second)
			require.Equal(t, mergeLead, role)
			server.inflightMerge.end(flight)
			_, role = server.inflightMerge.join(key, "2", time.Second)
			require.Equal(t, mergeKeyHeld, role, "held before the reset")

			var offsetNano atomic.Int64
			mux := buildDebugMux(debugMuxDeps{
				optimizers: newEmptyOptimizersRouter(),
				offsetNano: &offsetNano,
				router:     &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{"ETH1-jsonrpc": server, "off": {}}},
			})
			rr := postDebugRouter(mux, path)
			require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())

			_, role = server.inflightMerge.join(key, "3", time.Second)
			require.Equal(t, mergeLead, role)
		})
	}
}

// The router's own command leaves the merge off: a router started without --inflight-merge has no
// table of flights, whatever else it is started with.
func TestInflightMerge_TheCommandLeavesItOff(t *testing.T) {
	v := viper.New()
	require.NoError(t, v.BindPFlags(CreateRPCSmartRouterCobraCommand().Flags()))
	mode, wait, err := inflightMergeFrom(v)
	require.NoError(t, err)
	require.Equal(t, inflightMergeOff, mode)
	require.Equal(t, defaultInflightMergeWait, wait)

	server := &RPCSmartRouterServer{}
	server.setInflightMerge(mode, wait)
	require.Nil(t, server.inflightMerge)
}

// A read that comes to the merge and neither leads nor waits is counted, once, by what turned it
// away. The one that leads and the ones that wait are not.
func TestInflightMerge_CountsTheReadsItTurnsAway(t *testing.T) {
	rand.InitRandomSeed()
	const family = "smartrouter_inflight_merge_not_joined_total"
	turnedAway := func(read seriesReader, reason string) float64 {
		return counterSum(t, read, family, map[string]string{"method": "eth_getBalance", "layer": common.CacheMergeLayerPod, "reason": reason})
	}

	// An empty result is shared with nobody and holds its key.
	cache, _ := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	server, read := mergeRouter(t, cache, time.Second, relayEndNode{"node-a", echoNode(constantResult(`null`), 0, taken)})
	require.NoError(t, sendAfter(t, server, 0, 9700, balanceWithID(1, "0x64")).err)
	require.Empty(t, read(t, family, nil), "the one that leads is not counted")
	require.NoError(t, sendAfter(t, server, 0, 9701, balanceWithID(2, "0x64")).err)
	require.Equal(t, int32(2), taken.Load())
	require.Equal(t, float64(1), turnedAway(read, common.CacheMergeKeyHeld))
	require.Equal(t, float64(1), counterSum(t, read, family, nil))

	// A provider call older than the wait takes no new waiter.
	cache, _ = valkeyCacheForTest(t)
	taken = &atomic.Int32{}
	server, read = mergeRouter(t, cache, 150*time.Millisecond, relayEndNode{"node-b", echoNode(constantResult(`"0x10"`), 600*time.Millisecond, taken)})
	var wait sync.WaitGroup
	for i, delay := range []time.Duration{0, 50 * time.Millisecond, 300 * time.Millisecond} {
		wait.Add(1)
		go func() {
			defer wait.Done()
			require.NoError(t, sendAfter(t, server, delay, 9710+uint64(i), balanceWithID(i+1, "0x65")).err)
		}()
	}
	wait.Wait()
	require.Equal(t, float64(1), turnedAway(read, common.CacheMergeTooOld))
	require.Equal(t, float64(1), counterSum(t, read, family, nil), "the one that leads and the one that waits are not counted")
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeWaitedOut))
}
