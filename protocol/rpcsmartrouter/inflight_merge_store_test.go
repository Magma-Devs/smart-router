package rpcsmartrouter

import (
	"context"
	crand "crypto/rand"
	"encoding/hex"
	"errors"
	"fmt"
	"net/http"
	"os"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/alicebob/miniredis/v2"
	"github.com/redis/go-redis/v9"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/ecosystem/cache/redisstore"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// The in-flight merge across router processes: two or three real routers, each over a node of its
// own, on one RESP store. The store is an in-process server, or the real one at
// RESP_CACHE_TEST_VALKEY_ADDR, where each test keeps to a key prefix of its own and removes it.

// sharedStore is the store the test's routers share, with a client of the test's own.
type sharedStore struct {
	addr      string
	prefix    string // the routers' key-prefix, this test's alone
	client    *redis.Client
	inProcess *miniredis.Miniredis // nil on a real store
}

func newSharedStore(t *testing.T) *sharedStore {
	t.Helper()
	name := make([]byte, 6)
	_, err := crand.Read(name)
	require.NoError(t, err)
	store := &sharedStore{addr: os.Getenv("RESP_CACHE_TEST_VALKEY_ADDR"), prefix: "mergetest-" + hex.EncodeToString(name)}
	if store.addr == "" {
		store.inProcess = miniredis.RunT(t)
		store.addr = store.inProcess.Addr()
	}
	store.client = redis.NewClient(&redis.Options{Addr: store.addr})
	t.Cleanup(func() {
		if keys, err := store.client.Keys(context.Background(), store.prefix+":*").Result(); err == nil && len(keys) > 0 {
			_ = store.client.Unlink(context.Background(), keys...).Err()
		}
		_ = store.client.Close()
	})
	return store
}

// claims is every merge claim the store holds, by key.
func (s *sharedStore) claims(t *testing.T) map[string]string {
	t.Helper()
	keys, err := s.client.Keys(context.Background(), s.prefix+":"+core.MergeClaimPrefix+"*").Result()
	require.NoError(t, err)
	held := map[string]string{}
	for _, key := range keys {
		value, err := s.client.Get(context.Background(), key).Result()
		if errors.Is(err, redis.Nil) {
			continue
		}
		require.NoError(t, err)
		held[key] = value
	}
	return held
}

// entryAndClaimKey is the key of the one relay entry the store holds, once no claim is left beside
// it, and the key of the claim on it.
func (s *sharedStore) entryAndClaimKey(t *testing.T) (entryKey, claimKey string) {
	t.Helper()
	require.Eventually(t, func() bool {
		keys, err := s.client.Keys(context.Background(), s.prefix+":rel:*").Result()
		if err != nil || len(keys) != 1 || len(s.claims(t)) != 0 {
			return false
		}
		entryKey = keys[0]
		return true
	}, 3*time.Second, 5*time.Millisecond)
	for _, variant := range []string{core.RelayFinalizedPrefix, core.RelayTempPrefix} {
		if strings.Contains(entryKey, variant) {
			claimKey = strings.Replace(entryKey, variant, core.MergeClaimPrefix, 1)
		}
	}
	require.NotEmpty(t, claimKey)
	return entryKey, claimKey
}

// onlyClaim is the one claim the store holds: its key and its value.
func (s *sharedStore) onlyClaim(t *testing.T) (key, value string) {
	t.Helper()
	held := s.claims(t)
	require.Len(t, held, 1)
	for key, value = range held {
	}
	return key, value
}

// podCache is a router's primary cache in these tests: the RESP backend, with switches the test
// turns and a count of the claim calls the router makes.
type podCache struct {
	*performance.RespCache
	setDelay   time.Duration // every entry write is held this long
	claimDelay time.Duration // taking a claim takes this much longer
	failSets   atomic.Bool   // entry writes fail
	failClaims atomic.Bool   // taking a claim fails
	loseClaims atomic.Bool   // the store takes the claim and its answer never comes back
	skipClaims atomic.Bool   // the breaker is open: a claim call never reaches the store
	failReads  atomic.Bool   // reading a claim fails

	taken, read, ended atomic.Int32
	claimedFor         atomic.Int64 // the lifetime the last claim was taken with
	unclaimed          atomic.Int32 // claim calls the store failed, each a request sent to a provider
}

func (c *podCache) SetEntry(ctx context.Context, set *pairingtypes.RelayCacheSet) error {
	time.Sleep(c.setDelay)
	if c.failSets.Load() {
		return errors.New("store down")
	}
	return c.RespCache.SetEntry(ctx, set)
}

func (c *podCache) ClaimMerge(ctx context.Context, chainId string, requestHash []byte, block int64, owner string, ttl time.Duration) (string, error) {
	c.taken.Add(1)
	c.claimedFor.Store(int64(ttl))
	time.Sleep(c.claimDelay)
	if c.failClaims.Load() {
		return "", errors.New("store down")
	}
	if c.skipClaims.Load() {
		return "", performance.ErrCacheBreakerOpen
	}
	holder, err := c.RespCache.ClaimMerge(ctx, chainId, requestHash, block, owner, ttl)
	if c.loseClaims.Load() {
		return "", context.DeadlineExceeded
	}
	if err != nil {
		c.unclaimed.Add(1)
	}
	return holder, err
}

func (c *podCache) ReadMergeClaim(ctx context.Context, chainId string, requestHash []byte, block int64) (string, error) {
	c.read.Add(1)
	if c.failReads.Load() {
		return "", errors.New("store down")
	}
	return c.RespCache.ReadMergeClaim(ctx, chainId, requestHash, block)
}

func (c *podCache) EndMergeClaim(ctx context.Context, chainId string, requestHash []byte, block int64, owner string, stored bool, nothingFor time.Duration) error {
	c.ended.Add(1)
	return c.RespCache.EndMergeClaim(ctx, chainId, requestHash, block, owner, stored, nothingFor)
}

type mergePod struct {
	server *RPCSmartRouterServer
	series seriesReader
	cache  *podCache
	calls  *atomic.Int32 // provider calls its node took
}

type podOptions struct {
	wait      time.Duration // --inflight-merge-wait, 2s when zero
	nodeDelay time.Duration
	result    string // the node's answer, "0x10" when empty
	setDelay  time.Duration
	readAddr  string // a read endpoint of its own, the store's one endpoint when empty
}

// newMergePod is a router run with --inflight-merge store, over a node of its own, on store.
func newMergePod(t *testing.T, store *sharedStore, name string, options podOptions) *mergePod {
	t.Helper()
	if options.wait == 0 {
		options.wait = 2 * time.Second
	}
	if options.result == "" {
		options.result = `"0x10"`
	}
	config := redisstore.Config{Addresses: []string{store.addr}, KeyPrefix: store.prefix}
	if options.readAddr != "" {
		config.ReadAddresses = []string{options.readAddr}
	}
	entries, err := redisstore.New(config)
	require.NoError(t, err)
	resp := performance.NewRespCache(entries, core.DefaultPolicy())
	t.Cleanup(func() { _ = resp.Close() })
	pod := &mergePod{cache: &podCache{RespCache: resp, setDelay: options.setDelay}, calls: &atomic.Int32{}}
	pod.server, pod.series = newCacheDecisionRouter(t, pod.cache, []relayEndNode{{"node-" + name, echoNode(constantResult(options.result), options.nodeDelay, pod.calls)}}, nil)
	pod.server.setInflightMerge(inflightMergeStore, options.wait)
	require.NotNil(t, pod.server.inflightMerge.store, "the RESP backend holds claims")
	return pod
}

func (p *mergePod) send(t *testing.T, guid uint64, body string, metadata ...pairingtypes.Metadata) mergeAnswer {
	t.Helper()
	start := time.Now()
	result, err := sendRelayEnd(t, p.server, guid, relayEndShortWait, "", body, metadata...)
	return mergeAnswer{result, err, time.Since(start)}
}

// merges is smartrouter_inflight_merge_total on the pod for one layer and ending.
func (p *mergePod) merges(t *testing.T, layer, ending string) float64 {
	t.Helper()
	return counterSum(t, p.series, "smartrouter_inflight_merge_total", map[string]string{"layer": layer, "ending": ending})
}

// notJoined is smartrouter_inflight_merge_not_joined_total on the pod, all of it with no reason.
func (p *mergePod) notJoined(t *testing.T, match map[string]string) float64 {
	t.Helper()
	return counterSum(t, p.series, "smartrouter_inflight_merge_not_joined_total", match)
}

// claimCalls is what smartrouter_inflight_merge_claim_milliseconds holds on the pod, by result.
func (p *mergePod) claimCalls(t *testing.T) map[string]uint64 {
	t.Helper()
	calls := map[string]uint64{}
	for _, series := range p.series(t, "smartrouter_inflight_merge_claim_milliseconds", nil) {
		for _, label := range series.GetLabel() {
			if label.GetName() == "result" {
				calls[label.GetValue()] += series.GetHistogram().GetSampleCount()
			}
		}
	}
	return calls
}

func (p *mergePod) ownLatencies(t *testing.T, servedFrom string) (count uint64, sum float64) {
	t.Helper()
	for _, series := range p.series(t, "smartrouter_own_latency_milliseconds", map[string]string{"served_from": servedFrom}) {
		count += series.GetHistogram().GetSampleCount()
		sum += series.GetHistogram().GetSampleSum()
	}
	return count, sum
}

// A read on one pod while the same read is out to a provider on another makes no provider call:
// it waits on the other pod's claim and is served the entry that pod stores, under its own id, as a
// cache hit of the primary tier that says it waited.
func TestStoreMerge_OneProviderCallForAPairOnTwoPods(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	const delay = 400 * time.Millisecond
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: delay})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: delay})
	events := captureRelayEnds(t)

	var first, second mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		first = podA.send(t, 12000, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		second = podB.send(t, 12001, balanceWithID(2, "0x64"), debugRelay)
	}()

	// While pod A is out, its claim is in the store, named for the request that took it, and
	// lives no longer than a request may wait on it.
	time.Sleep(150 * time.Millisecond)
	key, holder := store.onlyClaim(t)
	require.Equal(t, "12000", claimLeader(holder))
	left, err := store.client.PTTL(context.Background(), key).Result()
	require.NoError(t, err)
	require.Greater(t, left, 500*time.Millisecond)
	require.LessOrEqual(t, left, time.Second, "half the 2 s attempt window")
	wait.Wait()

	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Equal(t, int32(1), podA.calls.Load()+podB.calls.Load(), "one provider call for the pair")
	require.Equal(t, int32(1), podA.calls.Load())
	require.Equal(t, "1", replyID(t, first.result))
	require.Equal(t, "2", replyID(t, second.result), "its own id")
	require.Equal(t, `"0x10"`, replyResult(t, second.result))
	require.Less(t, second.elapsed, delay+250*time.Millisecond, "it trails pod A's answer by a poll and a lookup")

	// Pod B's reply is a cache hit of the primary tier, and says it waited on pod A's request.
	provider, _ := replyHeader(second.result.Reply.Metadata, common.PROVIDER_ADDRESS_HEADER_NAME)
	tier, _ := replyHeader(second.result.Reply.Metadata, common.CACHE_TIER_HEADER_NAME)
	waited, _ := replyHeader(second.result.Reply.Metadata, common.CACHE_MERGE_HEADER_NAME)
	require.Equal(t, relayEndCachedUpstream, provider)
	require.Equal(t, common.CacheTierPrimary, tier)
	require.Equal(t, "store=served", waited)
	event := normalizeRelayEnd(t, onlyRelayEnd(t, events(), 12001), true)
	require.Equal(t, relayEndCachedUpstream, event["served_by"])
	merge := mergeOf(t, events(), 12001)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeServed, merge["ending"])
	require.Equal(t, "12000", merge["leader"], "the request on pod A")
	require.InDelta(t, 340, merge["wait_ms"], 250)
	require.Equal(t, common.CacheLookupHit, cacheObjectOf(t, events(), 12001)["lookup"], "the lookup it made once the claim was gone")
	require.Nil(t, mergeOf(t, events(), 12000), "pod A's request waited on nobody")

	require.Equal(t, float64(1), podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeServed))
	require.Equal(t, float64(1), counterSum(t, podB.series, "smartrouter_inflight_merge_total", nil), "and nothing else")
	require.Zero(t, counterSum(t, podA.series, "smartrouter_inflight_merge_total", nil))
	// Both of pod B's lookups are counted: the miss, and the hit after the wait.
	require.Equal(t, float64(1), counterSum(t, podB.series, "smartrouter_cache_success_total", map[string]string{"cache_tier": common.CacheTierPrimary}))
	require.Equal(t, float64(1), counterSum(t, podB.series, "smartrouter_cache_failed_total", map[string]string{"cache_tier": common.CacheTierPrimary, "outcome": "miss"}))
	// The wait is pod A's provider's time, not pod B's own.
	require.Eventually(t, func() bool { count, _ := podB.ownLatencies(t, metrics.ServedFromMerged); return count == 1 }, 3*time.Second, 5*time.Millisecond)
	_, own := podB.ownLatencies(t, metrics.ServedFromMerged)
	require.Less(t, own, 150.0, "pod B's own time leaves the wait out")
	count, _ := podB.ownLatencies(t, metrics.ServedFromCache)
	require.Zero(t, count, "a reply that waited is not timed as a cache hit")

	// Pod A took one claim and ended it once its write had returned; pod B took none.
	require.Eventually(t, func() bool { return len(store.claims(t)) == 0 }, 3*time.Second, 5*time.Millisecond, "the claim is removed")
	require.Equal(t, int32(1), podA.cache.taken.Load())
	require.Equal(t, int32(1), podA.cache.ended.Load())
	require.Zero(t, podA.cache.read.Load())
	require.Equal(t, int32(1), podB.cache.taken.Load(), "pod B asked for the claim once and was told who holds it")
	require.Zero(t, podB.cache.ended.Load())
	require.Positive(t, podB.cache.read.Load())
	require.Zero(t, flightsOut(podA.server)+flightsOut(podB.server))
}

// The pod that waits on another pod has waiters of its own. They wait in its table, make no store
// call, and are answered with the entry their leader was served from the store.
func TestStoreMerge_TheWaitingPodsOwnWaitersAreServedToo(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 400 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 400 * time.Millisecond})
	events := captureRelayEnds(t)

	var onA mergeAnswer
	var onB []mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		onA = podA.send(t, 12100, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		onB = sendTogether(t, podB.server, 12110, []string{balanceWithID(10, "0x64"), balanceWithID(11, "0x64"), balanceWithID(12, "0x64"), balanceWithID(13, "0x64"), balanceWithID(14, "0x64")})
	}()
	wait.Wait()

	require.NoError(t, onA.err)
	require.Equal(t, int32(1), podA.calls.Load())
	require.Zero(t, podB.calls.Load(), "none of pod B's five reached a node")
	leader := ""
	for i, answer := range onB {
		require.NoError(t, answer.err)
		require.Equal(t, fmt.Sprint(10+i), replyID(t, answer.result))
		require.Equal(t, `"0x10"`, replyResult(t, answer.result))
		if merge := mergeOf(t, events(), 12110+uint64(i)); merge["layer"] == common.CacheMergeLayerStore {
			leader = strconv.Itoa(12110 + i)
		}
	}
	require.NotEmpty(t, leader, "one of the five waited on pod A")
	for i := range onB {
		guid := 12110 + uint64(i)
		if strconv.FormatUint(guid, 10) == leader {
			continue
		}
		merge := mergeOf(t, events(), guid)
		require.Equal(t, common.CacheMergeLayerPod, merge["layer"])
		require.Equal(t, common.CacheMergeServed, merge["ending"])
		require.Equal(t, leader, merge["leader"], "the four waited on the fifth")
	}
	require.Equal(t, float64(1), podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeServed))
	require.Equal(t, float64(4), podB.merges(t, common.CacheMergeLayerPod, common.CacheMergeServed))
	require.Equal(t, int32(1), podB.cache.taken.Load(), "only the pod's leader talks to the store")
}

// Two pods that miss one key in the same instant: one takes the claim and the other waits, every
// time.
func TestStoreMerge_TwoPodsAtTheSameInstant(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 80 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 80 * time.Millisecond})

	const rounds = 20
	for round := range rounds {
		block := fmt.Sprintf("0x%x", 0x100+round)
		start := make(chan struct{})
		var wait sync.WaitGroup
		for i, pod := range []*mergePod{podA, podB} {
			wait.Add(1)
			go func() {
				defer wait.Done()
				<-start
				answer := pod.send(t, 12200+uint64(2*round+i), balanceWithID(round*2+i, block))
				require.NoError(t, answer.err)
				require.Equal(t, fmt.Sprint(round*2+i), replyID(t, answer.result))
			}()
		}
		close(start)
		wait.Wait()
	}
	// One provider call a round. A pair pays twice only where a store call failed or ran over its
	// budget, which sends that request to a provider and is counted.
	calls := float64(podA.calls.Load() + podB.calls.Load())
	both := func(ending string) float64 {
		return podA.merges(t, common.CacheMergeLayerStore, ending) + podB.merges(t, common.CacheMergeLayerStore, ending)
	}
	storeFailed := float64(podA.cache.unclaimed.Load()+podB.cache.unclaimed.Load()) + both(common.CacheMergeStoreError)
	t.Logf("pairs=%d provider calls=%.0f store calls that failed=%.0f", rounds, calls, storeFailed)
	require.GreaterOrEqual(t, calls, float64(rounds))
	require.LessOrEqual(t, calls-rounds, storeFailed, "a pair pays twice only after a store call that failed")
	require.Equal(t, 2*rounds-calls, both(common.CacheMergeServed), "every request that made no provider call was served the other pod's entry")
}

// A read that arrives on another pod after the holder has its answer and before the holder's write
// has reached the store finds no entry and a claim still held: it waits for the entry.
func TestStoreMerge_ARequestBetweenTheAnswerAndTheWrite(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 50 * time.Millisecond, setDelay: 500 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 50 * time.Millisecond})
	events := captureRelayEnds(t)

	first := podA.send(t, 12300, balanceWithID(1, "0x64"))
	require.NoError(t, first.err)
	require.Less(t, first.elapsed, 400*time.Millisecond, "pod A's caller has its answer before the write returns")
	_, holder := store.onlyClaim(t)
	require.Equal(t, "12300", claimLeader(holder), "the claim outlives the request, until the write returns")

	second := podB.send(t, 12301, balanceWithID(2, "0x64"))
	require.NoError(t, second.err)
	require.Equal(t, "2", replyID(t, second.result))
	require.Zero(t, podB.calls.Load(), "pod B waited for the entry instead of paying")
	require.Equal(t, common.CacheMergeServed, mergeOf(t, events(), 12301)["ending"])
	require.Eventually(t, func() bool { return len(store.claims(t)) == 0 }, 3*time.Second, 5*time.Millisecond)
}

// The holder's answer is one the cache does not keep. Its claim turns into a mark that says so: a
// pod waiting on it stops at once and goes to a provider, and for as long as the mark stays a pod
// that reads it neither waits nor claims.
func TestStoreMerge_AnAnswerTheCacheDoesNotKeep(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	const delay = 300 * time.Millisecond
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: delay, result: `null`})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: delay, result: `null`})
	podC := newMergePod(t, store, "c", podOptions{nodeDelay: delay, result: `null`})
	events := captureRelayEnds(t)
	body := func(id int) string {
		return requestWithID(id, "eth_getTransactionReceipt", `["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`)
	}

	var first, second mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		first = podA.send(t, 12400, body(1))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		second = podB.send(t, 12401, body(2))
	}()
	wait.Wait()
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Equal(t, int32(1), podA.calls.Load())
	require.Equal(t, int32(1), podB.calls.Load(), "pod B paid for its own answer")
	require.Equal(t, "node-b", second.result.ProviderInfo.ProviderAddress)
	merge := mergeOf(t, events(), 12401)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeNotShared, merge["ending"])
	require.Less(t, second.elapsed, 2*delay+300*time.Millisecond, "it stopped waiting when pod A ended, well inside the 1 s limit")
	require.Equal(t, float64(1), podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeNotShared))

	// The mark, for a second.
	key, value := store.onlyClaim(t)
	require.Equal(t, performance.MergeNothingStored, value)
	left, err := store.client.PTTL(context.Background(), key).Result()
	require.NoError(t, err)
	require.LessOrEqual(t, left, time.Second)
	require.Positive(t, left)

	// A third pod reads the mark: straight to a provider, with no wait and no claim of its own.
	third := podC.send(t, 12402, body(3))
	require.NoError(t, third.err)
	require.Equal(t, "node-c", third.result.ProviderInfo.ProviderAddress)
	require.Less(t, third.elapsed, 2*delay)
	require.Nil(t, mergeOf(t, events(), 12402), "it waited on nobody")
	require.Zero(t, podC.cache.read.Load(), "it did not poll")
	require.Zero(t, podC.cache.ended.Load(), "and held no claim to end")
	_, value = store.onlyClaim(t)
	require.Equal(t, performance.MergeNothingStored, value, "the mark is nobody's to take")

	// Each pod made one claim call and it is counted by what it found. Only the third was turned away.
	require.Equal(t, map[string]uint64{common.CacheMergeClaimTaken: 1}, podA.claimCalls(t))
	require.Equal(t, map[string]uint64{common.CacheMergeClaimHeld: 1}, podB.claimCalls(t))
	require.Equal(t, map[string]uint64{common.CacheMergeClaimNothingStored: 1}, podC.claimCalls(t))
	require.Zero(t, podA.notJoined(t, nil)+podB.notJoined(t, nil))
	require.Equal(t, float64(1), podC.notJoined(t, map[string]string{"method": "eth_getTransactionReceipt", "layer": common.CacheMergeLayerStore, "reason": common.CacheMergeKeyHeld}))
	require.Equal(t, float64(1), podC.notJoined(t, nil))
}

// A reply over the size cap is shared inside the holder's pod and never reaches the store, so a pod
// that waited on the claim goes to a provider.
func TestStoreMerge_AReplyOverTheSizeCap(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	big := `"0x` + strings.Repeat("ab", 400) + `"`
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 300 * time.Millisecond, result: big})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 300 * time.Millisecond, result: big})
	podA.server.cacheMaxEntryBytes = 64
	podB.server.cacheMaxEntryBytes = 64
	events := captureRelayEnds(t)

	var onA []mergeAnswer
	var onB mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		onA = sendTogether(t, podA.server, 12500, []string{balanceWithID(1, "0x64"), balanceWithID(2, "0x64")})
	}()
	go func() {
		defer wait.Done()
		time.Sleep(80 * time.Millisecond)
		onB = podB.send(t, 12510, balanceWithID(3, "0x64"))
	}()
	wait.Wait()
	for _, answer := range onA {
		require.NoError(t, answer.err)
	}
	require.NoError(t, onB.err)
	require.Equal(t, int32(1), podA.calls.Load(), "pod A's two shared one call")
	require.Equal(t, float64(1), podA.merges(t, common.CacheMergeLayerPod, common.CacheMergeServed))
	require.Equal(t, int32(1), podB.calls.Load(), "pod B went to its node")
	require.Equal(t, common.CacheMergeNotShared, mergeOf(t, events(), 12510)["ending"])
	_, value := store.onlyClaim(t)
	require.Equal(t, performance.MergeNothingStored, value)
}

// A holder slower than the wait: the waiting pod goes to a provider at its limit, and takes no
// claim of its own.
func TestStoreMerge_AHolderSlowerThanTheWait(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	const wait = 300 * time.Millisecond
	podA := newMergePod(t, store, "a", podOptions{wait: wait, nodeDelay: 900 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{wait: wait, nodeDelay: 50 * time.Millisecond})
	events := captureRelayEnds(t)

	var first, second mergeAnswer
	var both sync.WaitGroup
	both.Add(2)
	go func() {
		defer both.Done()
		first = podA.send(t, 12600, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer both.Done()
		time.Sleep(60 * time.Millisecond)
		second = podB.send(t, 12601, balanceWithID(2, "0x64"))
	}()
	both.Wait()
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Equal(t, int32(1), podB.calls.Load())
	require.Equal(t, "node-b", second.result.ProviderInfo.ProviderAddress)
	merge := mergeOf(t, events(), 12601)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	// On the in-process server a claim does not expire by itself, so the wait runs to its limit.
	// On a real server pod A's claim expires first, up to 60 ms before pod B's limit.
	require.Equal(t, common.CacheMergeWaitedOut, merge["ending"])
	require.GreaterOrEqual(t, second.elapsed, wait-60*time.Millisecond)
	require.Less(t, second.elapsed, wait+400*time.Millisecond)
	require.Equal(t, int32(1), podB.cache.taken.Load(), "it asked once, when it began, and did not take the claim over")
	require.Zero(t, podB.cache.ended.Load())
}

// A pod that comes late to a holder slower than the wait: the claim runs out before the pod's own limit
// comes. The holder had not answered when the time the claim allows was up, so the wait is counted
// as waited_out, as a wait in the table on a flight that old is.
func TestStoreMerge_AClaimThatRunsOut(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	const wait = 600 * time.Millisecond
	podA := newMergePod(t, store, "a", podOptions{wait: wait, nodeDelay: 1500 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{wait: wait, nodeDelay: 20 * time.Millisecond})
	events := captureRelayEnds(t)

	var first, second mergeAnswer
	var both sync.WaitGroup
	both.Add(2)
	go func() {
		defer both.Done()
		first = podA.send(t, 12650, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer both.Done()
		time.Sleep(400 * time.Millisecond)
		second = podB.send(t, 12651, balanceWithID(2, "0x64"))
	}()
	if store.inProcess != nil {
		// Its clock stands still: move it past the claim's life once pod B waits on it.
		require.Eventually(t, func() bool { return podB.cache.read.Load() > 0 }, 3*time.Second, time.Millisecond)
		time.Sleep(150 * time.Millisecond)
		store.inProcess.FastForward(wait)
	}
	both.Wait()
	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Equal(t, "node-b", second.result.ProviderInfo.ProviderAddress)
	merge := mergeOf(t, events(), 12651)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeWaitedOut, merge["ending"])
	require.Equal(t, "12650", merge["leader"])
	require.Less(t, second.elapsed, wait-100*time.Millisecond, "when the claim went, not at pod B's own limit")
	require.Equal(t, float64(1), podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeWaitedOut))
	require.Zero(t, podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeNotShared))
}

// A claim nobody ends, as a router that died leaves: a pod waits on it up to its limit, goes to a
// provider, and leaves the claim as it is.
func TestStoreMerge_AClaimNobodyEnds(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	const wait = 300 * time.Millisecond
	pod := newMergePod(t, store, "a", podOptions{wait: wait, nodeDelay: 50 * time.Millisecond})
	events := captureRelayEnds(t)
	ctx := context.Background()

	// A request of its own names the key. The entry is then forgotten and a dead router's claim
	// left under it.
	require.NoError(t, pod.send(t, 12700, balanceWithID(1, "0x64")).err)
	entryKey, claimKey := store.entryAndClaimKey(t)
	require.NoError(t, store.client.Del(ctx, entryKey).Err())
	require.NoError(t, store.client.Set(ctx, claimKey, "dead-1:777", time.Minute).Err())

	waiter := pod.send(t, 12701, balanceWithID(2, "0x64"))
	require.NoError(t, waiter.err)
	require.Equal(t, "node-a", waiter.result.ProviderInfo.ProviderAddress)
	require.Equal(t, int32(2), pod.calls.Load())
	merge := mergeOf(t, events(), 12701)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeWaitedOut, merge["ending"])
	require.Equal(t, "777", merge["leader"])
	require.GreaterOrEqual(t, waiter.elapsed, wait)
	require.Less(t, waiter.elapsed, wait+400*time.Millisecond, "the limit, then its own call")
	require.Equal(t, "dead-1:777", store.claims(t)[claimKey], "a pod that waited does not take the claim over")
	require.Equal(t, int32(1), pod.cache.ended.Load(), "it ended the claim of its first request and no other")
}

// A debug reset on a pod whose read is out to a provider: the flush takes its claim with the
// entries, and its table is emptied. The pod waiting on that claim on another process sees it gone,
// finds no entry and goes to a provider at once, long before the first pod's node answers. The
// first pod's request is answered as it would have been: it ends a claim that is no longer in the
// store without a failure, and writes its entry.
func TestStoreMerge_ADebugResetTakesTheClaims(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 900 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 50 * time.Millisecond})
	events := captureRelayEnds(t)

	var first, second mergeAnswer
	var both sync.WaitGroup
	both.Add(2)
	go func() {
		defer both.Done()
		first = podA.send(t, 13200, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer both.Done()
		time.Sleep(60 * time.Millisecond)
		second = podB.send(t, 13201, balanceWithID(2, "0x64"))
	}()

	time.Sleep(200 * time.Millisecond)
	require.Len(t, store.claims(t), 1, "pod A's claim, which pod B waits on")
	require.Equal(t, 1, flightsOut(podA.server))
	var offsetNano atomic.Int64
	mux := buildDebugMux(debugMuxDeps{
		optimizers: newEmptyOptimizersRouter(),
		offsetNano: &offsetNano,
		cache:      podA.cache,
		router:     &RPCSmartRouter{rpcServers: map[string]*RPCSmartRouterServer{"ETH1-jsonrpc": podA.server}},
	})
	rr := postDebugRouter(mux, "/debug/reset-cache")
	require.Equal(t, http.StatusOK, rr.Code, rr.Body.String())
	require.JSONEq(t, `{"reset":true,"cleared":["cache-be"]}`, rr.Body.String())
	require.Empty(t, store.claims(t), "the flush takes the claims with the entries")
	require.Zero(t, flightsOut(podA.server), "and pod A's table is empty")
	both.Wait()

	require.NoError(t, first.err)
	require.NoError(t, second.err)
	require.Equal(t, "node-a", first.result.ProviderInfo.ProviderAddress)
	require.Equal(t, "node-b", second.result.ProviderInfo.ProviderAddress, "pod B went to its own provider")
	require.Less(t, second.elapsed, 600*time.Millisecond, "when the claim went, not when pod A's node answered or its own limit came")
	merge := mergeOf(t, events(), 13201)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeWaitedOut, merge["ending"], "a claim that goes with no entry and no mark reads as one that ran out")
	require.Zero(t, podA.merges(t, common.CacheMergeLayerStore, common.CacheMergeStoreError)+podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeStoreError))

	// Pod A ends its claim once, after its write: the key is free, and stays free.
	require.Eventually(t, func() bool { return podA.cache.ended.Load() == 1 }, 3*time.Second, 5*time.Millisecond)
	require.Zero(t, podA.cache.unclaimed.Load()+podB.cache.unclaimed.Load(), "no store call failed")
	require.Empty(t, store.claims(t))
	require.Zero(t, flightsOut(podA.server)+flightsOut(podB.server))
}

// The store fails. A claim call that fails sends the request to a provider unmerged. A poll that
// fails ends the wait and sends the request to a provider.
func TestStoreMerge_TheStoreFails(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 400 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 50 * time.Millisecond})
	podC := newMergePod(t, store, "c", podOptions{nodeDelay: 50 * time.Millisecond})
	events := captureRelayEnds(t)
	podB.cache.failClaims.Store(true)
	podC.cache.failReads.Store(true)

	var onA, onB, onC mergeAnswer
	var wait sync.WaitGroup
	wait.Add(3)
	go func() {
		defer wait.Done()
		onA = podA.send(t, 12800, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		onB = podB.send(t, 12801, balanceWithID(2, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		onC = podC.send(t, 12802, balanceWithID(3, "0x64"))
	}()
	wait.Wait()
	require.NoError(t, onA.err)
	require.NoError(t, onB.err)
	require.NoError(t, onC.err)

	require.Equal(t, "node-b", onB.result.ProviderInfo.ProviderAddress, "the claim call failed: straight to a provider")
	require.Equal(t, "2", replyID(t, onB.result))
	require.Nil(t, mergeOf(t, events(), 12801), "it waited on nobody")
	require.Less(t, onB.elapsed, 300*time.Millisecond)
	require.Equal(t, map[string]uint64{common.CacheMergeClaimError: 1}, podB.claimCalls(t))
	require.Zero(t, podB.notJoined(t, nil), "the merge did not turn it away: the store failed")

	require.Equal(t, "node-c", onC.result.ProviderInfo.ProviderAddress, "the poll failed: to a provider")
	merge := mergeOf(t, events(), 12802)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeStoreError, merge["ending"])
	require.Less(t, onC.elapsed, 300*time.Millisecond, "it did not wait for pod A")
	require.Equal(t, float64(1), podC.merges(t, common.CacheMergeLayerStore, common.CacheMergeStoreError))
	require.Equal(t, int32(1), podC.cache.read.Load(), "one failed poll ends the wait")
}

// The store takes a claim and its answer is lost, as on a call that runs over its budget. The
// request goes to a provider like one that holds no claim, and ends the claim like one that does:
// the pod waiting on it is answered when the entry is written, not when the claim expires.
func TestStoreMerge_AClaimWhoseAnswerIsLost(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 250 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{})
	events := captureRelayEnds(t)
	podA.cache.loseClaims.Store(true)

	var onA, onB mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		onA = podA.send(t, 12850, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		onB = podB.send(t, 12851, balanceWithID(2, "0x64"))
	}()
	wait.Wait()
	require.NoError(t, onA.err)
	require.NoError(t, onB.err)
	require.Equal(t, "node-a", onA.result.ProviderInfo.ProviderAddress)
	require.Equal(t, "2", replyID(t, onB.result))
	require.Zero(t, podB.calls.Load(), "served the entry pod A wrote")
	merge := mergeOf(t, events(), 12851)
	require.Equal(t, common.CacheMergeServed, merge["ending"])
	require.Equal(t, "12850", merge["leader"])
	require.Less(t, onB.elapsed, 600*time.Millisecond, "pod A's call, not the claim's 1 s")
	require.Empty(t, store.claims(t), "no claim is left behind")

	// A claim call the open breaker skipped never reached the store: there is nothing to end.
	podC := newMergePod(t, store, "c", podOptions{})
	podC.cache.skipClaims.Store(true)
	onC := podC.send(t, 12852, balanceWithID(3, "0x65"))
	require.NoError(t, onC.err)
	require.Equal(t, "node-c", onC.result.ProviderInfo.ProviderAddress)
	require.Eventually(t, func() bool { return flightsOut(podC.server) == 0 }, 3*time.Second, 5*time.Millisecond, "its write has returned")
	require.Zero(t, podC.cache.ended.Load())
	require.Empty(t, podC.claimCalls(t), "a call that never left took no time")
}

// A pod whose read endpoint trails the write endpoint, here one the claim never reaches: it is told
// on the write endpoint that another pod holds the claim, reads none where it reads entries, finds
// no entry there either, and goes to a provider at once.
func TestStoreMerge_AReadEndpointThatTrails(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 400 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{readAddr: miniredis.RunT(t).Addr(), result: `"0xb"`})
	events := captureRelayEnds(t)

	var onA, onB mergeAnswer
	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		onA = podA.send(t, 12950, balanceWithID(1, "0x64"))
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		onB = podB.send(t, 12951, balanceWithID(2, "0x64"))
	}()
	wait.Wait()
	require.NoError(t, onA.err)
	require.NoError(t, onB.err)
	require.Equal(t, "2", replyID(t, onB.result))
	require.Equal(t, `"0xb"`, replyResult(t, onB.result), "its own provider's answer")
	require.Less(t, onB.elapsed, 200*time.Millisecond, "it does not wait for pod A")
	merge := mergeOf(t, events(), 12951)
	require.Equal(t, common.CacheMergeNotShared, merge["ending"])
	require.Equal(t, "12950", merge["leader"], "the write endpoint named the holder")
	require.Equal(t, int32(1), podB.cache.read.Load())
	require.Zero(t, podB.cache.ended.Load(), "pod A's claim is pod A's to end")
}

// Reads of latest on two routers. At one tip they share one provider call, as two reads of a named
// block do. A router one block ahead asks for another entry: it takes a claim of its own and goes
// to its provider without waiting on the other, since the answer at the older block is not the one
// its caller asked for.
func TestStoreMerge_LatestOnTwoPods(t *testing.T) {
	rand.InitRandomSeed()
	for name, tc := range map[string]struct {
		ahead int64
		calls int32
	}{
		"at one tip":      {0, 1},
		"one block apart": {1, 2},
	} {
		t.Run(name, func(t *testing.T) {
			store := newSharedStore(t)
			podA := newMergePod(t, store, "a", podOptions{nodeDelay: 300 * time.Millisecond, result: `"0xa"`})
			podB := newMergePod(t, store, "b", podOptions{nodeDelay: 20 * time.Millisecond, result: `"0xb"`})
			podB.server.chainState = freshTip("ETH1", decisionTip+tc.ahead)
			events := captureRelayEnds(t)

			var onA, onB mergeAnswer
			var wait sync.WaitGroup
			wait.Add(2)
			go func() {
				defer wait.Done()
				onA = podA.send(t, 12900, balanceWithID(1, "latest"))
			}()
			go func() {
				defer wait.Done()
				time.Sleep(60 * time.Millisecond)
				onB = podB.send(t, 12901, balanceWithID(2, "latest"))
			}()
			wait.Wait()
			require.NoError(t, onA.err)
			require.NoError(t, onB.err)
			require.Equal(t, `"0xa"`, replyResult(t, onA.result))
			require.Equal(t, "2", replyID(t, onB.result))
			require.Equal(t, tc.calls, podA.calls.Load()+podB.calls.Load())
			if tc.ahead == 0 {
				require.Equal(t, `"0xa"`, replyResult(t, onB.result))
				require.Equal(t, common.CacheMergeServed, mergeOf(t, events(), 12901)["ending"])
				return
			}
			require.Equal(t, `"0xb"`, replyResult(t, onB.result), "its own provider's answer")
			require.Nil(t, mergeOf(t, events(), 12901), "it waited on nobody")
			require.Less(t, onB.elapsed, 200*time.Millisecond)
			require.Equal(t, int32(1), podB.cache.taken.Load())
			require.Zero(t, podB.cache.read.Load())
		})
	}
}

// The claim is gone and the entry under the key is one the lookup does not serve: a null result,
// which another writer left and this router passes over. The lookup's own verdict stands, and the
// request goes to a provider.
func TestStoreMerge_AnEntryTheLookupDoesNotServe(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	receipt := `{"transactionHash":"0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060","blockNumber":"0x64","status":"0x1"}`
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: time.Millisecond, result: receipt})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 50 * time.Millisecond, result: receipt})
	events := captureRelayEnds(t)
	ctx := context.Background()
	body := func(id int) string {
		return requestWithID(id, "eth_getTransactionReceipt", `["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`)
	}

	// A real entry names the key. Its value is replaced with the null result, under a claim that
	// its writer ends a moment later.
	require.NoError(t, podA.send(t, 12900, body(1)).err)
	entryKey, claimKey := store.entryAndClaimKey(t)
	writer, err := redisstore.New(redisstore.Config{Addresses: []string{store.addr}, KeyPrefix: store.prefix})
	require.NoError(t, err)
	defer writer.Close()
	_, underPrefix, found := strings.Cut(entryKey, "rel:")
	require.True(t, found, entryKey)
	require.NoError(t, writer.SetEntry(ctx, "rel:"+underPrefix, &core.Envelope{
		Response:  pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":null}`)},
		SeenBlock: decisionTip, StatusCode: 200,
	}, time.Minute))
	require.NoError(t, store.client.Set(ctx, claimKey, "other-1:555", time.Minute).Err())
	go func() {
		time.Sleep(100 * time.Millisecond)
		_ = store.client.Del(ctx, claimKey).Err()
	}()

	answer := podB.send(t, 12901, body(2))
	require.NoError(t, answer.err)
	require.Equal(t, "node-b", answer.result.ProviderInfo.ProviderAddress, "the null entry is not served")
	require.Equal(t, receipt, replyResult(t, answer.result))
	merge := mergeOf(t, events(), 12901)
	require.Equal(t, common.CacheMergeLayerStore, merge["layer"])
	require.Equal(t, common.CacheMergeFailedCheck, merge["ending"])
	require.Equal(t, "555", merge["leader"])
	require.Equal(t, float64(1), podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeFailedCheck))
}

// The holder's caller hangs up: its request ends, its claim turns into the mark, and a pod waiting
// on it goes to a provider at once.
func TestStoreMerge_TheHoldersCallerHangsUp(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	const delay = 700 * time.Millisecond
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: delay})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 50 * time.Millisecond})
	events := captureRelayEnds(t)

	gone := make(chan struct{})
	go func() {
		defer close(gone)
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 13000), 150*time.Millisecond)
		defer cancel()
		_, _ = podA.server.SendRelay(ctx, "", balanceWithID(1, "0x64"), http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	}()
	time.Sleep(40 * time.Millisecond)
	waiter := podB.send(t, 13001, balanceWithID(2, "0x64"))
	<-gone
	require.NoError(t, waiter.err)
	require.Equal(t, "node-b", waiter.result.ProviderInfo.ProviderAddress)
	require.Less(t, waiter.elapsed, 500*time.Millisecond, "it waited for pod A's caller's 150 ms, not for the limit")
	require.Equal(t, common.CacheMergeNotShared, mergeOf(t, events(), 13001)["ending"])
}

// A waiting request whose own caller hangs up stops polling.
func TestStoreMerge_AWaitersCallerHangsUp(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 600 * time.Millisecond})
	podB := newMergePod(t, store, "b", podOptions{nodeDelay: 50 * time.Millisecond})

	var wait sync.WaitGroup
	wait.Add(2)
	go func() {
		defer wait.Done()
		answer := podA.send(t, 13100, balanceWithID(1, "0x64"))
		require.NoError(t, answer.err)
	}()
	go func() {
		defer wait.Done()
		time.Sleep(60 * time.Millisecond)
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 13101), 120*time.Millisecond)
		defer cancel()
		_, _ = podB.server.SendRelay(ctx, "", balanceWithID(2, "0x64"), http.MethodPost, relayEndNoCustomerID, "", nil, nil)
	}()
	wait.Wait()
	require.Eventually(t, func() bool {
		return podB.merges(t, common.CacheMergeLayerStore, common.CacheMergeCancelled) == 1
	}, 3*time.Second, 5*time.Millisecond)
	require.Zero(t, podB.calls.Load())
	polls := podB.cache.read.Load()
	time.Sleep(100 * time.Millisecond)
	require.Equal(t, polls, podB.cache.read.Load(), "no poll after its caller left")
}

// An entry write that fails leaves no entry, so the claim turns into the mark instead of going.
func TestStoreMerge_AWriteThatFails(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	podA := newMergePod(t, store, "a", podOptions{nodeDelay: 20 * time.Millisecond})
	podA.cache.failSets.Store(true)

	answer := podA.send(t, 13200, balanceWithID(1, "0x64"))
	require.NoError(t, answer.err)
	require.Eventually(t, func() bool { return podA.cache.ended.Load() == 1 }, 3*time.Second, 5*time.Millisecond)
	_, value := store.onlyClaim(t)
	require.Equal(t, performance.MergeNothingStored, value)
}

// A leading request that hedged can have two writes out. A failed one does not end the claim while the
// other can still store the entry, and nor does it while the request is not over, as another attempt
// may yet write. The claim goes with the first write that stores the entry, and turns into the mark once
// the last has failed.
func TestStoreMerge_TwoWritesOfOneRequest(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	store := newSharedStore(t)
	pod := newMergePod(t, store, "a", podOptions{})
	block := int64(0)
	taken := func(t *testing.T) (claim *mergeClaim, held func() string) {
		block++
		layer := pod.server.inflightMerge.store
		claim = &mergeClaim{layer: layer, chainID: "ETH1", hash: []byte("hash"), block: block, owner: layer.ownerOf("1")}
		holder, err := pod.cache.ClaimMerge(ctx, claim.chainID, claim.hash, claim.block, claim.owner, time.Minute)
		require.NoError(t, err)
		require.Equal(t, claim.owner, holder)
		return claim, func() string {
			holder, err := pod.cache.ReadMergeClaim(ctx, claim.chainID, claim.hash, claim.block)
			require.NoError(t, err)
			return holder
		}
	}

	t.Run("the first fails and the second stores", func(t *testing.T) {
		claim, held := taken(t)
		claim.writeBegins()
		claim.writeBegins()
		claim.requestEnded()
		claim.writeReturned(false)
		require.Equal(t, claim.owner, held(), "the entry may still be stored")
		claim.writeReturned(true)
		require.Empty(t, held())
	})
	t.Run("the first stores and the second fails", func(t *testing.T) {
		claim, held := taken(t)
		claim.writeBegins()
		claim.writeBegins()
		claim.requestEnded()
		claim.writeReturned(true)
		require.Empty(t, held(), "the entry is there: no other write is waited for")
		claim.writeReturned(false)
		require.Empty(t, held(), "and a failure after it marks nothing")
	})
	t.Run("both fail", func(t *testing.T) {
		claim, held := taken(t)
		claim.writeBegins()
		claim.writeBegins()
		claim.requestEnded()
		claim.writeReturned(false)
		claim.writeReturned(false)
		require.Equal(t, performance.MergeNothingStored, held())
	})
	t.Run("one fails before the other begins", func(t *testing.T) {
		claim, held := taken(t)
		claim.writeBegins()
		claim.writeReturned(false)
		require.Equal(t, claim.owner, held(), "the request is not over")
		claim.writeBegins()
		claim.requestEnded()
		claim.writeReturned(true)
		require.Empty(t, held())
	})
	t.Run("one fails and no other begins", func(t *testing.T) {
		claim, held := taken(t)
		claim.writeBegins()
		claim.writeReturned(false)
		claim.requestEnded()
		require.Eventually(t, func() bool { return held() == performance.MergeNothingStored }, 3*time.Second, 5*time.Millisecond)
	})
}

// What the store layer adds to a router alone on its store: one claim call for each miss that
// leads, and one more when its claim ends. Requests that wait in the table make none.
func TestStoreMerge_WhatALeadingMissAdds(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	pod := newMergePod(t, store, "a", podOptions{nodeDelay: 200 * time.Millisecond})

	bodies := make([]string, 10)
	for i := range bodies {
		bodies[i] = balanceWithID(i+1, "0x64")
	}
	for _, answer := range sendTogether(t, pod.server, 13300, bodies) {
		require.NoError(t, answer.err)
	}
	require.Equal(t, int32(1), pod.calls.Load())
	require.Eventually(t, func() bool { return pod.cache.ended.Load() == 1 }, 3*time.Second, 5*time.Millisecond)
	require.Equal(t, int32(1), pod.cache.taken.Load(), "ten requests, one claim")
	require.Zero(t, pod.cache.read.Load())
	require.Empty(t, store.claims(t))
	// The claim lives as long as a request may wait on its holder, and no longer: half the attempt
	// window here, the flag's value on a router whose flag is shorter.
	require.Equal(t, time.Second, time.Duration(pod.cache.claimedFor.Load()))
	brief := newMergePod(t, store, "b", podOptions{wait: 300 * time.Millisecond})
	require.NoError(t, brief.send(t, 13310, balanceWithID(1, "0x65")).err)
	require.Equal(t, 300*time.Millisecond, time.Duration(brief.cache.claimedFor.Load()))

	// A hit takes no claim.
	answer := pod.send(t, 13320, balanceWithID(99, "0x64"))
	require.NoError(t, answer.err)
	require.Equal(t, int32(1), pod.cache.taken.Load())
}

// The claim call is timed on its own: the time the store took to answer, and none of the provider's.
// A read the cache answers makes no such call.
func TestStoreMerge_TheClaimCallIsTimed(t *testing.T) {
	rand.InitRandomSeed()
	pod := newMergePod(t, newSharedStore(t), "a", podOptions{nodeDelay: 300 * time.Millisecond})
	pod.cache.claimDelay = 20 * time.Millisecond
	require.NoError(t, pod.send(t, 13350, balanceWithID(1, "0x64")).err)
	require.Eventually(t, func() bool { return pod.cache.ended.Load() == 1 }, 3*time.Second, 5*time.Millisecond)
	require.NoError(t, pod.send(t, 13351, balanceWithID(2, "0x64")).err)
	require.Equal(t, int32(1), pod.calls.Load(), "the second is a cache hit")

	require.Equal(t, map[string]uint64{common.CacheMergeClaimTaken: 1}, pod.claimCalls(t))
	took := pod.series(t, "smartrouter_inflight_merge_claim_milliseconds", nil)[0].GetHistogram().GetSampleSum()
	require.GreaterOrEqual(t, took, float64(20))
	require.Less(t, took, float64(300), "the provider's 300 ms are not in it")
}

// pod on the RESP backend stays inside the process: it takes no claim, reads none and ends none.
func TestStoreMerge_PodTakesNoClaim(t *testing.T) {
	rand.InitRandomSeed()
	store := newSharedStore(t)
	pod := newMergePod(t, store, "a", podOptions{nodeDelay: 100 * time.Millisecond})
	pod.server.setInflightMerge(inflightMergePod, time.Second)
	require.Nil(t, pod.server.inflightMerge.store)

	for _, answer := range sendTogether(t, pod.server, 13400, []string{balanceWithID(1, "0x66"), balanceWithID(2, "0x66")}) {
		require.NoError(t, answer.err)
	}
	require.Equal(t, int32(1), pod.calls.Load(), "the pod layer joins the two")
	require.Zero(t, pod.cache.taken.Load()+pod.cache.read.Load()+pod.cache.ended.Load())
	require.Empty(t, pod.claimCalls(t))
	require.Empty(t, store.claims(t))
}

// claimlessCache is a primary cache that holds no claims, as the gRPC cache server's client.
type claimlessCache struct{ performance.CacheBackend }

// store on a backend that holds no claims, or with no primary cache, is pod.
func TestStoreMerge_ABackendWithoutClaimsIsPod(t *testing.T) {
	resp, _ := valkeyCacheForTest(t)
	cacheServer, _ := startCacheServerForTest(t)
	for name, cache := range map[string]performance.CacheBackend{
		"the gRPC cache server":      cacheServer,
		"no cache":                   nil,
		"a cache that is not active": (*performance.RespCache)(nil),
		"a backend without claims":   claimlessCache{resp},
	} {
		server := &RPCSmartRouterServer{cache: cache}
		server.setInflightMerge(inflightMergeStore, time.Second)
		require.NotNil(t, server.inflightMerge, name)
		require.Nil(t, server.inflightMerge.store, name)
		require.Nil(t, mergeClaimsOf(cache), name)
	}
	server := &RPCSmartRouterServer{cache: resp}
	server.setInflightMerge(inflightMergeStore, time.Second)
	require.NotNil(t, server.inflightMerge.store)
	server.setInflightMerge(inflightMergePod, time.Second)
	require.Nil(t, server.inflightMerge.store, "pod asks for no store layer")
}

// The entry a pod's leader shares with its own waiters after it was served from the store carries
// a seen block no higher than the entry's own, whatever the lookup returned.
func TestMergedEntryOf(t *testing.T) {
	reply := &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`), Metadata: []pairingtypes.Metadata{{Name: "a", Value: "b"}}}
	for _, tc := range []struct {
		name               string
		returned, keyBlock int64
		want               int64
	}{
		{"the lookup returned its caller's newer seen block", 500, 100, 100},
		{"the entry's own seen block is under the key's block", 90, 100, 90},
		{"an entry keyed by hash", 500, identityKeyBlock, identityKeyBlock},
	} {
		entry := mergedEntryOf(&pairingtypes.CacheRelayReply{Reply: reply, SeenBlock: tc.returned, StatusCode: 200}, tc.keyBlock)
		require.Equal(t, tc.want, entry.seenBlock, tc.name)
		require.Equal(t, 200, entry.statusCode)
		require.NotSame(t, reply, entry.reply, "a copy of its own")
		entry.reply.Metadata[0].Value = "changed"
		require.Equal(t, "b", reply.Metadata[0].Value)
	}
	// A request that has seen block 300 is not handed an entry known only to be as new as 100
	// under a key at 400, and is handed one under a key at 100.
	require.False(t, core.EntryAnswersCaller(mergedEntryOf(&pairingtypes.CacheRelayReply{Reply: reply, SeenBlock: 100}, 400).seenBlock, 300, 400))
	require.True(t, core.EntryAnswersCaller(mergedEntryOf(&pairingtypes.CacheRelayReply{Reply: reply, SeenBlock: 500}, 100).seenBlock, 300, 100))
}

func TestStoreMergeEndingAndLeader(t *testing.T) {
	for lookup, ending := range map[string]string{
		common.CacheLookupHit:          common.CacheMergeServed,
		common.CacheLookupNotFound:     common.CacheMergeNotShared,
		common.CacheLookupMiss:         common.CacheMergeNotShared,
		common.CacheLookupStale:        common.CacheMergeFailedCheck,
		common.CacheLookupHashMismatch: common.CacheMergeFailedCheck,
		common.CacheLookupPassedOver:   common.CacheMergeFailedCheck,
		common.CacheLookupUnusable:     common.CacheMergeFailedCheck,
		common.CacheLookupError:        common.CacheMergeStoreError,
		common.CacheLookupTimeout:      common.CacheMergeStoreError,
	} {
		require.Equal(t, ending, storeMergeEnding(lookup, false), lookup)
		if ending == common.CacheMergeNotShared {
			ending = common.CacheMergeWaitedOut
		}
		require.Equal(t, ending, storeMergeEnding(lookup, true), "%s, after the claim was seen", lookup)
	}
	require.Len(t, common.CacheLookupResults, 9, "a new lookup result needs an ending here")

	layer := newStoreMerge(nil)
	first, second := layer.ownerOf("42"), layer.ownerOf("42")
	require.NotEqual(t, first, second, "two claims of one process never share a name")
	require.NotEqual(t, newStoreMerge(nil).instance, layer.instance, "nor two processes")
	require.Equal(t, "42", claimLeader(first))
	require.Equal(t, "", claimLeader(layer.ownerOf("")), "a request without a GUID names none")
	require.NotEqual(t, performance.MergeNothingStored, first)
}
