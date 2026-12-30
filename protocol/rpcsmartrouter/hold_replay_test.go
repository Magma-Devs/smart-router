package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// One request answered again and again under one newest block, with a block time of 8 seconds: the
// holds last 2, 4 and 8 seconds. Each hold compares with the answer it keeps itself, and keeps it
// until its own time is up, however many answers come between.
func TestHoldReplay_EachHoldKeepsItsOwnAnswer(t *testing.T) {
	const (
		asked, same     = common.CacheHoldAsked, common.CacheHoldSame
		changed, across = common.CacheHoldChanged, common.CacheHoldChangedAcrossProviders
	)
	start := time.Unix(1_800_000_000, 0)
	at := func(seconds float64) time.Time { return start.Add(time.Duration(seconds * float64(time.Second))) }

	for name, steps := range map[string][]struct {
		askedAt, landed float64
		block           int64
		provider        string
		sum             uint64
		want            [3]string
	}{
		"the same answer all along": {
			{0, 0.1, 5, "a", 1, [3]string{asked, asked, asked}},
			{1, 1.1, 5, "a", 1, [3]string{same, same, same}},
			{3, 3.1, 5, "a", 1, [3]string{asked, same, same}},
			{4.5, 4.6, 5, "a", 1, [3]string{same, asked, same}},
			{8.2, 8.3, 5, "a", 1, [3]string{asked, same, asked}},
		},
		"an answer is held against the first one, not the one before it": {
			{0, 0.1, 5, "a", 1, [3]string{asked, asked, asked}},
			{1, 1.1, 5, "a", 2, [3]string{changed, changed, changed}},
			{1.5, 1.6, 5, "a", 1, [3]string{same, same, same}},
			{3, 3.1, 5, "a", 2, [3]string{asked, changed, changed}},
			{3.5, 3.6, 5, "a", 2, [3]string{same, changed, changed}},
		},
		"a difference between two providers is told apart": {
			{0, 0.1, 5, "a", 1, [3]string{asked, asked, asked}},
			{1, 1.1, 5, "b", 2, [3]string{across, across, across}},
			{1.2, 1.3, 5, "b", 1, [3]string{same, same, same}},
		},
		"a newer block ends every hold": {
			{0, 0.1, 5, "a", 1, [3]string{asked, asked, asked}},
			{1, 1.1, 6, "a", 2, [3]string{asked, asked, asked}},
			{1.5, 1.6, 6, "a", 2, [3]string{same, same, same}},
		},
		"a slow answer under an older block takes no hold's place": {
			{0, 0.1, 6, "a", 1, [3]string{asked, asked, asked}},
			{0, 0.5, 5, "a", 2, [3]string{asked, asked, asked}},
			{1, 1.1, 6, "a", 1, [3]string{same, same, same}},
		},
		"a request sent before the answer landed would not have found it": {
			{0, 0.5, 5, "a", 1, [3]string{asked, asked, asked}},
			{0.2, 0.7, 5, "a", 2, [3]string{asked, asked, asked}},
			{1, 1.1, 5, "a", 2, [3]string{same, same, same}},
		},
	} {
		t.Run(name, func(t *testing.T) {
			replay := newHoldReplay()
			for i, step := range steps {
				got, followed := replay.replay(&holdReplayAnswer{key: 7, block: step.block, blockTime: 8 * time.Second, provider: step.provider, askedAt: at(step.askedAt)}, step.sum, at(step.landed))
				require.True(t, followed)
				require.Equal(t, step.want, got, "step %d", i)
			}
		})
	}
}

// A lookup that failed, or refused the entry it found, goes to a provider under any hold, and what the
// provider says is written over the entry.
func TestHoldReplay_ALookupThatFailedIsNotSaved(t *testing.T) {
	parser := ethJsonRPCParser(t)
	server := ethDecisionServer(parser)
	additionalCacheMetricsOf(server)
	write := cacheWrite{set: &pairingtypes.RelayCacheSet{WrittenAt: 1, AverageBlockTime: int64(8 * time.Second), RequestedBlock: 5, Response: decisionReply(decisionBalance).Reply}}
	now := time.Unix(1_800_000_000, 0)
	put := func(lookup string, sum uint64) [3]string {
		now = now.Add(500 * time.Millisecond)
		result := decisionReply(decisionBalance)
		result.CacheLookup = common.CacheLookupReport{HasKey: true, KeyFingerprint: 7, KeyKind: common.CacheKeyLatest, PrimaryResult: lookup, LookedUpAt: now}
		got, _ := server.holdReplay.replay(server.holdReplayAnswerOf("eth_getBalance", result, write), sum, now)
		return got
	}
	put(common.CacheLookupNotFound, 0)
	for i, lookup := range common.CacheLookupResults {
		if lookup == common.CacheLookupHit {
			continue
		}
		want := "asked"
		if lookup == common.CacheLookupNotFound || lookup == common.CacheLookupMiss {
			want = "changed"
		}
		require.Equal(t, [3]string{want, want, want}, put(lookup, uint64(100+i)), lookup)
		put(common.CacheLookupError, uint64(200+i)) // starts every hold again
		require.Equal(t, [3]string{"same", "same", "same"}, put(common.CacheLookupNotFound, uint64(200+i)), "the hold keeps what the provider said")
	}
}

// The labels are the closed list, and each names the share it is replayed with.
func TestHoldReplay_SharesAreTheEnum(t *testing.T) {
	require.Len(t, holdReplayShares, len(common.CacheHoldShares))
	for i, hold := range holdReplayShares {
		require.Equal(t, common.CacheHoldShares[i], hold.label)
		require.Equal(t, hold.label, fmt.Sprint(hold.share))
	}
}

// The replay follows a bounded number of requests, and drops the ones no hold has an answer for.
func TestHoldReplay_IsBoundedAndSwept(t *testing.T) {
	replay, now := newHoldReplay(), time.Unix(1_800_000_000, 0)
	put := func(key uint64) bool {
		_, followed := replay.replay(&holdReplayAnswer{key: key, block: 5, blockTime: 8 * time.Second, askedAt: now}, 1, now)
		return followed
	}
	for key := range uint64(holdReplayMaxKeys) {
		require.True(t, put(key))
	}
	require.False(t, put(holdReplayMaxKeys), "full: a request it does not follow is not counted")
	require.True(t, put(3), "a request it follows still is")
	require.Len(t, replay.requests, holdReplayMaxKeys)

	now = now.Add(9 * time.Second)
	require.True(t, put(holdReplayMaxKeys), "a block later the old ones are gone")
	require.Len(t, replay.requests, 1)
}

// Two answers that say the same thing have one sum: the id a JSON-RPC reply repeats, whitespace and
// the order of members are not part of what it says.
func TestHoldReplay_SumOfWhatAnAnswerSays(t *testing.T) {
	replay := newHoldReplay()
	for name, tc := range map[string]struct {
		apiInterface, one, other string
		equal                    bool
	}{
		"another id":               {"jsonrpc", `{"jsonrpc":"2.0","id":1,"result":"0x1"}`, `{"id":"x","result":"0x1","jsonrpc":"2.0"}`, true},
		"another result":           {"jsonrpc", `{"jsonrpc":"2.0","id":1,"result":"0x1"}`, `{"jsonrpc":"2.0","id":1,"result":"0x2"}`, false},
		"members in another order": {"jsonrpc", `{"id":1,"result":{"a":1,"b":[2]}}`, `{"id":1,"result":{"b": [2], "a":1}}`, true},
		"tendermint, another id":   {"tendermintrpc", `{"id":1,"result":{"h":"1"}}`, `{"id":-1,"result":{"h":"1"}}`, true},
		"rest, whitespace":         {"rest", `{"a":1}`, "{ \"a\" : 1 }\n", true},
		"rest, a bare value":       {"rest", `"1200"`, `"1201"`, false},
		"rest, an id is content":   {"rest", `{"id":1}`, `{"id":2}`, false},
		"grpc, bytes":              {"grpc", "\x0a\x01", "\x0a\x02", false},
	} {
		t.Run(name, func(t *testing.T) {
			one, ok := replay.sumOf(tc.apiInterface, []byte(tc.one))
			require.True(t, ok)
			other, ok := replay.sumOf(tc.apiInterface, []byte(tc.other))
			require.True(t, ok)
			require.Equal(t, tc.equal, one == other)
		})
	}
	for _, uncompared := range []string{`[{"id":1,"result":"0x1"}]`, `{"id":1,"error":{"code":1}}`, ``, ` `} {
		_, ok := replay.sumOf("jsonrpc", []byte(uncompared))
		require.False(t, ok, uncompared)
	}
}

// Whole requests through a real router. The entry runs out between two of them, so both go to a node,
// and the replay says what a hold would have served the second instead. A numbered block takes no
// part, and without --additional-cache-metrics nothing is replayed.
func TestHoldReplay_CountsWhatAHoldWouldHaveServed(t *testing.T) {
	rand.InitRandomSeed()
	const otherBalance = `{"jsonrpc":"2.0","id":1,"result":"0x99"}`
	for name, tc := range map[string]struct {
		off           bool
		block, second string
		want          map[string]float64
	}{
		"the node says the same":         {block: "latest", second: decisionBalance, want: map[string]float64{"asked": 1, "same": 1}},
		"the node says something else":   {block: "latest", second: otherBalance, want: map[string]float64{"asked": 1, "changed": 1}},
		"a numbered block takes no part": {block: decisionTipHex, second: otherBalance, want: map[string]float64{}},
		"without the flag":               {off: true, block: "latest", second: otherBalance, want: map[string]float64{}},
	} {
		t.Run(name, func(t *testing.T) {
			cache, valkey := valkeyCacheForTest(t)
			var second atomic.Bool
			node := func(w http.ResponseWriter, r *http.Request) {
				reply := decisionBalance
				if second.Load() {
					reply = tc.second
				}
				relayEndReply(http.StatusOK, reply, 0)(w, r)
			}
			server := newCacheRouter(t, cache, []relayEndNode{{"node-a", node}}, nil)
			read := additionalCacheMetricsOf(server)
			if tc.off {
				server.setAdditionalCacheMetrics(false)
				require.Nil(t, server.holdReplay, "nothing is hashed or kept")
			}

			for i := range 2 {
				second.Store(i == 1)
				_, err := sendRelayEnd(t, server, uint64(9300+i), relayEndShortWait, "", strings.Replace(balanceRequest(tc.block), `"id":1`, fmt.Sprintf(`"id":%d`, i+1), 1))
				require.NoError(t, err)
				require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)
				if len(tc.want) > 0 {
					// The answer is held once its write has returned, a moment after the store has it.
					require.Eventually(t, func() bool {
						return counterSum(t, read, "smartrouter_cache_hold_replay_total", map[string]string{"share": "1"}) == float64(i+1)
					}, 3*time.Second, 5*time.Millisecond)
				}
				valkey.FastForward(time.Minute)
			}
			if len(tc.want) == 0 {
				time.Sleep(50 * time.Millisecond) // a wrong count would come after the write
				require.Empty(t, read(t, "smartrouter_cache_hold_replay_total", nil))
				return
			}
			for _, share := range common.CacheHoldShares {
				for _, result := range common.CacheHoldResults {
					labels := map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "method": "eth_getBalance", "share": share, "result": result}
					require.Equal(t, tc.want[result], counterSum(t, read, "smartrouter_cache_hold_replay_total", labels), labels)
				}
			}
		})
	}
}

// A hit says how old its entry is, on relay_end for every kind of key and in the histogram for the
// newest block. An entry that does not say when it was written gives no age.
func TestCachedAnswerAge_OnRelayEndAndInTheHistogram(t *testing.T) {
	rand.InitRandomSeed()
	for name, tc := range map[string]struct {
		block    string
		writtenS int64 // seconds before now the entry says it was written; negative is after now
		unsaid   bool
		wantAge  bool
		minAge   float64
		observed float64
	}{
		"the newest block":                       {block: "latest", writtenS: 3, wantAge: true, minAge: 3000, observed: 1},
		"a numbered block":                       {block: decisionTipHex, writtenS: 3, wantAge: true, minAge: 3000},
		"an entry that does not say":             {block: "latest", unsaid: true},
		"written by a machine whose clock leads": {block: "latest", writtenS: -3, wantAge: true, observed: 1},
	} {
		t.Run(name, func(t *testing.T) {
			cache, valkey := valkeyCacheForTest(t)
			server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 0, nil)}}, nil)
			events := captureRelayEnds(t)
			_, err := sendRelayEnd(t, server, 9400, relayEndShortWait, "", balanceRequest(tc.block))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)

			rewritten := false
			for _, key := range valkey.Keys() {
				value, err := valkey.Get(key)
				if err != nil || !strings.Contains(value, `"is_compressed"`) {
					continue
				}
				var entry map[string]json.RawMessage
				require.NoError(t, json.Unmarshal([]byte(value), &entry))
				var written int64
				require.NoError(t, json.Unmarshal(entry["written_at"], &written), "a provider's answer says when it was written")
				require.WithinDuration(t, time.Now(), time.UnixMilli(written), 5*time.Second)
				delete(entry, "written_at")
				if !tc.unsaid {
					entry["written_at"] = json.RawMessage(fmt.Sprint(time.Now().Add(-time.Duration(tc.writtenS) * time.Second).UnixMilli()))
				}
				value2, err := json.Marshal(entry)
				require.NoError(t, err)
				require.NoError(t, valkey.Set(key, string(value2)))
				rewritten = true
			}
			require.True(t, rewritten)

			_, err = sendRelayEnd(t, server, 9401, relayEndShortWait, "", balanceRequest(tc.block))
			require.NoError(t, err)
			object := cacheObjectOf(t, events(), 9401)
			require.Equal(t, "hit", object["lookup"])
			age, said := object["age_ms"].(float64)
			require.Equal(t, tc.wantAge, said, object)
			require.GreaterOrEqual(t, age, tc.minAge)
			require.Less(t, age, tc.minAge+3000)
			require.NotContains(t, cacheObjectOf(t, events(), 9400), "age_ms", "a miss found no entry")

			histograms := read(t, "smartrouter_cache_latest_hit_age_milliseconds", nil)
			if tc.observed == 0 {
				require.Empty(t, histograms)
				return
			}
			require.Len(t, histograms, 1)
			require.Equal(t, uint64(tc.observed), histograms[0].GetHistogram().GetSampleCount())
			require.GreaterOrEqual(t, histograms[0].GetHistogram().GetSampleSum(), tc.minAge)
		})
	}
}

// Only an answer a provider gave this router says when it was written. A copy of a secondary-tier hit
// says nothing: the time of the copy is not the age of the answer.
func TestOnlyAProvidersAnswerSaysWhenItWasWritten(t *testing.T) {
	parser, tip := ethJsonRPCParser(t), decisionTip
	for name, tc := range map[string]struct {
		resolved *int64
		says     bool
	}{
		"a provider's answer":       {nil, true},
		"a copy of a secondary hit": {&tip, false},
	} {
		t.Run(name, func(t *testing.T) {
			server := ethDecisionServer(parser)
			backend, _ := server.cache.(*recordingCacheBackend)
			server.tryCacheWriteResolved(context.Background(), ethProtocolMessage(t, parser, balanceRequest("latest"), decisionTip), decisionReply(decisionBalance), tc.resolved)
			require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 10*time.Millisecond)
			require.Equal(t, tc.says, backend.recorded()[0].GetWrittenAt() > 0)
		})
	}
}

// failingCacheBackend is a store that takes no write.
type failingCacheBackend struct{ recordingCacheBackend }

func (f *failingCacheBackend) SetEntry(ctx context.Context, set *pairingtypes.RelayCacheSet) error {
	_ = f.recordingCacheBackend.SetEntry(ctx, set)
	return errors.New("the store takes no write")
}

// An answer the store did not take could not have been served later, so no hold keeps it.
func TestHoldReplay_AnAnswerThatWasNotStoredIsNotHeld(t *testing.T) {
	parser := ethJsonRPCParser(t)
	for name, tc := range map[string]struct {
		backend interface {
			performance.CacheBackend
			recorded() []*pairingtypes.RelayCacheSet
		}
		want float64
	}{
		"stored":     {&recordingCacheBackend{}, 1},
		"not stored": {&failingCacheBackend{}, 0},
	} {
		t.Run(name, func(t *testing.T) {
			server := ethDecisionServer(parser)
			server.cache = tc.backend
			read := additionalCacheMetricsOf(server)
			result := decisionReply(decisionBalance)
			result.CacheLookup = common.CacheLookupReport{HasKey: true, KeyFingerprint: 7, KeyKind: common.CacheKeyLatest, PrimaryResult: common.CacheLookupNotFound, LookedUpAt: time.Now()}
			server.tryCacheWrite(context.Background(), ethProtocolMessage(t, parser, balanceRequest("latest"), decisionTip), result)
			require.Eventually(t, func() bool { return len(tc.backend.recorded()) == 1 }, 3*time.Second, 5*time.Millisecond)
			count := func() float64 {
				return counterSum(t, read, "smartrouter_cache_hold_replay_total", map[string]string{"share": "1"})
			}
			if tc.want == 0 {
				time.Sleep(50 * time.Millisecond) // a wrong count would come after the write
				require.Zero(t, count())
				return
			}
			require.Eventually(t, func() bool { return count() == tc.want }, 3*time.Second, 5*time.Millisecond)
		})
	}
}

// A hit is a request a hold may send to a provider: the hold's own answer is too old, and the entry
// the cache served was written while the hold would still have been serving. With a block time of 8
// seconds the holds last 2, 4 and 8 seconds.
func TestHoldReplay_AHitWhoseHoldIsOverGoesToAProvider(t *testing.T) {
	start := time.Unix(1_800_000_000, 0)
	at := func(seconds float64) time.Time { return start.Add(time.Duration(seconds * float64(time.Second))) }
	none := [3]bool{}
	replay := newHoldReplay()
	answer := func(askedAt float64, written int64, sum uint64) [3]string {
		got, followed := replay.replay(&holdReplayAnswer{key: 7, block: 5, blockTime: 8 * time.Second, provider: "a", written: written, askedAt: at(askedAt)}, sum, at(askedAt+0.1))
		require.True(t, followed)
		return got
	}

	require.Equal(t, none, replay.hit(7, 5, 1, at(0)), "a request it has seen no answer to is not followed")
	answer(0, 1, 1)
	require.Equal(t, none, replay.hit(7, 5, 1, at(1)), "every hold still has the answer")
	require.Equal(t, none, replay.hit(7, 5, 1, at(30)), "the store still serves the answer the holds keep")
	require.Equal(t, [3]string{"same", "same", "same"}, answer(1.5, 2, 1))
	require.Equal(t, none, replay.hit(7, 6, 2, at(2.2)), "another block's entry")
	require.Equal(t, [3]bool{true, false, false}, replay.hit(7, 5, 2, at(2.2)), "the shortest hold is over")
	require.Equal(t, none, replay.hit(7, 5, 2, at(2.4)), "and asked once: it keeps what it was told")
	require.Equal(t, [3]string{"changed", "changed", "changed"}, answer(3, 3, 2))
	require.Equal(t, [3]bool{true, true, false}, replay.hit(7, 5, 3, at(4.3)))
	require.Equal(t, [3]string{"same", "same", "changed"}, answer(5, 4, 2), "the two that asked keep the newer answer")
	require.Equal(t, [3]string{"asked", "same", "asked"}, answer(8.2, 5, 2), "a hold begun by a hit lasts as long as any")
}

// The same through a real router: one request answered by a node, and then by the cache.
func TestHoldReplay_CountsAHitTheHoldWouldNotHaveServed(t *testing.T) {
	rand.InitRandomSeed()
	for name, tc := range map[string]struct {
		block   string
		expired bool
		want    float64
	}{
		"the entry the hold keeps":                {"latest", false, 0},
		"an entry newer than a hold that is over": {"latest", true, 1},
		"a numbered block takes no part":          {decisionTipHex, false, 0},
	} {
		t.Run(name, func(t *testing.T) {
			cache, valkey := valkeyCacheForTest(t)
			server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 0, nil)}}, nil)
			_, err := sendRelayEnd(t, server, 9500, relayEndShortWait, "", balanceRequest(tc.block))
			require.NoError(t, err)
			require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)
			if tc.expired {
				require.Eventually(t, func() bool {
					server.holdReplay.mu.Lock()
					defer server.holdReplay.mu.Unlock()
					for _, request := range server.holdReplay.requests {
						for i := range request.held {
							request.held[i].since, request.held[i].written = time.Now().Add(-time.Hour), 1
						}
						return true
					}
					return false
				}, 3*time.Second, 5*time.Millisecond)
			}
			for i := range 2 {
				_, err = sendRelayEnd(t, server, uint64(9501+i), relayEndShortWait, "", balanceRequest(tc.block))
				require.NoError(t, err)
			}
			require.Equal(t, 2.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", map[string]string{"result": "hit"}))
			for _, share := range common.CacheHoldShares {
				require.Equal(t, tc.want, counterSum(t, read, "smartrouter_cache_hold_replay_total", map[string]string{"share": share, "result": common.CacheHoldAskedOnHit}), share)
			}
		})
	}
}
