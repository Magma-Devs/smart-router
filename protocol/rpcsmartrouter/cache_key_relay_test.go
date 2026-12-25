package rpcsmartrouter

import (
	"context"
	"encoding/hex"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// The key of a cache entry as a backend receives it, on a real router over real HTTP nodes: the key
// each lookup asks for and the key each write files an answer under.

// seenKey is a cache key as a backend was handed it: the request's hash and the block.
type seenKey struct {
	hash  string
	block int64
}

// keyRecordingCache passes every call on and keeps the key of each lookup and of each write.
type keyRecordingCache struct {
	performance.CacheBackend
	mu      sync.Mutex
	lookups []seenKey
	writes  []seenKey
}

func (c *keyRecordingCache) GetEntry(ctx context.Context, get *pairingtypes.RelayCacheGet) (*pairingtypes.CacheRelayReply, error) {
	c.mu.Lock()
	c.lookups = append(c.lookups, seenKey{hex.EncodeToString(get.GetRequestHash()), get.GetRequestedBlock()})
	c.mu.Unlock()
	return c.CacheBackend.GetEntry(ctx, get)
}

func (c *keyRecordingCache) SetEntry(ctx context.Context, set *pairingtypes.RelayCacheSet) error {
	c.mu.Lock()
	c.writes = append(c.writes, seenKey{hex.EncodeToString(set.GetRequestHash()), set.GetRequestedBlock()})
	c.mu.Unlock()
	return c.CacheBackend.SetEntry(ctx, set)
}

func (c *keyRecordingCache) seen() (lookups, writes []seenKey) {
	c.mu.Lock()
	defer c.mu.Unlock()
	return append([]seenKey{}, c.lookups...), append([]seenKey{}, c.writes...)
}

// keysOfOneRequest sends body through server and returns the keys cache was handed for it: every
// lookup, and the write once the request's relay_end says one was decided on. skip is the reason
// the answer was not written, empty when it was.
func keysOfOneRequest(t *testing.T, server *RPCSmartRouterServer, cache *keyRecordingCache, guid uint64, body string, metadata ...pairingtypes.Metadata) (lookups, writes []seenKey, skip string) {
	t.Helper()
	events := captureRelayEnds(t)
	_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body, metadata...)
	require.NoError(t, err)
	object := cacheObjectOf(t, events(), guid)
	if object["write"] == "skipped" {
		skip, _ = object["write_skip"].(string)
		// The decision is made before relay_end is written, so no write follows it.
		lookups, writes = cache.seen()
		return lookups, writes, skip
	}
	require.Eventually(t, func() bool {
		_, writes := cache.seen()
		return len(writes) > 0
	}, 3*time.Second, 5*time.Millisecond, "the write the request decided on")
	lookups, writes = cache.seen()
	return lookups, writes, ""
}

func blocksOf(keys []seenKey) []int64 {
	blocks := []int64{}
	for _, key := range keys {
		blocks = append(blocks, key.block)
	}
	return blocks
}

// requireOneHash holds every key given to one hash and returns it.
func requireOneHash(t *testing.T, keys ...[]seenKey) string {
	t.Helper()
	hash := ""
	for _, group := range keys {
		for _, key := range group {
			require.Len(t, key.hash, 64, "a SHA-256, in hex")
			if hash == "" {
				hash = key.hash
			}
			require.Equal(t, hash, key.hash, "one request, one hash, at the lookup and at the write")
		}
	}
	return hash
}

const keyReceiptRequest = `{"jsonrpc":"2.0","id":1,"method":"eth_getTransactionReceipt","params":["0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]}`

// keyRouter is a router over one node that answers every method, with cache recording the keys.
// tip false starts it with no chain tip known.
func keyRouter(t *testing.T, tip bool, nodes ...relayEndNode) (*RPCSmartRouterServer, *keyRecordingCache) {
	t.Helper()
	store, _ := valkeyCacheForTest(t)
	cache := &keyRecordingCache{CacheBackend: store}
	if len(nodes) == 0 {
		single := ethNode(map[string]string{
			"eth_getTransactionReceipt": decisionReceipt,
			"eth_blockNumber":           `{"jsonrpc":"2.0","id":1,"result":"` + decisionTipHex + `"}`,
		}, 0, nil)
		batches := echoNode(constantResult(`"0x10"`), 0, &atomic.Int32{})
		nodes = []relayEndNode{{"node-a", func(w http.ResponseWriter, r *http.Request) {
			if r.ContentLength > 200 {
				batches(w, r)
				return
			}
			single(w, r)
		}}}
	}
	server, _ := newCacheDecisionRouter(t, cache, nodes, nil)
	if !tip {
		server.chainState = chainstate.New("ETH1", chainstate.DefaultConfig(12*time.Second))
	}
	return server, cache
}

// Every kind of request: the block its lookup asks under and the block its answer is filed under
// are one block, and the hash is one hash. A block tag is looked up under the tag and never
// written; the newest block with no tip known is looked up under block 0 and never written.
func TestCacheKey_TheLookupAndTheWriteAskForOneKey(t *testing.T) {
	rand.InitRandomSeed()
	batch := `[` + balanceWithID(1, "0x64") + `,` + balanceWithID(2, "0x65") + `]`
	archive := pairingtypes.Metadata{Name: common.EXTENSION_OVERRIDE_HEADER_NAME, Value: "archive"}
	cases := []struct {
		name     string
		body     string
		tip      bool
		metadata []pairingtypes.Metadata
		lookup   int64
		write    []int64
		skip     string
	}{
		{"a numbered block", balanceRequest("0x64"), true, nil, 100, []int64{100}, ""},
		{"the newest block, by its tag", balanceRequest("latest"), true, nil, decisionTip, []int64{decisionTip}, ""},
		{"the newest block, by naming none", ethRequest("eth_blockNumber", `[]`), true, nil, decisionTip, []int64{decisionTip}, ""},
		{"a receipt, keyed by its transaction", keyReceiptRequest, true, nil, 0, []int64{0}, ""},
		{"the earliest tag", balanceRequest("earliest"), true, nil, -3, []int64{}, common.CacheWriteSkipBlockTag},
		{"the finalized tag", balanceRequest("finalized"), true, nil, -6, []int64{}, common.CacheWriteSkipBlockTag},
		{"a batch, under its highest block", batch, true, nil, 101, []int64{101}, ""},
		{"a numbered block with an extension directive", balanceRequest("0x64"), true, []pairingtypes.Metadata{archive}, 100, []int64{100}, ""},
		{"a numbered block, no tip known", balanceRequest("0x64"), false, nil, 100, []int64{100}, ""},
		{"the newest block, no tip known", balanceRequest("latest"), false, nil, 0, []int64{}, common.CacheWriteSkipNoTip},
		{"a receipt, no tip known", keyReceiptRequest, false, nil, 0, []int64{0}, ""},
	}
	hashes := map[string]string{}
	for i, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server, cache := keyRouter(t, tc.tip)
			lookups, writes, skip := keysOfOneRequest(t, server, cache, uint64(7700+i), tc.body, tc.metadata...)
			require.Equal(t, []int64{tc.lookup}, blocksOf(lookups), "the block the lookup asked under")
			require.Equal(t, tc.write, blocksOf(writes), "the block the answer was filed under")
			require.Equal(t, tc.skip, skip)
			hashes[tc.name] = requireOneHash(t, lookups, writes)
		})
	}
	require.Len(t, hashes, len(cases))
	require.Equal(t, hashes["a numbered block"], hashes["a numbered block, no tip known"], "the tip is no part of the hash")
	require.Equal(t, hashes["the newest block, by its tag"], hashes["the newest block, no tip known"])
	require.Equal(t, hashes["a receipt, keyed by its transaction"], hashes["a receipt, no tip known"])
	require.NotEqual(t, hashes["a numbered block"], hashes["a numbered block with an extension directive"], "the directive is part of the hash")
	require.NotEqual(t, hashes["the earliest tag"], hashes["the finalized tag"])
	distinct := map[string]bool{}
	for _, hash := range hashes {
		distinct[hash] = true
	}
	require.Len(t, distinct, 8, "eight requests among the eleven cases")
}

// The newest block is keyed by the tip the request was parsed at, and each end reads that from the
// request as it holds it. A request parsed before any tip was known has none, so each end falls
// back to the tip known when it runs: the first lookup asks under block 0, a retry's lookup and the
// write under the tip that arrived since. A numbered block and a receipt are keyed the same
// whenever the tip arrives.
func TestCacheKey_ATipThatArrivesAfterTheRequestWasParsed(t *testing.T) {
	rand.InitRandomSeed()
	for i, tc := range []struct {
		name      string
		body      string
		failFirst bool
		lookups   []int64
		write     int64
	}{
		{"the newest block, the tip arrives while the node answers", balanceRequest("latest"), false, []int64{0}, decisionTip},
		{"the newest block, the tip arrives before the retry", balanceRequest("latest"), true, []int64{0, decisionTip}, decisionTip},
		{"a numbered block, retried", balanceRequest("0x64"), true, []int64{100, 100}, 100},
		{"a receipt, retried", keyReceiptRequest, true, []int64{0, 0}, 0},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var server *RPCSmartRouterServer
			taken := &atomic.Int32{}
			answers := ethNode(map[string]string{"eth_getTransactionReceipt": decisionReceipt}, 0, nil)
			node := func(w http.ResponseWriter, r *http.Request) {
				server.chainState.SetLatestBlock(decisionTip)
				if taken.Add(1) == 1 && tc.failFirst {
					relayEndReply(http.StatusServiceUnavailable, `upstream unavailable`, 0)(w, r)
					return
				}
				answers(w, r)
			}
			var cache *keyRecordingCache
			server, cache = keyRouter(t, false, relayEndNode{"node-a", node}, relayEndNode{"node-b", node})

			lookups, writes, skip := keysOfOneRequest(t, server, cache, uint64(7750+i), tc.body)
			require.Empty(t, skip)
			require.Equal(t, tc.lookups, blocksOf(lookups), "one lookup for each attempt")
			require.Equal(t, []int64{tc.write}, blocksOf(writes))
			requireOneHash(t, lookups, writes)
		})
	}
}

// An entry the secondary tier holds is copied into the primary under the key it was found at, which
// is the key the primary was asked for: the block the request names, the tip, the constant block of
// a receipt, and block 0 for the newest block while no tip is known. A block tag is not copied.
func TestCacheKey_ABackfillIsFiledUnderTheKeyItWasFoundAt(t *testing.T) {
	rand.InitRandomSeed()
	for i, tc := range []struct {
		name  string
		body  string
		tip   bool
		block int64
		skip  string
	}{
		{"a numbered block", balanceRequest("0x64"), true, 100, ""},
		{"the newest block", balanceRequest("latest"), true, decisionTip, ""},
		{"the newest block, no tip known", balanceRequest("latest"), false, 0, ""},
		{"a receipt", keyReceiptRequest, true, 0, ""},
		{"a block tag", balanceRequest("earliest"), true, -3, common.CacheWriteSkipBlockTag},
	} {
		t.Run(tc.name, func(t *testing.T) {
			server, cache := keyRouter(t, tc.tip)
			secondary := &fakeCacheReader{active: true, reply: &pairingtypes.CacheRelayReply{
				Reply: &pairingtypes.RelayReply{Data: []byte(decisionBalance)}, SeenBlock: decisionTip,
			}}
			server.secondaryCache, server.secondaryCacheTimeout = secondary, 3*time.Second

			lookups, writes, skip := keysOfOneRequest(t, server, cache, uint64(7780+i), tc.body)
			second := []seenKey{}
			for _, get := range secondary.recorded() {
				second = append(second, seenKey{hex.EncodeToString(get.GetRequestHash()), get.GetRequestedBlock()})
			}
			require.Equal(t, []int64{tc.block}, blocksOf(lookups), "the primary")
			require.Equal(t, []int64{tc.block}, blocksOf(second), "the secondary, under the primary's key")
			require.Equal(t, tc.skip, skip)
			if tc.skip == "" {
				require.Equal(t, []int64{tc.block}, blocksOf(writes), "the copy")
			} else {
				require.Empty(t, writes)
			}
			requireOneHash(t, lookups, second, writes)
		})
	}
}
