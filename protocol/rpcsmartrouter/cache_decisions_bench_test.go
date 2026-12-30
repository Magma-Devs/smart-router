package rpcsmartrouter

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// emptyCacheBackend holds nothing and takes every write, at next to no cost of its own: what is left
// is the router's side of the cache step.
type emptyCacheBackend struct{ gets, sets atomic.Int64 }

func (c *emptyCacheBackend) CacheActive() bool { return true }

func (c *emptyCacheBackend) GetEntry(context.Context, *pairingtypes.RelayCacheGet) (*pairingtypes.CacheRelayReply, error) {
	c.gets.Add(1)
	return &pairingtypes.CacheRelayReply{}, nil
}

func (c *emptyCacheBackend) SetEntry(context.Context, *pairingtypes.RelayCacheSet) error {
	c.sets.Add(1)
	return nil
}

func (c *emptyCacheBackend) Flush(context.Context) error { return nil }
func (c *emptyCacheBackend) Close() error                { return nil }

// cacheBenchRouters are the two routers the cache benchmarks run on: one as it starts by default,
// one with --additional-cache-metrics.
var cacheBenchRouters = []struct {
	name    string
	options metrics.SmartRouterMetricsManagerOptions
}{
	{"default", metrics.SmartRouterMetricsManagerOptions{}},
	{"additional-cache-metrics", metrics.SmartRouterMetricsManagerOptions{AdditionalCacheMetrics: true}},
}

// newCacheBenchRouter is newBenchRouterWith behind a cache that holds nothing, with a fresh chain tip.
func newCacheBenchRouter(b *testing.B, options metrics.SmartRouterMetricsManagerOptions) (*RPCSmartRouterServer, *emptyCacheBackend) {
	b.Helper()
	server := newBenchRouterWith(b, options)
	backend := &emptyCacheBackend{}
	server.cache = backend
	server.setAdditionalCacheMetrics(options.AdditionalCacheMetrics)
	server.chainState = freshTip("ETH1", decisionTip)
	return server, backend
}

// BenchmarkSendRelayCacheMiss is BenchmarkSendRelay on a router with a cache: each request looks up,
// finds nothing, goes to the upstream and has its reply written. It runs once on each of
// cacheBenchRouters.
//
//	go test ./protocol/rpcsmartrouter/ -run '^$' -bench 'SendRelayCacheMiss$' -benchmem -count 10 -p 1
func BenchmarkSendRelayCacheMiss(b *testing.B) {
	for _, router := range cacheBenchRouters {
		b.Run(router.name, func(b *testing.B) {
			server, backend := newCacheBenchRouter(b, router.options)
			benchmarkSendRelay(b, server)
			b.StopTimer()
			// The writes are issued off the request's goroutine; the last of them may still be on its way.
			deadline := time.Now().Add(3 * time.Second)
			for backend.sets.Load() < int64(b.N) && time.Now().Before(deadline) {
				time.Sleep(time.Millisecond)
			}
			if gets, sets := backend.gets.Load(), backend.sets.Load(); gets != int64(b.N) || sets != int64(b.N) {
				b.Fatalf("each of %d requests looks up once and is written once: %d lookups, %d writes", b.N, gets, sets)
			}
		})
	}
}

// BenchmarkCacheDecisionBookkeeping is what recording the cache step costs one request that looks
// up, finds nothing and is written, without the request around it: its place among the requests in
// flight, the lookup's result, the write, and the relay_end object. It runs once on each of
// cacheBenchRouters; the default router records none of the four. How the request is spelled is
// read once for a message and kept, so it is not in these figures: BenchmarkCacheKeySpelling
// (protocol/chainlib) measures it.
//
//	go test ./protocol/rpcsmartrouter/ -run '^$' -bench 'CacheDecisionBookkeeping$' -benchmem -count 10 -p 1
func BenchmarkCacheDecisionBookkeeping(b *testing.B) {
	for _, router := range cacheBenchRouters {
		b.Run(router.name, func(b *testing.B) {
			server, _ := newCacheBenchRouter(b, router.options)
			body := []byte(ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`))
			chainMsg, err := server.chainParser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			if err != nil {
				b.Fatal(err)
			}
			block, _ := chainMsg.RequestedBlock()
			relayData := relayprotocol.NewRelayData(context.Background(), http.MethodPost, "", body, decisionTip, block, spectypes.APIInterfaceJsonRPC, chainMsg.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
			msg := chainlib.NewProtocolMessage(chainMsg, nil, relayData, "bench", "127.0.0.1")
			hash, _, err := msg.HashCacheRequest("ETH1")
			if err != nil {
				b.Fatal(err)
			}
			var result common.RelayResult

			b.ReportAllocs()
			for b.Loop() {
				ctx, flight := server.trackCacheFlight(context.Background())
				result.CacheLookup, result.CacheWrite = common.CacheLookupReport{}, common.CacheWriteDecision{}
				server.notePrimaryLookup(&result.CacheLookup, msg, hash, block, common.CacheLookupNotFound, 0)
				server.noteNoTierServed(ctx, &result.CacheLookup, msg, block)
				server.cacheWritten(msg, &result, false, block, 8, true)
				cache := server.relayEndCacheFor(ctx, &result)
				if recorded := cache != nil && cache.key != "" && cache.write == common.CacheStoreFinalized; recorded != router.options.AdditionalCacheMetrics {
					b.Fatal("the request's cache object is the one a written miss leaves with the flag, and none without it")
				}
				flight.leave()
			}
		})
	}
}

// BenchmarkCacheHitBookkeeping is what recording a hit on an answer about the newest block costs, on
// all processors at once and with the hold replay full, without the request around it. It runs once
// on each of cacheBenchRouters; the default router records nothing.
//
//	go test ./protocol/rpcsmartrouter/ -run '^$' -bench 'CacheHitBookkeeping$' -benchmem -count 10 -p 1
func BenchmarkCacheHitBookkeeping(b *testing.B) {
	for _, router := range cacheBenchRouters {
		b.Run(router.name, func(b *testing.B) {
			server, _ := newCacheBenchRouter(b, router.options)
			body := []byte(balanceRequest("latest"))
			chainMsg, err := server.chainParser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
			if err != nil {
				b.Fatal(err)
			}
			block, _ := chainMsg.RequestedBlock()
			relayData := relayprotocol.NewRelayData(context.Background(), http.MethodPost, "", body, decisionTip, block, spectypes.APIInterfaceJsonRPC, chainMsg.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
			msg := chainlib.NewProtocolMessage(chainMsg, nil, relayData, "bench", "127.0.0.1")
			hash, _, err := msg.HashCacheRequest("ETH1")
			if err != nil {
				b.Fatal(err)
			}
			now := time.Now()
			if server.holdReplay != nil {
				fingerprint, _ := common.CacheKeyFingerprint(hash)
				for key := range uint64(holdReplayMaxKeys) {
					server.holdReplay.replay(&holdReplayAnswer{key: fingerprint + key, block: decisionTip, blockTime: time.Hour, written: 1, askedAt: now}, 1, now)
				}
			}

			b.ReportAllocs()
			b.RunParallel(func(pb *testing.PB) {
				for pb.Next() {
					var report common.CacheLookupReport
					server.notePrimaryLookup(&report, msg, hash, block, common.CacheLookupHit, now.UnixMilli())
					server.replayHoldsOnHit("eth_getBalance", &report, decisionTip, now.UnixMilli())
				}
			})
		})
	}
}

// BenchmarkHoldReplaySweep is how long a sweep of a full replay keeps the others waiting. It runs at
// most once per block time.
func BenchmarkHoldReplaySweep(b *testing.B) {
	now := time.Now()
	replay := newHoldReplay()
	for key := range uint64(holdReplayMaxKeys) {
		replay.replay(&holdReplayAnswer{key: key, block: 1, blockTime: time.Hour, askedAt: now}, 1, now)
	}
	for b.Loop() {
		replay.nextSweep = time.Time{}
		replay.sweep(now, time.Hour)
	}
}

// BenchmarkHoldReplayAnswer is what the hold replay spends on one answer about the newest block that
// was written to the cache: a balance, and blocks with full transactions.
func BenchmarkHoldReplayAnswer(b *testing.B) {
	hash := `"0x` + strings.Repeat("a1", 32) + `"`
	transaction := `{"blockHash":` + hash + `,"from":"0x` + strings.Repeat("b2", 20) + `","gas":"0x5208","hash":` + hash + `,"input":"0x` + strings.Repeat("c3", 200) + `","nonce":"0x1","r":` + hash + `,"s":` + hash + `,"value":"0x0"}`
	replay := newHoldReplay()
	for _, transactions := range []int{0, 250, 2500} {
		result := `"0x1b4"`
		if transactions > 0 {
			result = `{"number":"0x1b4","transactions":[` + strings.TrimSuffix(strings.Repeat(transaction+",", transactions), ",") + `]}`
		}
		answer := []byte(`{"jsonrpc":"2.0","id":1,"result":` + result + `}`)
		b.Run(fmt.Sprintf("%dKB", len(answer)>>10), func(b *testing.B) {
			b.SetBytes(int64(len(answer)))
			b.ReportAllocs()
			for b.Loop() {
				if _, comparable := replay.sumOf(spectypes.APIInterfaceJsonRPC, answer); !comparable {
					b.Fatal("the answer holds a result")
				}
			}
		})
	}
}
