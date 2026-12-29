package rpcsmartrouter

import (
	"context"
	"errors"
	"net/http"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	dto "github.com/prometheus/client_model/go"
	"github.com/stretchr/testify/require"
)

const (
	decisionTip     = int64(20000000)
	decisionBalance = `{"jsonrpc":"2.0","id":1,"result":"0x10"}`
	decisionAddress = "0x0000000000000000000000000000000000000001"
)

type seriesReader = func(t *testing.T, family string, want map[string]string) []*dto.Metric

// counterSum adds up the series of a counter family whose labels include want.
func counterSum(t *testing.T, read seriesReader, family string, want map[string]string) float64 {
	t.Helper()
	total := 0.0
	for _, metric := range read(t, family, want) {
		total += metric.GetCounter().GetValue()
	}
	return total
}

// freshTip is a chain state whose tip stays fresh for the length of a test.
func freshTip(chainID string, tip int64) *chainstate.ChainState {
	state := chainstate.New(chainID, chainstate.DefaultConfig(12*time.Second))
	state.SetLatestBlock(tip)
	return state
}

func TestCacheKeyKind(t *testing.T) {
	const distance = int64(8)
	cases := []struct {
		name     string
		identity bool
		block    int64
		tip      int64
		want     string
	}{
		{"a request keyed by the object it names", true, spectypes.LATEST_BLOCK, decisionTip, common.CacheKeyIdentity},
		{"latest", false, spectypes.LATEST_BLOCK, decisionTip, common.CacheKeyLatest},
		{"earliest", false, spectypes.EARLIEST_BLOCK, decisionTip, common.CacheKeyTag},
		{"pending", false, spectypes.PENDING_BLOCK, decisionTip, common.CacheKeyTag},
		{"safe", false, spectypes.SAFE_BLOCK, decisionTip, common.CacheKeyTag},
		{"finalized", false, spectypes.FINALIZED_BLOCK, decisionTip, common.CacheKeyTag},
		{"a block far below the tip", false, 100, decisionTip, common.CacheKeyFinalBlock},
		{"the last block that is final", false, decisionTip - distance, decisionTip, common.CacheKeyFinalBlock},
		{"the first block that is not", false, decisionTip - distance + 1, decisionTip, common.CacheKeyRecentBlock},
		{"the tip", false, decisionTip, decisionTip, common.CacheKeyRecentBlock},
		{"a block above the tip", false, decisionTip + 5, decisionTip, common.CacheKeyRecentBlock},
		{"a block while no tip is known", false, 100, 0, common.CacheKeyRecentBlock},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := cacheKeyKind(tc.identity, tc.block, tc.tip, distance)
			require.Equal(t, tc.want, got)
			require.Contains(t, common.CacheKeyKinds, got)
		})
	}
}

// cacheExclusionReason's three words are values of both enums that carry them.
func TestCacheExclusionLabel(t *testing.T) {
	for word, want := range map[string]string{
		"stateful":    common.CacheBypassStateful,
		"node-bound":  common.CacheBypassNodeBound,
		"never-cache": common.CacheBypassNeverCache,
	} {
		label := cacheExclusionLabel(word)
		require.Equal(t, want, label)
		require.Contains(t, common.CacheBypassReasons, label)
		require.Contains(t, common.CacheWriteSkipReasons, label)
	}
}

func TestPrimaryLookupResult(t *testing.T) {
	cases := []struct {
		name       string
		outcome    string
		unusable   bool
		passedOver bool
		found      string
		want       string
	}{
		{"a hit", common.CacheOutcomeHit, false, false, "", common.CacheLookupHit},
		{"an entry that is not a reply", common.CacheOutcomeError, true, false, "", common.CacheLookupUnusable},
		{"a lookup over its budget", common.CacheOutcomeTimeout, false, false, "", common.CacheLookupTimeout},
		{"a backend error", common.CacheOutcomeError, false, false, "", common.CacheLookupError},
		{"an entry the router does not serve", common.CacheOutcomeMiss, false, true, "", common.CacheLookupPassedOver},
		{"no entry, said by the backend", common.CacheOutcomeMiss, false, false, common.CacheLookupNotFound, common.CacheLookupNotFound},
		{"an entry written at an older tip", common.CacheOutcomeMiss, false, false, common.CacheLookupStale, common.CacheLookupStale},
		{"an entry bound to another block hash", common.CacheOutcomeMiss, false, false, common.CacheLookupHashMismatch, common.CacheLookupHashMismatch},
		{"a miss from a backend that says no more", common.CacheOutcomeMiss, false, false, "", common.CacheLookupMiss},
		// What the backend said of an entry it did not serve never outranks what the router made of the lookup.
		{"a timeout names no entry", common.CacheOutcomeTimeout, false, false, common.CacheLookupNotFound, common.CacheLookupTimeout},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			got := primaryLookupResult(tc.outcome, tc.unusable, tc.passedOver, tc.found)
			require.Equal(t, tc.want, got)
			require.Contains(t, common.CacheLookupResults, got)
		})
	}
}

func TestCacheFlights(t *testing.T) {
	flights := newCacheFlights()
	key := cacheFlightKey{fingerprint: 7, block: 100}
	other := cacheFlightKey{fingerprint: 7, block: 101}

	require.False(t, flights.enter(key), "the first request finds no other")
	require.True(t, flights.enter(key), "the second finds the first")
	require.False(t, flights.enter(other), "the same request at another block is another key")
	flights.leave(key)
	require.True(t, flights.enter(key), "one of two left, one is still there")
	flights.leave(key)
	flights.leave(key)
	flights.leave(other)
	require.Empty(t, flights.flying, "nothing is held once every request left")
	flights.leave(key)
	require.Empty(t, flights.flying, "a leave with nothing held holds nothing")
}

// A client request takes one place however many of its attempts miss, and gives it back once.
func TestCacheFlight_OnePlacePerRequest(t *testing.T) {
	flights := newCacheFlights()
	key := cacheFlightKey{fingerprint: 9, block: 5}

	_, first := withCacheFlight(context.Background())
	took, others := first.enter(flights, key)
	require.True(t, took)
	require.False(t, others)
	took, others = first.enter(flights, key)
	require.False(t, took, "a retry's lookup takes no second place")
	require.False(t, others)
	require.Equal(t, 1, flights.flying[key])

	ctx, second := withCacheFlight(context.Background())
	require.Same(t, second, cacheFlightFrom(ctx))
	took, others = second.enter(flights, key)
	require.True(t, took)
	require.True(t, others, "the second request finds the first on its way")
	took, others = second.enter(flights, cacheFlightKey{fingerprint: 1})
	require.False(t, took)
	require.True(t, others, "its later lookups read what the first one found")

	first.leave()
	require.Equal(t, 1, flights.flying[key])
	first.leave()
	require.Equal(t, 1, flights.flying[key], "a second leave gives nothing back")
	took, _ = first.enter(flights, key)
	require.False(t, took, "an attempt that outlives its request takes no place")
	second.leave()
	require.Empty(t, flights.flying)
}

func TestCacheFlight_NothingToTrack(t *testing.T) {
	var none *cacheFlight
	took, others := none.enter(newCacheFlights(), cacheFlightKey{})
	require.False(t, took)
	require.False(t, others)
	none.leave()
	require.Nil(t, cacheFlightFrom(context.Background()), "a relay that did not come through SendParsedRelay has none")

	_, flight := withCacheFlight(context.Background())
	took, others = flight.enter(nil, cacheFlightKey{})
	require.False(t, took, "a server built without the set tracks nothing")
	require.False(t, others)
	flight.leave()
}

func TestCacheFlights_ConcurrentRequests(t *testing.T) {
	flights := newCacheFlights()
	key := cacheFlightKey{fingerprint: 3}
	const requests = 64
	var wait sync.WaitGroup
	var mu sync.Mutex
	found := 0
	held := make(chan struct{})
	for range requests {
		wait.Add(1)
		go func() {
			defer wait.Done()
			_, flight := withCacheFlight(context.Background())
			if _, others := flight.enter(flights, key); others {
				mu.Lock()
				found++
				mu.Unlock()
			}
			<-held
			flight.leave()
		}()
	}
	require.Eventually(t, func() bool {
		flights.mu.Lock()
		defer flights.mu.Unlock()
		return flights.flying[key] == requests
	}, 3*time.Second, 5*time.Millisecond)
	close(held)
	wait.Wait()
	require.Equal(t, requests-1, found, "every request but the first found another on its way")
	require.Empty(t, flights.flying)
}

// A request no tier served while another is on its way is counted once, on its first such attempt,
// and each of its attempts says so on its report. A request the cache served takes no place: a
// primary hit never reaches the step, and one the secondary served does not either.
func TestNoteNoTierServed_InFlightOncePerRequest(t *testing.T) {
	parser := ethJsonRPCParser(t)
	server := ethDecisionServer(parser)
	read := additionalCacheMetricsOf(server)
	msg := ethProtocolMessage(t, parser, ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`), decisionTip)
	hash, _, err := msg.HashCacheRequest("ETH1")
	require.NoError(t, err)
	lookup := func(result string) common.CacheLookupReport {
		var report common.CacheLookupReport
		server.notePrimaryLookup(&report, msg, hash, 100, result, 0)
		require.Equal(t, result, report.PrimaryResult)
		require.Equal(t, common.CacheKeyFinalBlock, report.KeyKind)
		require.True(t, report.HasKey)
		require.False(t, report.InFlight, "a lookup alone takes no place")
		return report
	}
	// unserved is an attempt whose lookup found result and that no tier then served.
	unserved := func(ctx context.Context, result string) common.CacheLookupReport {
		report := lookup(result)
		server.noteNoTierServed(ctx, &report, msg, 100)
		latest, noted := cacheFlightFrom(ctx).latestLookup()
		require.True(t, noted)
		require.Equal(t, report, latest, "the request keeps its latest attempt's cache step")
		return report
	}
	firstCtx, first := withCacheFlight(context.Background())
	secondCtx, second := withCacheFlight(context.Background())
	_, served := withCacheFlight(context.Background())

	require.False(t, unserved(firstCtx, common.CacheLookupNotFound).InFlight, "the first request finds nobody")
	require.True(t, unserved(secondCtx, common.CacheLookupNotFound).InFlight, "the second finds the first")
	require.True(t, unserved(secondCtx, common.CacheLookupMiss).InFlight, "and its retry reads what its first attempt found")
	require.False(t, unserved(firstCtx, common.CacheLookupNotFound).InFlight, "the first request's retry is not beside itself")
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_misses_in_flight_total", nil), "once per client request")

	// A request a tier served: its primary lookup alone, a hit or a miss the secondary then served.
	lookup(common.CacheLookupHit)
	report := lookup(common.CacheLookupNotFound)
	key := cacheFlightKey{fingerprint: report.KeyFingerprint, block: 100}
	require.Equal(t, 2, server.cacheFlights.flying[key], "a served request takes no place")
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_misses_in_flight_total", nil))
	_, noted := served.latestLookup()
	require.False(t, noted, "and keeps no report: its result carries it")

	// An attempt that made no primary lookup has no key to wait under.
	keylessCtx, keylessFlight := withCacheFlight(context.Background())
	var keyless common.CacheLookupReport
	server.noteNoTierServed(keylessCtx, &keyless, msg, 100)
	require.Equal(t, common.CacheLookupReport{}, keyless)
	require.Equal(t, map[cacheFlightKey]int{key: 2}, server.cacheFlights.flying)

	first.leave()
	second.leave()
	served.leave()
	keylessFlight.leave()
	require.Empty(t, server.cacheFlights.flying)
	require.Equal(t, 6.0, counterSum(t, read, "smartrouter_cache_lookup_results_total", nil), "every lookup is counted, whoever was on the way")
}

// messageOverride is a request whose cache key cannot be computed, which no parsed request is.
type messageOverride struct {
	chainlib.ProtocolMessage
	noRelayData bool
	hashErr     error
}

func (m messageOverride) RelayPrivateData() *pairingtypes.RelayPrivateData {
	if m.noRelayData {
		return nil
	}
	return m.ProtocolMessage.RelayPrivateData()
}

func (m messageOverride) HashCacheRequest(chainId string) ([]byte, func([]byte) []byte, error) {
	if m.hashErr != nil {
		return nil, nil, m.hashErr
	}
	return m.ProtocolMessage.HashCacheRequest(chainId)
}

// ethDecisionServer is an ETH1 router writing into a backend that records each write, at decisionTip.
func ethDecisionServer(parser chainlib.ChainParser) *RPCSmartRouterServer {
	server := ethCacheTestServer(parser, nil)
	server.cache = &recordingCacheBackend{}
	server.chainState = freshTip("ETH1", decisionTip)
	return server
}

func ethRequest(method, params string) string {
	return `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":` + params + `}`
}

func decisionReply(body string) *common.RelayResult {
	return &common.RelayResult{
		Reply:      &pairingtypes.RelayReply{Data: []byte(body), LatestBlock: decisionTip},
		StatusCode: http.StatusOK,
	}
}

// ethMessageWithDirectives is ethProtocolMessage for a request that carries directive headers.
func ethMessageWithDirectives(t *testing.T, parser chainlib.ChainParser, body string, directives map[string]string) chainlib.ProtocolMessage {
	t.Helper()
	chainMsg := parseRefusalTestRequestBody(t, parser, []byte(body))
	reqBlock, _ := chainMsg.RequestedBlock()
	relayData := relayprotocol.NewRelayData(context.Background(), http.MethodPost, "", []byte(body), decisionTip, reqBlock, spectypes.APIInterfaceJsonRPC,
		chainMsg.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
	return chainlib.NewProtocolMessage(chainMsg, directives, relayData, "test-dapp", "127.0.0.1")
}

// Each reason a reply is kept out of the cache is counted once under its own value, and no other,
// and carried on the result for relay_end. Together the cases reach every value of the enum.
func TestCacheWriteSkip_EveryReasonIsCountedAndCarried(t *testing.T) {
	rand.InitRandomSeed()
	parser := ethJsonRPCParser(t)
	balanceAt := func(block string) string {
		return ethRequest("eth_getBalance", `["`+decisionAddress+`","`+block+`"]`)
	}
	eth := func(body string, seenBlock int64, change func(*RPCSmartRouterServer, *common.RelayResult)) func(*testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
		return func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
			server, result := ethDecisionServer(parser), decisionReply(decisionBalance)
			if change != nil {
				change(server, result)
			}
			return server, ethProtocolMessage(t, parser, body, seenBlock), result
		}
	}
	sui := func(query, reply string) func(*testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
		return func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
			server, _, _, _ := newSuiCleanAnswerCacheServer(t, reply)
			parsed, err := server.ParseRelay(context.Background(), "", `{"query":"`+query+`"}`, http.MethodPost, "dapp", "1.2.3.4", nil)
			require.NoError(t, err)
			return server, parsed, &common.RelayResult{
				Reply:      &pairingtypes.RelayReply{Data: []byte(reply), LatestBlock: suiCleanAnswerCacheTip},
				StatusCode: http.StatusOK,
			}
		}
	}

	cases := []struct {
		name   string
		reason string
		// gated: the decision is one of the three gates that stand before tryCacheWrite.
		// degraded is what the caller of that gate says of the request.
		gated, degraded bool
		scene           func(*testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult)
	}{
		{
			name: "a reply from a url held out of rotation", reason: common.CacheWriteSkipUnverifiedURL, gated: true,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.FromUnverifiedURL = true }),
		},
		{
			name: "a reply served without an extension the request asked for", reason: common.CacheWriteSkipDegradedExtension, gated: true, degraded: true,
			scene: eth(balanceAt("0x10"), decisionTip, nil),
		},
		{
			name: "a cross-validated reply whose providers agreed on one field", reason: common.CacheWriteSkipCompareField, gated: true,
			scene: eth(balanceAt("0x10"), decisionTip, nil),
		},
		{
			name: "a write", reason: common.CacheWriteSkipStateful,
			scene: eth(relayEndWrite, decisionTip, nil),
		},
		{
			name: "a method whose answer belongs to one node", reason: common.CacheWriteSkipNodeBound,
			scene: eth(ethRequest("eth_accounts", `[]`), decisionTip, nil),
		},
		{
			name: "a graphql field that is never cached", reason: common.CacheWriteSkipNeverCache,
			scene: sui(`{ serviceConfig { maxQueryDepth } }`, `{"data":{"serviceConfig":{"maxQueryDepth":20}}}`),
		},
		{
			name: "a request that asks for a fresh answer", reason: common.CacheWriteSkipForceRefresh,
			scene: func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
				msg := ethProtocolMessage(t, parser, balanceAt("0x10"), decisionTip)
				msg.SetForceCacheRefresh(true)
				return ethDecisionServer(parser), msg, decisionReply(decisionBalance)
			},
		},
		{
			name: "a request pinned to a node", reason: common.CacheWriteSkipNodePin,
			scene: func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
				msg := ethMessageWithDirectives(t, parser, balanceAt("0x10"), map[string]string{common.SELECT_PROVIDER_HEADER_NAME: "node-1"})
				return ethDecisionServer(parser), msg, decisionReply(decisionBalance)
			},
		},
		{
			name: "a request that excludes a node", reason: common.CacheWriteSkipNodeExclusion,
			scene: func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
				msg := ethMessageWithDirectives(t, parser, balanceAt("0x10"), map[string]string{common.BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME: "node-1"})
				return ethDecisionServer(parser), msg, decisionReply(decisionBalance)
			},
		},
		{
			name: "a node error", reason: common.CacheWriteSkipNodeError,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.IsNodeError = true }),
		},
		{
			name: "a batch with a failed element", reason: common.CacheWriteSkipFailedBatchElement,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.HasFailedBatchElement = true }),
		},
		{
			name: "a record no provider held", reason: common.CacheWriteSkipNotFoundAnswer,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.IsNotFoundAnswer = true }),
		},
		{
			name: "an answer that is never cached", reason: common.CacheWriteSkipNeverCachedAnswer,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.NeverCached = true }),
		},
		{
			name: "a result without a reply", reason: common.CacheWriteSkipNoReply,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.Reply = nil }),
		},
		{
			name: "a method that names no block", reason: common.CacheWriteSkipNoBlock,
			scene: eth(ethRequest("net_version", `[]`), decisionTip, nil),
		},
		{
			name: "a rate-limited reply", reason: common.CacheWriteSkipStatus,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) {
				result.StatusCode = http.StatusTooManyRequests
			}),
		},
		{
			name: "a reply with an error status", reason: common.CacheWriteSkipStatus,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) {
				result.StatusCode = http.StatusInternalServerError
			}),
		},
		{
			name: "a reply over the entry size cap", reason: common.CacheWriteSkipSize,
			scene: eth(balanceAt("0x10"), decisionTip, func(server *RPCSmartRouterServer, _ *common.RelayResult) { server.cacheMaxEntryBytes = 16 }),
		},
		{
			name: "a null result", reason: common.CacheWriteSkipEmptyResult,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) {
				result.Reply.Data = []byte(`{"jsonrpc":"2.0","id":1,"result":null}`)
			}),
		},
		{
			name: "no answer for a block at or below the tip", reason: common.CacheWriteSkipNoAnswerForBlock,
			scene: eth(balanceAt("0x10"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.Reply.Data = []byte(`{}`) }),
		},
		{
			name: "a graphql reply with an error", reason: common.CacheWriteSkipGraphQLNotClean,
			scene: sui(`{ epoch { epochId } }`, `{"errors":[{"message":"Request timed out"}]}`),
		},
		{
			name: "a request without the data its key is made of", reason: common.CacheWriteSkipKeyError,
			scene: func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
				msg := messageOverride{ProtocolMessage: ethProtocolMessage(t, parser, balanceAt("0x10"), decisionTip), noRelayData: true}
				return ethDecisionServer(parser), msg, decisionReply(decisionBalance)
			},
		},
		{
			name: "a request whose key cannot be hashed", reason: common.CacheWriteSkipKeyError,
			scene: func(t *testing.T) (*RPCSmartRouterServer, chainlib.ProtocolMessage, *common.RelayResult) {
				msg := messageOverride{ProtocolMessage: ethProtocolMessage(t, parser, balanceAt("0x10"), decisionTip), hashErr: errors.New("no hash")}
				return ethDecisionServer(parser), msg, decisionReply(decisionBalance)
			},
		},
		{
			name: "a page of events that can still change", reason: common.CacheWriteSkipUnsettledPage,
			scene: starknetUnsettledScene(realSpecParser(t, "STRK", spectypes.APIInterfaceJsonRPC)),
		},
		{
			name: "a latest read while no tip is known", reason: common.CacheWriteSkipNoTip,
			scene: eth(balanceAt("latest"), 0, func(server *RPCSmartRouterServer, _ *common.RelayResult) { server.chainState = nil }),
		},
		{
			name: "a latest read answered by a node behind the tip", reason: common.CacheWriteSkipOlderThanTip,
			scene: eth(balanceAt("latest"), decisionTip, func(_ *RPCSmartRouterServer, result *common.RelayResult) { result.Reply.LatestBlock = decisionTip - 5 }),
		},
		{
			name: "a read at a block tag", reason: common.CacheWriteSkipBlockTag,
			scene: eth(balanceAt("earliest"), decisionTip, nil),
		},
	}

	reached := map[string]bool{}
	for _, tc := range cases {
		reached[tc.reason] = true
		t.Run(tc.name, func(t *testing.T) {
			server, msg, result := tc.scene(t)
			read := additionalCacheMetricsOf(server)

			if tc.gated {
				server.cacheWriteGated(msg, result, tc.degraded)
			} else {
				server.tryCacheWrite(context.Background(), msg, result)
			}

			require.Equal(t, common.CacheWriteDecision{Skip: tc.reason}, result.CacheWrite, "the result carries the decision")
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"reason": tc.reason}))
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", nil), "one decision is one reason")
			require.Zero(t, counterSum(t, read, "smartrouter_cache_writes_total", nil), "a skipped reply is not counted as written")
			require.Empty(t, read(t, "smartrouter_cache_entry_bytes", nil))
			labels := read(t, "smartrouter_cache_write_skipped_total", nil)[0].GetLabel()
			for _, label := range labels {
				if label.GetName() == "method" {
					require.NotContains(t, label.GetValue(), decisionAddress, "the label is the method, never what the request asked about")
				}
			}
		})
	}
	var unreached []string
	for _, reason := range common.CacheWriteSkipReasons {
		if !reached[reason] {
			unreached = append(unreached, reason)
		}
	}
	require.Empty(t, unreached, "every value of the enum has a case that reaches it")
	require.Len(t, reached, len(common.CacheWriteSkipReasons), "and no case names a value the enum does not list")
}

// A reply handed to the backend is counted once, under the kind of key it was filed under and the
// store that decides its lifetime, and the result carries the store.
func TestCacheWrite_CountedByKeyAndStore(t *testing.T) {
	parser := ethJsonRPCParser(t)
	const deepHash = "0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"
	tipHex := "0x1312d00"
	require.Equal(t, decisionTip, int64(0x1312d00))

	cases := []struct {
		name  string
		body  string
		reply string
		key   string
		store string
	}{
		{"a block far below the tip", ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`), decisionBalance, common.CacheKeyFinalBlock, common.CacheStoreFinalized},
		{"a block at the tip", ethRequest("eth_getBalance", `["`+decisionAddress+`","`+tipHex+`"]`), decisionBalance, common.CacheKeyRecentBlock, common.CacheStoreNonFinalized},
		{"the newest block", ethRequest("eth_getBalance", `["`+decisionAddress+`","latest"]`), decisionBalance, common.CacheKeyLatest, common.CacheStoreNonFinalized},
		{
			"a transaction deep below the tip", ethRequest("eth_getTransactionByHash", `["`+deepHash+`"]`),
			`{"jsonrpc":"2.0","id":1,"result":{"hash":"` + deepHash + `","blockNumber":"0x64"}}`, common.CacheKeyIdentity, common.CacheStoreFinalized,
		},
		{
			"a transaction in the newest block", ethRequest("eth_getTransactionByHash", `["`+deepHash+`"]`),
			`{"jsonrpc":"2.0","id":1,"result":{"hash":"` + deepHash + `","blockNumber":"` + tipHex + `"}}`, common.CacheKeyIdentity, common.CacheStoreNonFinalized,
		},
		// The block is final and the batch also asks for the network id, which names no block: the entry gets
		// the short lifetime, and the two labels say so side by side.
		{
			"a final block batched with a read that names no block",
			`[` + ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`) + `,{"jsonrpc":"2.0","id":2,"method":"net_version","params":[]}]`,
			`[` + decisionBalance + `,{"jsonrpc":"2.0","id":2,"result":"1"}]`, common.CacheKeyFinalBlock, common.CacheStoreNonFinalized,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			server := ethDecisionServer(parser)
			backend, _ := server.cache.(*recordingCacheBackend)
			read := additionalCacheMetricsOf(server)
			msg := ethProtocolMessage(t, parser, tc.body, decisionTip)
			result := decisionReply(tc.reply)

			server.tryCacheWrite(context.Background(), msg, result)

			require.Equal(t, common.CacheWriteDecision{Store: tc.store}, result.CacheWrite)
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_writes_total", map[string]string{"key": tc.key, "store": tc.store}))
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_writes_total", nil), "one write is one series")
			require.Zero(t, counterSum(t, read, "smartrouter_cache_write_skipped_total", nil))
			written := read(t, "smartrouter_cache_entry_bytes", nil)
			require.Len(t, written, 1)
			require.Equal(t, uint64(1), written[0].GetHistogram().GetSampleCount(), "the size histogram counts the same write")
			require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 10*time.Millisecond)
			require.Equal(t, tc.store == common.CacheStoreFinalized, backend.recorded()[0].GetFinalized(), "the store label is the store the backend is told")
		})
	}
}

// With no cache, or one that is not active, nothing about a write is decided and nothing is counted.
func TestCacheWriteDecision_NoneWithoutAnActiveCache(t *testing.T) {
	parser := ethJsonRPCParser(t)
	msg := ethProtocolMessage(t, parser, ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`), decisionTip)
	for name, server := range map[string]*RPCSmartRouterServer{
		"no backend":              {chainParser: parser, listenEndpoint: ethCacheTestServer(parser, nil).listenEndpoint},
		"a backend not connected": ethCacheTestServer(parser, nil),
	} {
		t.Run(name, func(t *testing.T) {
			read := additionalCacheMetricsOf(server)
			result := decisionReply(decisionBalance)
			server.tryCacheWrite(context.Background(), msg, result)
			unverified := decisionReply(decisionBalance)
			unverified.FromUnverifiedURL = true
			server.cacheWriteGated(msg, unverified, false)

			require.Equal(t, common.CacheWriteDecision{}, result.CacheWrite)
			require.Equal(t, common.CacheWriteDecision{}, unverified.CacheWrite)
			require.Empty(t, read(t, "smartrouter_cache_write_skipped_total", nil))
			require.Empty(t, read(t, "smartrouter_cache_writes_total", nil))
			require.Nil(t, relayEndCacheOf(result), "and relay_end carries no cache object")
		})
	}
}

func TestCacheKeyFingerprint(t *testing.T) {
	fingerprint, ok := common.CacheKeyFingerprint([]byte{0, 0, 0, 0, 0, 0, 0, 0xff, 0x01, 0x02})
	require.True(t, ok)
	require.Equal(t, uint64(0xff), fingerprint, "the first eight bytes of the request hash")
	require.Equal(t, "00000000000000ff", cacheKeyHex(fingerprint))
	require.Len(t, cacheKeyHex(^uint64(0)), 16)
	require.Equal(t, strings.Repeat("f", 16), cacheKeyHex(^uint64(0)))

	_, ok = common.CacheKeyFingerprint([]byte{1, 2, 3})
	require.False(t, ok, "a hash shorter than the fingerprint gives none")
	_, ok = common.CacheKeyFingerprint(nil)
	require.False(t, ok)
}

// flagged is with on a router run with --additional-cache-metrics and without on one that is not.
func flagged[T any](on bool, with, without T) T {
	if on {
		return with
	}
	return without
}

// Each record of a cache decision follows --additional-cache-metrics on its own: the request's place
// among those in flight, what a lookup used and found, why none was made, what was decided about the
// write, and the object relay_end is given. A reply over the cap is counted either way.
func TestCacheDecisions_RecordedOnlyWithTheFlag(t *testing.T) {
	parser := ethJsonRPCParser(t)
	msg := ethProtocolMessage(t, parser, ethRequest("eth_getBalance", `["`+decisionAddress+`","0x64"]`), decisionTip)
	hash, _, err := msg.HashCacheRequest("ETH1")
	require.NoError(t, err)
	fingerprint, ok := common.CacheKeyFingerprint(hash)
	require.True(t, ok)
	carried := &common.RelayResult{CacheLookup: common.CacheLookupReport{PrimaryResult: common.CacheLookupHit, KeyKind: common.CacheKeyLatest}}
	for _, on := range []bool{false, true} {
		t.Run(flagged(on, "with the flag", "without the flag"), func(t *testing.T) {
			server := ethDecisionServer(parser)
			read := metricsOf(server)
			if on {
				read = additionalCacheMetricsOf(server)
			}
			require.Equal(t, on, server.cacheFlights != nil)

			ctx, flight := server.trackCacheFlight(context.Background())
			require.Equal(t, on, flight != nil)
			require.Equal(t, on, cacheFlightFrom(ctx) != nil)
			defer flight.leave()

			var looked common.CacheLookupReport
			server.notePrimaryLookup(&looked, msg, hash, 100, common.CacheLookupNotFound, 0)
			require.Equal(t, on, !looked.LookedUpAt.IsZero(), "the hold replay reads when the lookup was made")
			require.Equal(t, on, server.holdReplay != nil)
			looked.LookedUpAt = time.Time{}
			server.noteNoTierServed(ctx, &looked, msg, 100)
			require.Equal(t, flagged(on, common.CacheLookupReport{
				PrimaryResult: common.CacheLookupNotFound, KeyKind: common.CacheKeyFinalBlock, KeyFingerprint: fingerprint, HasKey: true,
			}, common.CacheLookupReport{}), looked)
			if on {
				require.Len(t, server.cacheFlights.flying, 1, "the request no tier served waits under its key")
			}
			// The step is the flag's own: handed a request's place and a key, it still keeps nothing without it.
			heldCtx, held := withCacheFlight(context.Background())
			defer held.leave()
			keyed := common.CacheLookupReport{PrimaryResult: common.CacheLookupNotFound, KeyFingerprint: fingerprint, HasKey: true}
			server.noteNoTierServed(heldCtx, &keyed, msg, 100)
			_, noted := held.latestLookup()
			require.Equal(t, on, noted)
			require.Equal(t, on, keyed.InFlight, "with the flag it finds the request above under the same key")

			var bypassed common.CacheLookupReport
			server.cacheLookupBypassed(ctx, &bypassed, msg, common.CacheBypassForceRefresh)
			require.Equal(t, flagged(on, common.CacheLookupReport{Bypass: common.CacheBypassForceRefresh}, common.CacheLookupReport{}), bypassed)

			skipped := decisionReply(decisionBalance)
			server.cacheWriteSkipped(msg, skipped, common.CacheWriteSkipNodePin)
			require.Equal(t, flagged(on, common.CacheWriteDecision{Skip: common.CacheWriteSkipNodePin}, common.CacheWriteDecision{}), skipped.CacheWrite)

			overCap := decisionReply(decisionBalance)
			server.cacheWriteSkipped(msg, overCap, common.CacheWriteSkipSize)
			require.Equal(t, flagged(on, common.CacheWriteDecision{Skip: common.CacheWriteSkipSize}, common.CacheWriteDecision{}), overCap.CacheWrite)
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_write_skipped_total", map[string]string{"reason": common.CacheWriteSkipSize}), "counted either way")

			written := decisionReply(decisionBalance)
			server.cacheWritten(msg, written, false, 100, 8, true)
			require.Equal(t, flagged(on, common.CacheWriteDecision{Store: common.CacheStoreFinalized}, common.CacheWriteDecision{}), written.CacheWrite)

			// The object is the flag's too, whatever the result it is read off carries.
			event := relayEndEventJSON(t, server.buildRelayEnd(utils.WithUniqueIdentifier(context.Background(), 1), relayEndInput{result: carried, start: time.Now()}))
			if on {
				require.Equal(t, map[string]any{"lookup": "hit"}, event["cache"])
			} else {
				require.NotContains(t, event, "cache")
			}
		})
	}
}

func TestRelayEndCacheOf(t *testing.T) {
	cases := []struct {
		name   string
		result *common.RelayResult
		want   *relayEndCache
	}{
		{"no result", nil, nil},
		{"a result the cache step left nothing on", &common.RelayResult{CacheLookup: common.CacheLookupReport{PrimaryOutcome: common.CacheOutcomeOff, SecondaryOutcome: common.CacheOutcomeOff}}, nil},
		{
			"a hit", &common.RelayResult{CacheLookup: common.CacheLookupReport{PrimaryResult: common.CacheLookupHit, KeyKind: common.CacheKeyLatest, KeyFingerprint: 0xff, HasKey: true}},
			&relayEndCache{lookup: common.CacheLookupHit, key: "00000000000000ff", keyKind: common.CacheKeyLatest},
		},
		{"a miss beside another request, then written", &common.RelayResult{
			CacheLookup: common.CacheLookupReport{PrimaryResult: common.CacheLookupNotFound, KeyKind: common.CacheKeyFinalBlock, KeyFingerprint: 1, HasKey: true, InFlight: true},
			CacheWrite:  common.CacheWriteDecision{Store: common.CacheStoreFinalized},
		}, &relayEndCache{lookup: common.CacheLookupNotFound, key: "0000000000000001", keyKind: common.CacheKeyFinalBlock, inFlight: true, write: common.CacheStoreFinalized}},
		{"a bypass, then not written", &common.RelayResult{
			CacheLookup: common.CacheLookupReport{Bypass: common.CacheBypassStateful},
			CacheWrite:  common.CacheWriteDecision{Skip: common.CacheWriteSkipStateful},
		}, &relayEndCache{lookup: relayEndCacheBypassed, bypass: common.CacheBypassStateful, write: relayEndCacheWriteSkipped, writeSkip: common.CacheWriteSkipStateful}},
		{
			"a write decision with no lookup recorded", &common.RelayResult{CacheWrite: common.CacheWriteDecision{Store: common.CacheStoreNonFinalized}},
			&relayEndCache{lookup: relayEndCacheNoLookup, write: common.CacheStoreNonFinalized},
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, relayEndCacheOf(tc.result))
		})
	}
}
