package rpcsmartrouter

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5061 item 3 (rulebook R-O): a JSON-RPC batch where one element failed and another answered is
// served as the node sent it, with no batch retry, as before. It now carries
// router-identified-node-error and is never written to the cache. Before, a success masked its
// siblings, so the batch went out unflagged and was cached, and the next caller got the failed
// element from the cache.

const batchFailedElementTip = int64(20000000)

// threeBalances asks for three balances at a block below the tip, so the batch is one the cache keeps.
func threeBalances() string {
	elem := func(id int) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"eth_getBalance","params":["0x%040x","0x%x"]}`, id, id, batchFailedElementTip-10)
	}
	return "[" + elem(1) + "," + elem(2) + "," + elem(3) + "]"
}

const (
	answeredElement = `{"jsonrpc":"2.0","id":%d,"result":"0x%x"}`
	// A provider fault (C5): the node's own internal error on one element.
	internalErrorElement = `{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}`
)

// startETHBatchRouter serves an ETH1 JSON-RPC listener over the given upstreams through the real
// parser, session manager, state machine, sender and cache write, writing into cache. It returns the
// listener's address.
func startETHBatchRouter(t *testing.T, ctx context.Context, upstreams []string, cache performance.CacheBackend, configure ...func(*RPCSmartRouterServer)) string {
	t.Helper()
	return startBatchRouter(t, ctx, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), upstreams, cache, configure...)
}

// startBatchRouter is startETHBatchRouter on any chain and RPC interface, with parser as the chain's
// parser. The router's tip is batchFailedElementTip.
func startBatchRouter(t *testing.T, ctx context.Context, chainID, apiInterface string, parser chainlib.ChainParser, upstreams []string, cache performance.CacheBackend, configure ...func(*RPCSmartRouterServer)) string {
	t.Helper()
	providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i, url := range upstreams {
		conn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: url}, 5, apiInterface)
		require.NoError(t, err)
		t.Cleanup(func() { conn.Close() })
		endpoint := &routersession.Endpoint{NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn}}
		provider := routersession.NewConsumerSessionWithProvider(fmt.Sprintf("node-%d", i), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		providers[uint64(i)] = provider
	}
	sessionManager, rpcEndpoint := createTestSessionManager(chainID, apiInterface)
	rpcEndpoint.NetworkAddress = "127.0.0.1:0"
	require.NoError(t, sessionManager.UpdateAllProviders(1, providers, nil))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	withTip := chainstate.New(chainID, chainstate.DefaultConfig(12*time.Second))
	withTip.SetLatestBlock(batchFailedElementTip)
	server := &RPCSmartRouterServer{
		chainParser: parser, sessionManager: sessionManager, listenEndpoint: rpcEndpoint,
		rpcSmartRouterLogs:         logs,
		consistencyConfig:          relaycore.DefaultConsistencyValidationConfig(),
		cache:                      cache,
		chainState:                 withTip,
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}
	for _, apply := range configure {
		apply(server)
	}
	listener, err := chainlib.NewChainListener(ctx, rpcEndpoint, server, nil, logs, parser, nil, NewNoOpWSSubscriptionManager(chainID, apiInterface))
	require.NoError(t, err)
	listenerDone := make(chan struct{})
	go func() {
		defer close(listenerDone)
		listener.Serve(ctx, common.ConsumerCmdFlags{})
	}()
	t.Cleanup(func() {
		shutdownCtx, shutdownCancel := context.WithTimeout(context.Background(), time.Second)
		defer shutdownCancel()
		assert.NoError(t, listener.Shutdown(shutdownCtx))
		select {
		case <-listenerDone:
		case <-shutdownCtx.Done():
			t.Error(apiInterface + " listener did not stop")
		}
	})
	require.Eventually(t, func() bool { return listener.GetListeningAddress() != "" }, time.Second, time.Millisecond)
	return listener.GetListeningAddress()
}

// withBatchNodeErrorOnAny sets --batch-node-error-on-any to onAny for the rest of t. False is main's
// default; ticket 5248 (#956) makes true the default (Part I R-O, Part IV T18). Called before the
// router starts, its restore runs after the router's own cleanup.
func withBatchNodeErrorOnAny(t *testing.T, onAny bool) {
	t.Helper()
	saved := rpcInterfaceMessages.BatchNodeErrorOnAny
	rpcInterfaceMessages.BatchNodeErrorOnAny = onAny
	t.Cleanup(func() { rpcInterfaceMessages.BatchNodeErrorOnAny = saved })
}

func TestJSONRPCListener_ABatchWithAFailedElementIsFlaggedAndNotCached(t *testing.T) {
	rand.InitRandomSeed()
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	clean := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	for _, tc := range []struct {
		name        string
		onAny       bool // --batch-node-error-on-any
		reply       string
		wantFlag    bool
		wantWritten bool
	}{
		{"one C5 element beside two answers", false, mixed, true, false},
		{"every element answers", false, clean, false, true},
		// Ticket 5248's default (#956): the batch is a node error, so IsNodeError carries the header
		// and the skip.
		{"one C5 element beside two answers, on any", true, mixed, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withBatchNodeErrorOnAny(t, tc.onAny)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var calls atomic.Int32
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					calls.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.reply))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			backend := &recordingCacheBackend{}
			address := startETHBatchRouter(t, ctx, []string{upstream(), upstream()}, backend)

			response, body := postToRouter(t, ctx, address, threeBalances())
			require.Equal(t, http.StatusOK, response.StatusCode, string(body))
			require.JSONEq(t, tc.reply, string(body), "served as the node sent it")
			if tc.wantFlag {
				require.Equal(t, "true", response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			} else {
				require.Empty(t, response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			}
			require.Equal(t, int32(1), calls.Load(), "the batch is not sent again, flagged or not")

			if tc.wantWritten {
				require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 20*time.Millisecond,
					"a clean batch is written, so the harness reaches the cache")
				return
			}
			require.Never(t, func() bool { return len(backend.recorded()) > 0 }, capTestNoWriteWindow, 20*time.Millisecond,
				"a batch with a failed element must not reach the cache")
		})
	}
}

// The Tendermint RPC listener reads a batch the same way, element by element: a node's error beside an
// answer is a failed element, so the batch is served as the node sent it, once, with the node-error
// header, and is not written to the cache. An abci_query application error (result.response.code not
// 0) is the application's answer, as one abci_query is (Part I's Tendermint RPC line; Part IV Appendix
// F row F2; answerFailedABCIQuery): beside an answer, or beside another such error, the batch is served
// without the header, and it is never written to the cache either, since the application's state
// moves. Both hold under either value of --batch-node-error-on-any. A clean batch is written, so the
// harness reaches the cache.
func TestTendermintRPCListener_ABatchWithAFailedElementIsFlaggedAndNotCached(t *testing.T) {
	rand.InitRandomSeed()
	height := batchFailedElementTip - 10
	query := func(id int) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"method":"abci_query","params":{"path":"/store/bank/key","data":"0%d","height":"%d","prove":false}}`, id, id, height)
	}
	request := "[" + query(1) + "," + query(2) + "]"
	answered := func(id int) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{"response":{"code":0,"value":"AQ==","height":"%d"}}}`, id, height)
	}
	appError := func(id int) string {
		return fmt.Sprintf(`{"jsonrpc":"2.0","id":%d,"result":{"response":{"code":22,"log":"account not found","height":"%d"}}}`, id, height)
	}
	parser := func(t *testing.T) chainlib.ChainParser {
		t.Helper()
		parser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(context.Background(), "COSMOSHUB", spectypes.APIInterfaceTendermintRPC,
			http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
		require.NoError(t, err)
		if closeServer != nil {
			t.Cleanup(closeServer)
		}
		return parser
	}
	type tendermintCase struct {
		name        string
		onAny       bool // --batch-node-error-on-any
		reply       string
		wantFlag    bool
		wantWritten bool
	}
	var cases []tendermintCase
	for _, onAny := range []bool{false, true} {
		cases = append(cases,
			tendermintCase{"a node's error beside an answer", onAny, "[" + answered(1) + "," + internalErrorElement + "]", true, false},
			tendermintCase{"an application error beside an answer", onAny, "[" + answered(1) + "," + appError(2) + "]", false, false},
			tendermintCase{"every element an application error", onAny, "[" + appError(1) + "," + appError(2) + "]", false, false},
			tendermintCase{"every element answers", onAny, "[" + answered(1) + "," + answered(2) + "]", false, true},
		)
	}
	for _, tc := range cases {
		t.Run(fmt.Sprintf("%s/batch-node-error-on-any=%v", tc.name, tc.onAny), func(t *testing.T) {
			withBatchNodeErrorOnAny(t, tc.onAny)
			ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
			defer cancel()
			var calls atomic.Int32
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					calls.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.reply))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			backend := &recordingCacheBackend{}
			address := startBatchRouter(t, ctx, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, parser(t), []string{upstream(), upstream()}, backend)

			response, body := postToRouter(t, ctx, address, request)
			require.Equal(t, http.StatusOK, response.StatusCode, string(body))
			require.JSONEq(t, tc.reply, string(body), "served as the node sent it")
			if tc.wantFlag {
				require.Equal(t, "true", response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			} else {
				require.Empty(t, response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			}
			require.Equal(t, int32(1), calls.Load(), "the batch is not sent again, flagged or not")

			if tc.wantWritten {
				require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 20*time.Millisecond,
					"a clean batch is written, so the harness reaches the cache")
				return
			}
			require.Never(t, func() bool { return len(backend.recorded()) > 0 }, capTestNoWriteWindow, 20*time.Millisecond,
				"a batch with a failed element, or an application's error, must not reach the cache")
		})
	}
}

// storedBatchCache is a cache tier that already holds a batch reply under every key, as a router from
// before MAG-5061 wrote a mixed batch: no node-error label, since the batch was not a node error. It
// serves as the primary (CacheBackend) or the secondary (CacheReader), counts the lookups and records
// every write, so a primary-tier test sees what the router wrote back into it.
type storedBatchCache struct {
	recordingCacheBackend
	gets atomic.Int32
	data string
}

// GetEntry returns a fresh entry on every call, because the lookup rewrites the reply it gets.
func (c *storedBatchCache) GetEntry(context.Context, *pairingtypes.RelayCacheGet) (*pairingtypes.CacheRelayReply, error) {
	c.gets.Add(1)
	return &pairingtypes.CacheRelayReply{Reply: &pairingtypes.RelayReply{Data: []byte(c.data)}, StatusCode: http.StatusOK}, nil
}

// The read half of MAG-5061 item 3 (Part I R-O: "cached only if every element is a non-null C1"). This
// router never writes a batch with a failed element, but a tier can still hold one: written by a router
// from before the rule, or by another zone's writer. Such an entry is passed over as a miss on either
// tier, so the request reaches a node; served, it would go out without the node-error header and, from
// the secondary, be backfilled into the primary. The node's own answer is then written as any answer
// is: a clean one replaces the passed-over entry, and one with a failed element is not written either.
// A clean stored batch is still served from the cache, which shows the harness reaches the read.
func TestJSONRPCListener_ACachedBatchWithAFailedElementIsNotServed(t *testing.T) {
	rand.InitRandomSeed()
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	clean := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	fresh := "[" + fmt.Sprintf(answeredElement, 1, 8) + "," + fmt.Sprintf(answeredElement, 2, 9) + "," + fmt.Sprintf(answeredElement, 3, 10) + "]"
	freshMixed := "[" + fmt.Sprintf(answeredElement, 1, 8) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 10) + "]"
	allFailed := `[{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}},` + internalErrorElement + `,{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"internal error"}}]`
	for _, tier := range []string{common.CacheTierPrimary, common.CacheTierSecondary} {
		for _, tc := range []struct {
			name       string
			stored     string
			node       string
			wantServed bool
		}{
			{"a stored batch with a failed element", mixed, fresh, false},
			{"a stored batch with a failed element, and the node's answer has one too", mixed, freshMixed, false},
			// Every element failed: R-O caches a batch only when every element is a C1, and this
			// router never writes one; it is passed over like a mixed one.
			{"a stored batch where every element failed", allFailed, fresh, false},
			// Part I R-O: a reply with fewer elements than the request is C5, never a cached answer.
			{"a stored batch with fewer elements than the request", "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "]", fresh, false},
			{"a stored clean batch", clean, fresh, true},
		} {
			for _, onAny := range []bool{false, true} {
				if onAny && tc.node != fresh {
					continue // a node's batch with a failed element is a node error then, and may be asked again
				}
				t.Run(fmt.Sprintf("%s/%s/batch-node-error-on-any=%v", tier, tc.name, onAny), func(t *testing.T) {
					withBatchNodeErrorOnAny(t, onAny)
					ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
					defer cancel()
					var calls atomic.Int32
					upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
						_, _ = io.Copy(io.Discard, r.Body)
						calls.Add(1)
						w.Header().Set("Content-Type", "application/json")
						w.WriteHeader(http.StatusOK)
						_, _ = w.Write([]byte(tc.node))
					}))
					t.Cleanup(upstream.Close)

					stored := &storedBatchCache{data: tc.stored}
					// written is the router's primary: the stored tier itself, or a recorder in front of the
					// stored secondary, where a backfill of the secondary's entry would show.
					var address string
					var written func() []*pairingtypes.RelayCacheSet
					if tier == common.CacheTierPrimary {
						address = startETHBatchRouter(t, ctx, []string{upstream.URL}, stored)
						written = stored.recorded
					} else {
						primary := &recordingCacheBackend{}
						address = startETHBatchRouter(t, ctx, []string{upstream.URL}, primary, func(server *RPCSmartRouterServer) {
							server.secondaryCache = stored
							server.secondaryCacheTimeout = time.Second
						})
						written = primary.recorded
					}

					response, body := postToRouter(t, ctx, address, threeBalances())
					require.Equal(t, http.StatusOK, response.StatusCode, string(body))
					require.Equal(t, int32(1), stored.gets.Load(), "the tier is asked")
					if tc.wantServed {
						require.JSONEq(t, tc.stored, string(body), "the stored batch is served from the cache")
						require.Equal(t, int32(0), calls.Load())
						require.Empty(t, response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
						return
					}
					require.Equal(t, int32(1), calls.Load(), "the entry is passed over and a node is asked")
					require.JSONEq(t, tc.node, string(body), "the node's answer is served, not the stored failed element")
					holdsAFailedElement := func() bool {
						for _, set := range written() {
							if set.Response == nil || strings.Contains(string(set.Response.Data), "internal error") {
								return true
							}
						}
						return false
					}
					if tc.node == fresh {
						require.Empty(t, response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
						require.Eventually(t, func() bool {
							sets := written()
							return len(sets) == 1 && sets[0].Response != nil && string(sets[0].Response.Data) == fresh
						}, 3*time.Second, 20*time.Millisecond, "the node's clean answer is written to the primary, so the harness reaches the write")
						require.False(t, holdsAFailedElement(), "the stored batch is never written back into the primary")
						return
					}
					require.Equal(t, "true", response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
					require.Never(t, holdsAFailedElement, capTestNoWriteWindow, 20*time.Millisecond,
						"neither the stored batch nor the node's batch with a failed element is written to the primary")
				})
			}
		}
	}
}

// A batch entry is read once on lookup (readCachedEntry): a clean batch is served, and
// classifyCachedEntry does not walk its elements a second time; a zero read still reads the bytes. A
// batch with a failed element is passed over whatever --batch-node-error-on-any says, and the primary
// tier's pass-over log reads the lookup's own reason.
func TestCachedEntryRead_ABatchIsReadOnceOnLookup(t *testing.T) {
	msg := ethProtocolMessage(t, ethJsonRPCParser(t), threeBalances(), batchFailedElementTip)
	clean := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	cacheReply := &pairingtypes.CacheRelayReply{Reply: &pairingtypes.RelayReply{Data: []byte(clean)}, StatusCode: http.StatusOK}

	read := readCachedEntry(msg, spectypes.APIInterfaceJsonRPC, []byte(clean), http.StatusOK)
	require.Equal(t, cachedEntryRead{batchRead: true}, read, "a clean batch: read, served, no node error")
	for _, onAny := range []bool{false, true} {
		withBatchNodeErrorOnAny(t, onAny)
		read = readCachedEntry(msg, spectypes.APIInterfaceJsonRPC, []byte(mixed), 0)
		require.Equal(t, "a batch element failed", read.passOver, "passed over whatever the flag says")
		require.True(t, read.batchRead)
	}
	withBatchNodeErrorOnAny(t, false)

	counting := &checkCountingProtocolMessage{ProtocolMessage: msg}
	read = readCachedEntry(msg, spectypes.APIInterfaceJsonRPC, []byte(clean), http.StatusOK)
	isNodeError, _ := classifyCachedEntry(context.Background(), counting, metrics.CacheTierPrimary, cacheReply, []byte(clean), read)
	require.False(t, isNodeError)
	require.Zero(t, counting.checks, "the lookup read the batch; it is not walked again")
	isNodeError, _ = classifyCachedEntry(context.Background(), counting, metrics.CacheTierPrimary, cacheReply, []byte(clean), cachedEntryRead{})
	require.False(t, isNodeError)
	require.Equal(t, 1, counting.checks, "with no read carried, the bytes are read here")

	hit, unusable, _, read := primaryLookupVerdict(nil, &pairingtypes.CacheRelayReply{Reply: &pairingtypes.RelayReply{Data: []byte(mixed)}}, spectypes.APIInterfaceJsonRPC, msg)
	require.False(t, hit)
	require.False(t, unusable)
	require.Equal(t, "a batch element failed", read.passOver, "the log line's reason comes from the lookup's read")
}

// checkCountingProtocolMessage counts the CheckResponseError calls made on it.
type checkCountingProtocolMessage struct {
	chainlib.ProtocolMessage
	checks int
}

func (m *checkCountingProtocolMessage) CheckResponseError(data []byte, httpStatusCode int) (bool, string) {
	m.checks++
	return m.ProtocolMessage.CheckResponseError(data, httpStatusCode)
}

// The sender marks a batch with a failed element so the header and the cache skip hold, under either
// value of --batch-node-error-on-any. Off (main's default): a failed element beside an answer is not
// a node error (the answer masks it in the batch check) and HasFailedBatchElement carries it; a batch
// where every element failed is a node error and the flag stays off, since IsNodeError already gives
// the header and the skip. On (ticket 5248's default, #956): any failed element makes the batch a
// node error, so IsNodeError carries both. What the failed element does to its provider is not pinned here: R-0.3
// keeps a C2 element from ever counting against it, and R-O's per-class side effects of the others
// (worst element first) are ticket 5248's (Part IV Appendix C row 29).
func TestDirectRPCRelaySender_ABatchWithAFailedElementIsFlagged(t *testing.T) {
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	allFailed := `[{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}},` + internalErrorElement + `,{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"internal error"}}]`
	for _, tc := range []struct {
		name              string
		onAny             bool // --batch-node-error-on-any
		reply             string
		wantNodeError     bool
		wantFailedElement bool
	}{
		{"one failed element", false, mixed, false, true},
		{"every element failed", false, allFailed, true, false},
		{"every element answers", false, "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "," + fmt.Sprintf(answeredElement, 3, 7) + "]", false, false},
		// Ticket 5248's default (#956): one failed element makes the batch a node error.
		{"one failed element, on any", true, mixed, true, false},
		{"every element failed, on any", true, allFailed, true, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withBatchNodeErrorOnAny(t, tc.onAny)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusOK)
				_, _ = w.Write([]byte(tc.reply))
			}))
			defer upstream.Close()
			ctx := context.Background()
			directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
			require.NoError(t, err)
			t.Cleanup(func() { directConn.Close() })
			sender := &DirectRPCRelaySender{directConnection: directConn, endpointName: "eth-upstream", originalRequestData: []byte(threeBalances())}

			msg := ethProtocolMessage(t, ethJsonRPCParser(t), threeBalances(), batchFailedElementTip)
			result, err := sender.SendDirectRelay(ctx, msg, 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, tc.wantNodeError, result.IsNodeError)
			require.Equal(t, tc.wantFailedElement, result.HasFailedBatchElement, "the flag marks only a batch that is not a node error anyway")
			require.Equal(t, tc.wantNodeError || tc.wantFailedElement, identifiedNodeError(msg, result), "a flagged batch carries the node-error header")
		})
	}
}

// A 429 is not a node error whatever its body says: the upstream refused for rate before any node
// answered, and relayInnerDirect fails the attempt on the status alone (MAG-3030). A batch under it
// with a failed element beside an answer is not flagged either, under either value of
// --batch-node-error-on-any, so the node-error header cannot ride a relay no node answered.
func TestDirectRPCRelaySender_A429BatchWithAFailedElementIsNotFlagged(t *testing.T) {
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	for _, onAny := range []bool{false, true} {
		t.Run(fmt.Sprintf("on any %v", onAny), func(t *testing.T) {
			withBatchNodeErrorOnAny(t, onAny)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(http.StatusTooManyRequests)
				_, _ = w.Write([]byte(mixed))
			}))
			defer upstream.Close()
			ctx := context.Background()
			directConn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
			require.NoError(t, err)
			t.Cleanup(func() { directConn.Close() })
			sender := &DirectRPCRelaySender{directConnection: directConn, endpointName: "eth-upstream", originalRequestData: []byte(threeBalances())}

			msg := ethProtocolMessage(t, ethJsonRPCParser(t), threeBalances(), batchFailedElementTip)
			result, err := sender.SendDirectRelay(ctx, msg, 5*time.Second)
			require.NoError(t, err)
			require.Equal(t, http.StatusTooManyRequests, result.StatusCode)
			require.False(t, result.IsNodeError, "a 429 is not a node error")
			require.False(t, result.HasFailedBatchElement, "nor is a batch under a 429 flagged")
			require.False(t, identifiedNodeError(msg, result), "no node-error header on a relay no node answered")
		})
	}
}

// The cache write reads the flag: the same mixed reply is written without it, as on main, and is not
// with it.
func TestCacheWrite_SkipsABatchWithAFailedElement(t *testing.T) {
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	for _, flagged := range []bool{false, true} {
		t.Run(fmt.Sprintf("flagged=%v", flagged), func(t *testing.T) {
			chainParser := ethJsonRPCParser(t)
			backend := &recordingCacheBackend{}
			rpcss := ethCacheTestServer(chainParser, nil)
			rpcss.cache = backend
			withTip := chainstate.New("ETH1", chainstate.DefaultConfig(12*time.Second))
			withTip.SetLatestBlock(batchFailedElementTip)
			rpcss.chainState = withTip
			msg := ethProtocolMessage(t, chainParser, threeBalances(), batchFailedElementTip)
			rpcss.tryCacheWrite(context.Background(), msg, &common.RelayResult{
				Reply:                 &pairingtypes.RelayReply{Data: []byte(mixed), LatestBlock: batchFailedElementTip},
				StatusCode:            http.StatusOK,
				HasFailedBatchElement: flagged,
			})
			if !flagged {
				require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 20*time.Millisecond,
					"without the flag the mixed batch is written, which is main's gap")
				return
			}
			require.Never(t, func() bool { return len(backend.recorded()) > 0 }, capTestNoWriteWindow, 20*time.Millisecond)
		})
	}
}

// A batch reply whose element count differs from its request's is never written (Part I R-O: "a batch
// reply with fewer or more elements than the request, or foreign ids, is C5"). Only the count is read:
// which element answers which request is ticket 5279's id pairing (#957). The reply with the right
// count is written, so the harness reaches the write.
func TestCacheWrite_SkipsABatchReplyWhoseCountDiffers(t *testing.T) {
	elements := func(n int) string {
		parts := make([]string, n)
		for i := range parts {
			parts[i] = fmt.Sprintf(answeredElement, i+1, i+5)
		}
		return "[" + strings.Join(parts, ",") + "]"
	}
	for _, tc := range []struct {
		name        string
		reply       string
		wantWritten bool
	}{
		{"one element per request", elements(3), true},
		{"fewer elements than requests", elements(2), false},
		{"more elements than requests", elements(4), false},
		{"no element at all", `[]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			chainParser := ethJsonRPCParser(t)
			backend := &recordingCacheBackend{}
			rpcss := ethCacheTestServer(chainParser, nil)
			rpcss.cache = backend
			withTip := chainstate.New("ETH1", chainstate.DefaultConfig(12*time.Second))
			withTip.SetLatestBlock(batchFailedElementTip)
			rpcss.chainState = withTip
			msg := ethProtocolMessage(t, chainParser, threeBalances(), batchFailedElementTip)
			rpcss.tryCacheWrite(context.Background(), msg, &common.RelayResult{
				Reply:      &pairingtypes.RelayReply{Data: []byte(tc.reply), LatestBlock: batchFailedElementTip},
				StatusCode: http.StatusOK,
			})
			if tc.wantWritten {
				require.Eventually(t, func() bool { return len(backend.recorded()) == 1 }, 3*time.Second, 20*time.Millisecond)
				return
			}
			require.Never(t, func() bool { return len(backend.recorded()) > 0 }, capTestNoWriteWindow, 20*time.Millisecond)
		})
	}
}

// uncachedReplyReason holds a batch reply to its request's element count on the walk that reads the
// empty results. A reply it cannot count (truncated, or not an array) is left to the other gates, and
// a request that is no batch is held to the empty-result rule only.
func TestUncachedReplyReason_ABatchReplyIsHeldToItsRequestCount(t *testing.T) {
	msg := ethProtocolMessage(t, ethJsonRPCParser(t), threeBalances(), batchFailedElementTip)
	single := ethProtocolMessage(t, ethJsonRPCParser(t), `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`, batchFailedElementTip)
	two := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "]"
	three := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + fmt.Sprintf(answeredElement, 2, 6) + "," + fmt.Sprintf(answeredElement, 3, 7) + "]"
	for _, tc := range []struct {
		name    string
		message chainlib.ChainMessageForSend
		reply   string
		want    string
	}{
		{"one element per request", msg, three, ""},
		{"fewer elements", msg, two, "the batch reply holds 2 elements for 3 requests"},
		{"no element", msg, `[]`, "the batch reply holds 0 elements for 3 requests"},
		{"an empty result is named first", msg, `[{"jsonrpc":"2.0","id":1,"result":null}]`, "element 1's result is null"},
		{"truncated", msg, `[` + fmt.Sprintf(answeredElement, 1, 5), ""},
		{"not an array", msg, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`, ""},
		{"a request that is no batch", single, two, ""},
		{"no request known", nil, two, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, uncachedReplyReason(tc.message, spectypes.APIInterfaceJsonRPC, []byte(tc.reply)))
		})
	}
}

// identifiedNodeError keeps decision 7 for the flag too: the header goes only on a body that is the
// node's JSON-RPC reply, which a well-formed batch array is.
func TestIdentifiedNodeError_ABatchWithAFailedElement(t *testing.T) {
	msg := ethProtocolMessage(t, ethJsonRPCParser(t), threeBalances(), batchFailedElementTip)
	mixed := "[" + fmt.Sprintf(answeredElement, 1, 5) + "," + internalErrorElement + "]"
	require.True(t, identifiedNodeError(msg, &common.RelayResult{HasFailedBatchElement: true, Reply: &pairingtypes.RelayReply{Data: []byte(mixed)}}))
	require.False(t, identifiedNodeError(msg, &common.RelayResult{HasFailedBatchElement: true, Reply: &pairingtypes.RelayReply{Data: []byte(strings.Repeat("x", 8))}}),
		"a body that is not the node's JSON-RPC reply carries no header")
	require.False(t, identifiedNodeError(msg, &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: []byte(mixed)}}))
}

// On an XRP Ledger chain an element whose result says "status":"error" is a failed element
// (MAG-5049), so a batch read where one account is not found beside one that is carries the header.
func TestJSONRPCListener_AnXRPBatchWithAFailedElementIsFlagged(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name     string
		reply    string
		wantFlag bool
	}{
		{"one account not found", `[{"result":{"account_data":{},"status":"success"}},{"result":{"error":"actNotFound","error_code":19,"status":"error"}}]`, true},
		{"both accounts found", `[{"result":{"account_data":{},"status":"success"}},{"result":{"account_data":{},"status":"success"}}]`, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var calls atomic.Int32
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					_, _ = io.Copy(io.Discard, r.Body)
					calls.Add(1)
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusOK)
					_, _ = w.Write([]byte(tc.reply))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			address := startXRPLRouter(t, ctx, map[string]string{"node-a": upstream(), "node-b": upstream()})
			response, body := postToRouter(t, ctx, address,
				`[{"method":"account_info","params":[{"account":"rHb9CJAWyB4rj91VRWn96DkukG4bwdtyTh"}]},{"method":"account_info","params":[{"account":"rPT1Sjq2YGrBMTttX4GZHjKu9dyfzbpAYe"}]}]`)
			require.Equal(t, http.StatusOK, response.StatusCode, string(body))
			require.JSONEq(t, tc.reply, string(body))
			if tc.wantFlag {
				require.Equal(t, "true", response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			} else {
				require.Empty(t, response.Header.Get(common.IDENTIFIED_NODE_ERROR_HEADER))
			}
			require.Equal(t, int32(1), calls.Load(), "the batch is not sent again")
		})
	}
}
