package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-4448 end to end: a read through the real JSON-RPC parser (the BTC spec), sender, relay state
// machine, policy and session manager, with three providers that answer as bitcoind does. bitcoind
// answers a JSON-RPC 1.0 request's error with HTTP 500 and the error in the body. Its transaction and
// block not-found (-5) follow the not-found rule: one more provider is asked, then the node's reply
// is the answer and the request is a success.

// upstreamReply is one upstream answer: an HTTP status and a body.
type upstreamReply struct {
	status int
	body   string
}

const (
	bitcoindTxNotFound        = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"rf"}`
	bitcoindNotInMempool      = `{"result":null,"error":{"code":-5,"message":"Transaction not in mempool"},"id":"rf"}`
	bitcoindBlockNotFound     = `{"result":null,"error":{"code":-5,"message":"Block not found"},"id":"rf"}`
	bitcoindBlockHashNotFound = `{"result":null,"error":{"code":-5,"message":"Block hash not found"},"id":"rf"}`
	bitcoindNoTxIndex         = `{"result":null,"error":{"code":-5,"message":"No such mempool transaction. Use -txindex or provide a block hash to enable blockchain transaction queries. Use gettransaction for wallet transactions."},"id":"rf"}`
	bitcoindUnknownFilterType = `{"result":null,"error":{"code":-5,"message":"Unknown filtertype"},"id":"rf"}`
	bitcoindHeightOutOfRange  = `{"result":null,"error":{"code":-8,"message":"Block height out of range"},"id":"rf"}`
	bitcoindInvalidParameter  = `{"result":null,"error":{"code":-8,"message":"Invalid parameter, vout cannot be negative"},"id":"rf"}`
	zebraMinus8BlockNotFound  = `{"result":null,"error":{"code":-8,"message":"Block not found"},"id":"rf"}`
	// A JSON-RPC 2.0 request gets its error inside a 200 from bitcoind 28 and later.
	bitcoindTxNotFoundV2 = `{"jsonrpc":"2.0","error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"rf"}`
	bitcoindRawTx        = `{"result":"0200000001aa","error":null,"id":"rf"}`

	bitcoindGetRawTransaction   = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
	bitcoindGetRawTxInBlock     = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b",false,"000000000000000000000000000000000000000000000000000000000000beef"]}`
	bitcoindGetMempoolEntry     = `{"jsonrpc":"1.0","id":"rf","method":"getmempoolentry","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`
	bitcoindGetBlock            = `{"jsonrpc":"1.0","id":"rf","method":"getblock","params":["000000000000000000000000000000000000000000000000000000000000beef"]}`
	bitcoindGetBlockHashNegated = `{"jsonrpc":"1.0","id":"rf","method":"getblockhash","params":[-1]}`
	bitcoindGetRawTransactionV2 = `{"jsonrpc":"2.0","id":"rf","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]}`

	// A read whose output address carries the words of -5's transaction not-found, and the -5
	// bitcoind answers it with, which quotes the address after its own words (bitcoind v32.1
	// src/rpc/rawtransaction_util.cpp:135).
	bitcoindCreateRawTxToTheWords = `{"jsonrpc":"1.0","id":"rf","method":"createrawtransaction","params":[[],{"No such mempool or blockchain transaction":0.1}]}`
	bitcoindQuotesTheAddress      = `{"result":null,"error":{"code":-5,"message":"Invalid Bitcoin address: No such mempool or blockchain transaction"},"id":"rf"}`
)

// threeProviderRouter serves chainID over JSON-RPC from three providers in one tier, and returns the
// router, the requests the providers got between them, and their endpoints. answer picks each reply
// by the request's number among all the providers' requests, from 1, so the count is the router's
// whichever provider it picks first.
func threeProviderRouter(t *testing.T, chainID string, optimizer routersession.ProviderOptimizer, answer func(request int64) upstreamReply) (*RPCSmartRouterServer, *atomic.Int64, []*routersession.Endpoint) {
	t.Helper()
	return threeProviderRouterOn(t, chainID, spectypes.APIInterfaceJsonRPC, optimizer, answer)
}

// threeProviderRouterOn is threeProviderRouter for a chain's listener on apiInterface.
func threeProviderRouterOn(t *testing.T, chainID, apiInterface string, optimizer routersession.ProviderOptimizer, answer func(request int64) upstreamReply) (*RPCSmartRouterServer, *atomic.Int64, []*routersession.Endpoint) {
	t.Helper()
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, chainID, apiInterface, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)

	rpcEndpoint := &routersession.RPCEndpoint{ChainID: chainID, ApiInterface: apiInterface}
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	hits := &atomic.Int64{}
	providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	endpoints := make([]*routersession.Endpoint, 0, 3)
	for i := range 3 {
		upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			reply := answer(hits.Add(1))
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.status)
			_, _ = w.Write([]byte(reply.body))
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoint := &routersession.Endpoint{NetworkAddress: upstream.URL, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{connection}}
		provider := routersession.NewConsumerSessionWithProvider("node-"+string(rune('a'+i)), []*routersession.Endpoint{endpoint}, 100000, 1, 1)
		provider.StaticProvider = true
		providers[uint64(i)] = provider
		endpoints = append(endpoints, endpoint)
	}
	require.NoError(t, csm.UpdateAllProviders(1, providers, nil))

	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	return &RPCSmartRouterServer{
		listenEndpoint:             rpcEndpoint,
		chainParser:                chainParser,
		consistencyConfig:          relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:             csm,
		rpcSmartRouterLogs:         logs,
		smartRouterEndpointMetrics: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{}),
	}, hits, endpoints
}

// attemptCounts reads how many of the router's attempts on chainID have counted as served and as
// failed (smartrouter_requests_success_total, smartrouter_requests_failed_total). The registry is
// process-wide, so a test compares two readings.
func attemptCounts(t *testing.T, chainID string) (served, failed float64) {
	t.Helper()
	return gatherCounter(t, "smartrouter_requests_success_total", map[string]string{"spec": chainID}),
		gatherCounter(t, "smartrouter_requests_failed_total", map[string]string{"spec": chainID})
}

// sendThroughRouter sends body as the chain's listener does, and returns the result, the request's
// analytics (Success is the request-level outcome) and the error.
func sendThroughRouter(t *testing.T, server *RPCSmartRouterServer, chainID, body string) (*common.RelayResult, *metrics.RelayMetrics, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), 1), 10*time.Second)
	defer cancel()
	analytics := metrics.NewRelayAnalytics(relayEndNoCustomerID, chainID, server.listenEndpoint.ApiInterface)
	connectionType := http.MethodPost
	if server.listenEndpoint.ApiInterface == spectypes.APIInterfaceTendermintRPC {
		connectionType = "" // the Tendermint RPC listener's JSON-RPC requests have none
	}
	result, err := server.SendRelay(ctx, "", body, connectionType, relayEndNoCustomerID, "", analytics, nil)
	return result, analytics, err
}

// requireNoProviderBlamed checks that no endpoint took a strike and no provider an availability
// failure, the sample a session released as a failure gives the optimizer.
func requireNoProviderBlamed(t *testing.T, spy *scoringSpyOptimizer, endpoints []*routersession.Endpoint) {
	t.Helper()
	for _, endpoint := range endpoints {
		require.Zero(t, endpoint.ConnectionRefusals, "no endpoint takes a strike")
		require.True(t, endpoint.IsEnabled())
	}
	time.Sleep(100 * time.Millisecond) // failure samples reach the optimizer asynchronously
	require.Zero(t, spy.failures.Load(), "no provider gets an availability failure")
}

func newScoringSpy(chainID string) *scoringSpyOptimizer {
	return &scoringSpyOptimizer{
		ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID),
	}
}

// Every provider says the transaction or block is not there. One more provider is asked after the
// first, not a third, and the client gets the node's not-found as it came, as a success: each
// attempt counts as an answer, and nothing is held against any provider. Before, the read went to
// every provider, each attempt counted as failed, and the relay ended as a failure.
func TestBitcoindNotFound_AskedOfOneMoreProviderThenAnswered(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		request string
		reply   upstreamReply
	}{
		{"transaction not found inside a 500", bitcoindGetRawTransaction, upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound}},
		{"transaction not in the mempool inside a 500", bitcoindGetMempoolEntry, upstreamReply{http.StatusInternalServerError, bitcoindNotInMempool}},
		{"block not found inside a 500", bitcoindGetBlock, upstreamReply{http.StatusInternalServerError, bitcoindBlockNotFound}},
		{"block hash not found inside a 500", bitcoindGetRawTxInBlock, upstreamReply{http.StatusInternalServerError, bitcoindBlockHashNotFound}},
		{"transaction not found inside a 200, to a JSON-RPC 2.0 request", bitcoindGetRawTransactionV2, upstreamReply{http.StatusOK, bitcoindTxNotFoundV2}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1) // one strike would disable an endpoint
			spy := newScoringSpy("BTC")
			server, hits, endpoints := threeProviderRouter(t, "BTC", spy, func(int64) upstreamReply { return tc.reply })
			servedBefore, failedBefore := attemptCounts(t, "BTC")

			result, analytics, err := sendThroughRouter(t, server, "BTC", tc.request)

			require.Equal(t, int64(2), hits.Load(), "one more provider is asked, not a third")
			require.NoError(t, err, "the not-found is the answer, not a failed relay")
			require.True(t, analytics.Success, "the request counts as a success")
			require.NotNil(t, result)
			require.Nil(t, result.GetClientFacing())
			require.Equal(t, tc.reply.status, result.StatusCode, "the client gets the node's status")
			require.JSONEq(t, tc.reply.body, string(result.GetReply().GetData()), "and its body")
			served, failed := attemptCounts(t, "BTC")
			require.Equal(t, float64(2), served-servedBefore, "each attempt counts as an answer")
			require.Zero(t, failed-failedBefore, "no attempt counts as failed")
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// The first provider says not found and the one more provider has it: the client gets the answer.
func TestBitcoindNotFound_TheOneMoreProviderHasIt(t *testing.T) {
	rand.InitRandomSeed()
	benchAfter(t, 1)
	spy := newScoringSpy("BTC")
	server, hits, endpoints := threeProviderRouter(t, "BTC", spy, func(request int64) upstreamReply {
		if request == 1 {
			return upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound} // not there yet on the first node asked
		}
		return upstreamReply{http.StatusOK, bitcoindRawTx}
	})
	servedBefore, failedBefore := attemptCounts(t, "BTC")

	result, analytics, err := sendThroughRouter(t, server, "BTC", bitcoindGetRawTransaction)

	require.Equal(t, int64(2), hits.Load())
	require.NoError(t, err)
	require.True(t, analytics.Success)
	require.NotNil(t, result)
	require.JSONEq(t, bitcoindRawTx, string(result.GetReply().GetData()), "the one more provider's answer reaches the client")
	served, failed := attemptCounts(t, "BTC")
	require.Equal(t, float64(2), served-servedBefore, "the not-found counts as an answer too")
	require.Zero(t, failed-failedBefore)
	requireNoProviderBlamed(t, spy, endpoints)
}

// The one more provider is silent. Once it has been out a whole attempt window (1 s for
// getrawtransaction), the ticker sends one hedge in its place, and the request no longer waits for
// it: the client gets the third provider's answer, or, when that one says not found too, the first
// not-found. Before, the read waited out its whole budget (30 s) and then gave the first not-found.
func TestBitcoindNotFound_ASilentOneMoreProviderIsReplacedAfterAWindow(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name  string
		third upstreamReply
	}{
		{"the third has the transaction", upstreamReply{http.StatusOK, bitcoindRawTx}},
		{"the third says not found too", upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := newScoringSpy("BTC")
			silent := make(chan struct{})
			server, hits, endpoints := threeProviderRouter(t, "BTC", spy, func(request int64) upstreamReply {
				switch request {
				case 1:
					return upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound}
				case 2:
					<-silent // the one more provider never answers
					return upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound}
				}
				return tc.third
			})
			t.Cleanup(func() { close(silent) }) // before the upstreams close, which waits for it

			start := time.Now()
			result, analytics, err := sendThroughRouter(t, server, "BTC", bitcoindGetRawTransaction)
			elapsed := time.Since(start)

			// The ticker fires each window from the start, so the hedge goes out at the first tick at
			// which the silent provider has been out a whole window: within two windows of its dispatch.
			require.Less(t, elapsed, 4*time.Second, "one hedge after a window of silence, not the whole budget")
			require.Equal(t, int64(3), hits.Load(), "the silent provider is replaced by one more")
			require.NoError(t, err)
			require.True(t, analytics.Success)
			require.NotNil(t, result)
			require.Equal(t, tc.third.status, result.StatusCode)
			require.JSONEq(t, tc.third.body, string(result.GetReply().GetData()))
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// The node's not-found reaches the client through the success path, so it is redacted there as a
// node's error inside a 200 is: a node that quotes the url it was called on must not hand the key
// in it to the caller.
func TestBitcoindNotFound_TheAnswerIsRedacted(t *testing.T) {
	rand.InitRandomSeed()
	const quotesItsURL = `{"result":null,"error":{"code":-5,"message":"No such mempool or blockchain transaction. Ask https://btc-node.example/v2/sekrit-key-42 for wallet transactions."},"id":"rf"}`
	server, hits, _ := threeProviderRouter(t, "BTC", newScoringSpy("BTC"), func(int64) upstreamReply {
		return upstreamReply{http.StatusInternalServerError, quotesItsURL}
	})

	result, analytics, err := sendThroughRouter(t, server, "BTC", bitcoindGetRawTransaction)

	require.Equal(t, int64(2), hits.Load(), "setup: the not-found rule applies")
	require.NoError(t, err)
	require.True(t, analytics.Success)
	body := string(result.GetReply().GetData())
	require.NotContains(t, body, "sekrit-key-42", "the key the node quoted is withheld")
	require.Contains(t, body, "https://btc-node.example/[redacted]")
}

// A write is a stateful broadcast with its own rules: its not-found inside a 500 is not handed over
// as the node's answer, and the relay still fails with the node's reply forwarded. The not-found is
// bitcoind's own -5 (CHAIN_TX_NOT_FOUND, the chain family's row), which says the node did not take
// the transaction: on every copy no copy may have run, so the write states no outcome (MAG-5232).
func TestBitcoindNotFound_AWriteIsNotAnsweredWithIt(t *testing.T) {
	rand.InitRandomSeed()
	const sendRawTransaction = `{"jsonrpc":"1.0","id":"rf","method":"sendrawtransaction","params":["0200000001aa"]}`
	server, hits, _ := threeProviderRouter(t, "BTC", newScoringSpy("BTC"), func(int64) upstreamReply {
		return upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound}
	})

	result, analytics, err := sendThroughRouter(t, server, "BTC", sendRawTransaction)

	require.Equal(t, int64(3), hits.Load(), "setup: the write goes to every provider at once")
	require.Error(t, err, "a write's not-found is not the answer")
	require.False(t, analytics.Success)
	require.NotNil(t, result.GetClientFacing(), "the client gets the node's reply as a failed relay")
	require.Equal(t, http.StatusInternalServerError, result.GetClientFacing().UpstreamStatus)
}

// Every other -5 and -8 reply keeps #748's handling: asked of every provider up to the error limit,
// nothing held against any, and the relay ends as a failure with the node's reply forwarded. That
// includes the -8 height past the tip, which is the behind row and not a not-found, and a -5 that
// quotes the request's not-found words after its own (MAG-6412). Each attempt counts as served, as
// the same reply inside a 200 does (MAG-5674).
func TestBitcoindOtherMinus5AndMinus8_StillAskEveryProvider(t *testing.T) {
	rand.InitRandomSeed()
	for _, tc := range []struct {
		name    string
		request string
		body    string
	}{
		{"-5 no transaction index", bitcoindGetRawTransaction, bitcoindNoTxIndex},
		{"-5 a key or descriptor", bitcoindGetRawTransaction, bitcoindUnknownFilterType},
		{"-8 height past the tip", bitcoindGetBlockHashNegated, bitcoindHeightOutOfRange},
		{"-8 a parameter", bitcoindGetRawTransaction, bitcoindInvalidParameter},
		{"-8 block not found (Zebra)", bitcoindGetBlock, zebraMinus8BlockNotFound},
		{"-5 an output address quoting the not-found words", bitcoindCreateRawTxToTheWords, bitcoindQuotesTheAddress},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 1)
			spy := newScoringSpy("BTC")
			server, hits, endpoints := threeProviderRouter(t, "BTC", spy, func(int64) upstreamReply {
				return upstreamReply{http.StatusInternalServerError, tc.body}
			})
			servedBefore, failedBefore := attemptCounts(t, "BTC")

			result, analytics, err := sendThroughRouter(t, server, "BTC", tc.request)

			require.Equal(t, int64(3), hits.Load(), "every provider is asked")
			require.Error(t, err)
			require.False(t, analytics.Success)
			require.NotNil(t, result.GetClientFacing(), "the client gets the node's reply")
			require.Equal(t, http.StatusInternalServerError, result.GetClientFacing().UpstreamStatus)
			require.JSONEq(t, tc.body, string(result.GetClientFacing().UpstreamBody))
			served, failed := attemptCounts(t, "BTC")
			require.Equal(t, float64(3), served-servedBefore, "each attempt counts as served")
			require.Zero(t, failed-failedBefore, "no attempt counts as failed")
			requireNoProviderBlamed(t, spy, endpoints)
		})
	}
}

// Other chains keep asking every provider about a not-found, inside a 200 or a 5xx.
func TestNotFoundOnAnotherChain_StillAsksEveryProvider(t *testing.T) {
	rand.InitRandomSeed()
	const getBalance = `{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"],"id":1}`
	for _, tc := range []struct {
		name  string
		reply upstreamReply
	}{
		{"inside a 200", upstreamReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"block not found"}}`}},
		{"inside a 503", upstreamReply{http.StatusServiceUnavailable, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"block not found"}}`}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			spy := newScoringSpy("ETH1")
			server, hits, _ := threeProviderRouter(t, "ETH1", spy, func(int64) upstreamReply { return tc.reply })

			_, _, _ = sendThroughRouter(t, server, "ETH1", getBalance)

			require.Equal(t, int64(3), hits.Load(), "every provider is asked")
		})
	}
}
