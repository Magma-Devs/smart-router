package rpcsmartrouter

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// MAG-5248: a JSON-RPC read whose first provider answers in a way the chapter reads, with a peer that
// answers behind it. Each case asserts what the client gets, whether the peer was asked, and whether
// the first provider's endpoint took a strike (the count /debug/endpoint-state shows).
func TestJSONRPCRead_RepliesReadInTheChaptersOrder_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, tc := range []struct {
		name    string
		item    string
		refuser refusalReply
		struck  bool
	}{
		// Item 1: 401, 402, 403 refuse the router whatever the body: asked elsewhere, never blamed.
		{"401 with a node's server error", "1", refusalReply{http.StatusUnauthorized, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"server error"}}`}, false},
		{"402 with a gateway page", "1", refusalReply{http.StatusPaymentRequired, `<html>plan exhausted</html>`}, false},
		{"403 with what looks like an answer", "1", refusalReply{http.StatusForbidden, `{"jsonrpc":"2.0","id":1,"result":"0x1"}`}, false},
		// Items 2 and 3: an error no row reads under a 2xx is unknown: asked elsewhere, never blamed.
		{"an unmatched -32000 under a 200", "2, 3", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"something no row reads"}}`}, false},
		{"an unknown code under a 200", "2, 3", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-31999,"message":"the node says something new"}}`}, false},
		// Item 4: a node's -32700 and -32600 cannot serve here (C3): parsers differ, so another
		// provider may read what this one refuses.
		{"a node's -32700", "4", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32700,"message":"Parse error"}}`}, false},
		{"a node's -32700 under a 400", "4", refusalReply{http.StatusBadRequest, `{"jsonrpc":"2.0","id":1,"error":{"code":-32700,"message":"Parse error"}}`}, false},
		{"a node's -32600", "4", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Invalid Request"}}`}, false},
		{"Alchemy's -32600 for a method it does not serve", "4, vendor rows", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"Unsupported method: eth_getBalance on ETH_MAINNET"}}`}, false},
		// Item 6: bare statuses, by their class.
		{"a bare 400", "6", refusalReply{http.StatusBadRequest, `<html>bad request</html>`}, false},
		{"a bare 404", "6", refusalReply{http.StatusNotFound, `not found`}, false},
		{"a bare 409", "6", refusalReply{http.StatusConflict, `conflict`}, false},
		{"a bare 413", "6", refusalReply{http.StatusRequestEntityTooLarge, `request entity too large`}, false},
		{"a bare 501", "6", refusalReply{http.StatusNotImplemented, `not implemented`}, false},
		{"a bare 408", "6", refusalReply{http.StatusRequestTimeout, `request timeout`}, true},
		{"a bare 505", "6", refusalReply{http.StatusHTTPVersionNotSupported, `<html>version</html>`}, true},
		{"a bare 522", "6, vendor rows", refusalReply{522, `<html>origin timed out</html>`}, true},
		{"an empty 200", "6", refusalReply{http.StatusOK, ``}, true},
		{"a 200 with {}", "6", refusalReply{http.StatusOK, `{}`}, true},
		{"a 200 with neither result nor error", "6", refusalReply{http.StatusOK, `{"jsonrpc":"2.0","id":1}`}, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hits, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, tc.refuser, refusalReply{http.StatusOK, refusalPeerAnswer})
			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr, "item %s", tc.item)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "item %s: the read is answered by the peer", tc.item)
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits), "item %s: the peer is asked", tc.item)
			if tc.struck {
				require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "item %s: a provider fault takes a strike", tc.item)
			} else {
				require.Zero(t, endpoints[0].ConnectionRefusals, "item %s: the provider is not blamed", tc.item)
			}
			require.Zero(t, endpoints[1].ConnectionRefusals, "the peer that answered is never struck")
		})
	}
}

// Item 7: a JSON-RPC url that answers with a redirect is not followed, and the redirect is the node's
// reply (rulebook R-A, MAG-5248 round 2): unknown. The request goes to the peer, the place the redirect
// points to is never asked, and the redirecting url is never struck (R-G: an unknown is not scored).
// When every provider redirects, the client gets a node's redirect as it came, without its Location
// (R-K), not the router's 502.
func TestJSONRPCRead_ARedirectIsNotFollowed_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		var targetHits atomic.Int64
		target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			targetHits.Add(1)
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x99"}`))
		}))
		t.Cleanup(target.Close)
		redirecting := func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, target.URL, status)
		}
		peer := func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(refusalPeerAnswer))
		}
		t.Run(http.StatusText(status)+": the peer answers", func(t *testing.T) {
			hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, redirecting, peer)

			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is answered by the peer")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			require.Zero(t, targetHits.Load(), "the redirect is not followed")
			require.Zero(t, endpoints[0].ConnectionRefusals, "an unknown is never scored")
			require.Zero(t, endpoints[1].ConnectionRefusals)
		})
		t.Run(http.StatusText(status)+": a body that looks like an answer is not served", func(t *testing.T) {
			answerLike := func(w http.ResponseWriter, _ *http.Request) {
				w.Header().Set("Location", target.URL)
				w.Header().Set("Content-Type", "application/json")
				w.WriteHeader(status)
				_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
			}
			hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, answerLike, peer)

			result, sendErr := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NoError(t, sendErr)
			require.JSONEq(t, refusalPeerAnswer, string(result.Reply.Data), "the read is answered by the peer")
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			require.Zero(t, endpoints[0].ConnectionRefusals, "an unknown is never scored")
		})
		t.Run(http.StatusText(status)+": every provider redirects", func(t *testing.T) {
			hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, redirecting, redirecting)

			result, _ := sendRefusalTestRequest(t, ctx, chainParser, server)
			require.NotNil(t, result, "a node's reply, not the router's 502")
			require.NotNil(t, result.Reply)
			require.Equal(t, status, result.StatusCode, "the node's redirect goes back as it came")
			require.True(t, result.IsNodeError)
			for _, md := range result.Reply.Metadata {
				require.NotEqual(t, "Location", http.CanonicalHeaderKey(md.Name), "the place the redirect points to is not passed on")
			}
			require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits))
			require.Zero(t, targetHits.Load(), "the redirect is not followed")
			require.Zero(t, endpoints[0].ConnectionRefusals, "an unknown is never scored")
			require.Zero(t, endpoints[1].ConnectionRefusals)
		})
	}
}

// Item 8: a batch reply whose ids are not the batch's is no answer: a provider fault. A batch is asked
// of one provider by default, so no provider answers it, and the client gets the node's reply as a
// node error (R-A, R-K; Avi 2026-12-15, 956-8). Both replies here carry results only, so the provider
// takes a strike at once; one that carries the node's error object is held as any read's error
// document is.
func TestJSONRPCReadBatch_AReplyForAnotherBatchIsAProviderFault_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`)
	peerAnswer := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`
	for _, mismatched := range []struct {
		reply string
		// underItsIDs is whether the node answers under the ids reply names: one the batch did not send.
		underItsIDs bool
	}{
		{`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`, true},
		{`[{"jsonrpc":"2.0","id":1,"result":"0x10"}]`, false},
	} {
		t.Run(mismatched.reply, func(t *testing.T) {
			_, server, endpoints := newHandlerTestServer(t, chainParser, logs, nodeAnswering(mismatched.reply, mismatched.underItsIDs), nodeAnswering(peerAnswer, false))
			result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
			require.NotNil(t, result)
			require.NotNil(t, result.Reply)
			require.JSONEq(t, mismatched.reply, string(result.Reply.Data), "no provider answered: the client gets the node's reply")
			require.True(t, result.IsNodeError, "as a node error, never as an answer")
			require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "the provider takes a strike")
		})
	}
}

// Item 5: a chain row's verdict inside a JSON-RPC 5xx decides the retry, where a generic row's verdict
// read from the body keeps the status's. bitcoind answers every error under a 500; its -26 duplicate
// "txn-already-known" is the chain's own row.
func TestRetryVerdict_AChainRowInsideA5xxDecides_MAG5248(t *testing.T) {
	scope := common.FamilyScope(common.ChainFamilyBitcoin)
	body := []byte(`{"result":null,"error":{"code":-27,"message":"Transaction already in block chain"},"id":1}`)
	err := &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError, Body: body}
	classified, wrapped := classifyDirectRPCErrorIn(err, scope, common.TransportJsonRPC)
	require.Same(t, common.RouterErrorChainBitcoinAlreadyInChain, classified)
	require.Same(t, common.RouterErrorChainBitcoinAlreadyInChain, common.AsRouterError(wrapped), "the chain row decides the retry too")

	generic := &routersession.HTTPStatusError{StatusCode: http.StatusInternalServerError, Body: []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32005,"message":"query returned more than 10000 results"}}`)}
	classified, wrapped = classifyDirectRPCErrorIn(generic, common.FamilyScope(common.ChainFamilyEVM), common.TransportJsonRPC)
	require.Same(t, common.RouterErrorNodeLimitExceeded, classified)
	require.NotSame(t, classified, common.AsRouterError(wrapped), "a generic row's verdict keeps the status's for the retry")
}

// Item 10: a Tendermint abci_query whose result.response.code is not 0 is the application's answer
// (C1), unless a chain row marks it not found or behind. The first node's answer is served, no other
// node is asked, no endpoint is struck, and the answer is never cached.
func TestABCIQueryFailureIsAnAnswer_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
	reply := `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":6,"log":"unknown query: [app foo]: unknown request","info":"","index":"0","key":null,"value":null,"proofOps":null,"height":"100","codespace":"sdk"}}}`
	nodes, hits := threeCometBFTNodes(t, reply)
	request := `{"jsonrpc":"2.0","id":1,"method":"abci_query","params":{"path":"/app/foo","data":"","height":"0","prove":false}}`
	result, endpoints, _ := sendToCometBFTNodes(t, "COSMOSHUB", request, optimizer, nodes...)

	require.NotNil(t, result)
	require.JSONEq(t, reply, string(result.Reply.Data), "the application's answer is served")
	require.False(t, result.IsNodeError, "an answer, not a node error")
	require.True(t, result.NeverCached, "never cached")
	require.Equal(t, int64(1), hits.Load(), "no other node is asked")
	for _, endpoint := range endpoints {
		require.Zero(t, endpoint.ConnectionRefusals)
	}
}

// newHandlerTestServer is newRefusalTestServerForChain on ETH1 with each upstream's own handler. As
// there, each upstream answers under the ids the request carried, unless its handler sets
// keepIDsHeader (newIDEchoingServer).
func newHandlerTestServer(t *testing.T, chainParser chainlib.ChainParser, logs *metrics.RPCConsumerLogs, refuser, peer http.HandlerFunc) (*[2]int64, *RPCSmartRouterServer, [2]*routersession.Endpoint) {
	t.Helper()
	hits, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, ""}, refusalReply{http.StatusOK, ""})
	for i, handler := range []http.HandlerFunc{refuser, peer} {
		counter, serve := &hits[i], handler
		upstream := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			atomic.AddInt64(counter, 1)
			serve(w, r)
		}))
		t.Cleanup(upstream.Close)
		connection, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: upstream.URL}, 5, "")
		require.NoError(t, err)
		endpoints[i].NetworkAddress = upstream.URL
		endpoints[i].DirectConnections = []routersession.DirectRPCConnection{connection}
	}
	return hits, server, endpoints
}
