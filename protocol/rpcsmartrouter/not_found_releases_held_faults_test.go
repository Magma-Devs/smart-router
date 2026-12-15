package rpcsmartrouter

import (
	"net/http"
	"net/http/httptest"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-6332 end to end, through the real listener, parser, sender, relay state machine, policy and
// session manager, with three providers benched after one strike: a read that ends on a not-found
// the not-found rule treats as the answer (rulebook R-F) applies the strikes held for the other
// providers in it, as an answer with data does (readFaultHolder, MAG-5867). Before, a held fault
// was dropped when the read ended on a not-found, so a provider that faulted on reads another
// provider answered with a not-found never moved toward --bench-after. The client's reply and the
// providers asked are the same as before.

const (
	// A fault the node writes inside a 200 under the read's id, held until another provider answers.
	solanaInternalError = `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":7}`
	// bitcoind's fault for a JSON-RPC 1.0 request, inside the 500 it answers every error with, and for
	// a JSON-RPC 2.0 request inside a 200 (bitcoind 28 and later).
	bitcoindInternalError   = `{"result":null,"error":{"code":-32603,"message":"Internal error"},"id":"rf"}`
	bitcoindInternalErrorV2 = `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":"rf"}`
	// Solana's -32009 whose message also names a connection fault.
	solanaSlotLongTermConnectionRefused = `{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 397535724 was skipped, or missing in long-term storage: connection refused"},"id":7}`
)

// heldFaultOrder is one read whose providers answer in a given order, by the request's number among
// all the providers' requests, whichever provider the router picks for it.
type heldFaultOrder struct {
	name    string
	replies []upstreamReply
	// asked is how many providers the read asks, and struck the request numbers whose provider takes
	// a strike; every other provider asked takes none.
	asked  int64
	struck []int
	// status and code are what the client reads: the node's status, and its error code (0 for data).
	status int
	code   int64
}

func TestNotFoundAnswerAppliesHeldStrikes_Solana(t *testing.T) {
	fault := upstreamReply{http.StatusOK, solanaInternalError}
	notFound := upstreamReply{http.StatusOK, solanaSlotLongTerm}
	block := upstreamReply{http.StatusOK, solanaBlock}
	ledgerJump := upstreamReply{http.StatusOK, solanaSlotLedgerJump}
	for _, tc := range []heldFaultOrder{
		// The read ends on a not-found: before, no provider was struck.
		{name: "fault, -32009, -32009", replies: []upstreamReply{fault, notFound, notFound}, asked: 3, struck: []int{1}, status: http.StatusOK, code: -32009},
		{name: "-32009, fault, fault", replies: []upstreamReply{notFound, fault, fault}, asked: 3, struck: []int{2, 3}, status: http.StatusOK, code: -32009},
		{name: "fault, fault, -32009", replies: []upstreamReply{fault, fault, notFound}, asked: 3, struck: []int{1, 2}, status: http.StatusOK, code: -32009},
		// The sender reads a -32009 inside a 5xx by the body's code as the processor does, so it holds no
		// strike for it, and the not-found's own provider is not struck when the read ends on it.
		{name: "fault, -32009, -32009, inside a 503", replies: []upstreamReply{fault, {http.StatusServiceUnavailable, solanaSlotLongTerm}, {http.StatusServiceUnavailable, solanaSlotLongTerm}}, asked: 3, struck: []int{1}, status: http.StatusServiceUnavailable, code: -32009},
		// A C3 that is not a not-found row (Solana's -32007, pruned) answers nothing: every provider is
		// asked, as before, and the faults are dropped with the read, as when every provider faults.
		{name: "-32007, fault, fault", replies: []upstreamReply{ledgerJump, fault, fault}, asked: 3, status: http.StatusOK, code: -32007},
		// The relay processor reads a -32009 whose message names a connection fault as no reply (its
		// prefix, common.ClassifyPrefix), so the read answers nothing and the faults are dropped with
		// it. Read again by the registry's rows alone it is a not-found row, and the faults counted.
		{name: "-32009 naming a connection fault, fault, fault", replies: []upstreamReply{{http.StatusOK, solanaSlotLongTermConnectionRefused}, fault, fault}, asked: 3, status: http.StatusOK, code: -32009},
		// The read ends on the block: as before.
		{name: "fault, -32009, block", replies: []upstreamReply{fault, notFound, block}, asked: 3, struck: []int{1}, status: http.StatusOK},
		{name: "fault, block", replies: []upstreamReply{fault, block, notFound}, asked: 2, struck: []int{1}, status: http.StatusOK},
		{name: "-32009, fault, block", replies: []upstreamReply{notFound, fault, block}, asked: 3, struck: []int{2}, status: http.StatusOK},
		{name: "-32009, block", replies: []upstreamReply{notFound, block, fault}, asked: 2, status: http.StatusOK},
		{name: "block", replies: []upstreamReply{block, fault, notFound}, asked: 1, status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runHeldFaultOrder(t, "SOLANA", solanaGetBlock, tc)
		})
	}
}

// bitcoind's -5 transaction not-found (common.IsNotFoundAnswer, MAG-4448) ends a read the same way,
// inside the 500 bitcoind answers a JSON-RPC 1.0 request's error with (the sender's status error,
// notFoundAnswerInStatusError) and inside the 200 it answers a JSON-RPC 2.0 request's with.
func TestNotFoundAnswerAppliesHeldStrikes_Bitcoind(t *testing.T) {
	fault := upstreamReply{http.StatusInternalServerError, bitcoindInternalError}
	notFound := upstreamReply{http.StatusInternalServerError, bitcoindTxNotFound}
	transaction := upstreamReply{http.StatusOK, bitcoindRawTx}
	for _, tc := range []struct {
		request string
		order   heldFaultOrder
	}{
		{bitcoindGetRawTransaction, heldFaultOrder{name: "-5, fault, fault, inside a 500", replies: []upstreamReply{notFound, fault, fault}, asked: 3, struck: []int{2, 3}, status: http.StatusInternalServerError, code: -5}},
		{bitcoindGetRawTransaction, heldFaultOrder{name: "fault, -5, -5, inside a 500", replies: []upstreamReply{fault, notFound, notFound}, asked: 3, struck: []int{1}, status: http.StatusInternalServerError, code: -5}},
		{bitcoindGetRawTransaction, heldFaultOrder{name: "fault, -5, transaction", replies: []upstreamReply{fault, notFound, transaction}, asked: 3, struck: []int{1}, status: http.StatusOK}},
		{bitcoindGetRawTransactionV2, heldFaultOrder{name: "-5, fault, fault, inside a 200", replies: []upstreamReply{
			{http.StatusOK, bitcoindTxNotFoundV2}, {http.StatusOK, bitcoindInternalErrorV2}, {http.StatusOK, bitcoindInternalErrorV2},
		}, asked: 3, struck: []int{2, 3}, status: http.StatusOK, code: -5}},
	} {
		t.Run(tc.order.name, func(t *testing.T) {
			runHeldFaultOrder(t, "BTC", tc.request, tc.order)
		})
	}
}

// A JSON-RPC null for a block named by its number, which its sender marks a not-found answer
// (MAG-5933), ends a read the same way.
func TestNotFoundAnswerAppliesHeldStrikes_NullForANamedBlock(t *testing.T) {
	fault := upstreamReply{http.StatusOK, `{"jsonrpc":"2.0","error":{"code":-32603,"message":"Internal error"},"id":7}`}
	null := upstreamReply{http.StatusOK, nullBlockReply}
	receipts := upstreamReply{http.StatusOK, nullBlockReceipts}
	for _, tc := range []heldFaultOrder{
		{name: "fault, null, null", replies: []upstreamReply{fault, null, null}, asked: 3, struck: []int{1}, status: http.StatusOK},
		{name: "null, fault, fault", replies: []upstreamReply{null, fault, fault}, asked: 3, struck: []int{2, 3}, status: http.StatusOK},
		{name: "fault, null, receipts", replies: []upstreamReply{fault, null, receipts}, asked: 3, struck: []int{1}, status: http.StatusOK},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runHeldFaultOrder(t, "ETH1", nullBlockRequest("eth_getBlockReceipts", nullBlockTip-4), tc)
		})
	}
}

// With batch retries switched on, a batch every element of which is a not-found (common.
// JSONRPCBatchNotFound, MAG-5279) ends the read the same way. A batch reply carries no one code, so
// its fault here is one its joined text names (NODE_SYNCING), not -32603.
func TestNotFoundAnswerAppliesHeldStrikes_SolanaBatch(t *testing.T) {
	original := relaycore.DisableBatchRequestRetry
	relaycore.DisableBatchRequestRetry = false
	t.Cleanup(func() { relaycore.DisableBatchRequestRetry = original })
	fault := upstreamReply{http.StatusOK, `[{"jsonrpc":"2.0","error":{"code":-32603,"message":"node is syncing"},"id":7}]`}
	notFound := upstreamReply{http.StatusOK, "[" + solanaSlotLongTerm + "]"}
	notFoundConnectionRefused := upstreamReply{http.StatusOK, "[" + solanaSlotLongTermConnectionRefused + "]"}
	block := upstreamReply{http.StatusOK, "[" + solanaBlock + "]"}
	for _, tc := range []heldFaultOrder{
		{name: "-32009, fault, fault", replies: []upstreamReply{notFound, fault, fault}, asked: 3, struck: []int{2, 3}, status: http.StatusOK, code: -32009},
		{name: "fault, -32009, -32009", replies: []upstreamReply{fault, notFound, notFound}, asked: 3, struck: []int{1}, status: http.StatusOK, code: -32009},
		{name: "fault, block", replies: []upstreamReply{fault, block, notFound}, asked: 2, struck: []int{1}, status: http.StatusOK},
		// An element whose message names a connection fault is no reply, as a single read's is: the
		// batch answers nothing, and the fault is dropped with it.
		{name: "fault, -32009 naming a connection fault, twice", replies: []upstreamReply{fault, notFoundConnectionRefused, notFoundConnectionRefused}, asked: 3, status: http.StatusOK, code: -32009},
	} {
		t.Run(tc.name, func(t *testing.T) {
			runHeldFaultOrder(t, "SOLANA", "["+solanaGetBlock+"]", tc)
		})
	}
}

// A not-found whose words the request itself carries, as when a node's error quotes the request,
// settles no held strike: no provider is struck (common.RequestCarriesNotFoundWords).
func TestNotFoundAnswerAppliesHeldStrikes_NotWhenTheRequestCarriesItsWords(t *testing.T) {
	const (
		// A read with a parameter in the words of Solana's -32009, and a refusal that quotes it.
		solanaGetBlockInNotFoundWords = `{"jsonrpc":"2.0","id":7,"method":"getBlock","params":[397535724,{"encoding":"json","commitment":"was skipped, or missing in long-term storage"}]}`
		solanaQuotedParameter         = "{\"jsonrpc\":\"2.0\",\"error\":{\"code\":-32602,\"message\":\"Invalid params: `was skipped, or missing in long-term storage`\"},\"id\":7}"
		// A read with a parameter in the words of bitcoind's -5 transaction not-found, and a -5 that
		// quotes it.
		bitcoindReadInNotFoundWords = `{"jsonrpc":"1.0","id":"rf","method":"getrawtransaction","params":["no such mempool or blockchain transaction"]}`
		bitcoindQuotedParameter     = `{"result":null,"error":{"code":-5,"message":"'no such mempool or blockchain transaction' is not valid"},"id":"rf"}`
	)
	solanaFault := upstreamReply{http.StatusOK, solanaInternalError}
	solanaQuote := upstreamReply{http.StatusOK, solanaQuotedParameter}
	bitcoindFault := upstreamReply{http.StatusInternalServerError, bitcoindInternalError}
	for _, tc := range []struct {
		chainID, request string
		order            heldFaultOrder
	}{
		{"SOLANA", solanaGetBlockInNotFoundWords, heldFaultOrder{name: "fault, fault, a reply quoting the request", replies: []upstreamReply{solanaFault, solanaFault, solanaQuote}, asked: 3, status: http.StatusOK, code: -32602}},
		{"BTC", bitcoindReadInNotFoundWords, heldFaultOrder{name: "fault, fault, a -5 quoting the request, inside a 500", replies: []upstreamReply{bitcoindFault, bitcoindFault, {http.StatusInternalServerError, bitcoindQuotedParameter}}, asked: 3, status: http.StatusInternalServerError, code: -5}},
	} {
		t.Run(tc.order.name, func(t *testing.T) {
			runHeldFaultOrder(t, tc.chainID, tc.request, tc.order)
		})
	}
}

// runHeldFaultOrder serves request on chainID's JSON-RPC listener from three providers that answer
// tc.replies in order, and checks the providers asked, the strikes, and the client's reply.
func runHeldFaultOrder(t *testing.T, chainID, request string, tc heldFaultOrder) {
	t.Helper()
	rand.InitRandomSeed()
	benchAfter(t, 1) // one strike disables an endpoint

	var (
		mu       sync.Mutex
		hits     atomic.Int64
		inFlight atomic.Int64 // provider requests still being answered
		servedBy []int        // servedBy[n-1] is the provider that got the read's n-th request
	)
	upstream := func(provider int) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			inFlight.Add(1)
			defer inFlight.Add(-1)
			mu.Lock()
			request := hits.Add(1)
			servedBy = append(servedBy, provider)
			mu.Unlock()
			reply := tc.replies[min(int(request), len(tc.replies))-1]
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(reply.status)
			_, _ = w.Write(replyUnderRequestID(r, reply.body))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	send, endpoints := startFailedReplyRouterWithEndpoints(t, failedReplyInterface{
		name: tc.name, chainID: chainID, apiInterface: spectypes.APIInterfaceJsonRPC, parser: lavaSpecWriteParser(chainID, spectypes.APIInterfaceJsonRPC),
		method: http.MethodPost, path: "/", body: request, jsonRpcShape: true,
	}, upstream(0), upstream(1), upstream(2))

	read := send()

	require.Equal(t, tc.asked, hits.Load(), "providers asked")
	require.Equal(t, tc.status, read.status, "the client gets the node's status: %s", read.body)
	reply := gjson.Parse(read.body)
	if reply.IsArray() {
		reply = reply.Get("0")
	}
	if tc.code != 0 {
		require.Equal(t, tc.code, reply.Get("error.code").Int(), "the client gets the node's not-found: %s", read.body)
	} else {
		require.True(t, reply.Get("result").Exists(), "the client gets the data: %s", read.body)
	}

	mu.Lock()
	served := append([]int(nil), servedBy...)
	mu.Unlock()
	wantStruck := map[int]bool{}
	for _, request := range tc.struck {
		wantStruck[served[request-1]] = true
	}
	// Every strike of an attempt the read waited for has landed before the client's reply: an
	// attempt's own before its result reaches the read, and a held one when the relay processor reads
	// the answer that settles it (a not-found through relaycore.WithNotFoundAnswerHook, data in the
	// attempt that got it), before the read decides. A strike could land later only from an attempt
	// the read did not wait for. Such an attempt that reaches a provider is seen here: no provider
	// request is still being answered, and none came after the read's. One that never reaches a
	// provider ends with the read's cancel, which strikes no one.
	require.Eventually(t, func() bool { return inFlight.Load() == 0 }, time.Second, time.Millisecond, "provider requests still being answered")
	require.Equal(t, tc.asked, hits.Load(), "no provider was asked after the read")
	for provider, endpoint := range endpoints {
		require.Equal(t, wantStruck[provider], struck(endpoint), "provider %d of the providers that served requests %v (%v)", provider, served, strikes(endpoints))
	}
}

// struck reports whether endpoint took a strike: benched after one, it is out of rotation. Read
// under the endpoint's lock, as an attempt may still be applying one.
func struck(endpoint *routersession.Endpoint) bool {
	return !endpoint.HealthSnapshot().Enabled
}

func strikes(endpoints []*routersession.Endpoint) []string {
	reasons := make([]string, 0, len(endpoints))
	for _, endpoint := range endpoints {
		reasons = append(reasons, string(endpoint.HealthSnapshot().DisableReason))
	}
	return reasons
}
