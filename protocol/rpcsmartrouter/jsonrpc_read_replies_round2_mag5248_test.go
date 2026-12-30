package rpcsmartrouter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// utf8BOM is the byte order mark some clients and proxies put ahead of a request.
const utf8BOM = "\xef\xbb\xbf"

// strictJSONNode answers as geth does: a body that does not start as JSON (a byte order mark first)
// gets -32700 under id null, and any other body gets answer. It records what it was sent.
func strictJSONNode(answer string, sent *atomic.Value) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sent.Store(body)
		w.Header().Set("Content-Type", "application/json")
		if bytes.HasPrefix(body, []byte(utf8BOM)) {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`))
			return
		}
		_, _ = w.Write([]byte(answer))
	}
}

// MAG-5248 round 2: a request that starts with a UTF-8 byte order mark. The router reads it without
// the mark, so it sends the node the bytes it read: a node that refuses the mark (geth's -32700) never
// sees it, the first node's answer is served, and no provider is blamed for bytes the router chose to
// read. Before, the node got the mark, answered -32700, and every provider asked took a strike.
func TestJSONRPCRead_AByteOrderMarkNeverReachesTheNode_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, tc := range []struct {
		name, request, answer string
	}{
		{"single", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`, refusalPeerAnswer},
		{
			"batch", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`,
			`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sentFirst, sentPeer atomic.Value
			hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, strictJSONNode(tc.answer, &sentFirst), strictJSONNode(tc.answer, &sentPeer))

			result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(utf8BOM+tc.request))
			require.NoError(t, sendErr)
			require.JSONEq(t, tc.answer, string(result.Reply.Data), "the first node's answer is served")
			require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "one node is asked")
			sent, _ := sentFirst.Load().([]byte)
			// The router sends the request under its own ids (MAG-5279): compare under the caller's.
			require.Equal(t, tc.request, string(echoRequestIDs([]byte(tc.request), sent)), "the node gets the bytes the router read, without the mark")
			require.Zero(t, endpoints[0].ConnectionRefusals, "no provider is blamed")
			require.Zero(t, endpoints[1].ConnectionRefusals)
		})
	}
}

// MAG-5248 round 2, item 8: a batch with a null member. A node answers the member it cannot read
// under id null, as JSON-RPC 2.0 asks; a null reply id is counted and not checked, as a missing one
// is, so the reply is the batch's and no provider is blamed for it. Before, the null id read as an id
// the batch does not carry, a reply for another batch: every provider asked took a strike.
func TestJSONRPCReadBatch_ANullMembersReplyUnderIDNullIsNoMismatch_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},null]`)
	reply := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}]`
	_, server, endpoints := newRefusalTestServerForChain(t, "ETH1", chainParser, logs, refusalReply{http.StatusOK, reply}, refusalReply{http.StatusOK, reply})
	result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
	require.NotNil(t, result)
	require.NotNil(t, result.Reply)
	require.JSONEq(t, reply, string(result.Reply.Data), "the node's reply to the batch is served")
	require.Zero(t, endpoints[0].ConnectionRefusals, "no provider is blamed")
	require.Zero(t, endpoints[1].ConnectionRefusals)
}

// MAG-5248 round 2, item 8: geth answers a batch over its limit with an array of one error object,
// -32600 "batch too large", under the first call's id (go-ethereum rpc/handler.go,
// respondWithBatchTooLarge). For a batch of two calls that is a reply with fewer elements than the
// request, and rulebook Part I R-O reads it so whatever the element says: "A batch reply with fewer or
// more elements than the request, or an element whose id matches no request element, is not the
// protocol's shape: C5 at once ... A batch answered with a single well-formed JSON-RPC error object is
// one reply classified by its code under §1 step 2 (for a batch the router parsed, -32600 is C3); it
// is not the short-array case." (also Part I §1's bare table and the protocol-shape glossary, Q142).
// So the attempt is filed NODE_MALFORMED_REPLY, a provider fault. The array is still the node's own
// JSON-RPC error object, so the fault is held as any read's error document is (holdReadFault): it
// counts once another provider answers the same batch, and by default a batch is asked of one provider
// only. When no provider answers, the client gets the node's reply (R-A, R-K; Avi 2026-12-15, 956-8). Under the first id or under null alike:
// the null-id reading (an element the node could not read, read by its code) is for an element of a
// reply whose count is right.
func TestJSONRPCReadBatch_GethsBatchTooLargeIsAShortBatchReplyC5_MAG5248(t *testing.T) {
	for _, id := range []string{"1", "null"} {
		// Under the first id the node was sent, or under null as written.
		requireMismatchedReadBatchReply(t, "under id "+id, `[{"jsonrpc":"2.0","id":`+id+`,"error":{"code":-32600,"message":"batch too large"}}]`, true, id == "null")
	}
}

// MAG-5248 round 2, item 8: R-O's other short-array case, "an element whose id matches no request
// element". An error element under an id the batch did not send is held as geth's short array is: the
// reply carries the node's own error object. A short array of results only carries none: it is no
// error document, so the provider takes a strike at once, as #914 counts any fault outside one.
func TestJSONRPCReadBatch_AReplyNotOfTheBatchsShapeIsHeldOnlyWithAnErrorObject_MAG5248(t *testing.T) {
	requireMismatchedReadBatchReply(t, "an error element under an id the batch did not send",
		`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"internal error"}}]`, true, true)
	requireMismatchedReadBatchReply(t, "a short array of results only", `[{"jsonrpc":"2.0","id":1,"result":"0x10"}]`, false, false)
}

// requireMismatchedReadBatchReply sends a read batch of two calls to a router whose first provider,
// the refuser, answers reply: a 2xx that is not the batch's shape. The attempt is filed
// NODE_MALFORMED_REPLY, a provider fault (C5). It is no answer: when another provider answers, the
// client gets that answer, and when none does, the client gets the node's reply as a node error (the
// router answers in a node's place only where R-C's closed list says, R-A; R-K; Avi 2026-12-15,
// 956-8). heldFault is whether reply carries the node's own JSON-RPC error object: then the fault is
// held as any read's error document is (holdReadFault), and counts only once another provider answers
// the same batch. Otherwise it counts at once. underItsIDs is whether the node answers under the ids
// reply names (null, or an id the batch did not send) rather than under the ids it was sent.
func requireMismatchedReadBatchReply(t *testing.T, name, reply string, heldFault, underItsIDs bool) {
	t.Helper()
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCLogs(nil, nil, nil)
	require.NoError(t, err)
	chainParser := batchWorstElementParser(t, "ETH1")
	request := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`)
	answer := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`

	t.Run(name+", by default: asked of one provider, the node's reply served as a node error", func(t *testing.T) {
		require.True(t, relaycore.DisableBatchRequestRetry, "setup: batch retries are off by default")
		read := captureRelayEnds(t)
		hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, nodeAnswering(reply, underItsIDs), nodeAnswering(answer, false))
		result, _ := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
		require.NotNil(t, result)
		require.NotNil(t, result.Reply)
		require.JSONEq(t, reply, string(result.Reply.Data), "no provider answered: the client gets the node's reply, not the router's")
		require.True(t, result.IsNodeError, "a node error, not an answer: it goes with router-identified-node-error")
		require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "a batch is not sent again")
		require.Equal(t, "NODE_MALFORMED_REPLY", relayEndAttemptErrorCode(t, read(), "refuser"), "the attempt is a provider fault, C5")
		if heldFault {
			require.Zero(t, endpoints[0].ConnectionRefusals, "held until another provider answers, and none is asked")
		} else {
			require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "no error document: a strike at once")
		}
	})

	t.Run(name+", batch retries on: the peer answers the batch", func(t *testing.T) {
		disabled := relaycore.DisableBatchRequestRetry
		relaycore.DisableBatchRequestRetry = false
		t.Cleanup(func() { relaycore.DisableBatchRequestRetry = disabled })
		// One strike takes the refuser out of rotation, so the peer, when it is asked, sees whether the
		// refuser's fault has been counted yet.
		benchAfter(t, 1)
		var refuser atomic.Pointer[routersession.Endpoint]
		var countedBeforeThePeerAnswered atomic.Bool
		hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, nodeAnswering(reply, underItsIDs), func(w http.ResponseWriter, r *http.Request) {
			countedBeforeThePeerAnswered.Store(!refuser.Load().IsEnabled())
			nodeAnswering(answer, false)(w, r)
		})
		refuser.Store(endpoints[0])
		result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, request)
		require.NoError(t, sendErr)
		require.JSONEq(t, answer, string(result.Reply.Data), "the peer's answer is served")
		require.Equal(t, [2]int64{1, 1}, loadRefusalHits(hits), "the peer is asked")
		require.Equal(t, !heldFault, countedBeforeThePeerAnswered.Load(), "a held fault waits for the peer's answer; any other counts at once")
		require.Equal(t, uint64(1), endpoints[0].ConnectionRefusals, "one strike once the peer has answered")
		require.Zero(t, endpoints[1].ConnectionRefusals)
	})
}

// The same rule at the attempt, through relayInnerDirect with a request's holder in its context: a
// read batch's reply that is not the batch's shape but carries the node's error object is held
// (holdReadFault marks the attempt held), and counts when another endpoint answers the same request.
// A write's counts at once, as #914 holds only a read's fault, and so does a reply that carries no
// error object. Geth's one error element for a whole write batch is the exception: no call in the
// batch ran, and the sender reads it as the node's error reply, as main does, counted against no one
// (writeBatchRefusedWhole; 956-13).
func TestRelayInnerDirect_AReadBatchReplyNotOfTheBatchsShapeIsHeldPerRequest_MAG5248(t *testing.T) {
	batch := []byte(`[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`)
	read := &spectypes.Api{Name: "eth_blockNumber,eth_chainId"}
	write := &spectypes.Api{Name: "eth_sendRawTransaction,eth_sendRawTransaction", Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}
	// relay sends the batch as api through h on ctx and reports whether the attempt was held.
	relay := func(ctx context.Context, h *directRelayHarness, api *spectypes.Api) bool {
		msg := &mockChainMessage{requestData: batch, api: api}
		var held atomic.Bool
		_, _ = h.rpcss.relayInnerDirect(withAttemptHeldMark(ctx, &held), h.session, &common.RelayResult{}, 5*time.Second, 30*time.Second,
			msg, msg.requestData, func() bool { return false }, nil, false)
		return held.Load()
	}
	answer := `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`

	for _, reply := range []struct {
		name, body string
		// writeStrike is whether a write batch's such reply counts against the endpoint at once.
		writeStrike bool
		// underItsIDs is whether the node answers under the ids body names: one the batch did not send.
		underItsIDs bool
	}{
		{"geth's batch too large", `[{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"batch too large"}}]`, false, false},
		{"an error element under an id the batch did not send", `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"internal error"}}]`, true, true},
	} {
		t.Run(reply.name+": a read's waits for the request's answer", func(t *testing.T) {
			benchAfter(t, 1)
			ctx := withReadFaultHolder(context.Background())
			faulty := newDirectRelayHarnessServing(t, nodeAnswering(reply.body, reply.underItsIDs))
			require.True(t, relay(ctx, faulty, read), "the attempt is held")
			require.True(t, faulty.endpoint.IsEnabled(), "held: no answer yet")
			require.Zero(t, faulty.endpoint.ConnectionRefusals)

			answering := newDirectRelayHarness(t, http.StatusOK, answer).ofProvider("another-provider")
			require.False(t, relay(ctx, answering, read))
			require.False(t, faulty.endpoint.IsEnabled(), "a different provider's answer counts the held fault")
			require.True(t, answering.endpoint.IsEnabled())
		})

		if reply.writeStrike {
			t.Run(reply.name+": a write's counts at once", func(t *testing.T) {
				benchAfter(t, 1)
				faulty := newDirectRelayHarnessServing(t, nodeAnswering(reply.body, reply.underItsIDs))
				require.False(t, relay(withReadFaultHolder(context.Background()), faulty, write))
				require.False(t, faulty.endpoint.IsEnabled())
			})
			continue
		}
		t.Run(reply.name+": a write's is the node's error reply, counted against no one", func(t *testing.T) {
			benchAfter(t, 1)
			faulty := newDirectRelayHarnessServing(t, nodeAnswering(reply.body, reply.underItsIDs))
			require.False(t, relay(withReadFaultHolder(context.Background()), faulty, write), "nothing is held")
			require.True(t, faulty.endpoint.IsEnabled(), "no strike")
			require.Zero(t, faulty.endpoint.ConnectionRefusals)
		})
	}

	t.Run("a short array of results only counts at once", func(t *testing.T) {
		benchAfter(t, 1)
		faulty := newDirectRelayHarness(t, http.StatusOK, `[{"jsonrpc":"2.0","id":1,"result":"0x10"}]`)
		require.False(t, relay(withReadFaultHolder(context.Background()), faulty, read))
		require.False(t, faulty.endpoint.IsEnabled())
	})
}

// MAG-5248 round 2, item 10: an abci_query for a height a pruned node no longer holds. Cosmos SDK
// answers it inside an ordinary reply with result.response.code 38 (18 before v0.50) and "failed to
// load state at height ...". That is a pruned row, cannot serve here (rulebook Part I, the C3 class
// and the Tendermint RPC line: "unless a chain row marks its code as a not-found or behind row"), so
// the archive node is asked and its answer served, and the pruned node is not blamed. Before, the
// pruned node's no was served as the application's answer whenever it was asked first. Which node is
// asked first is the optimizer's pick, so the request is sent until the pruned node has been asked
// first at least once; every run must serve the archive node's answer.
func TestABCIQueryFromAPrunedNodeIsAskedOfAnArchiveNode_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	pruned := `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":38,"log":"failed to load state at height 100; version mismatch on immutable IAVL tree; version does not exist. Version has either been pruned, or is for a future block height (latest height: 2000): not found","info":"","index":"0","key":null,"value":null,"proofOps":null,"height":"2000","codespace":"sdk"}}}`
	archive := `{"jsonrpc":"2.0","id":1,"result":{"response":{"code":0,"log":"","info":"","index":"0","key":null,"value":"CgV1YXRvbRIDMTAw","proofOps":null,"height":"100","codespace":""}}}`
	request := `{"jsonrpc":"2.0","id":1,"method":"abci_query","params":{"path":"/cosmos.bank.v1beta1.Query/Balance","data":"0a","height":"100","prove":false}}`

	prunedAskedFirst := false
	for run := 0; run < 20 && !prunedAskedFirst; run++ {
		optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
		prunedHits, archiveHits := &atomic.Int64{}, &atomic.Int64{}
		nodes := []string{
			cometBFTNode(t, http.StatusOK, pruned, prunedHits),
			cometBFTNode(t, http.StatusOK, archive, archiveHits),
		}
		result, endpoints, _ := sendToCometBFTNodes(t, "COSMOSHUB", request, optimizer, nodes...)

		require.NotNil(t, result, "run %d", run)
		require.NotNil(t, result.Reply, "run %d", run)
		require.JSONEq(t, archive, string(result.Reply.Data), "run %d: the archive node's answer is served", run)
		require.Equal(t, int64(1), archiveHits.Load(), "run %d: the archive node is asked once", run)
		for _, endpoint := range endpoints {
			require.Zero(t, endpoint.ConnectionRefusals, "run %d: no node is blamed", run)
		}
		prunedAskedFirst = prunedHits.Load() == 1
	}
	require.True(t, prunedAskedFirst, "the pruned node was asked first in at least one run")
}

// A write copy's reply under a non-2xx status is the node's answer only when a row reads the error
// itself (rulebook R-L, "When R-L applies"; Part IV §5). -32000 has no row since MAG-5248, so under a
// 413, a 404 or a 405 only a status row named a verdict, and that verdict was one the registry
// forwards: the write was rejected and the node's reply went back as its refusal. A non-2xx copy other
// than a 401, 402, 403 or 429 may have run, so the write is unknown.
func TestJSONRPCWrite_AStatusAloneNeverMakesTheNodesReplyARefusal_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	hash := evmRawTxKeccak(t)
	const unread = `{"jsonrpc":"2.0","id":77,"error":{"code":-32000,"message":"payload refused upstream"}}`
	for _, status := range []int{http.StatusRequestEntityTooLarge, http.StatusNotFound, http.StatusMethodNotAllowed} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			send := startFailedReplyRouter(t, evmWrite, answeringUpstream(t, status, unread, "application/json"), answeringUpstream(t, status, unread, "application/json"))
			requireUnknownWrite(t, send(), `77`, hash)
		})
	}
}

// A node's -32700 to a write copy is C3, as its -32600 is (MAG-5248 item 4): parsers differ, so a node
// may fail to read a write the router accepted, and a node that could not read it did not run it.
// When every copy is answered so under a non-2xx, the node's reply goes back as it came, as
// USER_PARSE_ERROR's did on main, and no provider is struck. Read as the node's fault, each copy
// struck its provider and the write was unknown.
func TestJSONRPCWrite_ANodesParseErrorIsItsAnswerAndStrikesNoProvider_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	benchAfter(t, 50)
	const parseError = `{"jsonrpc":"2.0","id":77,"error":{"code":-32700,"message":"Parse error"}}`
	send, endpoints := startFailedReplyRouterWithEndpoints(t, evmWrite,
		answeringUpstream(t, http.StatusBadRequest, parseError, "application/json"),
		answeringUpstream(t, http.StatusBadRequest, parseError, "application/json"))
	read := send()
	require.Equal(t, http.StatusBadRequest, read.status, "the node's status")
	require.JSONEq(t, parseError, read.body, "the client gets the node's reply")
	require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "no outcome is stated, as on main")
	for _, endpoint := range endpoints {
		require.Zero(t, endpoint.ConnectionRefusals, "the node's -32700 counts against no provider")
	}
}
