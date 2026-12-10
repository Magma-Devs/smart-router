package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"github.com/ethereum/go-ethereum/crypto"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// evmOtherRawTx is a second signed EVM transaction, other than evmRawTx, so each write of a batch has
// a hash of its own.
const evmOtherRawTx = "0x02f86c0180843b9aca00825208940000000000000000000000000000000000000001880de0b6b3a764000080c0"

var evmOtherRawTxHash = hexutil.Encode(crypto.Keccak256(evmSignedTransaction(hexutil.MustDecode(evmOtherRawTx))))

// writeVerdictUpstream answers a read with its recorded answer, a batch's reads with an array of them,
// and any request that holds a write with status and body, where {id} is the id of the request's first
// element as the router sent it.
func writeVerdictUpstream(t *testing.T, status int, body string) string {
	t.Helper()
	return writeVerdictUpstreamAfter(t, status, body, 0)
}

// writeVerdictUpstreamAfter is writeVerdictUpstream that answers a request that holds a write only
// after delay, so a test can choose which copy of a write comes back first.
func writeVerdictUpstreamAfter(t *testing.T, status int, body string, delay time.Duration) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, _ := io.ReadAll(r.Body)
		parsed := gjson.ParseBytes(request)
		requests := []gjson.Result{parsed}
		if parsed.IsArray() {
			requests = parsed.Array()
		}
		w.Header().Set("Content-Type", "application/json")
		if strings.Contains(string(request), "eth_sendRawTransaction") {
			if delay > 0 {
				select {
				case <-time.After(delay):
				case <-r.Context().Done():
					return
				}
			}
			w.WriteHeader(status)
			_, _ = w.Write([]byte(strings.ReplaceAll(body, "{id}", requests[0].Get("id").Raw)))
			return
		}
		var replies []string
		for _, request := range requests {
			replies = append(replies, `{"jsonrpc":"2.0","id":`+request.Get("id").Raw+`,"result":`+recordedAnswer(request.Get("method").String())+`}`)
		}
		if parsed.IsArray() {
			_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
			return
		}
		_, _ = w.Write([]byte(replies[0]))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

func sendRawTransactionRequest(id, raw string) string {
	return `{"jsonrpc":"2.0","id":` + id + `,"method":"eth_sendRawTransaction","params":["` + raw + `"]}`
}

const chainIDRequest = `{"jsonrpc":"2.0","id":"r","method":"eth_chainId","params":[]}`

// A write's own JSON-RPC error under an error status is the node's element for that write (Part I R-O:
// "matching node elements to request elements by id"), forwarded untouched with the verdict R-L gives
// the same reply to a lone write: a nonce too low under HTTP 400 is the node's answer, forwarded with
// no Router-Write-Outcome, and relay_end files it CHAIN_NONCE_TOO_LOW. Before, the split put the
// router's unknown-outcome object, "may have been broadcast", in its place, and said unknown.
func TestWriteBatchSplit_AWritesOwnErrorUnderAnErrorStatusIsItsNodesElement(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	nodeError := `{"jsonrpc":"2.0","id":{id},"error":{"code":-32000,"message":"nonce too low"}}`
	asCaller := `{"jsonrpc":"2.0","id":"w","error":{"code":-32000,"message":"nonce too low"}}`
	for _, tc := range []struct {
		name, body string
		split      bool
	}{
		{"split [read, write]", "[" + chainIDRequest + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]", true},
		{"the same write alone", sendRawTransactionRequest(`"w"`, evmRawTx), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			reply := startFailedReplyRouter(t, writeIface("jsonrpc", "ETH1", "jsonrpc", http.MethodPost, "/", tc.body),
				writeVerdictUpstream(t, http.StatusBadRequest, nodeError), writeVerdictUpstream(t, http.StatusBadRequest, nodeError))()
			write := []byte(reply.body)
			if tc.split {
				require.Equal(t, http.StatusOK, reply.status, reply.body)
				objects := batchReplyObjects(t, reply)
				require.Len(t, objects, 2, reply.body)
				require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]))
				write = objects[1]
			} else {
				require.Equal(t, http.StatusBadRequest, reply.status, reply.body)
			}
			require.JSONEq(t, asCaller, string(write), "the node's element for the write, untouched")
			require.Empty(t, reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "the node's own answer is forwarded with no verdict")
			require.Empty(t, reply.header.Get(common.TX_HASH_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1)
			require.Equal(t, relayOutcomeNodeError, gjson.Get(lines[0], "outcome").String(), lines[0])
			require.Equal(t, "CHAIN_NONCE_TOO_LOW", gjson.Get(lines[0], "error_code").String(), lines[0])
			returned := false
			for _, attempt := range gjson.Get(lines[0], "attempts").Array() {
				if attempt.Get("part").String() != "read" && attempt.Get("returned_to_client").Bool() {
					returned = true
				}
			}
			require.True(t, returned, "a write attempt's reply reached the client: %s", lines[0])
		})
	}
}

// A write no object of its part's reply names, answered under a 2xx by an error object under id null,
// gets the router's NODE_REPLY_UNFRAMED element with the verdict the row gives that object (Part I
// R-O: "A write element rejected for which no copy returned an array element that rejects it ... gets
// the router's NODE_REPLY_UNFRAMED element"): a node's -32600 or -32602 under a 200 is the node
// refusing the whole part, so rejected, with the reply's status in node_status and the write's own hash
// in tx_hash. Router-Write-Outcome and Router-Tx-Hash name what each element says, and relay_end files
// the node's error. Before, each such write got the router's OUTCOME_UNKNOWN object, "may have been
// broadcast".
//
// The same -32602 under a 400 is not read: "A non-2xx copy is judged by its status alone until the
// chain's Layer 2 chapter ships, whatever its body says", and every status but a 2xx, 401, 402 and 403
// "may have run" (Part I R-L, "When R-L applies"). So each write gets the router's OUTCOME_UNKNOWN
// element, and relay_end is write_unknown. Before round 13, the registry's reading made it rejected.
//
// A part of one write is the exception: under a 2xx it takes its node's one object as the lone write
// does, here the node's object under the write's id with no verdict (Part I R-L, "When R-L applies";
// TestWriteBatchSplit_APartOfOneWriteTakesItsNodesOneObjectOnlyWhenItTookIt).
func TestWriteBatchSplit_AWriteNoObjectNamesGetsTheRowsVerdict(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	twoWrites := "[" + sendRawTransactionRequest(`"w1"`, evmRawTx) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, evmOtherRawTx) + "]"
	hashes := map[int]string{0: evmRawTxHash0, 2: evmOtherRawTxHash} // position -> the write's hash
	for _, reply := range []struct {
		name      string
		status    int
		body      string
		outcome   string // each write's
		errorCode string // relay_end's; "" for any
	}{
		{"-32600 under a 200", http.StatusOK, `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`, writeOutcomeRejected, "USER_INVALID_REQUEST"},
		{"-32602 under a 200", http.StatusOK, `{"jsonrpc":"2.0","id":null,"error":{"code":-32602,"message":"invalid params"}}`, writeOutcomeRejected, "USER_INVALID_PARAMS"},
		{"-32602 under a 400", http.StatusBadRequest, `{"jsonrpc":"2.0","id":null,"error":{"code":-32602,"message":"invalid params"}}`, writeOutcomeUnknown, ""},
	} {
		t.Run(reply.name+", two writes", func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", twoWrites),
				writeVerdictUpstream(t, reply.status, reply.body), writeVerdictUpstream(t, reply.status, reply.body))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[1]), "the read keeps its answer")
			code := chainlib.RouterReplyNodeReplyUnframed
			if reply.outcome == writeOutcomeUnknown {
				code = chainlib.RouterReplyOutcomeUnknown
			}
			for position, hash := range hashes {
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[position], &write), string(objects[position]))
				require.JSONEq(t, `"w`+string(rune('1'+position/2))+`"`, string(write.ID))
				require.Equal(t, code.Code, write.Error.Code, string(objects[position]))
				require.Equal(t, code.Name, write.Error.Data["router_error"])
				require.Equal(t, reply.outcome, write.Error.Data["write_outcome"])
				if reply.outcome == writeOutcomeRejected {
					require.Equal(t, strconv.Itoa(reply.status), write.Error.Data["node_status"])
				}
				require.Equal(t, hash, write.Error.Data["tx_hash"], "the write's own hash")
				require.Equal(t, read.guid, write.Error.Data["guid"])
			}
			require.Equal(t, reply.outcome+", -, "+reply.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, evmRawTxHash0+", -, "+evmOtherRawTxHash, read.header.Get(common.TX_HASH_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1)
			if reply.outcome == writeOutcomeUnknown {
				require.Equal(t, relayOutcomeWriteUnknown, gjson.Get(lines[0], "outcome").String(), lines[0])
				require.NotEmpty(t, gjson.Get(lines[0], "error_code").String(), lines[0])
				return
			}
			require.Equal(t, relayOutcomeNodeError, gjson.Get(lines[0], "outcome").String(), lines[0])
			require.Equal(t, reply.errorCode, gjson.Get(lines[0], "error_code").String(), lines[0])
		})
	}
}

// Each write of a split batch carries its own hash at its own place: in the router's element for it and
// in Router-Tx-Hash, whatever order the writes come in. Every copy of the write part answers 503, so
// each write gets the router's OUTCOME_UNKNOWN element, which names the hash to look up.
func TestWriteBatchSplit_EachWritesHashIsAtItsOwnPlace(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, tc := range []struct {
		name   string
		first  string // the raw transaction of the write at position 0; position 2 holds the other
		hashes [2]string
	}{
		{"evmRawTx first", evmRawTx, [2]string{evmRawTxHash0, evmOtherRawTxHash}},
		{"evmOtherRawTx first", evmOtherRawTx, [2]string{evmOtherRawTxHash, evmRawTxHash0}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			second := evmOtherRawTx
			if tc.first == evmOtherRawTx {
				second = evmRawTx
			}
			body := "[" + sendRawTransactionRequest(`"w1"`, tc.first) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, second) + "]"
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", body),
				writeVerdictUpstream(t, http.StatusServiceUnavailable, `upstream down`), writeVerdictUpstream(t, http.StatusServiceUnavailable, `upstream down`))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.NotEqual(t, tc.hashes[0], tc.hashes[1], "two different transactions")
			require.Equal(t, "unknown, -, unknown", read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, tc.hashes[0]+", -, "+tc.hashes[1], read.header.Get(common.TX_HASH_HEADER_NAME))
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 3, read.body)
			for i, position := range []int{0, 2} {
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[position], &write), string(objects[position]))
				require.JSONEq(t, `"w`+strconv.Itoa(i+1)+`"`, string(write.ID))
				require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, write.Error.Code, string(objects[position]))
				require.Equal(t, tc.hashes[i], write.Error.Data["tx_hash"], "write %d's own hash", i+1)
				require.Contains(t, write.Error.Message, tc.hashes[i], "the sentence names the write's own hash")
			}
		})
	}
}

// A write its part's reply holds no element for gets the router's OUTCOME_UNKNOWN element, and that
// makes the request's relay_end write_unknown (R-D: the router's unknown write element "makes the
// batch's outcome router:OUTCOME_UNKNOWN"), so relay_end says what the client is told. The event then
// reads as RELAY-END-EVENT.md's write_unknown does: an error_code by the write_unknown rules, never
// empty (the write part's node error, else NODE_SERVER_ERROR: the reply holds no element for the
// write, Part I §1's batch-shape row C5, which a result under null or with no id is too, never
// UNKNOWN_ERROR), the error "transaction status unclear: …", and the write part's stop_reason, never the read
// part's beside a write's code; has_reply false, no reply_bytes and an empty served_by, as a lone
// write_unknown. A part of two writes answered 200 by results under id null, or with no
// id, says nothing of which write they answer; one result for two writes does not pair (C5), and
// neither do two in an array: an array element under null stands for a request only as Part I §1's
// -32600 or -32700, so the sender fails the copy as it does the object (stop_reason Stateful).
//
// Before round 7, relay_end took the write part's own outcome, ok, while the client was told both
// writes may have run; round 7 left error_code empty on an array, wrote an error of its own, and took
// the read part's stop_reason when the read part failed; round 8 wrote UNKNOWN_ERROR for one result
// under null or with no id, the write part's code for a reply the registry read no verdict in, where
// the documented code is C5's, and kept has_reply and reply_bytes. Before round 12, the sender paired
// an array of two results under null with the two writes and kept the copy (stop_reason Success).
func TestWriteBatchSplit_ARouterUnknownWriteElementMakesRelayEndWriteUnknown(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	twoWrites := "[" + sendRawTransactionRequest(`"w1"`, evmRawTx) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, evmOtherRawTx) + "]"
	// failingReads answers a request that holds a write with node, and every read with a gateway's 503.
	failingReads := func(node string) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			request, _ := io.ReadAll(r.Body)
			if strings.Contains(string(request), "eth_sendRawTransaction") {
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(node))
				return
			}
			w.WriteHeader(http.StatusServiceUnavailable)
			_, _ = w.Write([]byte("no healthy upstream"))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	answering := func(node string) string { return writeVerdictUpstream(t, http.StatusOK, node) }
	nullResult := `{"jsonrpc":"2.0","id":null,"result":"0x1234"}`
	for _, tc := range []struct {
		name, node       string
		upstream         func(string) string
		code, stopReason string
	}{
		{"one result under null", nullResult, answering, common.RouterErrorNodeServerError.Name, "Stateful"},
		{"one result with no id", `{"jsonrpc":"2.0","result":"0x1234"}`, answering, common.RouterErrorNodeServerError.Name, "Stateful"},
		{"an array of two results under null", "[" + nullResult + "," + nullResult + "]", answering, common.RouterErrorNodeServerError.Name, "Stateful"},
		{"an array of one result under null for two writes", "[" + nullResult + "]", answering, common.RouterErrorNodeServerError.Name, "Stateful"},
		{"one result under null, every read refused", nullResult, failingReads, common.RouterErrorNodeServerError.Name, "Stateful"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", twoWrites),
				tc.upstream(tc.node), tc.upstream(tc.node))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 3, read.body)
			for i, position := range []int{0, 2} {
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[position], &write), string(objects[position]))
				require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, write.Error.Code, string(objects[position]))
				require.Equal(t, writeOutcomeUnknown, write.Error.Data["write_outcome"])
				require.Equal(t, []string{evmRawTxHash0, evmOtherRawTxHash}[i], write.Error.Data["tx_hash"])
			}
			require.Equal(t, "unknown, -, unknown", read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, evmRawTxHash0+", -, "+evmOtherRawTxHash, read.header.Get(common.TX_HASH_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1)
			event := gjson.Parse(lines[0])
			require.Equal(t, relayOutcomeWriteUnknown, event.Get("outcome").String(), lines[0])
			require.Equal(t, tc.code, event.Get("error_code").String(), lines[0])
			require.True(t, strings.HasPrefix(event.Get("error").String(), "transaction status unclear: "), lines[0])
			require.Equal(t, tc.stopReason, event.Get("stop_reason").String(), lines[0])
			// has_reply is true exactly on ok and node_error, reply_bytes is absent when the client
			// got an error, write_unknown included, and served_by empty then (RELAY-END-EVENT.md).
			require.False(t, event.Get("has_reply").Bool(), lines[0])
			require.True(t, event.Get("has_reply").Exists(), lines[0])
			require.False(t, event.Get("reply_bytes").Exists(), lines[0])
			require.Empty(t, event.Get("served_by").String(), lines[0])
		})
	}
}

// A write no object names is told it was rejected only when the lone write's reader reads the object
// that names no request as a definite refusal (readJSONRPCAnswer, flaggedWriteAnswer): a -32600 or a
// -32602 refusing the whole part. Every other error under id null, a timeout, a gateway's internal
// error, a throttle, an upstream's connect error or a transaction already known, may have run, so each
// write gets the router's OUTCOME_UNKNOWN element with its hash, and relay_end says write_unknown.
// Before, any error under a 2xx read as a rejection: a client told "rejected" signs again and may pay
// twice.
func TestWriteBatchSplit_AnUnnamedErrorThatMayHaveRunLeavesEachWriteUnknown(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	twoWrites := "[" + sendRawTransactionRequest(`"w1"`, evmRawTx) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, evmOtherRawTx) + "]"
	for _, tc := range []struct {
		error   string
		outcome string
	}{
		{`{"code":-32002,"message":"request timed out"}`, writeOutcomeUnknown},
		{`{"code":-32603,"message":"Internal error"}`, writeOutcomeUnknown},
		{`{"code":-32005,"message":"limit exceeded"}`, writeOutcomeUnknown},
		{`{"code":-32000,"message":"upstream connect error or disconnect/reset before headers"}`, writeOutcomeUnknown},
		{`{"code":-32000,"message":"already known"}`, writeOutcomeUnknown},
		{`{"code":-32600,"message":"invalid request"}`, writeOutcomeRejected},
		{`{"code":-32602,"message":"invalid params"}`, writeOutcomeRejected},
	} {
		t.Run(tc.error, func(t *testing.T) {
			node := `{"jsonrpc":"2.0","id":null,"error":` + tc.error + `}`
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", twoWrites),
				writeVerdictUpstream(t, http.StatusOK, node), writeVerdictUpstream(t, http.StatusOK, node))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 3, read.body)
			code, relayOutcome := chainlib.RouterReplyOutcomeUnknown, relayOutcomeWriteUnknown
			if tc.outcome == writeOutcomeRejected {
				code, relayOutcome = chainlib.RouterReplyNodeReplyUnframed, relayOutcomeNodeError
			}
			for i, position := range []int{0, 2} {
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[position], &write), string(objects[position]))
				require.Equal(t, code.Code, write.Error.Code, string(objects[position]))
				require.Equal(t, code.Name, write.Error.Data["router_error"])
				require.Equal(t, tc.outcome, write.Error.Data["write_outcome"])
				require.Equal(t, []string{evmRawTxHash0, evmOtherRawTxHash}[i], write.Error.Data["tx_hash"])
				if tc.outcome == writeOutcomeRejected {
					require.Equal(t, "200", write.Error.Data["node_status"])
				}
			}
			require.Equal(t, tc.outcome+", -, "+tc.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, evmRawTxHash0+", -, "+evmOtherRawTxHash, read.header.Get(common.TX_HASH_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1)
			require.Equal(t, relayOutcome, gjson.Get(lines[0], "outcome").String(), lines[0])
		})
	}
}

// A part of one write goes alone, as a one-element batch. The one object its node answers with under id
// null or with no id (one object, not an array) follows the single-write rules: "A copy's non-array
// reply follows the single-write rules: it gives every write element that copy's verdict" (Part I R-O).
// Every copy here answers the same.
//
// Under a 2xx the write gets what the same reply gets when the write is sent alone, row for row, and
// each such row asserts the lone write's Router-Write-Outcome and relay_end beside the split's:
//
//   - the part stated it accepted ("already known"), or forwarded the node's reply without a verdict,
//     as main forwards a node's 2xx body on a chain whose write rows have not shipped (Part I R-L,
//     "When R-L applies": "the 2xx body is forwarded, with no Lava-Write-Outcome"; a nonce too low, an
//     "insufficient funds", a -32600 under null): the node's object, under the write's id, with the
//     part's verdict or none ("-");
//   - unknown: the router's unknown element (R-O: "a write element whose outcome is unknown: it gets
//     the router's unknown element"). A result under null and any object with no id member name no id
//     the router assigned (Part I §1, C5), so the sender fails that copy as unpaired and the write may
//     have run, as a lone write's does.
//
// Under any other status the object is not read: "A non-2xx copy is judged by its status alone until
// the chain's Layer 2 chapter ships, whatever its body says" (R-L). A 403 refuses the write, so it gets
// the router's NODE_REPLY_UNFRAMED element, "A write element rejected for which no copy returned an
// array element that rejects it (only non-array replies ...)" (R-O), relay_end node_error. A 400 or a
// 500 "may have run (everything else: every other non-2xx status, every 5xx included ...)", so it gets
// OUTCOME_UNKNOWN, relay_end write_unknown. Main's lone write reads such a body by the registry and
// forwards it (a deviation from R-L, left to a follow-up on the write path), so these rows assert R-L's
// verdict, not the lone write's.
//
// No chain's write rows have shipped: on one that has, the part states rejected for a rejection row
// under a 2xx, and the write gets NODE_REPLY_UNFRAMED. A node's array is read per element instead
// (TestWriteBatchSplit_AWritePartsArrayIsReadPerElement). A copy that disagrees is
// TestWriteBatchSplit_APartOfOneWritesErrorObjectIsForwardedOnlyWhenNoOtherCopyMayHaveRun's.
//
// Before round 12, a refusal the registry flags ("insufficient funds", -32600, -32602) got
// NODE_REPLY_UNFRAMED and rejected, and a nonce too low OUTCOME_UNKNOWN, where the lone write forwards
// the node's 2xx reply with no verdict. Round 12 also forwarded the node's object under a 400 or a 500
// with no verdict, as the lone write does, where R-L reads such a copy by its status alone.
func TestWriteBatchSplit_APartOfOneWriteTakesItsNodesOneObjectOnlyWhenItTookIt(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	result := `"result":"` + evmRawTxHash0 + `"`
	alreadyKnown := `"error":{"code":-32000,"message":"already known"}`
	insufficientFunds := `"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}`
	invalidRequest := `"error":{"code":-32600,"message":"invalid request"}`
	invalidParams := `"error":{"code":-32602,"message":"invalid params"}`
	nonceTooLow := `"error":{"code":-32000,"message":"nonce too low"}`
	underNull := func(member string) string { return `{"jsonrpc":"2.0","id":null,` + member + `}` }
	noID := func(member string) string { return `{"jsonrpc":"2.0",` + member + `}` }
	underW := func(member string) string { return `{"jsonrpc":"2.0","id":"w",` + member + `}` }
	for _, tc := range []struct {
		name   string
		status int
		node   string
		// want is the node's object the client gets under the write's id; "" when the write gets the
		// router's element for outcome.
		want    string
		outcome string
		// lone is Router-Write-Outcome for the same reply to the write sent alone, "" for none; read
		// under a 2xx only.
		lone         string
		relayOutcome string
	}{
		{"a result under null", http.StatusOK, underNull(result), "", writeOutcomeUnknown, writeOutcomeUnknown, relayOutcomeWriteUnknown},
		{"a result with no id", http.StatusOK, noID(result), "", writeOutcomeUnknown, writeOutcomeUnknown, relayOutcomeWriteUnknown},
		{"already known under null", http.StatusOK, underNull(alreadyKnown), underW(alreadyKnown), "", writeOutcomeAccepted, relayOutcomeNodeError},
		{"already known with no id", http.StatusOK, noID(alreadyKnown), "", writeOutcomeUnknown, writeOutcomeUnknown, relayOutcomeWriteUnknown},
		{"insufficient funds under null", http.StatusOK, underNull(insufficientFunds), underW(insufficientFunds), "", "", relayOutcomeNodeError},
		{"insufficient funds with no id", http.StatusOK, noID(insufficientFunds), "", writeOutcomeUnknown, writeOutcomeUnknown, relayOutcomeWriteUnknown},
		{"a -32600 under null", http.StatusOK, underNull(invalidRequest), underW(invalidRequest), "", "", relayOutcomeNodeError},
		{"a -32600 with no id", http.StatusOK, noID(invalidRequest), "", writeOutcomeUnknown, writeOutcomeUnknown, relayOutcomeWriteUnknown},
		{"a -32602 under null", http.StatusOK, underNull(invalidParams), underW(invalidParams), "", "", relayOutcomeNodeError},
		{"a nonce too low under null", http.StatusOK, underNull(nonceTooLow), underW(nonceTooLow), "", "", relayOutcomeNodeError},
		{"already known under null, HTTP 400", http.StatusBadRequest, underNull(alreadyKnown), "", writeOutcomeUnknown, "", relayOutcomeWriteUnknown},
		{"insufficient funds under null, HTTP 500", http.StatusInternalServerError, underNull(insufficientFunds), "", writeOutcomeUnknown, "", relayOutcomeWriteUnknown},
		{"a -32602 under null, HTTP 400", http.StatusBadRequest, underNull(invalidParams), "", writeOutcomeUnknown, "", relayOutcomeWriteUnknown},
		{"a nonce too low under null, HTTP 400", http.StatusBadRequest, underNull(nonceTooLow), "", writeOutcomeUnknown, "", relayOutcomeWriteUnknown},
		{"a JSON-RPC error under a 403", http.StatusForbidden, underNull(`"error":{"code":-32000,"message":"forbidden"}`), "", writeOutcomeRejected, "", relayOutcomeNodeError},
	} {
		t.Run(tc.name, func(t *testing.T) {
			under2xx := tc.status >= http.StatusOK && tc.status < http.StatusMultipleChoices
			var lone failedReplyClientRead
			var loneEvent gjson.Result
			var loneLine string
			if under2xx {
				relayEnds := captureRelayEnds(t)
				lone = startFailedReplyRouter(t, writeIface("jsonrpc", "ETH1", "jsonrpc", http.MethodPost, "/", sendRawTransactionRequest(`"w"`, evmRawTx)),
					writeVerdictUpstream(t, tc.status, tc.node), writeVerdictUpstream(t, tc.status, tc.node))()
				require.Equal(t, tc.lone, lone.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "the same reply to a lone write: %s", lone.body)
				loneLines := relayEnds()
				require.Len(t, loneLines, 1)
				loneLine = loneLines[0]
				loneEvent = gjson.Parse(loneLine)
			}

			relayEnds := captureRelayEnds(t)
			body := "[" + chainIDRequest + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]"
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", body),
				writeVerdictUpstream(t, tc.status, tc.node), writeVerdictUpstream(t, tc.status, tc.node))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 2, read.body)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]), "the read keeps its answer")
			if tc.want != "" {
				require.Equal(t, tc.want, string(objects[1]), "the node's object, under the write's id")
			} else {
				code := chainlib.RouterReplyOutcomeUnknown
				if tc.outcome == writeOutcomeRejected {
					code = chainlib.RouterReplyNodeReplyUnframed
				}
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[1], &write), string(objects[1]))
				require.JSONEq(t, `"w"`, string(write.ID))
				require.Equal(t, code.Code, write.Error.Code, string(objects[1]))
				require.Equal(t, code.Name, write.Error.Data["router_error"])
				require.Equal(t, tc.outcome, write.Error.Data["write_outcome"])
				require.Equal(t, evmRawTxHash0, write.Error.Data["tx_hash"], "the write's own hash")
				require.Equal(t, read.guid, write.Error.Data["guid"])
				if tc.outcome == writeOutcomeRejected {
					require.Equal(t, strconv.Itoa(tc.status), write.Error.Data["node_status"])
				}
			}
			lines := relayEnds()
			require.Len(t, lines, 1)
			event := gjson.Parse(lines[0])
			require.Equal(t, tc.relayOutcome, event.Get("outcome").String(), lines[0])
			if tc.relayOutcome == relayOutcomeWriteUnknown {
				require.True(t, strings.HasPrefix(event.Get("error").String(), "transaction status unclear: "), lines[0])
				require.False(t, event.Get("has_reply").Bool(), lines[0])
				require.NotEmpty(t, event.Get("error_code").String(), lines[0])
			}
			if !under2xx {
				// R-L's verdict by the copy's status, in the write's place.
				require.Equal(t, "-, "+tc.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "the write's verdict by its status")
				require.Equal(t, "-, "+evmRawTxHash0, read.header.Get(common.TX_HASH_HEADER_NAME), "the write's own hash")
				return
			}
			// The write's place in each list is the lone write's value, "-" for none; a list of "-" alone
			// is left out.
			listOf := func(lone string) string {
				if lone == "" {
					return ""
				}
				return "-, " + lone
			}
			require.Equal(t, listOf(tc.lone), read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "the lone write's outcome, in the write's place")
			require.Equal(t, listOf(lone.header.Get(common.TX_HASH_HEADER_NAME)), read.header.Get(common.TX_HASH_HEADER_NAME), "the lone write's hash, in the write's place")
			require.Equal(t, loneEvent.Get("outcome").String(), event.Get("outcome").String(), "the lone write's relay_end: %s", loneLine)
			if tc.relayOutcome == relayOutcomeWriteUnknown {
				// A lone write_unknown names no code for these attempts (relayEndWriteUnknownCode); the
				// split names the attempt whose copy may have run, here C5's (splitWriteUnknownCode).
				require.Equal(t, common.RouterErrorNodeServerError.Name, event.Get("error_code").String(), lines[0])
			} else {
				require.Equal(t, loneEvent.Get("error_code").String(), event.Get("error_code").String(), "the lone write's relay_end: %s", loneLine)
			}
		})
	}
}

// A split batch's part of one write goes as a one-element batch, and its node's array is read per
// element (Part I R-O, "Each write element gets its R-L outcome across every copy"): "A copy's array is
// read per element: a well-formed element matched by id keeps its own verdict; an element missing from
// it, or present with an id the router did not send, is may have run for that copy".
//
//   - An element under the router's id for the write keeps its own verdict: a result accepted, an
//     "insufficient funds" forwarded as the node's element.
//   - An element under id null, with no id member or under another id is no answer for the write,
//     whatever it says: that copy may have run, so the write gets the router's OUTCOME_UNKNOWN element
//     and relay_end says write_unknown. The copy "still counts once as C5 for scoring and N" (R-O): its
//     attempt is NODE_SERVER_ERROR.
//   - Part I §1's exception: "a batch element answered id: null with -32600 or -32700 matches the
//     element the router forwarded as the caller wrote it, not a valid Request object, and is C2". That
//     element is the write's own refusal, forwarded untouched, id null (R-O: "when a copy did return
//     such an element, that node element is forwarded"; "Every element is a node's own element,
//     untouched"), with no Router-Write-Outcome, as any node element forwarded on this chain, and
//     relay_end files the node's error, when no other copy took the write or may have run, as here,
//     where both copies answer alike (R-O: "an element with an error is forwarded only when every other
//     copy has come back without a result element and none may have run";
//     TestWriteBatchSplit_APartOfOneWritesNullIDRefusalIsForwardedOnlyWhenNoOtherCopyMayHaveRun). A
//     -32600 with no id member is not §1's case: unknown.
//   - An array of two or more for one write is unpaired (C5): unknown.
//
// Before, the sender took the one element out of the array whatever its id, and the write read it as a
// lone write's answer: a result or "already known" under null accepted, an "insufficient funds" under
// null rejected (NODE_REPLY_UNFRAMED), and a -32600 or -32700 under null NODE_REPLY_UNFRAMED in place
// of the node's element.
func TestWriteBatchSplit_AWritePartsArrayIsReadPerElement(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	result := `"result":"` + evmRawTxHash0 + `"`
	alreadyKnown := `"error":{"code":-32000,"message":"already known"}`
	insufficientFunds := `"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}`
	invalidRequest := `"error":{"code":-32600,"message":"invalid request"}`
	parseError := `"error":{"code":-32700,"message":"parse error"}`
	nonceTooLow := `"error":{"code":-32000,"message":"nonce too low"}`
	under := func(id, member string) string { return `{"jsonrpc":"2.0","id":` + id + `,` + member + `}` }
	noID := func(member string) string { return `{"jsonrpc":"2.0",` + member + `}` }
	for _, tc := range []struct {
		name   string
		status int
		node   string // {id} is the router's id for the write
		// want is the node's element the client gets for the write; "" for the router's
		// OUTCOME_UNKNOWN element.
		want                    string
		header                  string // Router-Write-Outcome
		relayOutcome, errorCode string
	}{
		{"its own result", http.StatusOK, "[" + under("{id}", result) + "]", under(`"w"`, result), "-, accepted", relayOutcomeOK, ""},
		{"its own insufficient funds", http.StatusOK, "[" + under("{id}", insufficientFunds) + "]", under(`"w"`, insufficientFunds), "", relayOutcomeNodeError, "CHAIN_INSUFFICIENT_FUNDS"},
		{"a result under null", http.StatusOK, "[" + under("null", result) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"a result with no id", http.StatusOK, "[" + noID(result) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"a result under another id", http.StatusOK, "[" + under("999", result) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"already known under null", http.StatusOK, "[" + under("null", alreadyKnown) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"already known with no id", http.StatusOK, "[" + noID(alreadyKnown) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"insufficient funds under null", http.StatusOK, "[" + under("null", insufficientFunds) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"a nonce too low under null", http.StatusOK, "[" + under("null", nonceTooLow) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"a -32600 with no id", http.StatusOK, "[" + noID(invalidRequest) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"a -32600 under null", http.StatusOK, "[" + under("null", invalidRequest) + "]", under("null", invalidRequest), "", relayOutcomeNodeError, common.RouterErrorUserInvalidRequest.Name},
		{"a -32700 under null", http.StatusOK, "[" + under("null", parseError) + "]", under("null", parseError), "", relayOutcomeNodeError, common.RouterErrorUserParseError.Name},
		{"two results under null", http.StatusOK, "[" + under("null", result) + "," + under("null", result) + "]", "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name},
		{"two already known under null, HTTP 400", http.StatusBadRequest, "[" + under("null", alreadyKnown) + "," + under("null", alreadyKnown) + "]", "", "-, unknown", relayOutcomeWriteUnknown, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			body := "[" + chainIDRequest + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]"
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", body),
				writeVerdictUpstream(t, tc.status, tc.node), writeVerdictUpstream(t, tc.status, tc.node))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 2, read.body)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]), "the read keeps its answer")
			if tc.want != "" {
				require.Equal(t, tc.want, string(objects[1]), "the node's element for the write, untouched")
			} else {
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[1], &write), string(objects[1]))
				require.JSONEq(t, `"w"`, string(write.ID))
				require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, write.Error.Code, string(objects[1]))
				require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Name, write.Error.Data["router_error"])
				require.Equal(t, writeOutcomeUnknown, write.Error.Data["write_outcome"])
				require.Equal(t, evmRawTxHash0, write.Error.Data["tx_hash"], "the write's own hash")
				require.Equal(t, read.guid, write.Error.Data["guid"])
			}
			require.Equal(t, tc.header, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1)
			event := gjson.Parse(lines[0])
			require.Equal(t, tc.relayOutcome, event.Get("outcome").String(), lines[0])
			if tc.errorCode != "" {
				require.Equal(t, tc.errorCode, event.Get("error_code").String(), lines[0])
			}
			if tc.relayOutcome == relayOutcomeWriteUnknown {
				require.True(t, strings.HasPrefix(event.Get("error").String(), "transaction status unclear: "), lines[0])
				require.False(t, event.Get("has_reply").Bool(), lines[0])
			}
		})
	}
}

// Part I §1's null-id element answering a part of one write, "a batch element answered id: null with
// -32600 or -32700 ... is C2", is that copy refusing the write. It is forwarded only as R-O's element
// rule for a chain whose write rows have not shipped lets it: "an element with an error is forwarded
// only when every other copy has come back without a result element and none may have run; otherwise
// the slot follows the single-write rule". So the write gets its R-L outcome across every copy (R-O,
// "Each write element gets its R-L outcome across every copy: accepted if any copy took it, then
// unknown, rejected and not_sent in R-L's order"):
//
//   - another copy may have run (a 503, a timeout): the router's OUTCOME_UNKNOWN element, "-, unknown",
//     relay_end write_unknown;
//   - another copy took it ("already known" or a result under the write's own id): that copy's element,
//     accepted;
//   - every other copy refused it too (a 403, the same element): the node's element, untouched, id null
//     included, with no Router-Write-Outcome ("Its place in Lava-Write-Outcome reads -").
//
// Each row whose copies answer differently runs with A back first and with B back first, the other
// copy held back 200 ms; a copy that never answers can only come back second.
//
// Before, that element named the write whatever the other copies said, so beside a 503 the client got
// the node's refusal, no outcome, and relay_end node_error, for a write another node may have run.
func TestWriteBatchSplit_APartOfOneWritesNullIDRefusalIsForwardedOnlyWhenNoOtherCopyMayHaveRun(t *testing.T) {
	invalidRequest := `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`
	parseError := `{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`
	alreadyKnown := `{"jsonrpc":"2.0","id":{id},"error":{"code":-32000,"message":"already known"}}`
	ownResult := `{"jsonrpc":"2.0","id":{id},"result":"` + evmRawTxHash0 + `"}`
	refusal := writeCopyAnswer{status: http.StatusOK, body: "[" + invalidRequest + "]"}
	requireWriteCopiesRead(t, []writeCopiesCase{
		{"A -32600, B 503", refusal, writeCopyAnswer{status: http.StatusServiceUnavailable, body: "no healthy upstream"}, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServiceUnavailable.Name, true},
		{"A -32700, B 503", writeCopyAnswer{status: http.StatusOK, body: "[" + parseError + "]"}, writeCopyAnswer{status: http.StatusServiceUnavailable, body: "no healthy upstream"}, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServiceUnavailable.Name, true},
		{"A -32600, B timeout", refusal, writeCopyAnswer{hangs: true}, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorContextDeadline.Name, false},
		{"A -32600, B already known", refusal, writeCopyAnswer{status: http.StatusOK, body: "[" + alreadyKnown + "]"}, `{"jsonrpc":"2.0","id":"w","error":{"code":-32000,"message":"already known"}}`, "-, accepted", relayOutcomeNodeError, "CHAIN_TX_ALREADY_KNOWN", true},
		{"A -32600, B its result", refusal, writeCopyAnswer{status: http.StatusOK, body: "[" + ownResult + "]"}, `{"jsonrpc":"2.0","id":"w","result":"` + evmRawTxHash0 + `"}`, "-, accepted", relayOutcomeOK, "", true},
		{"A -32600, B 403", refusal, writeCopyAnswer{status: http.StatusForbidden, body: "forbidden"}, invalidRequest, "", relayOutcomeNodeError, common.RouterErrorUserInvalidRequest.Name, true},
		{"A -32600, B -32600", refusal, refusal, invalidRequest, "", relayOutcomeNodeError, common.RouterErrorUserInvalidRequest.Name, false},
	})
}

// A part of one write whose copy A answers 200 with one JSON-RPC error object under id null, which its
// part forwards with no verdict as main's lone write does ("insufficient funds", a nonce too low; Part
// I R-L, "When R-L applies": "the 2xx body is forwarded, with no Lava-Write-Outcome"), takes that object
// only when no other copy took the write or may have run. R-O, on a chain whose write rows have not
// shipped: "an element with an error is forwarded only when every other copy has come back without a
// result element and none may have run; otherwise the slot follows the single-write rule". R-L leaves
// the case to R&D ("When another copy of the same write may have run, what main does is for R&D to
// confirm"), and R&D's call is may have run: "unknown - no copy took it, and at least one copy may have
// run - including a rejection beside such a copy". So:
//
//   - B may have run (a 503, a 500, no answer in time, a 2xx not in the protocol's shape (a result
//     under null, C5), or a 400, read by its status alone: "A non-2xx copy is judged by its status
//     alone ..., whatever its body says"): the router's OUTCOME_UNKNOWN
//     element, "-, unknown", relay_end write_unknown with error_code naming B's attempt, not A's error
//     (B's 400 attempt reads "insufficient funds" by the registry, as A's does);
//   - B took it (its result under the write's own id): B's element, accepted;
//   - B refused it (a 403): A's object, under the write's id, with no Router-Write-Outcome.
//
// Each row whose copies answer differently runs with A back first and with B back first.
//
// Before, A's object went under the write's id whatever B said, so beside a 503 the client got the
// node's "insufficient funds", no outcome, and relay_end node_error, for a write another node may have
// run. Main's lone write still forwards a 2xx reply beside a copy that may have run (MAG-5232 test 10).
func TestWriteBatchSplit_APartOfOneWritesErrorObjectIsForwardedOnlyWhenNoOtherCopyMayHaveRun(t *testing.T) {
	insufficientFunds := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
	nonceTooLow := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"nonce too low"}}`
	ownResult := `{"jsonrpc":"2.0","id":{id},"result":"` + evmRawTxHash0 + `"}`
	underW := func(object string) string { return strings.Replace(object, `"id":null`, `"id":"w"`, 1) }
	funds := writeCopyAnswer{status: http.StatusOK, body: insufficientFunds}
	unavailable := writeCopyAnswer{status: http.StatusServiceUnavailable, body: "no healthy upstream"}
	requireWriteCopiesRead(t, []writeCopiesCase{
		{"A insufficient funds, B 503", funds, unavailable, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServiceUnavailable.Name, true},
		{"A nonce too low, B 503", writeCopyAnswer{status: http.StatusOK, body: nonceTooLow}, unavailable, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServiceUnavailable.Name, true},
		{"A insufficient funds, B 500", funds, writeCopyAnswer{status: http.StatusInternalServerError, body: "internal server error"}, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeInternalError.Name, true},
		{"A insufficient funds, B timeout", funds, writeCopyAnswer{hangs: true}, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorContextDeadline.Name, false},
		{"A insufficient funds, B 400 insufficient funds", funds, writeCopyAnswer{status: http.StatusBadRequest, body: insufficientFunds}, "", "-, unknown", relayOutcomeWriteUnknown, "CHAIN_INSUFFICIENT_FUNDS", true},
		{"A insufficient funds, B a result under null", funds, writeCopyAnswer{status: http.StatusOK, body: `{"jsonrpc":"2.0","id":null,"result":"` + evmRawTxHash0 + `"}`}, "", "-, unknown", relayOutcomeWriteUnknown, common.RouterErrorNodeServerError.Name, true},
		{"A insufficient funds, B its result", funds, writeCopyAnswer{status: http.StatusOK, body: "[" + ownResult + "]"}, `{"jsonrpc":"2.0","id":"w","result":"` + evmRawTxHash0 + `"}`, "-, accepted", relayOutcomeOK, "", true},
		{"A insufficient funds, B 403", funds, writeCopyAnswer{status: http.StatusForbidden, body: "forbidden"}, underW(insufficientFunds), "", relayOutcomeNodeError, "CHAIN_INSUFFICIENT_FUNDS", true},
		{"A insufficient funds, B insufficient funds", funds, funds, underW(insufficientFunds), "", relayOutcomeNodeError, "CHAIN_INSUFFICIENT_FUNDS", false},
	})
}

// writeCopyAnswer is how one upstream answers a split batch's write part: status and body, or never
// (hangs). A body's "{id}" is the router's id for the write.
type writeCopyAnswer struct {
	status int
	body   string
	hangs  bool
}

// writeCopiesCase is a part of one write, [eth_chainId, eth_sendRawTransaction "w"], whose two copies
// answer a and b: the write's element the client gets (want; "" for the router's OUTCOME_UNKNOWN
// element), Router-Write-Outcome, and relay_end's outcome and error_code ("" for any).
type writeCopiesCase struct {
	name                    string
	a, b                    writeCopyAnswer
	want                    string
	header                  string
	relayOutcome, errorCode string
	bothOrders              bool
}

// requireWriteCopiesRead runs each case three times with A back first and, for a case whose copies
// answer differently, with B back first, the other copy held back 200 ms; a copy that never answers can
// only come back second.
func requireWriteCopiesRead(t *testing.T, cases []writeCopiesCase) {
	t.Helper()
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const later = 200 * time.Millisecond
	upstream := func(a writeCopyAnswer, delay time.Duration) string {
		if a.hangs {
			return hangingWriteUpstream(t)
		}
		return writeVerdictUpstreamAfter(t, a.status, a.body, delay)
	}
	for _, tc := range cases {
		orders := []string{"A back first"}
		if tc.bothOrders {
			orders = append(orders, "B back first")
		}
		for _, order := range orders {
			t.Run(tc.name+", "+order, func(t *testing.T) {
				for run := 0; run < 3; run++ {
					aDelay, bDelay := time.Duration(0), later
					if order == "B back first" {
						aDelay, bDelay = later, 0
					}
					relayEnds := captureRelayEnds(t)
					body := "[" + chainIDRequest + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]"
					read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", body), upstream(tc.a, aDelay), upstream(tc.b, bDelay))()
					require.Equal(t, http.StatusOK, read.status, "run %d: %s", run, read.body)
					objects := batchReplyObjects(t, read)
					require.Len(t, objects, 2, read.body)
					require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]), "the read keeps its answer")
					if tc.want != "" {
						require.Equal(t, tc.want, string(objects[1]), "run %d: the node's element for the write", run)
					} else {
						var write routerWriteReply
						require.NoError(t, json.Unmarshal(objects[1], &write), string(objects[1]))
						require.JSONEq(t, `"w"`, string(write.ID))
						require.Equal(t, chainlib.RouterReplyOutcomeUnknown.Code, write.Error.Code, "run %d: %s", run, objects[1])
						require.Equal(t, writeOutcomeUnknown, write.Error.Data["write_outcome"])
						require.Equal(t, evmRawTxHash0, write.Error.Data["tx_hash"])
					}
					require.Equal(t, tc.header, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "run %d", run)
					lines := relayEnds()
					require.Len(t, lines, 1)
					event := gjson.Parse(lines[0])
					require.Equal(t, tc.relayOutcome, event.Get("outcome").String(), "run %d: %s", run, lines[0])
					if tc.errorCode != "" {
						require.Equal(t, tc.errorCode, event.Get("error_code").String(), "run %d: %s", run, lines[0])
					}
				}
			})
		}
	}
}

// A copy whose one-element array held Part I §1's null-id -32600 / -32700 refuses the write, whatever
// the registry reads the code as: the element "is C2" (§1), the node's word that it could not read the
// write. Today the registry also flags both codes as a node's answer on a write; ticket 5248's PR
// (#956) reads -32600 as NODE_REFUSED_REQUEST, which this verdict does not depend on. The verdict needs
// no object: none here.
func TestCopyWriteVerdict_PartIS1sNullIDRefusalRefusesTheWriteWhateverTheRegistryReads(t *testing.T) {
	rpcss := &RPCSmartRouterServer{}
	require.Equal(t, writeOutcomeRejected, rpcss.copyWriteVerdict(writeCopy{status: http.StatusOK, nullIDRefusal: true}, 0))
	require.Equal(t, writeOutcomeUnknown, rpcss.copyWriteVerdict(writeCopy{status: http.StatusOK}, 0), "a copy with no object for the write may have run")
}

// A read part's one-element array is held to the router's ids as any batch reply is: an element under
// id null that is not Part I §1's -32600 / -32700 matches no request element, "2xx whose body is not
// the protocol's shape (... an element whose id matches no request element, included: C5 at once ...)"
// (Part I §1). So a read part answered by [{"id":null,"result":...}] reads as one answered by the same
// object alone (Part I §1, C5): each attempt NODE_SERVER_ERROR, the read asked of the other provider as
// a single read is, and the node's result still the read's answer, under its id, when no provider
// answers otherwise (Part IV §3.7, "If any provider replied, the client gets that reply"). The write is
// answered under its own id.
//
// Before, the element stood for the read and paired: the first provider's attempt was the read's
// answer, not C5, and no other provider was asked.
func TestWriteBatchSplit_AReadPartsNullIDElementIsC5AndStillTheReadsAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	upstream := func(readReply string) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			request, _ := io.ReadAll(r.Body)
			w.Header().Set("Content-Type", "application/json")
			if strings.Contains(string(request), "eth_sendRawTransaction") {
				_, _ = w.Write([]byte(`[{"jsonrpc":"2.0","id":` + gjson.GetBytes(request, "0.id").Raw + `,"result":"` + evmRawTxHash0 + `"}]`))
				return
			}
			_, _ = w.Write([]byte(readReply))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	body := "[" + chainIDRequest + "," + sendRawTransactionRequest(`"w"`, evmRawTx) + "]"
	readPart := func(t *testing.T, readReply string) (read failedReplyClientRead, codes []string) {
		t.Helper()
		relayEnds := captureRelayEnds(t)
		read = startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", body), upstream(readReply), upstream(readReply))()
		guid, err := strconv.ParseUint(read.guid, 10, 64)
		require.NoError(t, err)
		for _, attempt := range gjson.Get(onlyRelayEnd(t, relayEnds(), guid), "attempts").Array() {
			if attempt.Get("part").String() == "read" {
				codes = append(codes, attempt.Get("error_code").String())
			}
		}
		return read, codes
	}
	inArray, arrayCodes := readPart(t, `[{"jsonrpc":"2.0","id":null,"result":"0x1"}]`)
	alone, aloneCodes := readPart(t, `{"jsonrpc":"2.0","id":null,"result":"0x1"}`)
	require.Equal(t, http.StatusOK, inArray.status, inArray.body)
	objects := batchReplyObjects(t, inArray)
	require.Len(t, objects, 2, inArray.body)
	require.Equal(t, `{"jsonrpc":"2.0","id":"r","result":"0x1"}`, string(objects[0]), "the read's node answer, under the read's id")
	require.Equal(t, `{"jsonrpc":"2.0","id":"w","result":"`+evmRawTxHash0+`"}`, string(objects[1]))
	require.Equal(t, "-, accepted", inArray.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, alone.body, inArray.body, "the client gets what the same object alone gets")
	require.Equal(t, []string{common.RouterErrorNodeServerError.Name, common.RouterErrorNodeServerError.Name}, arrayCodes,
		"each attempt is C5, and the read is asked of the other provider")
	require.Equal(t, aloneCodes, arrayCodes, "as for the same object alone")
}

// A write of a part of several that no object names is never told it was rejected on an answer that
// says its slot is used, nor on an object of an array that names no write:
//
//   - one object answering the part (not an array) follows the single-write rules (Part I R-O): a
//     refusal the registry flags is rejected, NODE_REPLY_UNFRAMED, but "a 'slot already used' answer
//     ('nonce too low', ...) on a write is may have run, never a refusal" (Part I change log, 4 Nov), at
//     any status, so a nonce too low under 200 or 500 leaves each write unknown;
//   - in an array, "an element missing from it, or present with an id the router did not send, is may
//     have run for that copy" (R-O): an object under null answers no write, whatever it says and in
//     whatever order it comes, so each write is unknown, even beside a refusal the registry flags;
//   - a 401, 402 or 403 is read by its status, whatever the body: rejected.
//
// Before, a nonce too low under null read as the node refusing the part (the registry flags it) and
// each write was told rejected: a client signs again and may pay twice. In an array only the first
// object that names no write was read, so [nonce too low, w2's hash] told w2 it was rejected although
// the node returned its hash, and the same two objects swapped said unknown.
func TestWriteBatchSplit_ASlotUsedAnswerOrAnArraysUnnamedObjectNeverRejectsAWrite(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	twoWrites := "[" + sendRawTransactionRequest(`"w1"`, evmRawTx) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, evmOtherRawTx) + "]"
	nonceTooLow := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"nonce too low"}}`
	insufficientFunds := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
	w2sHash := `{"jsonrpc":"2.0","id":null,"result":"` + evmOtherRawTxHash + `"}`
	for _, tc := range []struct {
		name    string
		status  int
		node    string
		outcome string
	}{
		{"(a) one nonce too low, HTTP 200", http.StatusOK, nonceTooLow, writeOutcomeUnknown},
		{"(b) one nonce too low, HTTP 500", http.StatusInternalServerError, nonceTooLow, writeOutcomeUnknown},
		{"(c) one insufficient funds, HTTP 200", http.StatusOK, insufficientFunds, writeOutcomeRejected},
		{"(d) [nonce too low, w2's hash], HTTP 200", http.StatusOK, "[" + nonceTooLow + "," + w2sHash + "]", writeOutcomeUnknown},
		{"(d) [w2's hash, nonce too low], HTTP 200", http.StatusOK, "[" + w2sHash + "," + nonceTooLow + "]", writeOutcomeUnknown},
		{"(e) [insufficient funds, insufficient funds], HTTP 200", http.StatusOK, "[" + insufficientFunds + "," + insufficientFunds + "]", writeOutcomeUnknown},
		{"(f) one JSON-RPC error, HTTP 403", http.StatusForbidden, `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"forbidden"}}`, writeOutcomeRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", twoWrites),
				writeVerdictUpstream(t, tc.status, tc.node), writeVerdictUpstream(t, tc.status, tc.node))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 3, read.body)
			code, relayOutcome := chainlib.RouterReplyOutcomeUnknown, relayOutcomeWriteUnknown
			if tc.outcome == writeOutcomeRejected {
				code, relayOutcome = chainlib.RouterReplyNodeReplyUnframed, relayOutcomeNodeError
			}
			for i, position := range []int{0, 2} {
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(objects[position], &write), string(objects[position]))
				require.Equal(t, code.Code, write.Error.Code, string(objects[position]))
				require.Equal(t, code.Name, write.Error.Data["router_error"])
				require.Equal(t, tc.outcome, write.Error.Data["write_outcome"])
				require.Equal(t, []string{evmRawTxHash0, evmOtherRawTxHash}[i], write.Error.Data["tx_hash"])
				if tc.outcome == writeOutcomeRejected {
					require.Equal(t, strconv.Itoa(tc.status), write.Error.Data["node_status"])
				}
			}
			require.Equal(t, tc.outcome+", -, "+tc.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, evmRawTxHash0+", -, "+evmOtherRawTxHash, read.header.Get(common.TX_HASH_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1)
			require.Equal(t, relayOutcome, gjson.Get(lines[0], "outcome").String(), lines[0])
		})
	}
}

// hangingWriteUpstream answers reads with their recorded answer and never answers a request that holds
// a write: it holds it until the router gives up on it.
func hangingWriteUpstream(t *testing.T) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, _ := io.ReadAll(r.Body)
		if strings.Contains(string(request), "eth_sendRawTransaction") {
			select {
			case <-r.Context().Done():
			case <-time.After(5 * time.Second):
			}
			return
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + gjson.GetBytes(request, "id").Raw + `,"result":` + recordedAnswer(gjson.GetBytes(request, "method").String()) + `}`))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// A write no element names gets its R-L outcome across every copy of its part, not the outcome of
// the one copy whose reply the part forwarded: "Each write element gets its R-L outcome across every
// copy: accepted if any copy took it, then unknown, rejected and not_sent in R-L's order" (Part I R-O).
// Each copy is read for the write as the single-write rules read it: a 401, 402 or 403 refuses it, an
// array that holds no element for it may have run, one object is the node's answer only when the
// registry flags it as a refusal and it does not say the transaction's slot is used. Unknown when any
// copy may have run, else rejected when any copy refused it. Each row whose copies answer differently
// runs with A back first and with B back first, the other copy held back 200 ms: the verdict, the
// rejected element's node_status (the forwarded copy's status) and relay_end's error_code are the
// same in both orders. A row whose copy never answers can only come back second, and runs fewer
// times, as each run waits out the write budget.
//
// This reads a write the forwarded reply holds no element for. A write the forwarded copy's per-id
// array names keeps that copy's element, as main's write-only batch does; no row here pins that.
//
// A 403 refuses the write whatever its body, an array included: beside an "insufficient funds" under
// 200 (the part forwards the node's answer and states no verdict), the 403 array's copy is rejected.
// Two 403 arrays are rejected by the part's own verdict (every copy refused, R-L), before any copy is
// read for the write.
//
// Before, the verdict was the forwarded copy's: beside a nonce too low or an "already known" on the
// other upstream, an "insufficient funds" told each write rejected whenever it came back first, so a
// client signed again a transaction another node may have run.
func TestWriteBatchSplit_AWriteNoElementNamesIsReadAcrossEveryCopy(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	twoWrites := "[" + sendRawTransactionRequest(`"w1"`, evmRawTx) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, evmOtherRawTx) + "]"
	nonceTooLow := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"nonce too low"}}`
	insufficientFunds := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"insufficient funds for gas * price + value"}}`
	alreadyKnown := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"already known"}}`
	forbidden := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"forbidden"}}`
	// later is how long the copy that must come back second waits before it answers: well inside the
	// write budget (6 x 300 ms), so the part still reads both copies.
	const later = 200 * time.Millisecond
	type answer struct {
		status int
		body   string
		hangs  bool // never answers the write
	}
	upstream := func(a answer, delay time.Duration) string {
		if a.hangs {
			return hangingWriteUpstream(t)
		}
		return writeVerdictUpstreamAfter(t, a.status, a.body, delay)
	}
	for _, tc := range []struct {
		name    string
		a, b    answer
		outcome string
		// nodeStatus is a rejected element's node_status, the status of the copy the part forwarded;
		// an unknown element carries none.
		nodeStatus string
		// errorCode is relay_end's error_code; "" leaves it unasserted.
		errorCode string
		// bothOrders runs the row with A back first and with B back first. A row whose copies answer
		// alike has no order to force, and one whose copy never answers can only come back second.
		bothOrders bool
		runs       int
	}{
		{"A nonce too low, B insufficient funds", answer{status: http.StatusOK, body: nonceTooLow}, answer{status: http.StatusOK, body: insufficientFunds}, writeOutcomeUnknown, "", common.RouterErrorNodeServerError.Name, true, 10},
		{"A already known, B insufficient funds", answer{status: http.StatusOK, body: alreadyKnown}, answer{status: http.StatusOK, body: insufficientFunds}, writeOutcomeUnknown, "", common.RouterErrorNodeServerError.Name, true, 10},
		{"A 403, B insufficient funds", answer{status: http.StatusForbidden, body: forbidden}, answer{status: http.StatusOK, body: insufficientFunds}, writeOutcomeRejected, "200", common.RouterErrorChainInsufficientFunds.Name, true, 10},
		{"A 403 array, B insufficient funds", answer{status: http.StatusForbidden, body: "[" + forbidden + "]"}, answer{status: http.StatusOK, body: insufficientFunds}, writeOutcomeRejected, "200", common.RouterErrorChainInsufficientFunds.Name, true, 10},
		// The 503's code names why the write may have run; the 403 refused it.
		{"A 403, B 503", answer{status: http.StatusForbidden, body: forbidden}, answer{status: http.StatusServiceUnavailable, body: "no healthy upstream"}, writeOutcomeUnknown, "", common.RouterErrorNodeServiceUnavailable.Name, true, 10},
		{"A insufficient funds, B timeout", answer{status: http.StatusOK, body: insufficientFunds}, answer{hangs: true}, writeOutcomeUnknown, "", common.RouterErrorContextDeadline.Name, false, 5},
		{"A insufficient funds, B insufficient funds", answer{status: http.StatusOK, body: insufficientFunds}, answer{status: http.StatusOK, body: insufficientFunds}, writeOutcomeRejected, "200", common.RouterErrorChainInsufficientFunds.Name, false, 10},
		// The part's own code for two 403 arrays is main's reading of the body, which ticket 5248's
		// PR (#956) makes the refusal verdict by status: left unasserted.
		{"A 403 array, B 403 array", answer{status: http.StatusForbidden, body: "[" + forbidden + "]"}, answer{status: http.StatusForbidden, body: "[" + forbidden + "]"}, writeOutcomeRejected, "403", "", false, 10},
	} {
		orders := []string{"A back first"}
		if tc.bothOrders {
			orders = append(orders, "B back first")
		}
		for _, order := range orders {
			t.Run(tc.name+", "+order, func(t *testing.T) {
				code, relayOutcome := chainlib.RouterReplyOutcomeUnknown, relayOutcomeWriteUnknown
				if tc.outcome == writeOutcomeRejected {
					code, relayOutcome = chainlib.RouterReplyNodeReplyUnframed, relayOutcomeNodeError
				}
				for run := 0; run < tc.runs; run++ {
					aDelay, bDelay := time.Duration(0), later
					if order == "B back first" {
						aDelay, bDelay = later, 0
					}
					relayEnds := captureRelayEnds(t)
					read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", twoWrites), upstream(tc.a, aDelay), upstream(tc.b, bDelay))()
					require.Equal(t, http.StatusOK, read.status, "run %d: %s", run, read.body)
					objects := batchReplyObjects(t, read)
					require.Len(t, objects, 3, read.body)
					for i, position := range []int{0, 2} {
						var write routerWriteReply
						require.NoError(t, json.Unmarshal(objects[position], &write), string(objects[position]))
						require.Equal(t, code.Code, write.Error.Code, "run %d: %s", run, objects[position])
						require.Equal(t, code.Name, write.Error.Data["router_error"])
						require.Equal(t, tc.outcome, write.Error.Data["write_outcome"])
						require.Equal(t, []string{evmRawTxHash0, evmOtherRawTxHash}[i], write.Error.Data["tx_hash"])
						require.Equal(t, tc.nodeStatus, write.Error.Data["node_status"], "run %d: %s", run, objects[position])
					}
					require.Equal(t, tc.outcome+", -, "+tc.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "run %d", run)
					lines := relayEnds()
					require.Len(t, lines, 1)
					require.Equal(t, relayOutcome, gjson.Get(lines[0], "outcome").String(), "run %d: %s", run, lines[0])
					if tc.errorCode != "" {
						require.Equal(t, tc.errorCode, gjson.Get(lines[0], "error_code").String(), "run %d: %s", run, lines[0])
					}
				}
			})
		}
	}
}

// A split batch whose writes the router told rejected from one object its node answered (not an
// array), "insufficient funds" under null on every copy, writes the relay_end a lone write refused with
// the same object writes: node_error, the object's registry verdict as error_code, and the node's
// message as error, masked as a lone write's is (a url's path withheld). Before,
// it carried the write part's own NODE_SERVER_ERROR and "malformed JSON-RPC batch response: expected
// '[' ...", a code and a sentence about the batch's shape beside a client told the node refused it.
func TestWriteBatchSplit_AWriteRejectedFromOneObjectLogsItAsALoneWriteDoes(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	twoWrites := "[" + sendRawTransactionRequest(`"w1"`, evmRawTx) + "," + chainIDRequest + "," + sendRawTransactionRequest(`"w2"`, evmOtherRawTx) + "]"
	loneWrite := sendRawTransactionRequest(`1`, evmRawTx)
	for _, tc := range []struct {
		name    string
		status  int
		message string
	}{
		{"insufficient funds", http.StatusOK, "insufficient funds for gas * price + value"},
		{"insufficient funds that names a url with a key", http.StatusOK, "insufficient funds for gas * price + value (via https://node.example/v3/k3y0123456789abcdef)"},
		// No literal code: a 401, 402 or 403 is decided by its status whatever the body (Part I), which
		// ticket 5248's PR (#956) makes the refusal verdict ahead of spec rows. Main still reads this
		// body (NODE_SERVER_ERROR); the split's code is asserted equal to a lone write's for the same
		// reply, so the row follows the lone write at that merge.
		{"a JSON-RPC error under a 403", http.StatusForbidden, "forbidden"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			node := `{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"` + tc.message + `"}}`
			relayEnds := captureRelayEnds(t)
			startFailedReplyRouter(t, writeIface("jsonrpc", "ETH1", "jsonrpc", http.MethodPost, "/", loneWrite),
				writeVerdictUpstream(t, tc.status, node), writeVerdictUpstream(t, tc.status, node))()
			lines := relayEnds()
			require.Len(t, lines, 1)
			lone := gjson.Parse(lines[0])

			relayEnds = captureRelayEnds(t)
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", "ETH1", "jsonrpc", http.MethodPost, "/", twoWrites),
				writeVerdictUpstream(t, tc.status, node), writeVerdictUpstream(t, tc.status, node))()
			require.Equal(t, "rejected, -, rejected", read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), read.body)
			lines = relayEnds()
			require.Len(t, lines, 1)
			split := gjson.Parse(lines[0])
			require.Equal(t, relayOutcomeNodeError, split.Get("outcome").String(), lines[0])
			require.Equal(t, lone.Get("outcome").String(), split.Get("outcome").String())
			require.Equal(t, lone.Get("error_code").String(), split.Get("error_code").String(), lines[0])
			require.Equal(t, lone.Get("error").String(), split.Get("error").String(), lines[0])
			require.NotContains(t, split.Get("error").String(), "k3y0123456789abcdef", "a url's path is masked as in every node message the event writes")
			require.NotContains(t, split.Get("error").String(), "malformed")
		})
	}
}
