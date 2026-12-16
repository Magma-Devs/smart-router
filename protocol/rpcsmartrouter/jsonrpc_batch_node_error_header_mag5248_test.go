package rpcsmartrouter

import (
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// router-identified-node-error on a batch follows its elements (rulebook Part I R-O and the header
// table: "On a composite, when any element is not C1"), read by the client through a real listener and
// router, the same under either value of --batch-node-error-on-any:
//
//   - A read batch whose worst element is a provider's fault carries it.
//   - A batch that holds a write keeps main's rule for what it is (fileBatchReplyByElements): an
//     accepted send among refused ones makes the batch an answer, and every send refused keeps it a
//     node error. Both carry the header: a refused send is not C1 (MAG-5061 item 3,
//     markFailedBatchElement).
//   - A Tendermint batch whose failed elements are all an application's no to an abci_query is an
//     answer, without the header, as one such abci_query is (Part I's Tendermint RPC line).
//
// The client gets the node's reply as it came in every case.
func TestBatch_TheNodeErrorHeaderFollowsHowTheBatchIsFiled_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	jsonrpc, tendermint := failedReplyInterfaces()[0], failedReplyInterfaces()[2]
	require.Equal(t, "jsonrpc", jsonrpc.name)
	require.Equal(t, "tendermintrpc", tendermint.name)

	const (
		readBatch = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`
		send      = `{"jsonrpc":"2.0","id":%d,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
		accepted  = `{"jsonrpc":"2.0","id":%d,"result":"0x5e1a4c3b1f0e2d9a8b7c6d5e4f3a2b1c0d9e8f7a6b5c4d3e2f1a0b9c8d7e6f5a"}`
		refused   = `{"jsonrpc":"2.0","id":%d,"error":{"code":-32000,"message":"nonce too low"}}`
		abciQuery = `{"jsonrpc":"2.0","id":%d,"method":"abci_query","params":{"path":"/cosmos.bank.v1beta1.Query/Balance","data":"0a","prove":false}}`
		appNo     = `{"jsonrpc":"2.0","id":%d,"result":{"response":{"code":22,"log":"account not found","info":"","index":"0","key":null,"value":null,"proofOps":null,"height":"2000","codespace":"sdk"}}}`
		balance   = `{"jsonrpc":"2.0","id":%d,"result":{"response":{"code":0,"log":"","info":"","index":"0","key":null,"value":"CgV1YXRvbRIDMTAw","proofOps":null,"height":"2000","codespace":""}}}`
	)
	pair := func(first, second string) string {
		return "[" + fmt.Sprintf(first, 1) + "," + fmt.Sprintf(second, 2) + "]"
	}
	for _, tc := range []struct {
		name      string
		iface     failedReplyInterface
		request   string
		reply     string
		nodeError string
	}{
		{
			"a read batch with a provider's fault beside an answer", jsonrpc, readBatch,
			`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}]`, "true",
		},
		{"a write batch with one send accepted and one refused", jsonrpc, pair(send, send), pair(accepted, refused), "true"},
		{"a write batch with every send refused", jsonrpc, pair(send, send), pair(refused, refused), "true"},
		{"an abci_query batch: an application's no beside an answer", tendermint, pair(abciQuery, abciQuery), pair(appNo, balance), ""},
		{"an abci_query batch: every element an application's no", tendermint, pair(abciQuery, abciQuery), pair(appNo, appNo), ""},
		{"one abci_query: an application's no", tendermint, fmt.Sprintf(abciQuery, 1), fmt.Sprintf(appNo, 1), ""},
	} {
		for _, onAny := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/batch-node-error-on-any=%v", tc.name, onAny), func(t *testing.T) {
				withBatchNodeErrorOnAny(t, onAny)
				iface := tc.iface
				iface.body = tc.request
				read := startFailedReplyRouter(t, iface, answeringUpstream(t, http.StatusOK, tc.reply, "application/json"))()
				require.Equal(t, http.StatusOK, read.status)
				require.JSONEq(t, tc.reply, read.body, "the client gets the node's reply as it came")
				require.Equal(t, tc.nodeError, read.nodeError)
			})
		}
	}
}

// A read batch the router files as a provider's fault (C5) reaches the client as the node's reply,
// with router-identified-node-error, when no provider answers it, read through a real listener and
// router with one provider (a batch is asked of one provider by default). The strike follows #914:
// held, so not counted when no other provider answers, when the reply carries the node's own error
// object, and counted at once when it carries none.
//
//   - J2 (Avi 2026-12-15, 956-6): a reply of the batch's shape whose element holds neither result nor
//     error. The sender reads it element by element (common.RelayResult.BatchReading), so it carries
//     the header, as the header table puts it "on a composite, when any element is not C1", though
//     that element is no JSON-RPC reply (identifiedNodeError). It carries no error object: a strike
//     at once.
//   - 956-8 (Avi 2026-12-15): a reply not of the batch's shape (markUnpairedReply), NODE_MALFORMED_REPLY.
//     The router answers in a node's place only where R-C's closed list says (R-A), so the client
//     gets the node's reply (R-K), not the router's own error.
func TestBatch_AReadBatchFiledAsAProvidersFaultIsTheNodesReplyWithTheHeader_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	jsonrpc, tendermint := failedReplyInterfaces()[0], failedReplyInterfaces()[2]
	require.Equal(t, "jsonrpc", jsonrpc.name)
	require.Equal(t, "tendermintrpc", tendermint.name)

	const (
		readBatch       = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`
		tendermintBatch = `[{"jsonrpc":"2.0","id":1,"method":"status","params":{}},{"jsonrpc":"2.0","id":2,"method":"net_info","params":{}}]`
	)
	for _, tc := range []struct {
		name    string
		iface   failedReplyInterface
		request string
		reply   string
		strikes uint64
		// underItsIDs is whether the node answers under the ids reply names (null, or an id the batch
		// did not send) rather than under the ids it was sent.
		underItsIDs bool
	}{
		{"J2: an element with neither result nor error, in a reply of the batch's shape", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2}]`, 1, false},
		{"geth's batch too large under the first id", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"batch too large"}}]`, 0, false},
		{"geth's batch too large under id null", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}]`, 0, true},
		{"an error element under an id the batch did not send", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":3,"error":{"code":-32603,"message":"internal error"}}]`, 0, true},
		{"a short array of results only", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1,"result":"0x10"}]`, 1, false},
		// 956-15: a reply not of the batch's shape carries the header whatever its elements hold, as J2's
		// element with neither result nor error does in a reply of the batch's shape.
		{"an empty array", jsonrpc, readBatch, `[]`, 1, false},
		{"a short array whose element holds neither result nor error", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1}]`, 1, false},
		{"a short array whose error is a string", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1,"error":"batch too large"}]`, 1, false},
		{"a long array with an element that is no JSON-RPC reply", jsonrpc, readBatch, `[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"},{"foo":1}]`, 1, false},
		{"Tendermint RPC: a short array with an error", tendermint, tendermintBatch, `[{"jsonrpc":"2.0","id":1,"error":{"code":-32600,"message":"batch too large"}}]`, 0, false},
		{"Tendermint RPC: a short array of results only", tendermint, tendermintBatch, `[{"jsonrpc":"2.0","id":1,"result":{}}]`, 1, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iface := tc.iface
			iface.body = tc.request
			send, endpoints := startFailedReplyRouterWithEndpoints(t, iface, upstreamAnswering(t, tc.reply, tc.underItsIDs))
			read := send()
			require.Equal(t, http.StatusOK, read.status, "the node's status")
			require.JSONEq(t, tc.reply, read.body, "the client gets the node's reply as it came, not the router's own error")
			require.Equal(t, "true", read.nodeError, "router-identified-node-error")
			require.Eventually(t, func() bool { return endpoints[0].ConnectionRefusals == tc.strikes }, time.Second, 10*time.Millisecond,
				"strikes: %d", endpoints[0].ConnectionRefusals)
			time.Sleep(100 * time.Millisecond)
			require.Equal(t, tc.strikes, endpoints[0].ConnectionRefusals, "held with an error object, at once without one")
		})
	}
}

// MAG-5248 (956-8): a read batch's reply not of the batch's shape is the provider's fault whatever its
// elements say (rulebook R-O, common.RelayResult.UnpairedReply), held while it carries the node's own
// error object. One whose every element is a not-found answers nothing: it settles no held strike, its
// own included, and does not end the read as a not-found does. With batch retries off (the default)
// the batch is asked of one provider and the client gets that node's reply; with them on, every
// provider is asked.
func TestNotFoundAnswerAppliesHeldStrikes_NotByABatchReplyNotOfTheBatchsShape(t *testing.T) {
	const (
		getBlock8     = `{"jsonrpc":"2.0","id":8,"method":"getBlock","params":[397535725,{"encoding":"json","maxSupportedTransactionVersion":0}]}`
		bitcoindBatch = `[{"jsonrpc":"2.0","id":"a","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]},{"jsonrpc":"2.0","id":"b","method":"getblockcount","params":[]}]`
		// bitcoind's -5 transaction not-found for the batch's first read alone.
		bitcoindTxNotFoundA = `{"jsonrpc":"2.0","error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"a"}`
	)
	solanaBatch := "[" + solanaGetBlock + "," + getBlock8 + "]"
	// Solana's -32009 for the batch's first read alone.
	notFoundShort := upstreamReply{http.StatusOK, "[" + solanaSlotLongTerm + "]"}
	fault := upstreamReply{http.StatusOK, `[{"jsonrpc":"2.0","error":{"code":-32603,"message":"node is syncing"},"id":7},{"jsonrpc":"2.0","error":{"code":-32603,"message":"node is syncing"},"id":8}]`}
	for _, tc := range []struct {
		chainID, request string
		batchRetries     bool
		order            heldFaultOrder
	}{
		{"SOLANA", solanaBatch, false, heldFaultOrder{name: "Solana -32009, batch retries off", replies: []upstreamReply{notFoundShort}, asked: 1, status: http.StatusOK, code: -32009}},
		{"BTC", bitcoindBatch, false, heldFaultOrder{name: "bitcoind -5, batch retries off", replies: []upstreamReply{{http.StatusOK, "[" + bitcoindTxNotFoundA + "]"}}, asked: 1, status: http.StatusOK, code: -5}},
		{"SOLANA", solanaBatch, true, heldFaultOrder{name: "Solana -32009, batch retries on", replies: []upstreamReply{notFoundShort}, asked: 3, status: http.StatusOK, code: -32009}},
		{"SOLANA", solanaBatch, true, heldFaultOrder{name: "a fault, then Solana -32009, batch retries on", replies: []upstreamReply{fault, notFoundShort}, asked: 3, status: http.StatusOK, code: -32603}},
	} {
		t.Run(tc.order.name, func(t *testing.T) {
			original := relaycore.DisableBatchRequestRetry
			relaycore.DisableBatchRequestRetry = !tc.batchRetries
			t.Cleanup(func() { relaycore.DisableBatchRequestRetry = original })
			runHeldFaultOrder(t, tc.chainID, tc.request, tc.order)
		})
	}
}

// A batch a node may answer under ids the router does not read from it is not paired with its reply
// (common.JSONRPCBatchReplyMismatch, batchIDsReadOtherwise): the reply is read as main reads it, here
// an answer, served as the node sent it, and the provider takes no strike. The node reads a batch as
// go-ethereum does: with Go's encoding/json, which takes the last of two "id" members and matches "ID"
// as "id", and it answers nothing to an element with an id and no method, which it reads as a response
// (rpc/handler.go, handleResponses). One provider, three requests each.
func TestJSONRPCBatch_ABatchANodeMayReadOtherwiseIsServedAsMainServesIt_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 300 * time.Millisecond
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })

	const chainID = `{"jsonrpc":"2.0","id":3,"method":"eth_chainId","params":[]}`
	for _, tc := range []struct{ name, request, reply string }{
		{
			"a read with two id members", `[{"jsonrpc":"2.0","id":1,"id":2,"method":"eth_blockNumber","params":[]},` + chainID + `]`,
			`[{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
		{
			"a read with an ID member beside id", `[{"jsonrpc":"2.0","id":1,"ID":2,"method":"eth_blockNumber","params":[]},` + chainID + `]`,
			`[{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
		{
			"a read with an element that has an id and no method", `[{"jsonrpc":"2.0","id":1,"result":"0x1"},` + chainID + `]`,
			`[{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
		{
			"a write with two id members", `[{"jsonrpc":"2.0","id":1,"id":2,"method":"eth_sendRawTransaction","params":["0x00"]},` + chainID + `]`,
			`[{"jsonrpc":"2.0","id":2,"result":"0x1"},{"jsonrpc":"2.0","id":3,"result":"0x1"}]`,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			benchAfter(t, 50)
			upstream := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				body, _ := io.ReadAll(r.Body)
				var calls []struct {
					ID     json.RawMessage `json:"id"`
					Method string          `json:"method"`
				}
				if err := json.Unmarshal(body, &calls); err != nil {
					http.Error(w, err.Error(), http.StatusBadRequest)
					return
				}
				replies := []string{}
				for _, call := range calls {
					if call.Method != "" {
						replies = append(replies, `{"jsonrpc":"2.0","id":`+string(call.ID)+`,"result":"0x1"}`)
					}
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
			}))
			t.Cleanup(upstream.Close)
			iface := failedReplyInterfaces()[0]
			iface.body = tc.request
			send, endpoints := startFailedReplyRouterWithEndpoints(t, iface, upstream.URL)
			for range 3 {
				read := send()
				require.Equal(t, http.StatusOK, read.status, "the node's status: %s", read.body)
				require.JSONEq(t, tc.reply, read.body, "the node's reply as it came")
			}
			time.Sleep(100 * time.Millisecond)
			require.Zero(t, endpoints[0].ConnectionRefusals, "no strike")
		})
	}
}
