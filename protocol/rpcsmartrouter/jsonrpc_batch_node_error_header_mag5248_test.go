package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// router-identified-node-error on a batch follows how the router filed the batch (rulebook Part I R-O
// and the header table: "On a composite, when any element is not C1"), read by the client through a
// real listener and router:
//
//   - A read batch whose worst element is a provider's fault carries it.
//   - A batch that holds a write keeps main's rule (fileBatchReplyByElements): an accepted send among
//     refused ones makes the batch an answer, without the header; every send refused keeps it a node
//     error, with the header.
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
		{"a write batch with one send accepted and one refused", jsonrpc, pair(send, send), pair(accepted, refused), ""},
		{"a write batch with every send refused", jsonrpc, pair(send, send), pair(refused, refused), "true"},
		{"an abci_query batch: an application's no beside an answer", tendermint, pair(abciQuery, abciQuery), pair(appNo, balance), ""},
		{"an abci_query batch: every element an application's no", tendermint, pair(abciQuery, abciQuery), pair(appNo, appNo), ""},
		{"one abci_query: an application's no", tendermint, fmt.Sprintf(abciQuery, 1), fmt.Sprintf(appNo, 1), ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			iface := tc.iface
			iface.body = tc.request
			read := startFailedReplyRouter(t, iface, answeringUpstream(t, http.StatusOK, tc.reply, "application/json"))()
			require.Equal(t, http.StatusOK, read.status)
			require.JSONEq(t, tc.reply, read.body, "the client gets the node's reply as it came")
			require.Equal(t, tc.nodeError, read.nodeError)
		})
	}
}
