package rpcsmartrouter

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// Part I R-O: a read batch is counted by its worst element, in R-O's order (C6, C4, C5 / unknown, C3,
// C2, a not-found row, C1), and a not-found row counts as an answer, as when forwarded alone (R-D).
// The relay files a read batch under its worst element's verdict (common.BatchReading), so the counter
// reads the batch as it reads one reply. Every provider answers the same batch. It needs #956's
// common.BatchReading: without it, 9 of the 11 cases count differently.
func TestCustomerOutcome_ABatchIsCountedByItsWorstElement(t *testing.T) {
	rand.InitRandomSeed()
	const (
		ethBatch = `[{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"],"id":1},` +
			`{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000002","latest"],"id":2}]`
		answer1        = `{"jsonrpc":"2.0","id":1,"result":"0x1"}`
		answer2        = `{"jsonrpc":"2.0","id":2,"result":"0x1"}`
		internal1      = `{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"internal error"}}`
		internal2      = `{"jsonrpc":"2.0","id":2,"error":{"code":-32603,"message":"internal error"}}`
		pruned1        = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"missing trie node 1f2e3d4c (path ) state 0x1 is not available"}}`
		reverted1      = `{"jsonrpc":"2.0","id":1,"error":{"code":3,"message":"execution reverted","data":"0x"}}`
		reverted2      = `{"jsonrpc":"2.0","id":2,"error":{"code":3,"message":"execution reverted","data":"0x"}}`
		invalidParams2 = `{"jsonrpc":"2.0","id":2,"error":{"code":-32602,"message":"invalid argument 0: hex string has length 2, want 40 for common.Address"}}`
	)
	for _, tc := range []struct {
		name, reply string
		want        counted
	}{
		{"every element an answer", "[" + answer1 + "," + answer2 + "]", counted{outcome: "answer", notFound: "false"}},
		{"an answer and a provider fault", "[" + answer1 + "," + internal2 + "]", counted{outcome: "provider_fault", notFound: "false"}},
		{"a pruned element and an answer", "[" + pruned1 + "," + answer2 + "]", counted{outcome: "cannot_serve", notFound: "false"}},
		{"two provider faults", "[" + internal1 + "," + internal2 + "]", counted{outcome: "provider_fault", notFound: "false"}},
		{"an answer and a revert", "[" + answer1 + "," + reverted2 + "]", counted{outcome: "caller_error", notFound: "false"}},
		{"two reverts", "[" + reverted1 + "," + reverted2 + "]", counted{outcome: "caller_error", notFound: "false"}},
		{"an answer and invalid params", "[" + answer1 + "," + invalidParams2 + "]", counted{outcome: "caller_error", notFound: "false"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			counters := newOutcomeCounters(t)
			server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
				relayEndNode{"node-a", relayEndReply(http.StatusOK, tc.reply, 0)},
				relayEndNode{"node-b", relayEndReply(http.StatusOK, tc.reply, 0)}))
			_, _, _ = counters.sendCounted(t, server, "", ethBatch, http.MethodPost, outcomeEthWaitShort)
			counters.requireCountedOnce(t, tc.want)
		})
	}

	// A not-found element, which the not-found rule (R-F) answers when it is forwarded alone, ranks
	// between C2 and C1: Solana's -32009, a not-found row (common.IsNotFoundRow), and bitcoind's -5 "No
	// such mempool or blockchain transaction", one of its not-found answers (common.IsNotFoundAnswer).
	// bitcoind's other -5 ("Transaction not yet in block") is a pruned row, so it is not one.
	for _, row := range []struct {
		name, chainID, batch, notFound, answer, internal string
	}{
		{
			"Solana's -32009", "SOLANA",
			`[{"jsonrpc":"2.0","id":1,"method":"getBlock","params":[1,{"encoding":"json","maxSupportedTransactionVersion":0}]},{"jsonrpc":"2.0","id":2,"method":"getSlot","params":[]}]`,
			`{"jsonrpc":"2.0","error":{"code":-32009,"message":"Slot 1 was skipped, or missing in long-term storage"},"id":1}`,
			`{"jsonrpc":"2.0","result":12345,"id":2}`,
			`{"jsonrpc":"2.0","error":{"code":-32603,"message":"internal error"},"id":2}`,
		},
		{
			"bitcoind's -5 for a transaction it does not hold", "BTC",
			`[{"jsonrpc":"2.0","id":"a","method":"getrawtransaction","params":["4a5e1e4baab89f3a32518a88c31bc87f618f76673e2cc77ab2127b7afdeda33b"]},{"jsonrpc":"2.0","id":"b","method":"getblockcount","params":[]}]`,
			`{"jsonrpc":"2.0","error":{"code":-5,"message":"No such mempool or blockchain transaction. Use gettransaction for wallet transactions."},"id":"a"}`,
			`{"jsonrpc":"2.0","result":800000,"id":"b"}`,
			`{"jsonrpc":"2.0","error":{"code":-32603,"message":"internal error"},"id":"b"}`,
		},
	} {
		require.True(t, common.JSONRPCBatchNotFound(common.ChainScopeOf(row.chainID), spectypes.APIInterfaceJsonRPC, http.StatusOK, []byte("["+row.notFound+"]")),
			"setup: %s is a not-found the not-found rule answers", row.name)
		for _, tc := range []struct {
			name, reply string
			want        counted
		}{
			{"a not-found element and an answer", "[" + row.notFound + "," + row.answer + "]", counted{outcome: "answer", notFound: "true"}},
			{"a not-found element and a provider fault", "[" + row.notFound + "," + row.internal + "]", counted{outcome: "provider_fault", notFound: "false"}},
		} {
			t.Run(row.name+": "+tc.name, func(t *testing.T) {
				counters := newOutcomeCounters(t)
				server, _, _ := threeProviderRouter(t, row.chainID, provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, row.chainID),
					func(int64) upstreamReply { return upstreamReply{http.StatusOK, tc.reply} })
				counters.on(server)
				_, _, _ = counters.sendCounted(t, server, "", row.batch, http.MethodPost, outcomeEthWaitShort)
				counters.requireCountedOnce(t, tc.want)
			})
		}
	}
}
