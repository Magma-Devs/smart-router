package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A write copy's JSON-RPC reply under a status is read in the chain's scope, as the JSON-RPC sender
// and the session's score read it (directRelayChainScope), not by the chain's family alone. The EVM
// node software's words are read on every chain that serves EVM JSON-RPC: COSMOSEVM is of the Cosmos
// SDK family and serves ETH1's methods, as Sei does, and NEWEVMRPC has no family. Each gets ETH1's
// outcome for every copy answered with geth's -32000 "already known":
//
//   - under a 503, the transaction may be this very write, landed through another copy: unknown;
//   - under a 404 too. Read by the family alone, the 404 was the endpoint's "not found" on the other
//     two chains, and its reply went back as the node's answer.
//
// The write is not sent again, to the backup or anywhere else.
func TestJSONRPCWrite_AReplyUnderAStatusIsReadInTheChainsScope(t *testing.T) {
	rand.InitRandomSeed()
	parsers := evmJSONRPCTestParsers(t)

	const alreadyKnown = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"already known"}}`
	write := rywGethVectors[4]
	for _, status := range []int{http.StatusServiceUnavailable, http.StatusNotFound} {
		for _, chainID := range []string{"COSMOSEVM", "NEWEVMRPC", "ETH1"} {
			t.Run(fmt.Sprintf("%d %s", status, chainID), func(t *testing.T) {
				chainParser := parsers[chainID]
				tc := writeInterfaceCase{
					name: "jsonrpc", chainID: chainID, apiInterface: spectypes.APIInterfaceJsonRPC,
					method: http.MethodPost, body: rywSendRawTx(write.raw),
					success: `{"jsonrpc":"2.0","id":1,"result":"` + write.hash + `"}`,
				}
				duplicate := func(name string) writeUpstream {
					return writeUpstream{name: name + "-" + t.Name(), status: status, body: alreadyKnown}
				}
				backup := writeUpstream{name: "backup-" + t.Name(), status: http.StatusOK, body: tc.success}
				hits := make([]int64, 3)
				server := newWriteServer(t, tc, chainParser, []writeUpstream{duplicate("a"), duplicate("b")}, []writeUpstream{backup}, hits)

				result, _ := sendWrite(t, tc, chainParser, server)
				require.NotNil(t, result)
				requireUnknownWriteResult(t, result)
				require.Equal(t, int64(1), atomic.LoadInt64(&hits[0]))
				require.Equal(t, int64(1), atomic.LoadInt64(&hits[1]))
				time.Sleep(100 * time.Millisecond)
				require.Zero(t, atomic.LoadInt64(&hits[2]), "the write is not sent again")
			})
		}
	}
}
