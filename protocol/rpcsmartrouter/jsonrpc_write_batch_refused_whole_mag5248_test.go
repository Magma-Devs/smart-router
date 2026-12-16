package rpcsmartrouter

import (
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// 956-13: geth refuses a batch over its limit before it runs any call in it, with one -32600 "batch
// too large" element under the first call's id (go-ethereum rpc/handler.go,
// respondWithBatchTooLarge). For a write batch that is the node's error reply, as main reads it: it
// counts against no primary, and the client gets the node's array under its own id, with
// router-identified-node-error: true and no Router-Write-Outcome. A primary that refuses the batch
// beside one that answers it counts against no one either. The exception is that one shape
// (common.JSONRPCBatchRefusedWhole): a short array of results only, or an error element under an id
// the batch did not send, is still no reply to the batch, a provider fault counted at once on each
// primary, and the client gets the router's OUTCOME_UNKNOWN for each write.
func TestJSONRPCWriteBatch_OneErrorElementForTheWholeBatchIsTheNodesReply_MAG5248(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	call := func(id string) string {
		return `{"jsonrpc":"2.0","id":` + id + `,"method":"eth_sendRawTransaction","params":["` + evmRawTx + `"]}`
	}
	batch := `[` + call(`"w1"`) + `,` + call(`"w2"`) + `]`
	refused := func(id string) string {
		return `[{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32600,"message":"batch too large"}}]`
	}
	hash := evmRawTxKeccak(t)
	answered := `[{"jsonrpc":"2.0","id":"w1","result":"` + hash + `"},{"jsonrpc":"2.0","id":"w2","result":"` + hash + `"}]`

	// send starts a router whose two primaries answer replies[0] and replies[1] to the batch, sends
	// it, and returns what the client read, each primary's strikes and how often each was asked. Each
	// primary answers under the ids it was sent, or, with underItsIDs, under the ids its reply names
	// (null, or an id the batch did not send).
	send := func(t *testing.T, replies [2]string, underItsIDs bool) (failedReplyClientRead, [2]uint64, [2]int32) {
		t.Helper()
		var calls [2]atomic.Int32
		urls := make([]string, len(replies))
		for i := range replies {
			server := newIDEchoingServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				_, _ = io.ReadAll(r.Body)
				calls[i].Add(1)
				if underItsIDs {
					w.Header().Set(keepIDsHeader, "true")
				}
				w.Header().Set("Content-Type", "application/json")
				_, _ = w.Write([]byte(replies[i]))
			}))
			t.Cleanup(server.Close)
			urls[i] = server.URL
		}
		sendBatch, endpoints := startFailedReplyRouterWithTiers(t, writeIface("write batch", "ETH1", "jsonrpc", http.MethodPost, "/", batch), urls, nil)
		read := sendBatch()
		return read, [2]uint64{endpoints[0].ConnectionRefusals, endpoints[1].ConnectionRefusals}, [2]int32{calls[0].Load(), calls[1].Load()}
	}

	for _, id := range []string{`"w1"`, `null`} {
		t.Run("every primary refuses the whole batch, under id "+id, func(t *testing.T) {
			read, strikes, calls := send(t, [2]string{refused(id), refused(id)}, id == "null")
			require.Equal(t, [2]int32{1, 1}, calls, "a write batch goes to every primary")
			require.Equal(t, http.StatusOK, read.status)
			require.JSONEq(t, refused(id), read.body, "the client gets the node's reply")
			require.Equal(t, "true", read.nodeError)
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "no outcome is stated, as on main")
			require.Equal(t, [2]uint64{0, 0}, strikes, "the node's refusal counts against no primary")
		})
	}

	t.Run("one primary refuses the whole batch, the other answers it", func(t *testing.T) {
		read, strikes, _ := send(t, [2]string{refused(`"w1"`), answered}, false)
		require.Equal(t, http.StatusOK, read.status)
		require.JSONEq(t, answered, read.body, "the answer is served")
		require.Equal(t, [2]uint64{0, 0}, strikes)
	})

	for _, shape := range []struct {
		name, reply string
		underItsIDs bool
	}{
		{"a short array of results only", `[{"jsonrpc":"2.0","id":"w1","result":"` + hash + `"}]`, false},
		{"one error element under an id the batch did not send", refused(`"w9"`), true},
	} {
		t.Run(shape.name+" is no reply to the batch: counted at once", func(t *testing.T) {
			read, strikes, _ := send(t, [2]string{shape.reply, shape.reply}, shape.underItsIDs)
			require.Equal(t, [2]uint64{1, 1}, strikes, "a provider fault on each primary")
			require.Equal(t, "unknown, unknown", read.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "one outcome per request (MAG-5279)")
			require.Equal(t, 2, strings.Count(read.body, `"OUTCOME_UNKNOWN"`), "each write is unknown: %s", read.body)
		})
	}
}
