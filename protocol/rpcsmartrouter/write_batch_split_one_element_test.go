package rpcsmartrouter

import (
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// bodyRecordingUpstream records every body it is sent and answers it as a node does: a batch with an
// array of recordedAnswer under each request's id, a single request with one object.
type bodyRecordingUpstream struct {
	url    string
	mu     sync.Mutex
	bodies []string
}

func newBodyRecordingUpstream(t *testing.T) *bodyRecordingUpstream {
	t.Helper()
	upstream := &bodyRecordingUpstream{}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		upstream.mu.Lock()
		upstream.bodies = append(upstream.bodies, string(body))
		upstream.mu.Unlock()
		parsed := gjson.ParseBytes(body)
		answer := func(request gjson.Result) string {
			return `{"jsonrpc":"2.0","id":` + request.Get("id").Raw + `,"result":` + recordedAnswer(request.Get("method").String()) + `}`
		}
		w.Header().Set("Content-Type", "application/json")
		if !parsed.IsArray() {
			_, _ = w.Write([]byte(answer(parsed)))
			return
		}
		var replies []string
		for _, request := range parsed.Array() {
			replies = append(replies, answer(request))
		}
		_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
	}))
	t.Cleanup(server.Close)
	upstream.url = server.URL
	return upstream
}

func (u *bodyRecordingUpstream) sent() []string {
	u.mu.Lock()
	defer u.mu.Unlock()
	return append([]string(nil), u.bodies...)
}

// A split batch's part that holds one request goes as a one-element batch (Part I R-O, "Then
// eth_blockNumber goes to one provider on the read path and the transaction to every provider of the
// fan-out, each as a one-element batch"), and the client's reply holds the node's element for each,
// under its own id, in the batch's order. On JSON-RPC and on Tendermint RPC.
func TestWriteBatchSplit_APartOfOneRequestGoesAsAOneElementBatch(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			upstreams := []*bodyRecordingUpstream{newBodyRecordingUpstream(t), newBodyRecordingUpstream(t)}
			reply := startFailedReplyRouter(t, writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}})),
				upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, reply.status, reply.body)

			readMethod, writeMethod := gjson.Get(b.read(`1`), "method").String(), gjson.Get(b.write(`1`), "method").String()
			require.Eventually(t, func() bool { return len(upstreams[0].sent())+len(upstreams[1].sent()) >= 3 }, 3*time.Second, 10*time.Millisecond)
			time.Sleep(100 * time.Millisecond)
			methods := map[string]int{}
			for _, upstream := range upstreams {
				for _, body := range upstream.sent() {
					parsed := gjson.Parse(body)
					require.True(t, parsed.IsArray(), "each part goes as a batch: %s", body)
					require.Len(t, parsed.Array(), 1, "of its one request: %s", body)
					methods[parsed.Get("0.method").String()]++
				}
			}
			require.Equal(t, map[string]int{readMethod: 1, writeMethod: 2}, methods, "the read to one provider, the write to every provider")

			// The write keeps every rule for a single write: its verdict and its hash, read from the
			// node's element out of the array.
			if hash := b.writeHash(); hash != "" {
				require.Equal(t, "-, accepted", reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
				require.Equal(t, "-, "+hash, reply.header.Get(common.TX_HASH_HEADER_NAME))
			}
			objects := batchReplyObjects(t, reply)
			require.Len(t, objects, 2, reply.body)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer(readMethod)+`}`, string(objects[0]))
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer(writeMethod)+`}`, string(objects[1]))
		})
	}
}

// An EVM node's "already known" for a split batch's lone write, inside the one-element batch's array,
// is read as a single write's is: accepted (ticket 5242), with its hash, and the node's element is the
// write's object.
func TestWriteBatchSplit_AOneElementBatchWritesAlreadyKnownIsAccepted(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	upstream := func() string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			parsed := gjson.ParseBytes(body)
			request := parsed
			if parsed.IsArray() {
				request = parsed.Get("0")
			}
			answer := `{"jsonrpc":"2.0","id":` + request.Get("id").Raw + `,"result":` + recordedAnswer(request.Get("method").String()) + `}`
			if request.Get("method").String() == "eth_sendRawTransaction" {
				answer = `{"jsonrpc":"2.0","id":` + request.Get("id").Raw + `,"error":{"code":-32000,"message":"already known"}}`
			}
			if parsed.IsArray() {
				answer = "[" + answer + "]"
			}
			w.Header().Set("Content-Type", "application/json")
			_, _ = w.Write([]byte(answer))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	reply := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}})),
		upstream(), upstream())()
	require.Equal(t, http.StatusOK, reply.status, reply.body)
	require.Equal(t, "-, accepted", reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	require.Equal(t, "-, "+b.writeHash(), reply.header.Get(common.TX_HASH_HEADER_NAME))
	objects := batchReplyObjects(t, reply)
	require.Len(t, objects, 2, reply.body)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]))
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","error":{"code":-32000,"message":"already known"}}`, string(objects[1]))
}

// bitcoind answers a JSON-RPC 1.0 request's error under HTTP 500 when the request comes alone, and a
// batch with a 200 array (common/not_found_answer.go). As a one-element batch, a split batch's lone
// read is answered the second way, so its node's error is read by its code, a not-found row, and the
// client gets it under the read's id; sent alone, the 500 was read as the provider's fault and the
// read was answered by no provider.
func TestWriteBatchSplit_BitcoindsErrorInAOneElementBatchIsReadByItsCode(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	bitcoind := func() string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			parsed := gjson.ParseBytes(body)
			answer := func(request gjson.Result) (string, bool) {
				if request.Get("method").String() == "getblockhash" {
					return `{"result":null,"error":{"code":-8,"message":"Block height out of range"},"id":` + request.Get("id").Raw + `}`, true
				}
				return `{"result":"aa00","error":null,"id":` + request.Get("id").Raw + `}`, false
			}
			w.Header().Set("Content-Type", "application/json")
			if parsed.IsArray() {
				var replies []string
				for _, request := range parsed.Array() {
					reply, _ := answer(request)
					replies = append(replies, reply)
				}
				_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
				return
			}
			reply, failed := answer(parsed)
			if failed {
				w.WriteHeader(http.StatusInternalServerError)
			}
			_, _ = w.Write([]byte(reply))
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	relayEnds := captureRelayEnds(t)
	body := `[{"jsonrpc":"1.0","id":"r","method":"getblockhash","params":[99999999]},{"jsonrpc":"1.0","id":"w","method":"sendrawtransaction","params":["0200000001"]}]`
	reply := startFailedReplyRouter(t, writeIface("bitcoin batch", "BTC", "jsonrpc", http.MethodPost, "/", body), bitcoind(), bitcoind())()
	require.Equal(t, http.StatusOK, reply.status, reply.body)
	objects := batchReplyObjects(t, reply)
	require.Len(t, objects, 2, reply.body)
	require.JSONEq(t, `{"result":null,"error":{"code":-8,"message":"Block height out of range"},"id":"r"}`, string(objects[0]), "the node's error, under the read's id")
	require.JSONEq(t, `{"result":"aa00","error":null,"id":"w"}`, string(objects[1]))

	lines := relayEnds()
	require.Len(t, lines, 1)
	reads := 0
	for _, attempt := range gjson.Get(lines[0], "attempts").Array() {
		if attempt.Get("part").String() != "read" {
			continue
		}
		reads++
		require.Equal(t, "node_error", attempt.Get("outcome").String(), "read by its code, not as the provider's fault: %s", attempt.Raw)
		require.Equal(t, "CHAIN_BLOCK_NOT_FOUND", attempt.Get("error_code").String(), attempt.Raw)
	}
	require.Positive(t, reads, lines[0])
}
