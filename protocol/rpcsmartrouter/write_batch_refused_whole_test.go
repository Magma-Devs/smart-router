package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// batchTooLarge is go-ethereum's answer to a batch over its limit, under id: an array of one -32600
// (rpc/handler.go, respondWithBatchTooLarge), sent before any of the batch's requests runs.
func batchTooLarge(id string) string {
	return `[` + batchTooLargeElement(id) + `]`
}

// batchTooLargeElement is batchTooLarge's one element.
func batchTooLargeElement(id string) string {
	return `{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32600,"message":"batch too large"}}`
}

// A batch that holds a write, refused whole by an array of one error element, pairs: the element is
// the node's answer for the whole batch, read as main reads it, under null, with no id or under one of
// the router's ids, which gets the caller's id back (MAG-5279, review item 957-2). Every other short
// or foreign reply to a write batch still does not pair, and neither does any such reply to a batch of
// reads, a batch of one, or a batch of three answered by two elements.
func TestRestoreCallerIDs_AWriteBatchRefusedWholeByOneErrorElementPairs(t *testing.T) {
	const (
		writes = `[{"jsonrpc":"2.0","id":"a","method":"eth_sendRawTransaction","params":["0x01"]},` +
			`{"jsonrpc":"2.0","id":"b","method":"eth_sendRawTransaction","params":["0x02"]}]`
		threeWrites = `[{"jsonrpc":"2.0","id":"a","method":"eth_sendRawTransaction","params":["0x01"]},` +
			`{"jsonrpc":"2.0","id":"b","method":"eth_sendRawTransaction","params":["0x02"]},` +
			`{"jsonrpc":"2.0","id":"c","method":"eth_sendRawTransaction","params":["0x03"]}]`
		oneWrite = `[{"jsonrpc":"2.0","id":"a","method":"eth_sendRawTransaction","params":["0x01"]}]`
		reads    = `[{"jsonrpc":"2.0","id":"a","method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":"b","method":"eth_blockNumber","params":[]}]`
	)
	request := func(body string, write bool) *wireRequest {
		r := withWireIDs([]byte(body))
		r.holdsWrite = write
		return r
	}
	errorUnder := func(id string) string {
		return `[{"jsonrpc":"2.0","id":` + id + `,"error":{"code":-32600,"message":"batch too large"}}]`
	}
	w := func(r *wireRequest, i int) string { return r.elements[i].wire }

	t.Run("pairs", func(t *testing.T) {
		for _, tc := range []struct {
			name  string
			reply func(r *wireRequest) string
			want  string
		}{
			{"one -32600 under the first router id", func(r *wireRequest) string { return errorUnder(w(r, 0)) }, errorUnder(`"a"`)},
			{"one -32600 under the second router id", func(r *wireRequest) string { return errorUnder(w(r, 1)) }, errorUnder(`"b"`)},
			{"one -32600 under null", func(*wireRequest) string { return errorUnder(`null`) }, errorUnder(`null`)},
			{
				"one error with no id member",
				func(*wireRequest) string {
					return `[{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch too large"}}]`
				},
				`[{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch too large"}}]`,
			},
			{
				"one error beside JSON-RPC 1.0's null result",
				func(r *wireRequest) string {
					return `[{"result":null,"error":{"code":-32600,"message":"x"},"id":` + w(r, 0) + `}]`
				},
				`[{"result":null,"error":{"code":-32600,"message":"x"},"id":"a"}]`,
			},
			{
				"one error of another code under the first router id",
				func(r *wireRequest) string {
					return `[{"jsonrpc":"2.0","id":` + w(r, 0) + `,"error":{"code":-32000,"message":"x"}}]`
				},
				`[{"jsonrpc":"2.0","id":"a","error":{"code":-32000,"message":"x"}}]`,
			},
		} {
			t.Run(tc.name, func(t *testing.T) {
				r := request(writes, true)
				reply, err := r.restoreCallerIDs([]byte(tc.reply(r)), true)
				require.NoError(t, err, "the node refusing the whole write batch is its answer")
				require.Equal(t, tc.want, string(reply), "the caller's id goes back where the node used the router's")
				for _, element := range r.elements {
					require.NotContains(t, string(reply), `"id":`+element.wire+`,`, "no router id reaches the client")
				}
			})
		}
	})

	t.Run("does not pair", func(t *testing.T) {
		for _, tc := range []struct {
			name    string
			request *wireRequest
			reply   func(r *wireRequest) string
		}{
			{"one error under an id the router did not send", request(writes, true), func(*wireRequest) string { return errorUnder(`"x"`) }},
			{"one error under another number", request(writes, true), func(*wireRequest) string { return errorUnder(`424242`) }},
			{"one result under the first router id", request(writes, true), func(r *wireRequest) string { return `[` + replyTo(w(r, 0)) + `]` }},
			{
				"one element with an error and a result", request(writes, true),
				func(r *wireRequest) string {
					return `[{"jsonrpc":"2.0","id":` + w(r, 0) + `,"result":"0x1","error":{"code":-32600,"message":"x"}}]`
				},
			},
			{
				"one error whose code is not an integer", request(writes, true),
				func(r *wireRequest) string {
					return `[{"jsonrpc":"2.0","id":` + w(r, 0) + `,"error":{"code":"x","message":"x"}}]`
				},
			},
			{
				"two errors answering a batch of three writes", request(threeWrites, true),
				func(r *wireRequest) string {
					return `[{"jsonrpc":"2.0","id":` + w(r, 0) + `,"error":{"code":-32600,"message":"x"}},` +
						`{"jsonrpc":"2.0","id":` + w(r, 1) + `,"error":{"code":-32600,"message":"x"}}]`
				},
			},
			{
				"a batch of one write answered by another error under null", request(oneWrite, true),
				func(*wireRequest) string {
					return `[{"jsonrpc":"2.0","id":null,"error":{"code":-32000,"message":"x"}}]`
				},
			},
			{"a batch of reads answered by one -32600 under the first router id", request(reads, false), func(r *wireRequest) string { return errorUnder(w(r, 0)) }},
			{"a batch of reads answered by one -32600 under null", request(reads, false), func(*wireRequest) string { return errorUnder(`null`) }},
		} {
			t.Run(tc.name, func(t *testing.T) {
				_, err := tc.request.restoreCallerIDs([]byte(tc.reply(tc.request)), true)
				require.ErrorIs(t, err, routersession.ErrReplyIDMismatch)
			})
		}
	})
}

// A copy that refuses a write part of two writes or more whole, by a 2xx array of one error element
// under null, with no id, or under the id of one of the part's writes it carried on the router's ids,
// is read as one object answering the part. Any other copy is not.
func TestWholePartRefusal_OnlyAWholeRefusalOfAPartOfSeveralWrites(t *testing.T) {
	two := []chainlib.BatchElement{{ID: []byte(`"a"`), Write: true}, {ID: []byte(`"b"`), Write: true}}
	one := two[:1]
	refusal := func(id string) []byte { return []byte(batchTooLarge(id)) }
	for _, tc := range []struct {
		name     string
		status   int
		reply    []byte
		elements []chainlib.BatchElement
		answers  []int
		want     bool
	}{
		{"under the first write's id, paired on the router's ids", http.StatusOK, refusal(`"a"`), two, []int{0}, true},
		{"under null", http.StatusOK, refusal(`null`), two, []int{-1}, true},
		{"with no id", http.StatusOK, []byte(`[{"jsonrpc":"2.0","error":{"code":-32600,"message":"x"}}]`), two, []int{-1}, true},
		{"under an id no write carried on the router's ids", http.StatusOK, refusal(`"a"`), two, []int{-1}, false},
		{"with no pairing noted", http.StatusOK, refusal(`"a"`), two, nil, false},
		{"under a status other than a 2xx", http.StatusInternalServerError, refusal(`null`), two, []int{-1}, false},
		{"a part of one write", http.StatusOK, refusal(`null`), one, []int{-1}, false},
		{"a result", http.StatusOK, []byte(`[{"jsonrpc":"2.0","id":"a","result":"0x1"}]`), two, []int{0}, false},
		{"one object, not an array", http.StatusOK, []byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"x"}}`), two, []int{-1}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			trimmed, _ := trimmedJSON(tc.reply)
			element, ok := wholePartRefusal(tc.status, trimmed, tc.elements, tc.answers)
			require.Equal(t, tc.want, ok)
			if tc.want {
				require.JSONEq(t, gjson.GetBytes(tc.reply, "0").Raw, string(element), "the copy's one element")
			}
		})
	}
}

// refusingNodes are two primaries that answer a write batch, or a split batch's write part, with
// reply, given the ids the router sent, and a read with its recorded answer under each read's id. ids
// is every id a node was sent, so a test can check that none reaches the client.
type refusingNodes struct {
	urls []string
	mu   sync.Mutex
	ids  []string
}

func newRefusingNodes(t *testing.T, b batchInterface, reply func(ids []string) string) *refusingNodes {
	t.Helper()
	writeMethod := gjson.Get(b.write(`1`), "method").String()
	nodes := &refusingNodes{}
	for range 2 {
		server := httptest.NewServer(http.HandlerFunc(func(rw http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			parsed := gjson.ParseBytes(body)
			requests := []gjson.Result{parsed}
			if parsed.IsArray() {
				requests = parsed.Array()
			}
			var ids []string
			for _, request := range requests {
				ids = append(ids, request.Get("id").Raw)
			}
			nodes.mu.Lock()
			nodes.ids = append(nodes.ids, ids...)
			nodes.mu.Unlock()
			rw.Header().Set("Content-Type", "application/json")
			if method := requests[0].Get("method").String(); method != writeMethod {
				answers := make([]string, 0, len(requests))
				for _, id := range ids {
					answers = append(answers, `{"jsonrpc":"2.0","id":`+id+`,"result":`+recordedAnswer(method)+`}`)
				}
				answer := strings.Join(answers, ",")
				if parsed.IsArray() {
					answer = "[" + answer + "]"
				}
				_, _ = rw.Write([]byte(answer))
				return
			}
			_, _ = rw.Write([]byte(reply(ids)))
		}))
		t.Cleanup(server.Close)
		nodes.urls = append(nodes.urls, server.URL)
	}
	return nodes
}

// requireNoRouterID asserts that none of the ids the nodes were sent reached the client.
func (nodes *refusingNodes) requireNoRouterID(t *testing.T, body string) {
	t.Helper()
	nodes.mu.Lock()
	defer nodes.mu.Unlock()
	require.NotEmpty(t, nodes.ids)
	for _, id := range nodes.ids {
		require.NotContains(t, body, `"id":`+id+`,`, "a router id reached the client: %s", body)
		require.NotContains(t, body, `"id":`+id+`}`, "a router id reached the client: %s", body)
	}
}

// requireUnframedRejection asserts a write's object in a batch reply: the router's NODE_REPLY_UNFRAMED
// element under id, rejected.
func requireUnframedRejection(t *testing.T, object json.RawMessage, id, body string) {
	t.Helper()
	require.Equal(t, id, gjson.GetBytes(object, "id").Raw, body)
	require.Equal(t, chainlib.RouterReplyNodeReplyUnframed.Name, gjson.GetBytes(object, "error.data.router_error").String(), body)
	require.Equal(t, writeOutcomeRejected, gjson.GetBytes(object, "error.data.write_outcome").String(), body)
}

// A write batch that every primary refuses whole, go-ethereum's "batch too large" (an array of one
// -32600 under the first call's id, sent before any of the batch's requests runs), is read as main
// reads it (MAG-5279, review item 957-2): no strike on either primary, and the client gets the node's
// array under its own id, with router-identified-node-error and no Router-Write-Outcome, as from main.
// A short array of results still does not pair: each primary takes its strike, and each write is
// unknown.
func TestWriteBatch_ANodesRefusalOfTheWholeBatchIsItsAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	requests := []batchRequest{{write: true, id: `"w1"`}, {write: true, id: `"w2"`}}
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests))
			for _, tc := range []struct {
				name  string
				reply func(ids []string) string
				want  string
			}{
				{"under the first call's id", func(ids []string) string { return batchTooLarge(ids[0]) }, batchTooLarge(`"w1"`)},
				{"under null", func([]string) string { return batchTooLarge(`null`) }, batchTooLarge(`null`)},
			} {
				t.Run(tc.name, func(t *testing.T) {
					nodes := newRefusingNodes(t, b, tc.reply)
					send, endpoints := startFailedReplyRouterWithTiers(t, iface, nodes.urls, nil)
					reply := send()
					for i, endpoint := range endpoints {
						require.Zero(t, endpoint.ConnectionRefusals, "primary %d: a node refusing the whole batch is not the provider's fault", i)
					}
					require.Equal(t, http.StatusOK, reply.status, reply.body)
					require.JSONEq(t, tc.want, reply.body, "the node's reply, under the caller's id")
					nodes.requireNoRouterID(t, reply.body)
					require.Equal(t, "true", reply.nodeError, "the node's error reply carries router-identified-node-error")
					require.Empty(t, reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME), "as main: no write outcome for the node's refusal")
				})
			}
			t.Run("a short array of results still does not pair", func(t *testing.T) {
				writeMethod := gjson.Get(b.write(`1`), "method").String()
				nodes := newRefusingNodes(t, b, func(ids []string) string {
					return `[{"jsonrpc":"2.0","id":` + ids[0] + `,"result":` + recordedAnswer(writeMethod) + `}]`
				})
				send, endpoints := startFailedReplyRouterWithTiers(t, iface, nodes.urls, nil)
				reply := send()
				for i, endpoint := range endpoints {
					require.Equal(t, uint64(1), endpoint.ConnectionRefusals, "primary %d: a short array of results is the provider's fault", i)
				}
				require.Equal(t, http.StatusOK, reply.status, reply.body)
				require.Equal(t, "unknown, unknown", reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME), reply.body)
				nodes.requireNoRouterID(t, reply.body)
			})
		})
	}
}

// A split batch's write part of two writes that every primary refuses whole is read the same way: no
// strike, and the read gets its node's answer. The copies' one element is read as one object for every
// write of the part, as R-O has a non-array reply be (on purpose not R-O's per-element reading, see
// wholePartRefusal), not as an array with no element for a write, which may have run: a write the
// node's element names gets that element under the caller's id, and a write it names none for gets the
// router's NODE_REPLY_UNFRAMED element, rejected.
func TestWriteBatchSplit_AWritePartRefusedWholeIsTheNodesAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	requests := []batchRequest{{id: `"r"`}, {write: true, id: `"w1"`}, {write: true, id: `"w2"`}}
	for _, b := range batchInterfaces {
		t.Run(b.name, func(t *testing.T) {
			iface := writeIface(b.name+" batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests))
			readMethod := gjson.Get(b.read(`1`), "method").String()
			for _, tc := range []struct {
				name     string
				reply    func(ids []string) string
				writes   func(t *testing.T, objects []json.RawMessage, body string)
				outcomes string
			}{
				{
					"under the first write's id",
					func(ids []string) string { return batchTooLarge(ids[0]) },
					func(t *testing.T, objects []json.RawMessage, body string) {
						require.JSONEq(t, batchTooLargeElement(`"w1"`), string(objects[1]),
							"the write the node's element names gets that element, under the caller's id")
						requireUnframedRejection(t, objects[2], `"w2"`, body)
					},
					"-, -, rejected",
				},
				{
					"under null",
					func([]string) string { return batchTooLarge(`null`) },
					func(t *testing.T, objects []json.RawMessage, body string) {
						requireUnframedRejection(t, objects[1], `"w1"`, body)
						requireUnframedRejection(t, objects[2], `"w2"`, body)
					},
					"-, rejected, rejected",
				},
			} {
				t.Run(tc.name, func(t *testing.T) {
					nodes := newRefusingNodes(t, b, tc.reply)
					send, endpoints := startFailedReplyRouterWithTiers(t, iface, nodes.urls, nil)
					reply := send()
					for i, endpoint := range endpoints {
						require.Zero(t, endpoint.ConnectionRefusals, "primary %d: a node refusing the whole write part is not the provider's fault", i)
					}
					require.Equal(t, http.StatusOK, reply.status, reply.body)
					objects := batchReplyObjects(t, reply)
					require.Len(t, objects, 3, reply.body)
					require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer(readMethod)+`}`, string(objects[0]), "the read gets its node's answer")
					tc.writes(t, objects, reply.body)
					require.Equal(t, tc.outcomes, reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME), reply.body)
					nodes.requireNoRouterID(t, reply.body)
				})
			}
		})
	}
}
