package rpcsmartrouter

import (
	"encoding/json"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// readPartUpstream answers a batch of reads alone, a split batch's read part, with readPart(ids), ids
// being the part's request ids as the router sent them, under HTTP 200. It answers every other request,
// alone or in a batch, with recordedAnswer under the request's own id.
func readPartUpstream(t *testing.T, readPart func(ids []string) string) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		parsed := gjson.ParseBytes(body)
		w.Header().Set("Content-Type", "application/json")
		answer := func(request gjson.Result) string {
			return `{"jsonrpc":"2.0","id":` + request.Get("id").Raw + `,"result":` + recordedAnswer(request.Get("method").String()) + `}`
		}
		if !parsed.IsArray() {
			if parsed.Get("id").Exists() {
				_, _ = w.Write([]byte(answer(parsed)))
			}
			return
		}
		var ids, replies []string
		reads := true
		for _, request := range parsed.Array() {
			ids = append(ids, request.Get("id").Raw)
			replies = append(replies, answer(request))
			reads = reads && request.Get("method").String() != "eth_sendRawTransaction"
		}
		if reads {
			_, _ = w.Write([]byte(readPart(ids)))
			return
		}
		_, _ = w.Write([]byte("[" + strings.Join(replies, ",") + "]"))
	}))
	t.Cleanup(server.Close)
	return server.URL
}

// A node's object answers the read whose id it carries, and no other (Part I R-O: "Every element is a
// node's own element, untouched"). When the node answers a split batch's two reads with one object,
// under the first read's id, the second read gets the router's object, not a copy of the first's
// answer under its own id; an object under an id neither read has answers neither (C5). Only an error
// object under no id, a node's refusal of the whole batch, stands for every read, each under its own
// id (pending a product decision: Part I R-O says nothing of a read element answered by a reply that
// is not its own element); a result under no id cannot say which read it answers, and answers none.
func TestWriteBatchSplit_ANodesObjectAnswersOnlyTheReadWhoseIDItCarries(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	requests := []batchRequest{{id: `"a"`}, {id: `"b"`}, {write: true, id: `"w"`}}
	noAnswer := func(t *testing.T, object json.RawMessage, id string) {
		requireCompactReadObject(t, object, id, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request.")
	}
	for _, tc := range []struct {
		name     string
		readPart func(ids []string) string
		a, b     func(t *testing.T, object json.RawMessage, id string)
	}{
		{
			"one result under the first read's id",
			func(ids []string) string { return `{"jsonrpc":"2.0","id":` + ids[0] + `,"result":"0xAAAA"}` },
			func(t *testing.T, object json.RawMessage, id string) {
				require.JSONEq(t, `{"jsonrpc":"2.0","id":`+id+`,"result":"0xAAAA"}`, string(object), "the node's answer to a")
			},
			noAnswer,
		},
		{
			"one result under an id no read has",
			func([]string) string { return `{"jsonrpc":"2.0","id":999999,"result":"0xAAAA"}` },
			noAnswer,
			noAnswer,
		},
		{
			"one result under id null",
			func([]string) string { return `{"jsonrpc":"2.0","id":null,"result":"0xAAAA"}` },
			noAnswer,
			noAnswer,
		},
		{
			"one error with no id member",
			func([]string) string {
				return `{"jsonrpc":"2.0","error":{"code":-32600,"message":"batch too large"}}`
			},
			func(t *testing.T, object json.RawMessage, id string) {
				require.JSONEq(t, `{"jsonrpc":"2.0","id":`+id+`,"error":{"code":-32600,"message":"batch too large"}}`, string(object),
					"the node's refusal of the whole batch, under the read's own id, so the client can pair it")
			},
			nil,
		},
		{
			"one error under id null",
			func([]string) string {
				return `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"batch too large"}}`
			},
			func(t *testing.T, object json.RawMessage, id string) {
				require.JSONEq(t, `{"jsonrpc":"2.0","id":`+id+`,"error":{"code":-32600,"message":"batch too large"}}`, string(object),
					"the node's refusal of the whole batch, under the read's own id")
			},
			nil,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)),
				readPartUpstream(t, tc.readPart), readPartUpstream(t, tc.readPart))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 3, read.body)
			tc.a(t, objects[0], `"a"`)
			second := tc.b
			if second == nil {
				second = tc.a
			}
			second(t, objects[1], `"b"`)
			require.NotContains(t, string(objects[1]), "0xAAAA", "b never gets the answer the node gave for another id")
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer("eth_sendRawTransaction")+`}`, string(objects[2]))
		})
	}
}

// A split batch's part of one read, answered by every provider under an id the router did not send,
// reaches the client as the node's reply, its id untouched (Part IV §3.7: "If any provider replied,
// the client gets that reply"), as the same reply to a read that is not split does. It is the
// provider's fault (C5) in relay_end all the same. Before, the read got the router's
// NO_PROVIDER_ANSWER object, "No provider answered this request.", though every provider answered.
func TestWriteBatchSplit_APartOfOneReadAnsweredUnderAForeignIDGetsTheNodesReply(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	const foreign = `{"jsonrpc":"2.0","id":999999,"result":"0xAAAA"}`
	upstream := func() string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			body, _ := io.ReadAll(r.Body)
			parsed := gjson.ParseBytes(body)
			requests := []gjson.Result{parsed}
			if parsed.IsArray() {
				requests = parsed.Array()
			}
			w.Header().Set("Content-Type", "application/json")
			var replies []string
			for _, request := range requests {
				if request.Get("method").String() == "eth_chainId" {
					// The read, alone or as a one-element batch: one object under a foreign id.
					_, _ = w.Write([]byte(foreign))
					return
				}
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
	relayEnds := captureRelayEnds(t)
	requests := []batchRequest{{id: `"r"`}, {write: true, id: `"w"`}}
	reply := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)), upstream(), upstream())()
	require.Equal(t, http.StatusOK, reply.status, reply.body)
	objects := batchReplyObjects(t, reply)
	require.Len(t, objects, 2, reply.body)
	require.JSONEq(t, foreign, string(objects[0]), "the node's reply, its id untouched")
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer("eth_sendRawTransaction")+`}`, string(objects[1]))

	lines := relayEnds()
	require.Len(t, lines, 1)
	readAttempts := 0
	for _, attempt := range gjson.Get(lines[0], "attempts").Array() {
		if attempt.Get("part").String() != "read" {
			continue
		}
		readAttempts++
		require.Equal(t, "NODE_MALFORMED_REPLY", attempt.Get("error_code").String(), "the provider's fault (C5): %s", attempt.Raw)
	}
	require.Positive(t, readAttempts, lines[0])
}

// A lone read answered under an id the router did not send keeps the node's object untouched only
// when that id names no other request of the client's batch. Under the id of the batch's write, 0, the
// client would find two objects under 0 and none under the read's 1, and read the node's object as the
// write's answer, so the read gets the router's NO_PROVIDER_ANSWER object under its own id instead.
// Under the read's own id (1, "r") it collides with no other request: the client reads it as the read's
// answer, so it goes as it came. Before, the node's object went in the read's slot whatever its id; then
// (7c7dbe23) the read's own id counted as a collision, and the read got the router's object.
func TestWriteBatchSplit_ALoneReadsForeignObjectUnderAnotherRequestsIDIsNotPlaced(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	// The router's ids count from 1: start them far from the read's own id 1, so the node's object under
	// 1 is one the router did not send, not its answer paired on the router's id.
	wireIDCounter.Add(1 << 20)
	for _, tc := range []struct {
		name, readID, foreign string
		placed                bool
	}{
		{"under the write's id", `1`, `{"jsonrpc":"2.0","id":0,"result":"0xAAAA"}`, false},
		{"under the write's id written as 0.0", `1`, `{"jsonrpc":"2.0","id":0.0,"result":"0xAAAA"}`, false},
		{"under an id no request has", `1`, `{"jsonrpc":"2.0","id":999999,"result":"0xAAAA"}`, true},
		{"under the read's own id 1", `1`, `{"jsonrpc":"2.0","id":1,"result":"0xAAAA"}`, true},
		{"under the read's own id \"r\"", `"r"`, `{"jsonrpc":"2.0","id":"r","result":"0xAAAA"}`, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					parsed := gjson.ParseBytes(body)
					requests := []gjson.Result{parsed}
					if parsed.IsArray() {
						requests = parsed.Array()
					}
					w.Header().Set("Content-Type", "application/json")
					if requests[0].Get("method").String() == "eth_chainId" {
						_, _ = w.Write([]byte(tc.foreign))
						return
					}
					answer := `{"jsonrpc":"2.0","id":` + requests[0].Get("id").Raw + `,"result":` + recordedAnswer("eth_sendRawTransaction") + `}`
					if parsed.IsArray() {
						answer = "[" + answer + "]"
					}
					_, _ = w.Write([]byte(answer))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			requests := []batchRequest{{id: tc.readID}, {write: true, id: `0`}}
			reply := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)), upstream(), upstream())()
			require.Equal(t, http.StatusOK, reply.status, reply.body)
			objects := batchReplyObjects(t, reply)
			require.Len(t, objects, 2, reply.body)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":0,"result":`+recordedAnswer("eth_sendRawTransaction")+`}`, string(objects[1]), "the write keeps its answer")
			if tc.placed {
				require.JSONEq(t, tc.foreign, string(objects[0]), "the node's reply, its id untouched")
				return
			}
			require.Equal(t, tc.readID, gjson.GetBytes(objects[0], "id").Raw, "the read's slot holds an object under the read's id: %s", objects[0])
			require.Equal(t, chainlib.RouterReplyNoProviderAnswer.Code, int(gjson.GetBytes(objects[0], "error.code").Int()), string(objects[0]))
			require.Equal(t, chainlib.RouterReplyNoProviderAnswer.Name, gjson.GetBytes(objects[0], "error.data.router_error").String(), string(objects[0]))
		})
	}
}

// A part of one read answered by a node's object with no id member gets that object untouched when it
// is a result (Part I R-O: "Every element is a node's own element, untouched"); only an error object,
// the node's refusal of the read, goes under the read's id, with "id" added as its first member. Before,
// the router added the read's id to any object with none, a result included.
func TestWriteBatchSplit_ALoneReadsResultWithNoIDGoesUntouched(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	for _, tc := range []struct{ name, node, want string }{
		{"a result", `{"jsonrpc":"2.0","result":"0xabc"}`, `{"jsonrpc":"2.0","result":"0xabc"}`},
		{"an error", `{"jsonrpc":"2.0","error":{"code":-32603,"message":"internal error"}}`, `{"id":"r","jsonrpc":"2.0","error":{"code":-32603,"message":"internal error"}}`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			upstream := func() string {
				server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
					body, _ := io.ReadAll(r.Body)
					parsed := gjson.ParseBytes(body)
					requests := []gjson.Result{parsed}
					if parsed.IsArray() {
						requests = parsed.Array()
					}
					w.Header().Set("Content-Type", "application/json")
					answer := `{"jsonrpc":"2.0","id":` + requests[0].Get("id").Raw + `,"result":` + recordedAnswer("eth_sendRawTransaction") + `}`
					if requests[0].Get("method").String() == "eth_chainId" {
						answer = tc.node
					}
					if parsed.IsArray() {
						answer = "[" + answer + "]"
					}
					_, _ = w.Write([]byte(answer))
				}))
				t.Cleanup(server.Close)
				return server.URL
			}
			requests := []batchRequest{{id: `"r"`}, {write: true, id: `"w"`}}
			reply := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)), upstream(), upstream())()
			require.Equal(t, http.StatusOK, reply.status, reply.body)
			objects := batchReplyObjects(t, reply)
			require.Len(t, objects, 2, reply.body)
			require.Equal(t, tc.want, string(objects[0]), "the read's object, byte for byte")
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer("eth_sendRawTransaction")+`}`, string(objects[1]))
		})
	}
}
