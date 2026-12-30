package rpcsmartrouter

import (
	"io"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A request the caller sends under id null keeps its node's answer in a split batch. The node answered
// it under the router's id, and the sender wrote the caller's null back, so an object under null is
// that request's answer (Part I R-O: "matching node elements to request elements by id"), not an object
// that names no request. Before, it was set aside before any id was matched: a null-id read got the
// router's no-answer object, and a null-id write the router's unknown-outcome object (with "unknown" in
// Router-Write-Outcome), though every node answered it.
func TestWriteBatchSplit_ARequestUnderIDNullKeepsItsNodesAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	read := func(id string) string {
		return `{"jsonrpc":"2.0","id":` + id + `,"result":` + recordedAnswer("eth_chainId") + `}`
	}
	write := func(id string) string {
		return `{"jsonrpc":"2.0","id":` + id + `,"result":` + recordedAnswer("eth_sendRawTransaction") + `}`
	}
	for _, tc := range []struct {
		name     string
		requests []batchRequest
		want     []string
		outcome  string // Router-Write-Outcome, "" for none
	}{
		{
			"a read under id null beside a read and a write",
			[]batchRequest{{id: `null`}, {id: `"b"`}, {write: true, id: `"w"`}},
			[]string{read(`null`), read(`"b"`), write(`"w"`)},
			"-, -, accepted",
		},
		{
			"a write under id null beside a read and a write",
			[]batchRequest{{id: `"a"`}, {write: true, id: `null`}, {write: true, id: `"w2"`}},
			[]string{read(`"a"`), write(`null`), write(`"w2"`)},
			"", // a batch of writes a node served states no verdict: each write is forwarded as answered
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			relayEnds := captureRelayEnds(t)
			upstreams := []*recordingUpstream{newRecordingUpstream(t, recordedAnswer), newRecordingUpstream(t, recordedAnswer)}
			reply := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(tc.requests)),
				upstreams[0].url, upstreams[1].url)()
			require.Equal(t, http.StatusOK, reply.status, reply.body)
			objects := batchReplyObjects(t, reply)
			require.Len(t, objects, len(tc.want), reply.body)
			for i, want := range tc.want {
				require.JSONEq(t, want, string(objects[i]), "request %d gets its node's answer under its own id", i)
			}
			require.Equal(t, tc.outcome, reply.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			lines := relayEnds()
			require.Len(t, lines, 1, "one relay_end for the request")
			require.Equal(t, relayOutcomeOK, gjson.Get(lines[0], "outcome").String(), lines[0])
		})
	}
}

// A node's own null-id object, its answer to a request it could not read, is never taken for the
// answer to a request the caller sent under id null: the split pairs its reply on the router's ids,
// before the sender writes the caller's null back (notePairing), and once it is back the two read the
// same. So a node's refusal of the whole read part, one -32600 under null, answers each read under its
// own id, the null-id read's included, and beside the null-id read's own answer it answers the read it
// left unanswered. Before, the node's null-id object was taken for the null-id read's answer: the
// refusal answered that read alone and left "b" to the router's object, and placed first it pushed the
// null-id read's own answer out.
func TestWriteBatchSplit_ANodesNullIDObjectIsNotTheAnswerOfARequestUnderIDNull(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	const refusal = `{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}`
	for _, tc := range []struct {
		name  string
		reads func(ids []string) string // the node's reply to the read part, given the router's ids
		want  []string
	}{
		{
			"the whole read part refused under null",
			func([]string) string { return refusal },
			[]string{refusal, `{"jsonrpc":"2.0","id":"b","error":{"code":-32600,"message":"invalid request"}}`},
		},
		{
			"a refusal under null placed before the null-id read's own answer",
			func(ids []string) string {
				return `[` + refusal + `,{"jsonrpc":"2.0","id":` + ids[0] + `,"result":"0x5155"}]`
			},
			[]string{`{"jsonrpc":"2.0","id":null,"result":"0x5155"}`, `{"jsonrpc":"2.0","id":"b","error":{"code":-32600,"message":"invalid request"}}`},
		},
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
						var ids []string
						for _, request := range requests {
							ids = append(ids, request.Get("id").Raw)
						}
						_, _ = w.Write([]byte(tc.reads(ids)))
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
			b := batchInterfaces[0]
			requests := []batchRequest{{id: `null`}, {id: `"b"`}, {write: true, id: `"w"`}}
			reply := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)), upstream(), upstream())()
			require.Equal(t, http.StatusOK, reply.status, reply.body)
			objects := batchReplyObjects(t, reply)
			require.Len(t, objects, 3, reply.body)
			for i, want := range tc.want {
				require.JSONEq(t, want, string(objects[i]), "read %d: %s", i, reply.body)
			}
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"w","result":`+recordedAnswer("eth_sendRawTransaction")+`}`, string(objects[2]))
		})
	}
}
