package rpcsmartrouter

import (
	"net/http"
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
