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
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A write of a split batch that every node rejected with a reply that is not an array, a bare 403,
// has no node element to forward: it gets the router's NODE_REPLY_UNFRAMED element, with
// write_outcome rejected, the rejection's status in node_status, its hash and the guid (Part I R-O:
// "A write element rejected for which no copy returned an array element that rejects it (only
// non-array replies, such as a copy's bare 429 / 401 / 402 / 403) gets the router's
// NODE_REPLY_UNFRAMED element"). Its object and its value in Router-Write-Outcome agree: rejected.
func TestWriteBatchSplit_AWriteRejectedWithNoElementGetsNodeReplyUnframed(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	forbidden := func() string {
		return answeringUpstream(t, http.StatusForbidden, `{"message":"forbidden"}`, "application/json")
	}
	read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/",
		b.body([]batchRequest{{id: `"r"`}, {write: true, id: `"w"`}})), forbidden(), forbidden())()
	require.Equal(t, http.StatusOK, read.status, read.body)
	require.Equal(t, "-, rejected", read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
	hashes := strings.Split(read.header.Get(common.TX_HASH_HEADER_NAME), ", ")
	require.Len(t, hashes, 2, "one hash value per request")
	require.Equal(t, "-", hashes[0])
	require.True(t, strings.HasPrefix(hashes[1], "0x"), "the write's hash: %q", hashes[1])

	objects := batchReplyObjects(t, read)
	require.Len(t, objects, 2, read.body)
	requireCompactReadObject(t, objects[0], `"r"`, chainlib.RouterReplyNoProviderAnswer, "No provider answered this request.")
	var write routerWriteReply
	require.NoError(t, json.Unmarshal(objects[1], &write), string(objects[1]))
	require.JSONEq(t, `"w"`, string(write.ID))
	require.Equal(t, chainlib.RouterReplyNodeReplyUnframed.Code, write.Error.Code, string(objects[1]))
	require.Equal(t, nodeReplyUnframedMessage, write.Error.Message)
	require.Equal(t, map[string]string{
		"router_error":  chainlib.RouterReplyNodeReplyUnframed.Name,
		"write_outcome": writeOutcomeRejected,
		"node_status":   "403",
		"tx_hash":       hashes[1],
		"guid":          read.guid,
	}, write.Error.Data)
}

// writePartUpstream answers every request that holds a write, alone or in a batch, with status and
// body, and every other request with recordedAnswer under the request's own id.
func writePartUpstream(t *testing.T, status int, body string) string {
	t.Helper()
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		request, _ := io.ReadAll(r.Body)
		parsed := gjson.ParseBytes(request)
		requests := []gjson.Result{parsed}
		if parsed.IsArray() {
			requests = parsed.Array()
		}
		w.Header().Set("Content-Type", "application/json")
		var replies []string
		for _, request := range requests {
			method := request.Get("method").String()
			if method == "eth_sendRawTransaction" {
				w.WriteHeader(status)
				_, _ = w.Write([]byte(body))
				return
			}
			replies = append(replies, `{"jsonrpc":"2.0","id":`+request.Get("id").Raw+`,"result":`+recordedAnswer(method)+`}`)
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

// A write of a split batch is answered only by an object that carries its own id. One JSON-RPC error
// object under an error status is a non-array reply that answers no write element (Part I R-O: "A
// write element rejected for which no copy returned an array element that rejects it (only non-array
// replies ...) gets the router's NODE_REPLY_UNFRAMED element"): under a 403 each write gets
// NODE_REPLY_UNFRAMED with node_status 403 and the guid, as for a bare 403; under a 429, which may
// have run (ticket 5232), each gets OUTCOME_UNKNOWN. Before, the node's one object was copied under
// every write's id, the ids it did not name included, with no router element at all.
func TestWriteBatchSplit_AWriteIsAnsweredOnlyByAnObjectUnderItsOwnID(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	b := batchInterfaces[0]
	requests := []batchRequest{{id: `"r"`}, {write: true, id: `"w1"`}, {write: true, id: `"w2"`}}
	for _, tc := range []struct {
		name    string
		status  int
		body    string
		outcome string
		code    chainlib.RouterReplyCode
	}{
		{
			"403, one JSON-RPC error object", http.StatusForbidden,
			`{"jsonrpc":"2.0","id":2,"error":{"code":-32001,"message":"forbidden: key not allowed"}}`,
			writeOutcomeRejected, chainlib.RouterReplyNodeReplyUnframed,
		},
		{
			"429, one JSON-RPC error object", http.StatusTooManyRequests,
			`{"jsonrpc":"2.0","id":2,"error":{"code":-32005,"message":"rate limited"}}`,
			writeOutcomeUnknown, chainlib.RouterReplyOutcomeUnknown,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, writeIface("jsonrpc batch", b.chainID, b.apiInterface, http.MethodPost, "/", b.body(requests)),
				writePartUpstream(t, tc.status, tc.body), writePartUpstream(t, tc.status, tc.body))()
			require.Equal(t, http.StatusOK, read.status, read.body)
			require.Equal(t, "-, "+tc.outcome+", "+tc.outcome, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
			// Each write's hash, computed from the write alone: the router computes none for a batch.
			hash := evmRawTxHash0
			require.Equal(t, "-, "+hash+", "+hash, read.header.Get(common.TX_HASH_HEADER_NAME), "one hash value per request (R-O)")
			objects := batchReplyObjects(t, read)
			require.Len(t, objects, 3, read.body)
			require.JSONEq(t, `{"jsonrpc":"2.0","id":"r","result":`+recordedAnswer("eth_chainId")+`}`, string(objects[0]), "the read keeps its answer")
			for i, id := range []string{`"w1"`, `"w2"`} {
				object := objects[i+1]
				require.NotContains(t, string(object), "-3200", "no write gets the node's object, which names no write: %s", object)
				var write routerWriteReply
				require.NoError(t, json.Unmarshal(object, &write), string(object))
				require.JSONEq(t, id, string(write.ID))
				require.Equal(t, tc.code.Code, write.Error.Code, string(object))
				require.Equal(t, tc.code.Name, write.Error.Data["router_error"])
				require.Equal(t, tc.outcome, write.Error.Data["write_outcome"])
				require.Equal(t, read.guid, write.Error.Data["guid"])
				require.Equal(t, hash, write.Error.Data["tx_hash"], "a router element carries tx_hash (R-O)")
				if tc.code == chainlib.RouterReplyNodeReplyUnframed {
					require.Equal(t, "403", write.Error.Data["node_status"])
				}
			}
		})
	}
}
