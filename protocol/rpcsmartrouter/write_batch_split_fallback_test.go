package rpcsmartrouter

import (
	"encoding/json"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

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
