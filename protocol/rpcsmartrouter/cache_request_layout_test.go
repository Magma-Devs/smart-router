package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"io"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	cachecore "github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/chainstate"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// layoutNode answers any call with its own params as the result, under the id it was sent, and
// keeps the params of every call it gets as the bytes that arrived.
type layoutNode struct {
	mu     sync.Mutex
	params []string
}

func (n *layoutNode) serve(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(r.Body)
	var call struct {
		ID     json.RawMessage `json:"id"`
		Params json.RawMessage `json:"params"`
	}
	if err := json.Unmarshal(body, &call); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	n.mu.Lock()
	n.params = append(n.params, string(call.Params))
	n.mu.Unlock()
	w.Header().Set("Content-Type", "application/json")
	_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":` + string(call.ID) + `,"result":` + string(call.Params) + `}`))
}

func (n *layoutNode) got() []string {
	n.mu.Lock()
	defer n.mu.Unlock()
	return append([]string(nil), n.params...)
}

// TestACallLaidOutAnotherWayIsAnsweredFromTheCache sends one call through the router in two
// layouts, as two client libraries write it: the four members in another order, the members of
// the transaction object in another order, spaces, another id. The second is answered from the
// cache with its own id and never reaches the node. A third call with other data is another
// call: it reaches the node, and its params arrive there byte for byte as its caller wrote them,
// because the layout is read for the key and the request itself is sent as it came.
func TestACallLaidOutAnotherWayIsAnsweredFromTheCache(t *testing.T) {
	rand.InitRandomSeed()
	const (
		first   = `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x1111111111111111111111111111111111111111","data":"0x70a08231"},"0xfffff0"]}`
		second  = `{ "method" : "eth_call", "params" : [ { "data" : "0x70a08231", "to" : "0x1111111111111111111111111111111111111111" }, "0xfffff0" ], "id" : "abc", "jsonrpc" : "2.0" }`
		another = `{ "method" : "eth_call", "params" : [ { "data" : "0x18160ddd", "to" : "0x1111111111111111111111111111111111111111" }, "0xfffff0" ], "id" : 3, "jsonrpc" : "2.0" }`

		firstParams   = `[{"to":"0x1111111111111111111111111111111111111111","data":"0x70a08231"},"0xfffff0"]`
		anotherParams = `[ { "data" : "0x18160ddd", "to" : "0x1111111111111111111111111111111111111111" }, "0xfffff0" ]`
	)
	chainParser := hyperliquidJsonRPCParser(t)
	primary, rcs := startCacheServerWithNonFinalizedTTLForTest(t, cachecore.DefaultExpirationForNonFinalized)
	node := &layoutNode{}
	server := newRelayEndServer(t, "HYPERLIQUID", spectypes.APIInterfaceJsonRPC, chainParser, relayEndNode{"layout-node", node.serve})
	server.cache = primary
	// With the tip known, a block at or below it is final on this chain, so the answer is stored.
	withTip := chainstate.New("HYPERLIQUID", chainstate.DefaultConfig(12*time.Second))
	withTip.SetLatestBlock(hyperliquidTip)
	server.chainState = withTip

	keyOf := func(body string) []byte {
		t.Helper()
		parsed, err := server.ParseRelay(context.Background(), "", body, http.MethodPost, "dapp", "1.2.3.4", nil)
		require.NoError(t, err)
		key, _, err := parsed.HashCacheRequest("HYPERLIQUID")
		require.NoError(t, err)
		return key
	}
	require.Equal(t, keyOf(first), keyOf(second), "the two layouts are one call")
	require.NotEqual(t, keyOf(first), keyOf(another), "other data is another call")

	send := func(guid uint64, body string) *common.RelayResult {
		t.Helper()
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body)
		require.NoError(t, err)
		require.NotNil(t, result.Reply)
		return result
	}

	fromNode := send(6_667_001, first)
	require.Equal(t, common.CacheTierNone, fromNode.CacheLookup.ServedTier)
	require.JSONEq(t, `{"jsonrpc":"2.0","id":1,"result":`+firstParams+`}`, string(fromNode.Reply.Data))
	require.Eventually(t, func() bool {
		return directGetOn(rcs, "HYPERLIQUID", keyOf(first), 0xfffff0, hyperliquidTip).GetReply() != nil
	}, 3*time.Second, 20*time.Millisecond, "the answer is written to the cache")

	fromCache := send(6_667_002, second)
	require.Equal(t, common.CacheTierPrimary, fromCache.CacheLookup.ServedTier, "the other layout is answered from the cache")
	require.JSONEq(t, `{"jsonrpc":"2.0","id":"abc","result":`+firstParams+`}`, string(fromCache.Reply.Data), "with its own id")
	require.Equal(t, []string{firstParams}, node.got(), "and does not reach the node")

	other := send(6_667_003, another)
	require.Equal(t, common.CacheTierNone, other.CacheLookup.ServedTier)
	require.Equal(t, []string{firstParams, anotherParams}, node.got(),
		"another call reaches the node with its params as its caller wrote them")
}

// TestACallLaidOutAnotherWayJoinsTheOneInFlight sends one call in two layouts while neither is
// answered, on a router run with --inflight-merge pod. The merge goes by the cache key, so the two
// share one provider call, and each caller gets the answer under the id it sent, a number and a
// string. A call with other data, sent with them, is another call and makes its own.
func TestACallLaidOutAnotherWayJoinsTheOneInFlight(t *testing.T) {
	rand.InitRandomSeed()
	store, _ := valkeyCacheForTest(t)
	var taken atomic.Int32
	server, read := mergeRouter(t, store, 2*time.Second, relayEndNode{"node-a", echoNode(constantResult(`"0x10"`), 300*time.Millisecond, &taken)})

	answers := sendTogether(t, server, 6_667_101, []string{
		`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x1111111111111111111111111111111111111111","data":"0x70a08231"},"0x64"]}`,
		`{ "method" : "eth_call", "params" : [ { "data" : "0x70a08231", "to" : "0x1111111111111111111111111111111111111111" }, "0x64" ], "id" : "abc", "jsonrpc" : "2.0" }`,
		`{"jsonrpc":"2.0","id":3,"method":"eth_call","params":[{"to":"0x1111111111111111111111111111111111111111","data":"0x18160ddd"},"0x64"]}`,
	})
	for i, id := range []string{`1`, `"abc"`, `3`} {
		require.NoError(t, answers[i].err)
		require.Equal(t, id, replyID(t, answers[i].result), "its own id")
		require.Equal(t, `"0x10"`, replyResult(t, answers[i].result))
	}
	require.Equal(t, int32(2), taken.Load(), "one provider call for the two layouts, and one for the other call")
	require.Equal(t, float64(1), mergesCounted(t, read, common.CacheMergeServed))
}
