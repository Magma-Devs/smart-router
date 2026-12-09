package rpcsmartrouter

import (
	"bytes"
	"context"
	"io"
	"net/http"
	"sync/atomic"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// utf8BOM is the byte order mark some clients and proxies put ahead of a request.
const utf8BOM = "\xef\xbb\xbf"

// strictJSONNode answers as geth does: a body that does not start as JSON (a byte order mark first)
// gets -32700 under id null, and any other body gets answer. It records what it was sent.
func strictJSONNode(answer string, sent *atomic.Value) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		body, _ := io.ReadAll(r.Body)
		sent.Store(body)
		w.Header().Set("Content-Type", "application/json")
		if bytes.HasPrefix(body, []byte(utf8BOM)) {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":null,"error":{"code":-32700,"message":"parse error"}}`))
			return
		}
		_, _ = w.Write([]byte(answer))
	}
}

// MAG-5248 round 2: a request that starts with a UTF-8 byte order mark. The router reads it without
// the mark, so it sends the node the bytes it read: a node that refuses the mark (geth's -32700) never
// sees it, the first node's answer is served, and no provider is blamed for bytes the router chose to
// read. Before, the node got the mark, answered -32700, and every provider asked took a strike.
func TestJSONRPCRead_AByteOrderMarkNeverReachesTheNode_MAG5248(t *testing.T) {
	rand.InitRandomSeed()
	ctx := context.Background()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	for _, tc := range []struct {
		name, request, answer string
	}{
		{"single", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`, refusalPeerAnswer},
		{"batch", `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_chainId","params":[]}]`,
			`[{"jsonrpc":"2.0","id":1,"result":"0x10"},{"jsonrpc":"2.0","id":2,"result":"0x1"}]`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var sentFirst, sentPeer atomic.Value
			hits, server, endpoints := newHandlerTestServer(t, chainParser, logs, strictJSONNode(tc.answer, &sentFirst), strictJSONNode(tc.answer, &sentPeer))

			result, sendErr := sendRefusalTestRequestBody(t, ctx, chainParser, server, []byte(utf8BOM+tc.request))
			require.NoError(t, sendErr)
			require.JSONEq(t, tc.answer, string(result.Reply.Data), "the first node's answer is served")
			require.Equal(t, [2]int64{1, 0}, loadRefusalHits(hits), "one node is asked")
			sent, _ := sentFirst.Load().([]byte)
			require.Equal(t, tc.request, string(sent), "the node gets the bytes the router read, without the mark")
			require.Zero(t, endpoints[0].ConnectionRefusals, "no provider is blamed")
			require.Zero(t, endpoints[1].ConnectionRefusals)
		})
	}
}
