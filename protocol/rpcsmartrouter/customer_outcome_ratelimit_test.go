package rpcsmartrouter

import (
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// A WebSocket frame over its connection's rate limit is answered with the rate-limit error (code 429)
// and never parsed. It is the router's own per-client limit refusing the client's request (Part I
// R-C's example for CLIENT_RATE_LIMITED): counted once, router:CLIENT_RATE_LIMITED, outside the
// success rate (R-D), under the unparsed method, and on no customer family. Through the real JSON-RPC
// listener and its WebSocket manager, on a connection opened with a limit of one frame a second:
// every frame answered with the rate-limit error is counted so, and every frame relayed is counted as
// its answer. The limit's count restarts each second, so the test counts the replies rather than
// assume how many frames the limit refused.
func TestCustomerOutcome_AFrameOverItsConnectionsRateLimitIsCountedClientRateLimited(t *testing.T) {
	rand.InitRandomSeed()
	counters := newOutcomeCounters(t)
	server := counters.on(newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(http.StatusOK, relayEndBalance, 0)}))
	address := startOutcomeHTTPListener(t, server, counters)

	client, _, err := websocket.DefaultDialer.Dial("ws://"+address+"/ws",
		http.Header{"customer-id": {"acme"}, chainlib.WebSocketRateLimitHeader: {"1"}})
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })

	const frames = 4
	for id := 1; id <= frames; id++ {
		frame := fmt.Sprintf(`{"jsonrpc":"2.0","method":"eth_getBalance","params":["0x0000000000000000000000000000000000000001","latest"],"id":%d}`, id)
		require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(frame)))
	}
	limited, answered := 0, 0
	require.NoError(t, client.SetReadDeadline(time.Now().Add(10*time.Second)))
	for range frames {
		_, reply, err := client.ReadMessage()
		require.NoError(t, err)
		if gjson.GetBytes(reply, "error.code").Int() == 429 {
			limited++
			continue
		}
		require.True(t, gjson.GetBytes(reply, "result").Exists(), "a relayed frame is answered: %s", reply)
		answered++
	}
	require.Positive(t, limited, "a frame over the limit is refused")
	require.Positive(t, answered, "the first frame is relayed")

	require.Eventually(t, func() bool {
		return counters.sum(t, "smartrouter_requests_outcome_total", nil) == frames
	}, 5*time.Second, 10*time.Millisecond, "each frame is counted once")
	require.Equal(t, float64(limited), counters.sum(t, "smartrouter_requests_outcome_total", map[string]string{
		"outcome": string(metrics.RequestOutcomeClientRateLimited), "method": metrics.UnparsedRequestMethod,
		"write": "false", "write_outcome": metrics.WriteOutcomeNone, "not_found": "false", "client_gone": "false",
	}), "each frame the limit refused is counted router:CLIENT_RATE_LIMITED")
	require.Equal(t, float64(answered), counters.sum(t, "smartrouter_requests_outcome_total",
		map[string]string{"outcome": string(metrics.RequestOutcomeAnswer)}), "each relayed frame is counted as its answer")
	require.Equal(t, float64(answered), counters.sum(t, "smartrouter_customer_requests_total", nil),
		"the customer family counts only the relayed frames, as before")
}
