package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/probing"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
)

// twoDoorNode answers eth_blockNumber over HTTP and over a WebSocket, each door with its own block.
type twoDoorNode struct {
	httpBlock, wsBlock atomic.Int64
	httpURL, wsURL     string
}

func newTwoDoorNode(t *testing.T) *twoDoorNode {
	t.Helper()
	node := &twoDoorNode{}
	answer := func(request []byte, block int64) []byte {
		var call struct {
			ID json.RawMessage `json:"id"`
		}
		_ = json.Unmarshal(request, &call)
		return fmt.Appendf(nil, `{"jsonrpc":"2.0","id":%s,"result":"0x%x"}`, call.ID, block)
	}
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if !websocket.IsWebSocketUpgrade(r) {
			var body json.RawMessage
			_ = json.NewDecoder(r.Body).Decode(&body)
			_, _ = w.Write(answer(body, node.httpBlock.Load()))
			return
		}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		for {
			_, request, err := conn.ReadMessage()
			if err != nil || conn.WriteMessage(websocket.TextMessage, answer(request, node.wsBlock.Load())) != nil {
				return
			}
		}
	}))
	t.Cleanup(server.Close)
	node.httpURL, node.wsURL = server.URL, "ws"+strings.TrimPrefix(server.URL, "http")
	return node
}

// MAG-6734: a WebSocket url beside a polled HTTP url is asked every 30 s. Its reading is then old and
// behind the head while the url is fine, and none of what the probe cycle and the consensus tick
// decide may take that for a fault.
func TestSlowPolledWebSocketURL_IsNotJudgedByTheAgeOfItsReading(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	node := newTwoDoorNode(t)
	node.httpBlock.Store(1000)
	node.wsBlock.Store(1000)
	f := newReconcileFixtureWith(t, ctx, func(cfg *endpointstate.EndpointChainTrackerConfig) {
		cfg.AverageBlockTime = 40 * time.Millisecond
	})
	endpoints := make([]*routersession.Endpoint, 0, 2)
	for _, url := range []string{node.httpURL, node.wsURL} {
		conn, err := routersession.NewDirectRPCConnection(ctx, common.NodeUrl{Url: url}, 5, "jsonrpc")
		require.NoError(t, err)
		endpoints = append(endpoints, &routersession.Endpoint{
			NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn},
		})
	}
	require.NoError(t, f.csm.UpdateAllProviders(f.epoch, map[uint64]*routersession.ConsumerSessionsWithProvider{
		0: routersession.NewConsumerSessionWithProvider("node", endpoints, 999999, f.epoch, int64(1)),
	}, nil))
	f.server.reconcileChainTrackers(ctx, true)

	seen := func(url string) (endpointstate.EndpointObservation, bool) { return f.monitor.GetObservation(url) }
	require.Eventually(t, func() bool {
		obs, _ := seen(node.wsURL)
		return obs.LatestBlock == 1000 && f.monitor.BackoffSnapshot()[node.wsURL] == endpointstate.WebSocketPollInterval
	}, 5*time.Second, 5*time.Millisecond, "the ws url is read at its start, then waits 30 s")

	// The chain moves on; the ws url's reading stays behind it and gets old. The window is two of
	// the http url's intervals, so that url's reading is fresh whenever a cycle runs.
	node.httpBlock.Store(2000)
	cfg := probing.VerdictConfig{StalenessWindow: 2 * f.monitor.PollInterval(), LagToleranceBlocks: 10, ReEnableHysteresis: 3}
	require.Less(t, cfg.StalenessWindow, endpointstate.WebSocketPollInterval/2, "the ws url's reading outlives the window")
	require.Eventually(t, func() bool {
		now := time.Now()
		ws, _ := seen(node.wsURL)
		rpc, _ := seen(node.httpURL)
		return now.Sub(ws.ObservedAt) > cfg.StalenessWindow && rpc.LatestBlock == 2000 && now.Sub(rpc.ObservedAt) < cfg.StalenessWindow/2
	}, 10*time.Second, 5*time.Millisecond)

	appender := &recordingAppender{}
	f.server.runProbeCycle(appender, cfg)
	require.Len(t, appender.calls, 1)
	require.Equal(t, 1.0, appender.calls[0].availability, "the provider is judged by its http url alone")
	require.EqualValues(t, 1, f.server.probeStats.snapshot().EndpointsScored)

	require.False(t, f.server.excludedFromConsensus(node.httpURL))
	require.True(t, f.server.excludedFromConsensus(node.wsURL), "one node, one vote")

	// Switched off for a refusal, it comes back on three good polls though each reads a block the
	// chain has left behind: what is asked of it is an answer.
	ws := endpoints[1]
	require.True(t, ws.EjectForRefusal(time.Now()))
	for poll := 1; poll <= 3; poll++ {
		require.False(t, ws.IsEnabled(), "after %d polls", poll-1)
		_, polled, err := f.monitor.PollNow(ctx, node.wsURL)
		require.NoError(t, err)
		require.True(t, polled)
		f.server.runProbeCycle(appender, cfg)
		f.server.runProbeCycle(appender, cfg) // a second cycle on the same poll counts nothing
	}
	require.True(t, ws.IsEnabled())
	for _, call := range appender.calls {
		require.Equal(t, 1.0, call.availability, "and the provider's score never dropped")
	}
}
