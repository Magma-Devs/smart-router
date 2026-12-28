package chainproxy

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
	healthpb "google.golang.org/grpc/health/grpc_health_v1"
)

// userAgentCases are what a node url's auth-headers say of the User-Agent, and the one its requests
// carry.
var userAgentCases = []struct {
	name    string
	headers map[string]string
	want    string
}{
	{"none configured", map[string]string{"X-Api-Key": "unit-test-key"}, common.DefaultUserAgent()},
	{"configured", map[string]string{"User-Agent": "operator/1.0"}, "operator/1.0"},
	{"configured in lower case, as viper reads it", map[string]string{"user-agent": "operator/1.0"}, "operator/1.0"},
}

// The JSON-RPC connector, which sends the router's checks and head reads, names the router over HTTP
// and in the websocket handshake (MAG-6401). Both went out as Go-http-client/1.1.
func TestConnectorSendsTheRoutersUserAgent(t *testing.T) {
	received := make(chan []string, 4)
	server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header["User-Agent"]
		if !websocket.IsWebSocketUpgrade(r) {
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
			return
		}
		upgrader := websocket.Upgrader{}
		conn, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer conn.Close()
		_, _, _ = conn.ReadMessage() // until the client hangs up
	}))
	t.Cleanup(server.Close)

	for _, tc := range userAgentCases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			overHTTP, err := NewConnector(ctx, 1, common.NodeUrl{Url: server.URL, AuthConfig: common.AuthConfig{AuthHeaders: tc.headers}})
			require.NoError(t, err)
			defer overHTTP.Close()
			client, err := overHTTP.GetRpc(ctx, true)
			require.NoError(t, err)
			_, err = client.CallContext(ctx, json.RawMessage("1"), "eth_chainId", []any{}, true, false)
			require.NoError(t, err)
			require.Equal(t, []string{tc.want}, <-received, "http")

			overWebSocket, err := NewConnector(ctx, 1, common.NodeUrl{Url: "ws" + strings.TrimPrefix(server.URL, "http"), AuthConfig: common.AuthConfig{AuthHeaders: tc.headers}})
			require.NoError(t, err)
			defer overWebSocket.Close()
			require.Equal(t, []string{tc.want}, <-received, "websocket handshake")
		})
	}
}

// A gRPC channel names the router, or what the url configures, in the one user-agent field a call has.
// grpc-go adds its own name after it. A configured one used to go out as a second field.
func TestGRPCConnectorSendsTheRoutersUserAgent(t *testing.T) {
	for _, tc := range userAgentCases {
		t.Run(tc.name, func(t *testing.T) {
			addr, rec := startRecordingGRPCServer(t)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			connector, err := NewGRPCConnector(ctx, ctx, 1, common.NodeUrl{Url: addr, AuthConfig: common.AuthConfig{AuthHeaders: tc.headers}})
			require.NoError(t, err)
			defer connector.Close()
			conn, err := connector.GetRpc(ctx, true)
			require.NoError(t, err)
			defer connector.ReturnRpc(conn)
			_, err = healthpb.NewHealthClient(conn).Check(ctx, &healthpb.HealthCheckRequest{})
			require.NoError(t, err)

			unary, _ := rec.snapshot()
			require.Len(t, unary, 1)
			sent := unary[0].Get("user-agent")
			require.Len(t, sent, 1)
			require.True(t, strings.HasPrefix(sent[0], tc.want+" grpc-go/"), sent[0])
			require.Equal(t, tc.headers["X-Api-Key"], firstValue(unary, "x-api-key"), "the other auth headers still go on the call")
		})
	}
}
