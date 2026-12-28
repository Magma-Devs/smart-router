package routersession

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils/testcert"
	"github.com/stretchr/testify/require"
)

// Every relay names the router to the node when nothing else gives a User-Agent (MAG-6401): over HTTP,
// in a websocket handshake and in a gRPC transaction. Each went out as Go-http-client, which some
// public endpoints refuse with 403.
func TestRelaysSendTheRoutersUserAgent(t *testing.T) {
	received := make(chan []string, 4)
	node := func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header["User-Agent"]
		if websocket.IsWebSocketUpgrade(r) {
			upgrader := websocket.Upgrader{}
			conn, err := upgrader.Upgrade(w, r, nil)
			if err != nil {
				return
			}
			defer conn.Close()
			_, _, _ = conn.ReadMessage() // until the client hangs up
			return
		}
		_, _ = w.Write([]byte(`{}`))
	}
	server := httptest.NewServer(http.HandlerFunc(node))
	t.Cleanup(server.Close)
	serverTLS, serverCA, _ := testcert.SelfSigned(t)
	grpcServer := startTransactionWireServer(t, func(w http.ResponseWriter, r *http.Request) {
		received <- r.Header["User-Agent"]
		w.Header().Set("Content-Type", "application/grpc+proto")
		w.Header().Set("Trailer", "Grpc-Status")
		_, _ = w.Write(transactionFrame([]byte{10, 0}))
		w.Header().Set("Grpc-Status", "0")
	}, serverTLS)

	for _, tc := range []struct {
		name    string
		headers map[string]string
		want    []string
	}{
		{"none configured", nil, []string{common.DefaultUserAgent()}},
		{"configured", map[string]string{"User-Agent": "operator/1.0"}, []string{"operator/1.0"}},
		{"configured empty: none is sent", map[string]string{"User-Agent": ""}, nil},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			auth := common.AuthConfig{AuthHeaders: tc.headers}

			overHTTP, err := NewDirectRPCConnection(ctx, common.NodeUrl{Url: server.URL, AuthConfig: auth}, 1, "rest")
			require.NoError(t, err)
			defer overHTTP.Close()
			doer, ok := overHTTP.(HTTPDirectRPCDoer)
			require.True(t, ok)
			_, err = doer.DoHTTPRequest(ctx, HTTPRequestParams{Method: http.MethodGet, URL: server.URL + "/status"})
			require.NoError(t, err)
			require.Equal(t, tc.want, <-received, "http")

			// A spec that drops the header, or a request that brings one, is applied after the url's.
			_, err = doer.DoHTTPRequest(ctx, HTTPRequestParams{Method: http.MethodGet, URL: server.URL + "/status", Headers: []pairingtypes.Metadata{{Name: "User-Agent", Value: "request/1.0"}}})
			require.NoError(t, err)
			require.Equal(t, []string{"request/1.0"}, <-received, "http, a request with its own")

			overWebSocket := &WebSocketDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "ws" + strings.TrimPrefix(server.URL, "http"), AuthConfig: auth}}
			_, err = overWebSocket.ensureClient(ctx)
			require.NoError(t, err)
			defer overWebSocket.Close()
			require.Equal(t, tc.want, <-received, "websocket handshake")

			auth.CaCert = serverCA
			transaction := &GRPCDirectRPCConnection{nodeUrl: common.NodeUrl{Url: "grpcs" + strings.TrimPrefix(grpcServer.URL, "https"), AuthConfig: auth}}
			_, err = transaction.invokeTransaction(ctx, wireTransactionMethod, []byte{10, 0})
			require.NoError(t, err)
			require.Equal(t, tc.want, <-received, "grpc transaction")
		})
	}
}
