package chainlib

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/stretchr/testify/require"
)

// subscribeOrigin is what a subscription manager is handed with a subscribe: the client's address
// the subscribe's context carries, and the address its connection came from.
type subscribeOrigin struct {
	clientAddress string
	consumerIp    string
}

// originRecordingSubscriptions acknowledges every subscribe and records its origin.
type originRecordingSubscriptions struct {
	WSSubscriptionManager
	origins chan subscribeOrigin
}

func (m originRecordingSubscriptions) StartSubscription(ctx context.Context, _ ProtocolMessage, _, consumerIp, _ string, _ *metrics.RelayMetrics) (*pairingtypes.RelayReply, <-chan *pairingtypes.RelayReply, error) {
	m.origins <- subscribeOrigin{clientAddress: SubscriptionClientAddressFrom(ctx), consumerIp: consumerIp}
	return &pairingtypes.RelayReply{Data: []byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`)}, nil, nil
}

func (originRecordingSubscriptions) UnsubscribeAll(context.Context, string, string, string, *metrics.RelayMetrics) error {
	return nil
}

// A subscribe carries the client's address as the per-client connection limit reads it: through a
// trusted gateway's X-Forwarded-For, and without a port. The subscription manager counts a client's
// subscriptions against it, with the client's dApp, on every connection the client opens: the
// connection's own address is the gateway's behind one, and its port differs on each connection.
func TestConsumerWebsocketManager_ASubscribeCarriesTheClientsAddress(t *testing.T) {
	for _, tc := range []struct {
		name         string
		forwardedFor string
		want         string
	}{
		{name: "behind a trusted gateway", forwardedFor: "203.0.113.7", want: "203.0.113.7"},
		{name: "connected directly", want: "127.0.0.1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			manager := originRecordingSubscriptions{origins: make(chan subscribeOrigin, 1)}
			serveCtx, cancelServe := context.WithCancel(context.Background())
			t.Cleanup(cancelServe)
			logger, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
			require.NoError(t, err)
			listener, addr := startTestJsonRPCListenerWithSubscriptions(t, serveCtx, common.DEFAULT_HEALTH_PATH, newWSSubscribeRelay(), logger, manager)
			t.Cleanup(func() {
				shutdownCtx, cancelShutdown := context.WithTimeout(context.Background(), 5*time.Second)
				defer cancelShutdown()
				_ = listener.Shutdown(shutdownCtx)
			})
			header := http.Header{"customer-id": {"acme"}}
			if tc.forwardedFor != "" {
				header.Set(common.IP_FORWARDING_HEADER_NAME, tc.forwardedFor)
			}
			client, _, err := websocket.DefaultDialer.Dial("ws://"+addr+"/ws", header)
			require.NoError(t, err)
			t.Cleanup(func() { _ = client.Close() })

			require.NoError(t, client.WriteMessage(websocket.TextMessage, []byte(subscribeFrame)))
			select {
			case origin := <-manager.origins:
				require.Equal(t, tc.want, origin.clientAddress)
				require.Contains(t, origin.consumerIp, "127.0.0.1:", "the connection's own address, with its port")
			case <-time.After(5 * time.Second):
				t.Fatal("the subscribe never reached the subscription manager")
			}
		})
	}
}
