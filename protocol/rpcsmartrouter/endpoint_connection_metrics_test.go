package rpcsmartrouter

import (
	"context"
	"net"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/credentials"
	"google.golang.org/grpc/keepalive"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// connMetrics is one provider's connection series, read from a registry of their own.
type connMetrics struct {
	manager  *metrics.SmartRouterMetricsManager
	registry *prometheus.Registry
}

func newConnMetrics() *connMetrics {
	registry := prometheus.NewRegistry()
	return &connMetrics{registry: registry, manager: metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})}
}

// connection is a connection to url, observed as the provider entry "node-a" as the boot path does.
func (c *connMetrics) connection(t *testing.T, url common.NodeUrl, apiInterface string) routersession.DirectRPCConnection {
	t.Helper()
	conn, err := routersession.NewDirectRPCConnection(context.Background(), url, 5, apiInterface)
	require.NoError(t, err)
	t.Cleanup(func() { _ = conn.Close() })
	observeConnections(c.manager, &routersession.RPCEndpoint{ChainID: "SPEC", ApiInterface: apiInterface}, "node-a", conn)
	return conn
}

// total adds up family's series of transport: a counter's values, a histogram's observations.
func (c *connMetrics) total(t *testing.T, family, transport string, labels ...string) int {
	t.Helper()
	want := map[string]string{"endpoint_id": "node-a"}
	if transport != "" {
		want["transport"] = transport
	}
	for i := 0; i+1 < len(labels); i += 2 {
		want[labels[i]] = labels[i+1]
	}
	total := 0
	for _, metric := range readerOf(c.registry)(t, family, want) {
		total += int(metric.GetCounter().GetValue()) + int(metric.GetHistogram().GetSampleCount())
	}
	return total
}

func (c *connMetrics) opened(t *testing.T, transport string) int {
	return c.total(t, "rpc_endpoint_connections_opened_total", transport)
}

func (c *connMetrics) failed(t *testing.T, transport, stage string) int {
	return c.total(t, "rpc_endpoint_connection_failures_total", transport, "stage", stage)
}

func (c *connMetrics) timed(t *testing.T, transport, stage string) int {
	return c.total(t, "rpc_endpoint_connection_setup_milliseconds", transport, "stage", stage)
}

func TestEndpointConnections_HTTP(t *testing.T) {
	node := httptest.NewServer(relayEndReply(http.StatusOK, relayEndBalance, 0))
	t.Cleanup(node.Close)
	c := newConnMetrics()
	conn := c.connection(t, common.NodeUrl{Url: node.URL}, "jsonrpc")
	for range 3 {
		_, err := conn.SendRequest(t.Context(), []byte(relayEndRead), nil)
		require.NoError(t, err)
	}
	require.Equal(t, 1, c.opened(t, "http"))
	require.Equal(t, 1, c.timed(t, "http", "dial"))
	require.Equal(t, 1, c.total(t, "rpc_endpoint_http_requests_total", "", "connection", "new"))
	require.Equal(t, 2, c.total(t, "rpc_endpoint_http_requests_total", "", "connection", "reused"))
	require.Zero(t, c.failed(t, "http", "dial"))
}

// answeringWebSocket answers each JSON-RPC frame and, while hangUp says so, closes the connection
// after its first answer.
func answeringWebSocket(t *testing.T, refuse func() bool, hangUp func() bool) string {
	t.Helper()
	upgrader := websocket.Upgrader{CheckOrigin: func(*http.Request) bool { return true }}
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if refuse() {
			http.Error(w, "full", http.StatusServiceUnavailable)
			return
		}
		c, err := upgrader.Upgrade(w, r, nil)
		if err != nil {
			return
		}
		defer c.Close()
		for {
			if _, _, err := c.ReadMessage(); err != nil {
				return
			}
			if c.WriteMessage(websocket.TextMessage, []byte(`{"jsonrpc":"2.0","id":1,"result":"0x10"}`)) != nil || hangUp() {
				return
			}
		}
	}))
	t.Cleanup(node.Close)
	return "ws" + strings.TrimPrefix(node.URL, "http")
}

func never() bool { return false }

// The client's own reconnect is a connection too: the node hangs up, and the next request redials.
func TestEndpointConnections_WebSocketReconnect(t *testing.T) {
	var once sync.Once
	hangUp := func() (first bool) { once.Do(func() { first = true }); return first }
	c := newConnMetrics()
	conn := c.connection(t, common.NodeUrl{Url: answeringWebSocket(t, never, hangUp)}, "jsonrpc")

	// Every request goes under its connection's own id, which the node's fixed id does not follow, so
	// a request is sent and not waited for.
	send := func() {
		ctx, cancel := context.WithTimeout(t.Context(), 200*time.Millisecond)
		defer cancel()
		_, _ = conn.SendRequest(ctx, []byte(relayEndRead), nil)
	}
	send()
	require.Equal(t, 1, c.opened(t, "websocket"))
	require.Eventually(t, func() bool { send(); return c.opened(t, "websocket") == 2 }, 10*time.Second, 10*time.Millisecond)
	require.Equal(t, 2, c.timed(t, "websocket", "dial"))
	require.Zero(t, c.total(t, "rpc_endpoint_http_requests_total", ""), "a WebSocket dial is no HTTP request")
}

func TestEndpointConnections_WebSocketFailures(t *testing.T) {
	send := func(t *testing.T, conn routersession.DirectRPCConnection, ctx context.Context) {
		_, err := conn.SendRequest(ctx, []byte(relayEndRead), nil)
		require.Error(t, err)
	}
	t.Run("a refused upgrade", func(t *testing.T) {
		c := newConnMetrics()
		send(t, c.connection(t, common.NodeUrl{Url: answeringWebSocket(t, func() bool { return true }, never)}, "jsonrpc"), t.Context())
		require.Equal(t, 1, c.opened(t, "websocket"), "the connection was up before the node refused it")
		require.Equal(t, 1, c.failed(t, "websocket", "handshake"))
		require.Zero(t, c.failed(t, "websocket", "dial"))
	})
	t.Run("a refused connect", func(t *testing.T) {
		closed := httptest.NewServer(http.NotFoundHandler())
		closed.Close()
		c := newConnMetrics()
		send(t, c.connection(t, common.NodeUrl{Url: "ws" + strings.TrimPrefix(closed.URL, "http")}, "jsonrpc"), t.Context())
		require.Equal(t, 1, c.failed(t, "websocket", "dial"))
		require.Zero(t, c.failed(t, "websocket", "handshake"))
	})
	t.Run("a certificate the router does not trust", func(t *testing.T) {
		secure := httptest.NewTLSServer(http.NotFoundHandler())
		t.Cleanup(secure.Close)
		c := newConnMetrics()
		send(t, c.connection(t, common.NodeUrl{Url: "wss" + strings.TrimPrefix(secure.URL, "https")}, "jsonrpc"), t.Context())
		require.Equal(t, 1, c.failed(t, "websocket", "tls"))
		require.Zero(t, c.opened(t, "websocket"))
		require.Zero(t, c.failed(t, "websocket", "handshake"))
	})
	t.Run("a caller that went away", func(t *testing.T) {
		c := newConnMetrics()
		gone, cancel := context.WithCancel(t.Context())
		cancel()
		send(t, c.connection(t, common.NodeUrl{Url: answeringWebSocket(t, never, never)}, "jsonrpc"), gone)
		require.Zero(t, c.failed(t, "websocket", "dial"))
	})
}

func serveGRPC(t *testing.T, options ...grpc.ServerOption) string {
	t.Helper()
	lis, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	srv := grpc.NewServer(options...)
	go func() { _ = srv.Serve(lis) }()
	t.Cleanup(srv.Stop)
	return lis.Addr().String()
}

// The unary path's pool opens its channels behind the first one, and each counts.
func TestEndpointConnections_GRPCPool(t *testing.T) {
	c := newConnMetrics()
	url := common.NodeUrl{Url: "grpc://" + serveGRPC(t), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	conn := c.connection(t, url, "grpc")
	_, _ = conn.SendRequest(t.Context(), []byte{0x0a, 0x01, 0x61}, map[string]string{routersession.GRPCMethodHeader: "pkg.Service/Method"})
	require.Eventually(t, func() bool { return c.opened(t, "grpc") >= 10 }, 10*time.Second, 5*time.Millisecond, "a pool of ten")
	require.Eventually(t, func() bool { return c.timed(t, "grpc", "dial") == c.opened(t, "grpc") }, 5*time.Second, 5*time.Millisecond)
	require.Zero(t, c.timed(t, "grpc", "tls"), "a plaintext channel has no TLS handshake")
	require.Zero(t, c.failed(t, "grpc", "dial"))
}

// streamChannel dials one channel of the subscription pool, observed.
func (c *connMetrics) streamChannel(t *testing.T, url common.NodeUrl, timeout time.Duration) (*UpstreamGRPCStreamConnection, error) {
	t.Helper()
	pool := NewUpstreamGRPCPool(&url)
	pool.connectTimeout = timeout
	pool.observer = c.manager.EndpointConnections("SPEC", "grpc", "node-a", metrics.ConnTransportGRPC, true)
	conn, err := pool.dial(withDialGivingUpOnFailure(t.Context()))
	if err == nil {
		t.Cleanup(func() { _ = conn.Close() })
	}
	return conn, err
}

// A channel grpc-go reconnects by itself opened a connection each time.
func TestEndpointConnections_GRPCReconnect(t *testing.T) {
	address := serveGRPC(t, grpc.KeepaliveParams(keepalive.ServerParameters{MaxConnectionAge: 50 * time.Millisecond, MaxConnectionAgeGrace: 10 * time.Millisecond}))
	c := newConnMetrics()
	conn, err := c.streamChannel(t, common.NodeUrl{Url: "grpc://" + address, GrpcConfig: common.GrpcConfig{AllowInsecure: true}}, 5*time.Second)
	require.NoError(t, err)
	require.Equal(t, 1, c.opened(t, "grpc"))
	require.Eventually(t, func() bool { conn.conn.Connect(); return c.opened(t, "grpc") >= 2 }, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, 1, c.timed(t, "grpc", "dial"), "the router knows when the first dial started alone")
}

func TestEndpointConnections_GRPCFailures(t *testing.T) {
	certified := httptest.NewTLSServer(http.NotFoundHandler())
	t.Cleanup(certified.Close)
	serverTLS := grpc.Creds(credentials.NewServerTLSFromCert(&certified.TLS.Certificates[0]))

	t.Run("a refused connect", func(t *testing.T) {
		closed := httptest.NewServer(http.NotFoundHandler())
		closed.Close()
		c := newConnMetrics()
		_, err := c.streamChannel(t, common.NodeUrl{Url: "grpc" + strings.TrimPrefix(closed.URL, "http"), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}, 5*time.Second)
		require.Error(t, err)
		require.Equal(t, 1, c.failed(t, "grpc", "dial"))
		require.Zero(t, c.opened(t, "grpc"))
	})
	t.Run("a certificate the router does not trust", func(t *testing.T) {
		c := newConnMetrics()
		_, err := c.streamChannel(t, common.NodeUrl{Url: "grpcs://" + serveGRPC(t, serverTLS)}, 5*time.Second)
		require.Error(t, err)
		require.Positive(t, c.failed(t, "grpc", "tls"))
		require.Zero(t, c.opened(t, "grpc"))
		require.Zero(t, c.failed(t, "grpc", "dial"))
		require.Zero(t, c.failed(t, "grpc", "handshake"), "one failure is one stage's")
	})
	t.Run("a node that speaks no HTTP/2", func(t *testing.T) {
		silent, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		t.Cleanup(func() { _ = silent.Close() })
		c := newConnMetrics()
		_, err = c.streamChannel(t, common.NodeUrl{Url: "grpc://" + silent.Addr().String(), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}, 300*time.Millisecond)
		require.Error(t, err)
		require.Equal(t, 1, c.failed(t, "grpc", "handshake"))
		require.Zero(t, c.failed(t, "grpc", "dial"))
	})
	t.Run("TLS works, and is timed", func(t *testing.T) {
		c := newConnMetrics()
		conn, err := c.streamChannel(t, common.NodeUrl{Url: "grpcs://" + serveGRPC(t, serverTLS), AuthConfig: common.AuthConfig{AllowInsecure: true}}, 5*time.Second)
		require.NoError(t, err)
		require.NotNil(t, conn)
		require.Equal(t, 1, c.opened(t, "grpc"))
		require.Equal(t, 1, c.timed(t, "grpc", "tls"))
	})
}

// A router built by CreateSmartRouterEndpoint reports the connections of its relays, its block polls
// and its subscriptions under the provider entry's name, and no label holds the url.
func TestEndpointConnections_BootWiring(t *testing.T) {
	rand.InitRandomSeed()
	shortenRetryIntervals(t)
	node := newRippledLikeNode(t, 100000)
	specPath := filepath.Join(t.TempDir(), "ripple.json")
	require.NoError(t, os.WriteFile(specPath, []byte(xrplTestSpec), 0o600))

	ctx, cancel := context.WithCancel(context.Background())
	t.Cleanup(cancel)
	rpsr := createTestRPCSmartRouter()
	rpsr.reverifyInputs = make(map[string]*chainReverifyInputs)
	endpoint := &routersession.RPCEndpoint{ChainID: "XRPT", ApiInterface: spectypes.APIInterfaceJsonRPC, NetworkAddress: "127.0.0.1:0"}
	c := newConnMetrics()
	logs, err := metrics.NewRPCConsumerLogs(c.manager, nil, nil)
	require.NoError(t, err)
	options := &rpcSmartRouterStartOptions{
		rpcEndpoints: []*routersession.RPCEndpoint{endpoint},
		strategy:     provideroptimizer.StrategyBalanced,
		cmdFlags:     common.ConsumerCmdFlags{StaticSpecPaths: []string{specPath}},
		staticProvidersList: []*routersession.RPCStaticProviderEndpoint{{
			Name: "node-a", ChainID: "XRPT", ApiInterface: spectypes.APIInterfaceJsonRPC,
			NodeUrls: []common.NodeUrl{{Url: node.URL}, {Url: "ws" + strings.TrimPrefix(node.URL, "http")}},
		}},
	}
	require.NoError(t, rpsr.CreateSmartRouterEndpoint(ctx, endpoint, make(chan error, 1), &common.SafeSyncMap[string, *provideroptimizer.ProviderOptimizer]{},
		map[string]*sync.Mutex{"XRPT": {}}, options, "test-router", logs, nil, c.manager, nil))
	rpsr.mu.Lock()
	server := rpsr.rpcServers[endpoint.Key()]
	rpsr.mu.Unlock()
	require.NotNil(t, server)
	manager, isDirect := server.wsSubscriptionManager.(*DirectWSSubscriptionManager)
	require.True(t, isDirect)
	t.Cleanup(manager.Close)

	require.Eventually(t, func() bool {
		requests := c.total(t, "rpc_endpoint_http_requests_total", "")
		return requests > 0 && c.opened(t, "websocket") > 0
	}, 10*time.Second, 10*time.Millisecond, "the trackers poll both urls")

	before := c.opened(t, "websocket")
	require.Eventually(t, func() bool { return server.GetListeningAddress() != "" }, 5*time.Second, time.Millisecond)
	client, _, err := websocket.DefaultDialer.Dial("ws://"+server.GetListeningAddress()+"/ws", nil)
	require.NoError(t, err)
	t.Cleanup(func() { _ = client.Close() })
	reply := relayEndExchange(t, client, `{"jsonrpc":"2.0","id":1,"method":"subscribe","params":[{"streams":["ledger"]}]}`)
	require.Contains(t, reply, `"result"`)
	require.Greater(t, c.opened(t, "websocket"), before, "a subscription's pool dials a connection of its own")

	host := strings.TrimPrefix(node.URL, "http://")
	families, err := c.registry.Gather()
	require.NoError(t, err)
	for _, family := range families {
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				require.NotContains(t, label.GetValue(), host, "%s{%s}", family.GetName(), label.GetName())
			}
		}
	}
}

// A streaming subscription's pool reports under its provider entry's name too.
func TestEndpointConnections_GRPCSubscriptionPool(t *testing.T) {
	c := newConnMetrics()
	url := &common.NodeUrl{Url: "grpc://" + serveGRPC(t), GrpcConfig: common.GrpcConfig{AllowInsecure: true}}
	manager := NewDirectGRPCSubscriptionManager(nil, "SPEC", "grpc", []*common.NodeUrl{url}, nil, nil, nil)
	manager.SetEndpointNames(map[string]string{url.Url: "node-a"})
	manager.SetConnObservers(func(providerName string) common.UpstreamConnObserver {
		return c.manager.EndpointConnections("SPEC", "grpc", providerName, metrics.ConnTransportGRPC, true)
	})
	pool, err := manager.getOrCreatePool(url)
	require.NoError(t, err)
	t.Cleanup(func() { _ = pool.Close() })
	_, err = pool.ReserveConnectionForStream(t.Context())
	require.NoError(t, err)
	require.Equal(t, 1, c.opened(t, "grpc"))
}
