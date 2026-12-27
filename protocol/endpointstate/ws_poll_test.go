package endpointstate

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// wsConnection is a mock connection of a ws url.
type wsConnection struct{ countingConnection }

func (c *wsConnection) GetProtocol() routersession.DirectRPCProtocol {
	return routersession.DirectRPCProtocolWS
}

// listed is one url of one provider, as the pairing lists it.
func listed(provider string, backup bool, url string, conn routersession.DirectRPCConnection) *routersession.EndpointWithDirectConnection {
	return &routersession.EndpointWithDirectConnection{
		ProviderAddress: provider, Backup: backup, DirectConnection: conn,
		Endpoint: &routersession.Endpoint{NetworkAddress: url, Enabled: true, DirectConnections: []routersession.DirectRPCConnection{conn}},
	}
}

func httpURL(provider string, backup bool, url string) *routersession.EndpointWithDirectConnection {
	return listed(provider, backup, url, &countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: url}})
}

func wsURL(provider string, backup bool, url string) *routersession.EndpointWithDirectConnection {
	return listed(provider, backup, url, &wsConnection{countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: url}}})
}

// reviewed gives every url of endpoints its tracker and then reviews them, as a reconcile pass does.
func reviewed(t *testing.T, m *EndpointMonitor, endpoints ...*routersession.EndpointWithDirectConnection) {
	t.Helper()
	for _, ep := range endpoints {
		if ep != nil {
			_, err := m.GetOrCreateTracker(ep.ProviderAddress, ep.Endpoint, ep.DirectConnection)
			require.NoError(t, err)
		}
	}
	m.ReviewWebSocketPolls(endpoints)
}

func TestReviewWebSocketPolls(t *testing.T) {
	const http, ws = "http://node.example", "ws://node.example"
	submitOnly := httpURL("a", false, "http://submit.example")
	submitOnly.Endpoint.Addons, submitOnly.Endpoint.StandaloneAddons = map[string]struct{}{"bundler": {}}, true

	for _, tc := range []struct {
		name      string
		endpoints []*routersession.EndpointWithDirectConnection
		slow      bool
	}{
		{"beside a tracked http url", []*routersession.EndpointWithDirectConnection{nil, httpURL("a", false, http), wsURL("a", false, ws)}, true},
		{"listed before it", []*routersession.EndpointWithDirectConnection{wsURL("a", false, ws), httpURL("a", false, http)}, true},
		{"the provider's only url", []*routersession.EndpointWithDirectConnection{wsURL("a", false, ws)}, false},
		{"another provider has the http url", []*routersession.EndpointWithDirectConnection{httpURL("b", false, http), wsURL("a", false, ws)}, false},
		{"beside an http url with no tracker by design", []*routersession.EndpointWithDirectConnection{submitOnly, wsURL("a", false, ws)}, false},
		{"beside another ws url only", []*routersession.EndpointWithDirectConnection{wsURL("a", false, "ws://other.example"), wsURL("a", false, ws)}, false},
		{"shared, both providers have an http url", []*routersession.EndpointWithDirectConnection{httpURL("a", false, http), wsURL("a", false, ws), httpURL("b", false, "http://b.example"), wsURL("b", false, ws)}, true},
		{"shared, one provider has none", []*routersession.EndpointWithDirectConnection{httpURL("a", false, http), wsURL("a", false, ws), wsURL("b", false, ws)}, false},
		{"one name in two tiers, the backup entry has none", []*routersession.EndpointWithDirectConnection{httpURL("a", false, http), wsURL("a", true, ws)}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m := newETHMonitor(t, ctx, newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC), "ETH1")
			require.False(t, m.IsSlowPolled(ws), "nothing is slow before the first review")
			reviewed(t, m, tc.endpoints...)
			require.Equal(t, tc.slow, m.IsSlowPolled(ws))
			require.False(t, m.IsSlowPolled(http), "a url that takes relays never is")
		})
	}
}

// The pairing is rebuilt while the router runs: a ws url left alone is polled as any url again.
func TestReviewWebSocketPolls_FollowsThePairing(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newETHMonitor(t, ctx, newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC), "ETH1")
	http, ws := httpURL("a", false, "http://node.example"), wsURL("a", false, "ws://node.example")
	reviewed(t, m, http, ws)
	require.True(t, m.IsSlowPolled(ws.Endpoint.NetworkAddress))
	reviewed(t, m, ws)
	require.False(t, m.IsSlowPolled(ws.Endpoint.NetworkAddress))
}

// A chain polled every 30 s or less often has nothing to slow, so its ws urls stay as they are.
func TestReviewWebSocketPolls_LeavesASlowChainAlone(t *testing.T) {
	for _, tc := range []struct {
		interval time.Duration
		slow     bool
	}{{WebSocketPollInterval - time.Second, true}, {WebSocketPollInterval, false}, {10 * time.Minute, false}} {
		ctx, cancel := context.WithCancel(context.Background())
		m := newETHMonitor(t, ctx, newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC), "ETH1")
		m.flatPollInterval = tc.interval
		reviewed(t, m, httpURL("a", false, "http://node.example"), wsURL("a", false, "ws://node.example"))
		require.Equal(t, tc.slow, m.IsSlowPolled("ws://node.example"), "interval %s", tc.interval)
		cancel()
	}
}

// Two real trackers at a 50 ms interval: the http url keeps it, the ws url goes to 30 s.
func TestSlowPolledURL_IsAskedEvery30Seconds(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newETHMonitor(t, ctx, newRealChainParser(t, "ETH1", spectypes.APIInterfaceJsonRPC), "ETH1")
	m.flatPollInterval = 50 * time.Millisecond // set here, so no bound on a chain's own interval changes the test
	http, ws := httpURL("a", false, "http://node.example"), wsURL("a", false, "ws://node.example")
	reviewed(t, m, http, ws)
	require.Eventually(t, func() bool {
		return m.BackoffSnapshot()[ws.Endpoint.NetworkAddress] == WebSocketPollInterval
	}, 5*time.Second, 5*time.Millisecond)

	httpConn, ok := http.DirectConnection.(*countingConnection)
	require.True(t, ok)
	wsConn, ok := ws.DirectConnection.(*wsConnection)
	require.True(t, ok)
	httpSent, wsSent := &httpConn.sent, &wsConn.sent
	httpBefore, wsBefore := httpSent.Load(), wsSent.Load()
	require.Eventually(t, func() bool { return httpSent.Load() >= httpBefore+10 }, 10*time.Second, 5*time.Millisecond)
	require.Equal(t, wsBefore, wsSent.Load(), "ten http polls later the ws url was not asked again")
	require.Equal(t, 50*time.Millisecond, m.BackoffSnapshot()[http.Endpoint.NetworkAddress])
}

func TestIsSlowPolled_NilMonitor(t *testing.T) {
	var m *EndpointMonitor
	m.ReviewWebSocketPolls(nil)
	require.False(t, m.IsSlowPolled("ws://node.example"))
}
