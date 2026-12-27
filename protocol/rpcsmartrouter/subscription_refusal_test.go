package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// MAG-6269: a subscription is a path a refusal arrives on (rulebook Part I R-I, Metric: source =
// "subscription"). A WebSocket upgrade the node answers 401, 402 or 403, or a gRPC stream it answers
// PERMISSION_DENIED or UNAUTHENTICATED, is counted under source subscription, opens the provider's
// episode, and the url in rotation is probed over its relay connection.

// subscriptionRefusalPath is a refusal path whose listener has one url of provider "A", with a fake
// prober that answers, wired as the server wires its managers' observer.
func subscriptionRefusalPath(t *testing.T, url string) (*refusalPath, *fakeRefusalMetrics, *fakeProber) {
	t.Helper()
	m := newFakeRefusalMetrics()
	p := &fakeProber{answer: func() error { return nil }}
	endpoint, conn := refusalTestEndpoint(t, url)
	paired := []*routersession.EndpointWithDirectConnection{{Endpoint: endpoint, DirectConnection: conn, ProviderAddress: "A", KeyOwner: routersession.KeyOwnerMagma}}
	rp, _ := newTestRefusalPath(m, p, func() []*routersession.EndpointWithDirectConnection { return paired })
	return rp, m, p
}

// upgradeRefusingServer answers every request, the WebSocket upgrade included, with status.
func upgradeRefusingServer(t *testing.T, status int) string {
	t.Helper()
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.WriteHeader(status)
		_, _ = w.Write([]byte(`{"error":"invalid api key"}`))
	}))
	t.Cleanup(srv.Close)
	return "ws" + strings.TrimPrefix(srv.URL, "http")
}

func subscribeNewHeads(t *testing.T, manager *DirectWSSubscriptionManager) error {
	t.Helper()
	body, err := json.Marshal(map[string]any{"jsonrpc": "2.0", "method": "eth_subscribe", "params": []any{"newHeads"}, "id": 1})
	require.NoError(t, err)
	msg := &mockWSProtocolMessageWithRawData{
		mockWSProtocolMessage: mockWSProtocolMessage{method: "eth_subscribe", params: []any{"newHeads"}},
		rawData:               body,
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	_, _, err = manager.StartSubscription(ctx, msg, "dapp", "10.0.0.1", "ws-1", nil)
	return err
}

func TestSubscriptionRefusal_AWebSocketUpgradeTheNodeRefuses_MAG6269(t *testing.T) {
	for _, tc := range []struct {
		status  int
		refused bool
	}{
		{http.StatusUnauthorized, true},
		{http.StatusPaymentRequired, true},
		{http.StatusForbidden, true},
		// The control: a node that is down is no refusal of the router.
		{http.StatusServiceUnavailable, false},
	} {
		t.Run(http.StatusText(tc.status), func(t *testing.T) {
			withFreshRelayHoldoff(t)
			url := upgradeRefusingServer(t, tc.status)
			rp, m, p := subscriptionRefusalPath(t, url)
			optimizer := &recordingOptimizer{}
			manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
				[]*common.NodeUrl{{Url: url}}, nil, optimizer, nil)
			t.Cleanup(manager.Close)
			manager.SetRefusalObserver(rp.observeSubscription)

			require.Error(t, subscribeNewHeads(t, manager))
			rp.probes.Wait()
			if !tc.refused {
				require.Zero(t, m.counted(refusalSourceSubscription))
				require.Empty(t, m.series())
				require.Zero(t, p.calls.Load())
				require.NotEmpty(t, optimizer.snapshotFailures(), "the control: a node that is down is scored, as before")
				return
			}
			require.Empty(t, optimizer.snapshotFailures(), "a refusal is not scored (rulebook Part I R-I: \"not scored, no pause\")")
			require.Positive(t, m.counted(refusalSourceSubscription), "the refused upgrade is counted under source subscription")
			for _, counted := range m.refused {
				require.Equal(t, refusalCount{"A", url, refusalSourceSubscription, strconv.Itoa(tc.status)}, counted)
			}
			require.Equal(t, []string{"A/magma/open"}, m.series(), "the alert fires")
			require.Equal(t, int32(1), p.calls.Load(), "the url is probed over its relay connection, once")
		})
	}
}

// Without the observer the manager reads nothing for the refusal path: the wiring is what counts it.
func TestSubscriptionRefusal_NoObserverNoRefusal_MAG6269(t *testing.T) {
	withFreshRelayHoldoff(t)
	url := upgradeRefusingServer(t, http.StatusUnauthorized)
	_, m, _ := subscriptionRefusalPath(t, url)
	optimizer := &recordingOptimizer{}
	manager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: url}}, nil, optimizer, nil)
	t.Cleanup(manager.Close)
	require.Error(t, subscribeNewHeads(t, manager))
	require.Zero(t, m.counted(refusalSourceSubscription))
	require.Empty(t, optimizer.snapshotFailures(), "a refusal is not scored, observer or not")
}

func TestSubscriptionRefusal_AGRPCStreamTheNodeRefuses_MAG6269(t *testing.T) {
	for _, tc := range []struct {
		code    codes.Code
		refused bool
	}{
		{codes.Unauthenticated, true},
		{codes.PermissionDenied, true},
		// The control: a refusal of the request itself is the client's, not a refusal of the router.
		{codes.InvalidArgument, false},
	} {
		t.Run(tc.code.String(), func(t *testing.T) {
			upstream := startRestoreUpstream(t)
			upstream.reject("key", tc.code)
			manager := newManagerAgainstUpstream(t, upstream.addr)
			defer manager.Stop()
			url := "grpc://" + upstream.addr
			rp, m, p := subscriptionRefusalPath(t, url)
			manager.SetRefusalObserver(rp.observeSubscription)

			awaitClosed(t, subscribeHost(t, manager, "key"), 5*time.Second)
			rp.probes.Wait()
			if !tc.refused {
				require.Zero(t, m.counted(refusalSourceSubscription))
				require.Empty(t, m.series())
				return
			}
			require.Equal(t, []refusalCount{{"A", url, refusalSourceSubscription, strconv.Itoa(int(tc.code))}}, m.refused)
			require.Equal(t, []string{"A/magma/open"}, m.series())
			require.Equal(t, int32(1), p.calls.Load(), "the url is probed, once")
		})
	}
}

// The server hands both managers its observer, which reads the server's refusal path when called.
func TestSubscriptionRefusal_TheServerWiresBothManagers_MAG6269(t *testing.T) {
	withFreshRelayHoldoff(t)
	url := upgradeRefusingServer(t, http.StatusUnauthorized)
	rp, m, _ := subscriptionRefusalPath(t, url)
	wsManager := NewDirectWSSubscriptionManager(getTestMetricsManager(), "jsonrpc", "ETH1", "jsonrpc",
		[]*common.NodeUrl{{Url: url}}, nil, &recordingOptimizer{}, nil)
	t.Cleanup(wsManager.Close)
	grpcManager := NewDirectGRPCSubscriptionManager(nil, "SUI", "grpc", nil, nil, nil, nil)
	server := &RPCSmartRouterServer{grpcSubscriptionManager: grpcManager}
	server.setWSSubscriptionManager(wsManager)
	server.wireGRPCSubscriptionRefusals()
	require.NotNil(t, wsManager.refusalObserver.Load())
	require.NotNil(t, grpcManager.refusalObserver.Load())

	server.refusals = rp
	require.Error(t, subscribeNewHeads(t, wsManager))
	rp.probes.Wait()
	require.Positive(t, m.counted(refusalSourceSubscription), "the observer reads the path the server holds")
}
