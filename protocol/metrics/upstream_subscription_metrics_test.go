package metrics

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"
)

// MAG-6535: a subscription opened on a provider raises its gauge and writes its notification
// counter at 0, so a provider that acknowledges and never delivers has a series that reads 0 rather
// than none; a notification counts once; an end lowers the gauge and leaves the counter. Both
// families carry provider_address with endpoint_id beside it.
func TestUpstreamSubscriptions_GaugeAndCounterPerProvider(t *testing.T) {
	registry := prometheus.NewRegistry()
	m := NewSmartRouterMetricsManager(SmartRouterMetricsManagerOptions{Registry: registry})
	require.NotNil(t, m)
	const families = "smartrouter_upstream_subscriptions_active smartrouter_upstream_subscription_notifications_total"
	expect := func(want string) {
		t.Helper()
		require.NoError(t, testutil.GatherAndCompare(registry, strings.NewReader(want), strings.Fields(families)...))
	}
	const header = `
# HELP smartrouter_upstream_subscription_notifications_total Notifications the router received on the subscriptions it holds open on a provider, WebSocket and gRPC, each counted once however many clients it goes to. The series exists at 0 from the provider's first subscription, so a provider that acknowledges subscribes and delivers nothing reads 0, not absent.
# TYPE smartrouter_upstream_subscription_notifications_total counter
`
	const gaugeHeader = `
# HELP smartrouter_upstream_subscriptions_active Subscriptions the router holds open on a provider, WebSocket and gRPC: one per upstream subscription, however many clients share it. It rises when the provider acknowledges a subscribe and falls when the router ends the subscription (its last client left, the provider ended it, a restore failed, or its url stayed out of rotation for the head-stall grace). A subscription the router is restoring on its own url stays counted. Read it beside smartrouter_upstream_subscription_notifications_total: a provider that holds subscriptions and delivers no notification while the chain moves is silent.
# TYPE smartrouter_upstream_subscriptions_active gauge
`

	m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node-silent", true)
	expect(header + `smartrouter_upstream_subscription_notifications_total{apiInterface="jsonrpc",endpoint_id="node-silent",provider_address="node-silent",spec="SOLANA"} 0
` + gaugeHeader + `smartrouter_upstream_subscriptions_active{apiInterface="jsonrpc",endpoint_id="node-silent",provider_address="node-silent",spec="SOLANA"} 1
`)

	m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node-live", true)
	m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node-live", true)
	m.CountUpstreamSubscriptionNotification("SOLANA", "jsonrpc", "node-live")
	m.CountUpstreamSubscriptionNotification("SOLANA", "jsonrpc", "node-live")
	m.CountUpstreamSubscriptionNotification("SOLANA", "jsonrpc", "node-live")
	expect(header + `smartrouter_upstream_subscription_notifications_total{apiInterface="jsonrpc",endpoint_id="node-live",provider_address="node-live",spec="SOLANA"} 3
smartrouter_upstream_subscription_notifications_total{apiInterface="jsonrpc",endpoint_id="node-silent",provider_address="node-silent",spec="SOLANA"} 0
` + gaugeHeader + `smartrouter_upstream_subscriptions_active{apiInterface="jsonrpc",endpoint_id="node-live",provider_address="node-live",spec="SOLANA"} 2
smartrouter_upstream_subscriptions_active{apiInterface="jsonrpc",endpoint_id="node-silent",provider_address="node-silent",spec="SOLANA"} 1
`)

	m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node-live", false)
	m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node-silent", false)
	expect(header + `smartrouter_upstream_subscription_notifications_total{apiInterface="jsonrpc",endpoint_id="node-live",provider_address="node-live",spec="SOLANA"} 3
smartrouter_upstream_subscription_notifications_total{apiInterface="jsonrpc",endpoint_id="node-silent",provider_address="node-silent",spec="SOLANA"} 0
` + gaugeHeader + `smartrouter_upstream_subscriptions_active{apiInterface="jsonrpc",endpoint_id="node-live",provider_address="node-live",spec="SOLANA"} 1
smartrouter_upstream_subscriptions_active{apiInterface="jsonrpc",endpoint_id="node-silent",provider_address="node-silent",spec="SOLANA"} 0
`)
}

func TestUpstreamSubscriptions_NilManager(t *testing.T) {
	var m *SmartRouterMetricsManager
	require.NotPanics(t, func() {
		m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node", true)
		m.SetUpstreamSubscriptionActive("SOLANA", "jsonrpc", "node", false)
		m.CountUpstreamSubscriptionNotification("SOLANA", "jsonrpc", "node")
	})
}
