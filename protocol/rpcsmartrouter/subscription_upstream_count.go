package rpcsmartrouter

import "github.com/magma-Devs/smart-router/protocol/metrics"

// upstreamSubscriptionCount is a subscription's place in smartrouter_upstream_subscriptions_active:
// the provider it is counted under while the router holds it open upstream. The subscription is
// counted once, however many clients share it, and its end lowers the series its start raised,
// under the same provider name, once only, whichever teardown paths reach it. Guarded by the lock of
// the manager that holds the subscription.
type upstreamSubscriptionCount struct {
	provider string
	counted  bool
}

// openLocked counts the subscription under provider, unless it is counted already.
func (c *upstreamSubscriptionCount) openLocked(m metrics.ConsumerMetricsManagerInf, chainID, apiInterface, provider string) {
	if c.counted || m == nil {
		return
	}
	c.provider, c.counted = provider, true
	m.SetUpstreamSubscriptionActive(chainID, apiInterface, provider, true)
}

// closeLocked stops counting the subscription. One that is not counted is left alone.
func (c *upstreamSubscriptionCount) closeLocked(m metrics.ConsumerMetricsManagerInf, chainID, apiInterface string) {
	if !c.counted || m == nil {
		return
	}
	c.counted = false
	m.SetUpstreamSubscriptionActive(chainID, apiInterface, c.provider, false)
}

// moveLocked counts the subscription under provider in place of the provider it is counted under,
// for a gRPC stream moved to another endpoint (moveRefusedStream). One that is not counted is left
// alone.
func (c *upstreamSubscriptionCount) moveLocked(m metrics.ConsumerMetricsManagerInf, chainID, apiInterface, provider string) {
	if !c.counted || m == nil || c.provider == provider {
		return
	}
	m.SetUpstreamSubscriptionActive(chainID, apiInterface, c.provider, false)
	c.provider = provider
	m.SetUpstreamSubscriptionActive(chainID, apiInterface, provider, true)
}
