package rpcsmartrouter

import (
	"context"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// The router-side half of parked backups (MAG-4275, endpointstate/park.go): what a request does when
// it picks a parked backup, and what the probe loop feeds the plan and leaves out of its judgement.

// parkCheckWaitCap bounds how long a request that picked a parked backup waits for the backup's
// poll, counted from when that poll started. One round trip is the intent. Past it the request is
// sent without the answer, as to a url the router has no block for.
const parkCheckWaitCap = time.Second

// checkParkedBackups stamps the providers this attempt picked as in use, which unparks them, and
// polls each picked url whose reading predates skipped polls, so the lag check that follows judges
// it on where its node is now. It waits for those polls, together, up to parkCheckWaitCap.
//
// A write starts the polls and does not wait: where a node's head is does not decide whether it can
// take a transaction. A url whose poll did not answer in time is sent to: the lag check passes it
// over only on an answer that shows it behind (ReadingPredatesPark).
//
// The router's own requests, the health relay and one carrying INTERNAL_PROBE_HEADER_NAME, neither
// stamp nor poll: they would keep every backup they reach awake, as they would an idle chain.
func (rpcss *RPCSmartRouterServer) checkParkedBackups(ctx context.Context, sessions routersession.ConsumerSessionsMap, protocolMessage chainlib.ProtocolMessage, routerHealthCheck bool) {
	monitor := rpcss.endpointChainTrackerManager
	if !monitor.ParkingEnabled() || routerHealthCheck {
		return
	}
	if _, probe := protocolMessage.GetDirectiveHeaders()[common.INTERNAL_PROBE_HEADER_NAME]; probe {
		return
	}
	now := time.Now()
	type picked struct {
		provider string
		check    *endpointstate.ParkCheck
	}
	var checks []picked
	for provider, sessionInfo := range sessions {
		monitor.NoteProviderUse(provider, now)
		if check := monitor.CheckParked(sessionEndpointURL(sessionInfo), now); check != nil {
			checks = append(checks, picked{provider, check})
		}
	}
	if len(checks) == 0 {
		return
	}
	if chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS {
		for _, c := range checks {
			rpcss.recordParkedCheck(c.provider, metrics.ParkedCheckNotAwaited)
		}
		return
	}
	// The wait is on a provider's answer, so it is provider wait and not the router's own latency.
	defer beginProviderCall(ctx).end()
	for _, c := range checks {
		rpcss.recordParkedCheck(c.provider, awaitParkCheck(ctx, c.check))
	}
}

// awaitParkCheck waits for a check up to parkCheckWaitCap after it started and says how it ended.
func awaitParkCheck(ctx context.Context, check *endpointstate.ParkCheck) string {
	timer := time.NewTimer(time.Until(check.StartedAt.Add(parkCheckWaitCap)))
	defer timer.Stop()
	select {
	case <-check.Done():
		return check.Result()
	case <-timer.C:
	case <-ctx.Done():
	}
	return metrics.ParkedCheckTimeout
}

func (rpcss *RPCSmartRouterServer) recordParkedCheck(provider, result string) {
	if rpcss.listenEndpoint == nil {
		return
	}
	rpcss.smartRouterEndpointMetrics.RecordParkedCheck(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, provider, result)
}

// sessionEndpointURL is the url a session was taken on, "" when it has none.
func sessionEndpointURL(sessionInfo *routersession.SessionInfo) string {
	if sessionInfo == nil || sessionInfo.Session == nil {
		return ""
	}
	drsc, ok := sessionInfo.Session.Connection.(*routersession.DirectRPCSessionConnection)
	if !ok || drsc.Endpoint == nil {
		return ""
	}
	return drsc.Endpoint.NetworkAddress
}

// updateParking plans parking again on the rotation this probe cycle settled, and publishes which
// backups are parked. A provider that carries a live subscription is in use, though no relay goes to
// it.
func (rpcss *RPCSmartRouterServer) updateParking(endpoints []*routersession.EndpointWithDirectConnection, now time.Time) {
	monitor := rpcss.endpointChainTrackerManager
	if !monitor.ParkingEnabled() {
		return
	}
	subscribed := rpcss.subscribedURLs()
	candidates := make([]endpointstate.ParkCandidate, 0, len(endpoints))
	for _, ep := range endpoints {
		if ep == nil || ep.Endpoint == nil {
			continue
		}
		url := ep.Endpoint.NetworkAddress
		if _, live := subscribed[url]; live {
			monitor.NoteProviderUse(ep.ProviderAddress, now)
		}
		candidates = append(candidates, endpointstate.ParkCandidate{
			URL: url, Provider: ep.ProviderAddress, Backup: ep.Backup, Usable: ep.Endpoint.IsUsable(),
		})
	}
	monitor.UpdateParking(candidates, now)

	if rpcss.listenEndpoint == nil {
		return
	}
	// A provider reads parked when every tracked url it has is.
	parked := make(map[string]bool)
	for _, c := range candidates {
		if !c.Backup || monitor.IsUntrackedByDesign(c.URL) {
			continue
		}
		was, seen := parked[c.Provider]
		parked[c.Provider] = (was || !seen) && monitor.IsParked(c.URL, now)
	}
	rpcss.smartRouterEndpointMetrics.PublishParkedBackups(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, parked)
}

// subscribedURLs is every url a client subscription is live on, over WebSocket or gRPC.
func (rpcss *RPCSmartRouterServer) subscribedURLs() map[string]struct{} {
	urls := make(map[string]struct{})
	if dwsm, ok := rpcss.wsSubscriptionManager.(*DirectWSSubscriptionManager); ok && dwsm != nil {
		dwsm.lock.RLock()
		for _, sub := range dwsm.activeSubscriptions {
			if url := upstreamURLOf(sub); url != "" && len(sub.connectedClients) > 0 {
				urls[url] = struct{}{}
			}
		}
		dwsm.lock.RUnlock()
	}
	if dgm := rpcss.grpcSubscriptionManager; dgm != nil {
		dgm.lock.RLock()
		for _, sub := range dgm.activeSubscriptions {
			sub.lock.RLock()
			if sub.endpointURL != "" && len(sub.connectedClients) > 0 {
				urls[sub.endpointURL] = struct{}{}
			}
			sub.lock.RUnlock()
		}
		dgm.lock.RUnlock()
	}
	return urls
}

// notJudgedByProbe reports whether the probe leaves a tracked url out of its verdicts because its
// reading can be old while its node is fine: a WebSocket url polled slowly (MAG-6734), or a url whose
// reading predates polls that parking skipped.
func (rpcss *RPCSmartRouterServer) notJudgedByProbe(url string) bool {
	monitor := rpcss.endpointChainTrackerManager
	return monitor.IsSlowPolled(url) || monitor.ReadingPredatesPark(url)
}

// currentEndpointBlock is the url's own latest block, for a reply that carries none: 0, unknown, when
// the router has none or the one it has predates polls that parking skipped. That is asked first, so
// that a poll landing in between leaves a current block and never an old one taken for current.
func (rpcss *RPCSmartRouterServer) currentEndpointBlock(url string) int64 {
	if rpcss.endpointChainTrackerManager.ReadingPredatesPark(url) {
		return 0
	}
	obs, _ := rpcss.endpointChainTrackerManager.GetObservation(url)
	return obs.LatestBlock
}

// headStallObservation is GetObservation for the head-stall step. A url whose reading predates
// skipped polls loses the stamp of how long its block has stood still, and the step judges no url
// without one: its block stands still because nobody asked. Its highest block still counts, to release
// a url that was held.
func (rpcss *RPCSmartRouterServer) headStallObservation(url string) (endpointstate.EndpointObservation, bool) {
	obs, ok := rpcss.endpointChainTrackerManager.GetObservation(url)
	if rpcss.endpointChainTrackerManager.ReadingPredatesPark(url) {
		obs.HighestBlockSince = time.Time{}
	}
	return obs, ok
}
