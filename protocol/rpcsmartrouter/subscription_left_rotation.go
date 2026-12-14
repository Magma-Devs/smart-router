package rpcsmartrouter

import (
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
)

// MAG-5868: a client on a subscription whose url left rotation.
//
// MAG-5405 places a client arriving now by the selection rules, so it no longer joins a live
// subscription on a url the router took out of rotation (switched off after node errors, or
// head-stalled). The clients already on such a subscription stayed: nothing moves a live
// subscription, and a restore after a dropped connection reconnects its own url. They kept that
// node's feed, frozen heads or nothing, until they reconnected on their own. This file ends them.
//
// End, not move. The error rulebook leaves subscriptions out of v1 and keeps today's handling until
// a subscription chapter exists (Part I; Part III "Streams and subscriptions"), and its client
// contract gives the interim guidance for them: "after a drop, re-subscribe and backfill by block
// range". A move behind the client's back would hide the switch, and with it the blocks or log
// events repeated or missed across it, which are what the client is told to backfill; it would also
// replay a write subscription, and a write is never sent again. So the router ends the subscription
// the way it ends one it lost and could not restore (MAG-5022): a WebSocket client's connection
// closes with 1013 (try again later), a gRPC client's stream ends with UNAVAILABLE, and a write
// subscription's clients get the final frame naming its outcome unknown on connections that stay
// open (endWriteSubscription). The client subscribes again and selection places it on a url in
// rotation. A restore after a dropped connection is unchanged.
//
// When. Not at the first sight of the url out of rotation: a head-stalled url comes back as soon as
// it answers above the block it was stuck on, a switched-off one as soon as a probe sees it healthy,
// often within a probe cycle or two, and ending every client of a feed on such a blip costs each of
// them a reconnect and a backfill for nothing. The grace is the head-stall detector's own window,
// endpointstate.EndpointMonitor.StallGrace: 6 of the chain's block times, at least 30 s. That is how
// long the router already lets a url's head stand still before it calls the url stalled, and a url
// gets the same time to come back before its subscribers are told to leave. It runs from the first
// probe cycle that saw the url out of rotation with clients on it and is checked once per probe
// cycle, after the cycle has settled the rotation (RPCSmartRouterServer.runProbeCycle).
//
// Only while another url can take the subscription (leftRotationForAnother). With none, the url out
// of rotation is the last chance a subscribe is placed on again, and ending its clients would only
// put them back on it.

// subscriptionsOutOfRotationEnder is a subscription manager that ends the subscriptions whose url
// left rotation, which the probe cycle calls once per cycle (endSubscriptionsOutOfRotation).
type subscriptionsOutOfRotationEnder interface {
	EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int
}

var (
	_ subscriptionsOutOfRotationEnder = (*DirectWSSubscriptionManager)(nil)
	_ subscriptionsOutOfRotationEnder = (*DirectGRPCSubscriptionManager)(nil)
)

// endSubscriptionsOutOfRotation has this listener's subscription managers end the subscriptions
// whose url left rotation and stayed out for the head-stall grace. Called by the probe cycle once it
// has settled the rotation.
func (rpcss *RPCSmartRouterServer) endSubscriptionsOutOfRotation(now time.Time) {
	if rpcss.endpointChainTrackerManager == nil {
		return
	}
	grace := rpcss.endpointChainTrackerManager.StallGrace()
	if ender, ok := rpcss.wsSubscriptionManager.(subscriptionsOutOfRotationEnder); ok {
		ender.EndSubscriptionsOutOfRotation(now, grace)
	}
	if rpcss.grpcSubscriptionManager != nil {
		rpcss.grpcSubscriptionManager.EndSubscriptionsOutOfRotation(now, grace)
	}
}

// leftRotationForAnother reports whether url is out of rotation while a subscribe sent now would be
// placed on another url: one in rotation in either tier, not held off after a 429, not held off for
// subscriptions (heldOffForSubscriptions) and not refusing one (refusing). Unlike usableURLBefore,
// a url refusing a subscription because its pool is full does not count: a client sent there would
// be refused and fall back to its last chance, the url it just left. A url in neither tier ranks in
// rotation (the session manager holds no endpoint for it), so it is never left. Without a ranking
// (SetURLLendRank) every url is in rotation, and nothing is.
//
// Called off the manager's lock: refusing takes it.
func (se *subscriptionEndpoints) leftRotationForAnother(url string) bool {
	if se.urlInRotation(url) {
		return false
	}
	snapshot := se.endpointsSnapshot()
	registry := se.holdoffs()
	for _, tier := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		for _, ep := range tier {
			if ep.Url == url || !se.urlInRotation(ep.Url) || registry.HeldOff(ep.Url, ep.Url) {
				continue
			}
			if se.heldOffForSubscriptions != nil && se.heldOffForSubscriptions(ep.Url) {
				continue
			}
			if se.refusing != nil && se.refusing(ep.Url) {
				continue
			}
			return true
		}
	}
	return false
}

// urlsLeftRotation returns, of urls (each one a live subscription with clients is open on), the
// ones whose subscriptions are ended now: the url has been out of rotation with another url to take
// its subscriptions (leftRotationForAnother) since a probe cycle first saw it so, grace ago or
// more. It records when a url is first seen so, and forgets a url that is not so any more or is not
// in urls: the grace starts again the next time that url goes out.
//
// Called off the manager's lock: leftRotationForAnother reads refusing, which takes it.
func (se *subscriptionEndpoints) urlsLeftRotation(urls map[string]struct{}, now time.Time, grace time.Duration) map[string]struct{} {
	left := make(map[string]bool, len(urls))
	for url := range urls {
		left[url] = se.leftRotationForAnother(url)
	}

	se.leftRotationLock.Lock()
	defer se.leftRotationLock.Unlock()
	for url := range se.leftRotationSince {
		if !left[url] {
			delete(se.leftRotationSince, url)
		}
	}
	ended := make(map[string]struct{})
	for url, out := range left {
		if !out {
			continue
		}
		since, seen := se.leftRotationSince[url]
		if !seen {
			if se.leftRotationSince == nil {
				se.leftRotationSince = make(map[string]time.Time)
			}
			se.leftRotationSince[url] = now
			since = now
		}
		if now.Sub(since) >= grace {
			ended[url] = struct{}{}
		}
	}
	return ended
}

// EndSubscriptionsOutOfRotation ends every live subscription with clients whose url left rotation
// and stayed out for grace while another url could take it (urlsLeftRotation), and returns how many
// it ended. The probe cycle calls it once per cycle, with the head-stall grace.
//
// Each client's connection is marked with chainlib.ErrSubscriptionUpstreamLeftRotation, so the
// ingress closes it with 1013 and the client subscribes again, and the node is told to drop the
// subscription, as when the last client leaves. A write subscription is ended as when its upstream
// drops: its clients get the final frame naming its outcome unknown, on connections that stay open,
// and nothing is sent again (endWriteSubscription).
func (dwsm *DirectWSSubscriptionManager) EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int {
	type liveSubscription struct {
		hashedParams string
		sub          *directActiveSubscription
		url          string
	}
	urls := make(map[string]struct{})
	var live []liveSubscription
	dwsm.lock.RLock()
	for hashedParams, sub := range dwsm.activeSubscriptions {
		url := upstreamURLOf(sub)
		if url == "" || len(sub.connectedClients) == 0 {
			continue
		}
		urls[url] = struct{}{}
		live = append(live, liveSubscription{hashedParams: hashedParams, sub: sub, url: url})
	}
	dwsm.lock.RUnlock()

	ended := dwsm.urlsLeftRotation(urls, now, grace)
	count := 0
	for _, entry := range live {
		if _, end := ended[entry.url]; !end {
			continue
		}
		dwsm.lock.RLock()
		clients := len(entry.sub.connectedClients)
		dwsm.lock.RUnlock()
		utils.FormatInfo("DirectWS: ending a subscription whose url left rotation, for its clients to subscribe again",
			utils.LogAttr("chainID", dwsm.chainID),
			utils.LogAttr("hashedParams", utils.ToHexString(entry.hashedParams)),
			utils.LogAttr("endpoint", dwsm.endpointNames.logName(entry.url)),
			utils.LogAttr("connectedClients", clients),
			utils.LogAttr("write", entry.sub.isWrite),
			utils.LogAttr("grace", grace.String()),
		)
		if entry.sub.isWrite {
			dwsm.endWriteSubscription(entry.hashedParams, entry.sub, chainlib.ErrSubscriptionUpstreamLeftRotation, subscriptionEndLeftRotation)
		} else {
			dwsm.endSubscription(entry.hashedParams, entry.sub, chainlib.ErrSubscriptionUpstreamLeftRotation)
		}
		count++
	}
	return count
}

// EndSubscriptionsOutOfRotation is the gRPC manager's: every live stream with clients whose url left
// rotation and stayed out for grace while another url could take it (urlsLeftRotation) is ended, its
// clients' streams with UNAVAILABLE (errSubscriptionLeftRotation), as for a stream the router gave
// up, and it returns how many it ended. The probe cycle calls it once per cycle, with the head-stall
// grace.
func (dgm *DirectGRPCSubscriptionManager) EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int {
	urls := make(map[string]struct{})
	var live []*grpcActiveSubscription
	dgm.lock.RLock()
	for _, sub := range dgm.activeSubscriptions {
		sub.lock.RLock()
		clients := len(sub.connectedClients)
		sub.lock.RUnlock()
		if sub.endpointURL == "" || clients == 0 {
			continue
		}
		urls[sub.endpointURL] = struct{}{}
		live = append(live, sub)
	}
	dgm.lock.RUnlock()

	ended := dgm.urlsLeftRotation(urls, now, grace)
	count := 0
	for _, sub := range live {
		if _, end := ended[sub.endpointURL]; !end {
			continue
		}
		sub.lock.RLock()
		clients := len(sub.connectedClients)
		sub.lock.RUnlock()
		utils.FormatInfo("DirectGRPC: ending a stream whose url left rotation, for its clients to subscribe again",
			utils.LogAttr("chainID", dgm.chainID),
			utils.LogAttr("hashedParams", utils.ToHexString(sub.hashedParams)),
			utils.LogAttr("endpoint", dgm.endpointNames.logName(sub.endpointURL)),
			utils.LogAttr("connectedClients", clients),
			utils.LogAttr("grace", grace.String()),
		)
		sub.giveUp(errSubscriptionLeftRotation)
		sub.endsFor(subscriptionEndLeftRotation)
		dgm.cleanupSubscription(sub.hashedParams, sub)
		count++
	}
	return count
}
