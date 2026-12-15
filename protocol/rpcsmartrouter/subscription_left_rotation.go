package rpcsmartrouter

import (
	"slices"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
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
// subscription's clients get the final frame naming its outcome unknown (endWriteSubscription),
// because the router stopped watching it (errUnclearWriteWatchStopped). The client subscribes again
// and selection places it on a url in rotation. A restore after a dropped connection is unchanged.
//
// Ending is per subscription, and a WebSocket connection's close is per connection: a connection
// holding a write and a read subscription on the url is closed with 1013 by the read's end. The
// writes are ended first, so each one's final frame is queued before that close, but the two go out
// through different goroutines and the client may see the close instead.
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
// Once ended, a url still out of rotation waits twice as long before its subscriptions are ended
// again, up to 30 min (leftRotationWait), the backoff the router probes a url on (holdoff.MaxHoldoff;
// the error rulebook's R-I). Clients ended off a url come back to it when the url in rotation cannot
// open their subscription after all (a node refusing the connection or the subscribe), and selection
// falls back to the url they left. Without the backoff they would be ended again at the next probe
// cycle, every 5 s, for as long as that lasted. The wait goes back to the grace once the url is seen
// in rotation again.
//
// Only while another url can take the subscription (leftRotationForAnother). With none, the url out
// of rotation is the last chance a subscribe is placed on again, and ending its clients would only
// put them back on it.

// leftRotationClock is one url's state in urlsLeftRotation.
type leftRotationClock struct {
	// since is when the current wait began: the first probe cycle that saw the url out of rotation,
	// with clients on it and another url to place them on, or the cycle that last ended them. Zero
	// while the wait is not running: no live subscription with clients is on the url, or no other
	// url can take one.
	since time.Time
	// ends counts the times the url's subscriptions were ended since it left rotation.
	ends int
}

// leftRotationWait is how long a url out of rotation waits before its subscriptions are ended, once
// they have been ended ends times since it left rotation: the grace, doubled per end, up to
// holdoff.MaxHoldoff (30 min), the probe backoff's ceiling. A grace already longer than that (a
// chain whose 6 block times exceed 30 min) is never shortened.
func leftRotationWait(grace time.Duration, ends int) time.Duration {
	ceiling := max(grace, holdoff.MaxHoldoff)
	wait := grace
	for range ends {
		if wait >= ceiling/2 {
			return ceiling
		}
		wait *= 2
	}
	return min(wait, ceiling)
}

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
// placed on another url (anotherURLTakesASubscription).
//
// Called off the manager's lock: refusing takes it.
func (se *subscriptionEndpoints) leftRotationForAnother(url string) bool {
	return !se.urlInRotation(url) && se.anotherURLTakesASubscription(url)
}

// anotherURLTakesASubscription reports whether a url other than url would take a subscribe sent now:
// one in rotation in either tier, not held off after a 429, not held off for subscriptions
// (heldOffForSubscriptions), not held off for replacements after one failed there (the signal
// takesAReplacement reads, replacementHoldoff), and not refusing one (refusing). Unlike
// usableURLBefore, a url refusing a subscription because its pool is full does not count, nor does
// one a replacement just failed on: a client sent there would be refused, or fail as the replacement
// did, and fall back to its last chance, the url it just left. A url in neither tier ranks in
// rotation (the session manager holds no endpoint for it), so it is never left. Without a ranking
// (SetURLLendRank) every url is in rotation, and nothing is.
//
// Called off the manager's lock: refusing takes it.
func (se *subscriptionEndpoints) anotherURLTakesASubscription(url string) bool {
	snapshot := se.endpointsSnapshot()
	registry := se.holdoffs()
	replacements := se.replacementHoldoffs()
	for _, tier := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		for _, ep := range tier {
			if ep.Url == url || !se.urlInRotation(ep.Url) || registry.HeldOff(ep.Url, ep.Url) ||
				replacements.HeldOff(ep.Url, ep.Url) {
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

// leftRotationState is where a url stands for urlsLeftRotation, read off the clock's lock.
type leftRotationState struct {
	inRotation bool
	// another: out of rotation, and another url would take a subscribe sent now.
	another bool
}

// urlsLeftRotation returns, of urls (each one a live subscription with clients is open on), the
// ones whose subscriptions are ended now: the url has been out of rotation with another url to take
// its subscriptions (leftRotationForAnother) for its wait (leftRotationWait: the grace, doubled per
// earlier end), counted from the probe cycle that first saw it so or last ended it.
//
// The clock pauses, keeping its count of ends, while the url has no live subscription with clients
// or no other url can take one, and runs again from the cycle that sees it so once more. It is
// forgotten once the url is seen back in rotation, live subscriptions on it or not: the next time it
// goes out, the wait is the grace again.
//
// Called off the manager's lock: leftRotationForAnother reads refusing, which takes it.
func (se *subscriptionEndpoints) urlsLeftRotation(urls map[string]struct{}, now time.Time, grace time.Duration) map[string]struct{} {
	se.leftRotationLock.Lock()
	tracked := make([]string, 0, len(se.leftRotation))
	for url := range se.leftRotation {
		if _, live := urls[url]; !live {
			tracked = append(tracked, url)
		}
	}
	se.leftRotationLock.Unlock()

	// Asked off the clock's lock, which is a leaf: the ranking and refusing take others.
	states := make(map[string]leftRotationState, len(urls)+len(tracked))
	for url := range urls {
		inRotation := se.urlInRotation(url)
		states[url] = leftRotationState{inRotation: inRotation, another: !inRotation && se.anotherURLTakesASubscription(url)}
	}
	for _, url := range tracked {
		states[url] = leftRotationState{inRotation: se.urlInRotation(url)}
	}

	se.leftRotationLock.Lock()
	defer se.leftRotationLock.Unlock()
	ended := make(map[string]struct{})
	for url, state := range states {
		clock, seen := se.leftRotation[url]
		_, live := urls[url]
		switch {
		case state.inRotation:
			delete(se.leftRotation, url)
			continue
		case !live || !state.another:
			if seen {
				clock.since = time.Time{}
				se.leftRotation[url] = clock
			}
			continue
		}
		if clock.since.IsZero() {
			clock.since = now
		}
		if now.Sub(clock.since) >= leftRotationWait(grace, clock.ends) {
			ended[url] = struct{}{}
			clock.since = now
			clock.ends++
		}
		if se.leftRotation == nil {
			se.leftRotation = make(map[string]leftRotationClock)
		}
		se.leftRotation[url] = clock
	}
	return ended
}

// EndSubscriptionsOutOfRotation ends every live subscription with clients whose url left rotation
// and stayed out for its wait while another url could take it (urlsLeftRotation), and returns how
// many it ended. The probe cycle calls it once per cycle, with the head-stall grace.
//
// Each client's connection is marked with chainlib.ErrSubscriptionUpstreamLeftRotation, so the
// ingress closes it with 1013 and the client subscribes again, and the node is told to drop the
// subscription, as when the last client leaves. A write subscription is ended as when its upstream
// drops: its clients get the final frame naming its outcome unknown, and nothing is sent again
// (endWriteSubscription). The writes are ended first, so a connection that also holds a read
// subscription on the url has the write's frame queued before the read's end closes it.
func (dwsm *DirectWSSubscriptionManager) EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int {
	type liveSubscription struct {
		hashedParams string
		sub          *directActiveSubscription
		url          string
		isWrite      bool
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
		live = append(live, liveSubscription{hashedParams: hashedParams, sub: sub, url: url, isWrite: sub.isWrite})
	}
	dwsm.lock.RUnlock()

	ended := dwsm.urlsLeftRotation(urls, now, grace)
	// Writes first (MAG-5868): their final frame is queued before a read on the same connection
	// closes it.
	slices.SortStableFunc(live, func(a, b liveSubscription) int {
		switch {
		case a.isWrite == b.isWrite:
			return 0
		case a.isWrite:
			return -1
		default:
			return 1
		}
	})
	count := 0
	for _, entry := range live {
		if _, end := ended[entry.url]; !end {
			continue
		}
		dwsm.lock.RLock()
		clients := len(entry.sub.connectedClients)
		dwsm.lock.RUnlock()
		var endedNow bool
		if entry.isWrite {
			endedNow = dwsm.endWriteSubscription(entry.hashedParams, entry.sub, chainlib.ErrSubscriptionUpstreamLeftRotation, subscriptionEndLeftRotation)
		} else {
			endedNow = dwsm.endSubscription(entry.hashedParams, entry.sub, chainlib.ErrSubscriptionUpstreamLeftRotation)
		}
		if !endedNow {
			continue // torn down meanwhile by another path, which told its clients its own reason
		}
		utils.FormatInfo("DirectWS: ended a subscription whose url left rotation, for its clients to subscribe again",
			utils.LogAttr("chainID", dwsm.chainID),
			utils.LogAttr("hashedParams", utils.ToHexString(entry.hashedParams)),
			utils.LogAttr("endpoint", dwsm.endpointNames.logName(entry.url)),
			utils.LogAttr("connectedClients", clients),
			utils.LogAttr("write", entry.isWrite),
			utils.LogAttr("grace", grace.String()),
		)
		count++
	}
	return count
}

// EndSubscriptionsOutOfRotation is the gRPC manager's: every live stream with clients whose url left
// rotation and stayed out for its wait while another url could take it (urlsLeftRotation) is ended,
// its clients' streams with UNAVAILABLE (errSubscriptionLeftRotation), as for a stream the router
// gave up, and it returns how many it ended. The probe cycle calls it once per cycle, with the
// head-stall grace.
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
		if sub.cleanedUp.Load() {
			continue // torn down meanwhile by another path, which told its clients its own reason
		}
		sub.lock.RLock()
		clients := len(sub.connectedClients)
		sub.lock.RUnlock()
		sub.giveUp(errSubscriptionLeftRotation)
		sub.endsFor(subscriptionEndLeftRotation)
		if !dgm.cleanupSubscription(sub.hashedParams, sub) {
			continue
		}
		utils.FormatInfo("DirectGRPC: ended a stream whose url left rotation, for its clients to subscribe again",
			utils.LogAttr("chainID", dgm.chainID),
			utils.LogAttr("hashedParams", utils.ToHexString(sub.hashedParams)),
			utils.LogAttr("endpoint", dgm.endpointNames.logName(sub.endpointURL)),
			utils.LogAttr("connectedClients", clients),
			utils.LogAttr("grace", grace.String()),
		)
		count++
	}
	return count
}
