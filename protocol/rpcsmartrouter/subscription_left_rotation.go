package rpcsmartrouter

import (
	"context"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/utils"
)

// MAG-5868: a client on a subscription whose url left rotation.
//
// MAG-5405 places a client arriving now by the selection rules, so it no longer joins a live
// subscription on a url the router took out of rotation: switched off after repeated failures, or
// held out by any state reason, head-stalled and verification-inconclusive alike (a WebSocket url,
// which takes no relay, stands as its provider's relay urls do; URLLendRank). The clients already
// on such a subscription stayed: nothing moves a live subscription, and a restore after a dropped
// connection reconnects its own url. They kept that node's feed, frozen heads or nothing, until
// they reconnected on their own. This file ends them.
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
// Never a live write. Ending is per subscription, but a WebSocket connection's close is per
// connection: a read's end closes its client's whole socket with 1013, and with it every other
// subscription the socket carries. A write subscription on that socket, on this url or a healthy
// one, would end with no final frame, and the client watching its transaction would never learn
// its outcome (MAG-5331). So a write is ended on its own, with its frame and the socket left open,
// and a read whose client connections carry a live write subscription, on any url, one ended this
// cycle included, is not ended: it is deferred, and ended at the first later cycle at which its
// connections carry none (EndSubscriptionsOutOfRotation). A deferral is not an end: nothing is
// counted, and the url's wait neither restarts nor doubles until a subscription on it is ended.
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
// Only while another url can take the subscription (leftRotationForAnother): one that may take a
// subscribe to its method, by the url's methods list (forMethod). With none, the url out of rotation
// is the last chance a subscribe is placed on again, and ending its clients would only put them back
// on it. A url's clock runs while another url can take any of its live subscriptions, and only those
// subscriptions are ended: one whose method no other url may take stays, and so does an XRP Ledger
// account subscription while every other url has no place for one, beside the last free connection
// it leaves to subscriptions to streams (connectionsLeftFree).

// subscriptionFeed is what a live subscription needs of the url it would be placed on now: its
// subscribe api's name, which a url's methods list is matched against (forMethod), its params key,
// which a url may be held off by for replacements (heldOffForReplacements), and whether it is an XRP
// Ledger account subscription, which a url has room for only with a place free beside its last
// (withXRPLAccountSubscription).
type subscriptionFeed struct {
	method      string
	params      string
	xrplAccount bool
}

// context is ctx marked as the subscribe of a subscription to feed, as refusing reads it.
func (feed subscriptionFeed) context(ctx context.Context) context.Context {
	if feed.xrplAccount {
		return withXRPLAccountSubscription(ctx)
	}
	return ctx
}

// leftRotationClock is one url's state in leftRotationURLs.
type leftRotationClock struct {
	// since is when the current wait began: the first probe cycle that saw the url out of rotation,
	// with clients on it and another url to place them on, or the cycle that last ended them. Zero
	// while the wait is not running: no live subscription with clients is on the url, or no other
	// url can take one.
	since time.Time
	// ends counts the waits at whose end the url's subscriptions were ended since it left rotation:
	// one per wait, however many subscriptions that wait's end took, and in however many cycles
	// (leftRotationEnded).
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

// leftRotationForAnother reports whether url is out of rotation while a subscribe to feed sent now
// would be placed on another url (anotherURLTakesASubscription).
//
// Called off the manager's lock: refusing takes it.
func (se *subscriptionEndpoints) leftRotationForAnother(url string, feed subscriptionFeed) bool {
	return !se.urlInRotation(url) && se.anotherURLTakesASubscription(url, feed)
}

// anotherURLTakesASubscription reports whether a url other than url would take a subscribe to feed
// sent now: one that may take a subscription to its method (forMethod; the empty method reads every url),
// in rotation in either tier, not held off after a 429, not held off for subscriptions
// (heldOffForSubscriptions), not held off for replacements after one failed there (the signal
// takesAReplacement reads, replacementHoldoff), and not refusing one (refusing; for an XRP Ledger
// account subscription, a url with no place free beside its last refuses it). Unlike
// usableURLBefore, a url refusing a subscription because its pool is full does not count, nor does
// one a replacement just failed on: a client sent there would be refused, or fail as the replacement
// did, and fall back to its last chance, the url it just left. A url in neither tier ranks in
// rotation (the session manager holds no endpoint for it), so it is never left. Without a ranking
// (SetURLLendRank) every url is in rotation, and nothing is.
//
// Held off for replacements is for this feed, whether alone or with others (heldOffForReplacements): a
// url whose node refused only another feed, or another method, may serve this one.
//
// Called off the manager's lock: refusing takes it.
func (se *subscriptionEndpoints) anotherURLTakesASubscription(url string, feed subscriptionFeed) bool {
	snapshot := se.endpointsSnapshot()
	if feed.method != "" {
		snapshot = snapshot.forMethod(feed.method, se.endpointNames.name, se.rankURLs(snapshot.byURL))
	}
	ctx := feed.context(context.Background())
	registry := se.holdoffs()
	for _, tier := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		for _, ep := range tier {
			if ep.Url == url || !se.urlInRotation(ep.Url) || registry.HeldOff(ep.Url, ep.Url) ||
				se.heldOffForReplacements(ep.Url, feed) {
				continue
			}
			if se.heldOffForSubscriptions != nil && se.heldOffForSubscriptions(ep.Url) {
				continue
			}
			if se.refusing != nil && se.refusing(ctx, ep.Url) {
				continue
			}
			return true
		}
	}
	return false
}

// leftRotationState is where a url stands for leftRotationURLs, read off the clock's lock.
type leftRotationState struct {
	inRotation bool
	// another: out of rotation, and another url would take a subscribe sent now to each of these
	// feeds, of the url's live subscriptions.
	another map[subscriptionFeed]struct{}
}

// leftRotationStanding is where one url stands at a probe cycle (leftRotationURLs).
type leftRotationStanding struct {
	// eligible: out of rotation, with a live subscription with clients on it and another url to
	// place them on (leftRotationForAnother): its clock runs.
	eligible bool
	// due: eligible, and its wait has passed: its subscriptions another url can take are ended now.
	due bool
	// feeds: the feeds of its live subscriptions another url can take. Only those are ended.
	feeds map[subscriptionFeed]struct{}
}

// takes reports whether another url can take a subscription to feed off the url.
func (standing leftRotationStanding) takes(feed subscriptionFeed) bool {
	_, another := standing.feeds[feed]
	return another
}

// leftRotationEnded counts an end of url's subscriptions at now, once per wait: the first
// subscription ended once the wait has passed restarts the wait, doubled (leftRotationWait). Another
// one ended in the same cycle, or one a deferral held past it (EndSubscriptionsOutOfRotation), counts
// nothing more.
func (se *subscriptionEndpoints) leftRotationEnded(url string, now time.Time, grace time.Duration) {
	se.leftRotationLock.Lock()
	defer se.leftRotationLock.Unlock()
	clock, seen := se.leftRotation[url]
	if !seen || clock.since.IsZero() || now.Sub(clock.since) < leftRotationWait(grace, clock.ends) {
		return
	}
	clock.since = now
	clock.ends++
	se.leftRotation[url] = clock
}

// leftRotationURLs returns where each url of urls (each one a live subscription with clients is open
// on, with the feeds of those subscriptions) stands: due once it has been out of rotation with
// another url to take one of its subscriptions (leftRotationForAnother, per feed) for its wait (leftRotationWait: the grace, doubled per earlier end),
// counted from the probe cycle that first saw it so or last ended its subscriptions
// (leftRotationEnded). Being due counts nothing: the wait restarts only when a subscription is ended.
//
// The clock pauses, keeping its count of ends, while the url has no live subscription with clients
// or no other url can take one, and runs again from the cycle that sees it so once more. It is
// forgotten once the url is seen back in rotation, live subscriptions on it or not: the next time it
// goes out, the wait is the grace again.
//
// Called off the manager's lock: leftRotationForAnother reads refusing, which takes it.
func (se *subscriptionEndpoints) leftRotationURLs(urls map[string]map[subscriptionFeed]struct{}, now time.Time, grace time.Duration) map[string]leftRotationStanding {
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
	for url, feeds := range urls {
		state := leftRotationState{inRotation: se.urlInRotation(url)}
		if !state.inRotation {
			for feed := range feeds {
				if se.anotherURLTakesASubscription(url, feed) {
					if state.another == nil {
						state.another = make(map[subscriptionFeed]struct{})
					}
					state.another[feed] = struct{}{}
				}
			}
		}
		states[url] = state
	}
	for _, url := range tracked {
		states[url] = leftRotationState{inRotation: se.urlInRotation(url)}
	}

	se.leftRotationLock.Lock()
	defer se.leftRotationLock.Unlock()
	standings := make(map[string]leftRotationStanding)
	for url, state := range states {
		clock, seen := se.leftRotation[url]
		_, live := urls[url]
		switch {
		case state.inRotation:
			delete(se.leftRotation, url)
			continue
		case !live || len(state.another) == 0:
			if seen {
				clock.since = time.Time{}
				se.leftRotation[url] = clock
			}
			continue
		}
		if clock.since.IsZero() {
			clock.since = now
		}
		if se.leftRotation == nil {
			se.leftRotation = make(map[string]leftRotationClock)
		}
		se.leftRotation[url] = clock
		standings[url] = leftRotationStanding{
			eligible: true,
			due:      now.Sub(clock.since) >= leftRotationWait(grace, clock.ends),
			feeds:    state.another,
		}
	}
	return standings
}

// EndSubscriptionsOutOfRotation ends every live subscription with clients whose url left rotation
// and stayed out for its wait while another url could take it (leftRotationURLs), and returns how
// many it ended. The probe cycle calls it once per cycle, with the head-stall grace.
//
// A write subscription is ended as when its upstream drops: its clients get the final frame naming
// its outcome unknown, the socket stays open, and nothing is sent again (endWriteSubscription). A
// read subscription's clients have their connection marked with
// chainlib.ErrSubscriptionUpstreamLeftRotation, so the ingress closes it with 1013 and the client
// subscribes again, and the node is told to drop the subscription, as when the last client leaves.
//
// That close takes every subscription of the connection with it, so a read whose client connections
// carry a live write subscription, on any url, one this cycle ended included, is deferred
// (holdsALiveWrite): left as it is, and ended at the first later cycle at which they carry none,
// whatever the url's wait says by then (leftRotationOwed). A deferral counts nothing and leaves the
// url's wait as it was (leftRotationEnded counts the end that follows it).
func (dwsm *DirectWSSubscriptionManager) EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int {
	urls := make(map[string]map[subscriptionFeed]struct{})
	var live []leftRotationSubscription
	// Every connection a live write subscription is on as the cycle starts, on any url: the ones
	// this cycle ends are among them, and their reads wait for a later cycle.
	writeConnections := make(map[string]struct{})
	dwsm.lock.RLock()
	for hashedParams, sub := range dwsm.activeSubscriptions {
		url := upstreamURLOf(sub)
		if url == "" || len(sub.connectedClients) == 0 {
			continue
		}
		if urls[url] == nil {
			urls[url] = make(map[subscriptionFeed]struct{})
		}
		// Without its params key: this manager holds a url off for replacements of every feed or none
		// (replacementFailed), so one answer serves every feed of a method.
		feed := subscriptionFeed{method: sub.subscribeMethod, xrplAccount: dwsm.rippledConvention() && sub.streams == nil}
		urls[url][feed] = struct{}{}
		live = append(live, leftRotationSubscription{hashedParams: hashedParams, sub: sub, url: url, feed: feed, isWrite: sub.isWrite})
		if sub.isWrite {
			for clientKey := range sub.connectedClients {
				writeConnections[clientKey] = struct{}{}
			}
		}
	}
	dwsm.lock.RUnlock()

	standings := dwsm.leftRotationURLs(urls, now, grace)
	owed := dwsm.takeLeftRotationOwed()
	stillOwed := make(map[*directActiveSubscription]struct{})
	count := 0
	// Writes first: each one ends with its frame, on a socket nothing closes.
	for _, entry := range live {
		if entry.isWrite && standings[entry.url].due && standings[entry.url].takes(entry.feed) && dwsm.endLeftRotation(entry, now, grace) {
			count++
		}
	}
	for _, entry := range live {
		if entry.isWrite {
			continue
		}
		standing := standings[entry.url]
		_, deferred := owed[entry.sub]
		if !standing.takes(entry.feed) || (!standing.due && !deferred) {
			// Not due, and not deferred from an earlier cycle; or its url is back in rotation, or
			// has no url left to send its clients to, and a deferral is forgotten with it.
			continue
		}
		if dwsm.holdsALiveWrite(entry.sub, writeConnections) {
			if !deferred {
				utils.FormatDebug("DirectWS: left a subscription whose url left rotation, its client connection holds a live write",
					utils.LogAttr("chainID", dwsm.chainID),
					utils.LogAttr("hashedParams", utils.ToHexString(entry.hashedParams)),
					utils.LogAttr("endpoint", dwsm.endpointNames.logName(entry.url)),
				)
			}
			stillOwed[entry.sub] = struct{}{}
			continue
		}
		if dwsm.endLeftRotation(entry, now, grace) {
			count++
		}
	}
	dwsm.setLeftRotationOwed(stillOwed)
	return count
}

// leftRotationSubscription is one live subscription with clients EndSubscriptionsOutOfRotation reads.
type leftRotationSubscription struct {
	hashedParams string
	sub          *directActiveSubscription
	url          string
	// feed is what the subscription needs of the url it would be placed on now: the subscribe api's
	// name, which a url's methods list is matched against, and whether it is an XRP Ledger account
	// subscription.
	feed    subscriptionFeed
	isWrite bool
}

// holdsALiveWrite reports whether a client connection of sub carries a write subscription: one live
// now, or one in writeConnections, the connections a write was live on as the cycle started.
func (dwsm *DirectWSSubscriptionManager) holdsALiveWrite(sub *directActiveSubscription, writeConnections map[string]struct{}) bool {
	dwsm.lock.RLock()
	defer dwsm.lock.RUnlock()
	for clientKey := range sub.connectedClients {
		if _, write := writeConnections[clientKey]; write {
			return true
		}
	}
	for _, other := range dwsm.activeSubscriptions {
		if !other.isWrite {
			continue
		}
		for clientKey := range sub.connectedClients {
			if _, on := other.connectedClients[clientKey]; on {
				return true
			}
		}
	}
	return false
}

// takeLeftRotationOwed returns the reads deferred at the last cycle, and forgets them: the cycle
// gives back the ones still deferred (setLeftRotationOwed).
func (dwsm *DirectWSSubscriptionManager) takeLeftRotationOwed() map[*directActiveSubscription]struct{} {
	dwsm.leftRotationOwedLock.Lock()
	defer dwsm.leftRotationOwedLock.Unlock()
	owed := dwsm.leftRotationOwed
	dwsm.leftRotationOwed = nil
	return owed
}

// setLeftRotationOwed records the reads this cycle deferred.
func (dwsm *DirectWSSubscriptionManager) setLeftRotationOwed(owed map[*directActiveSubscription]struct{}) {
	dwsm.leftRotationOwedLock.Lock()
	defer dwsm.leftRotationOwedLock.Unlock()
	dwsm.leftRotationOwed = owed
}

// endLeftRotation ends one subscription whose url left rotation, writes it, and counts the end
// against its url's wait (leftRotationEnded). It reports whether it ended it: false when another path
// had torn it down meanwhile, and told its clients its own reason.
func (dwsm *DirectWSSubscriptionManager) endLeftRotation(entry leftRotationSubscription, now time.Time, grace time.Duration) bool {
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
		return false
	}
	dwsm.leftRotationEnded(entry.url, now, grace)
	utils.FormatInfo("DirectWS: ended a subscription whose url left rotation, for its clients to subscribe again",
		utils.LogAttr("chainID", dwsm.chainID),
		utils.LogAttr("hashedParams", utils.ToHexString(entry.hashedParams)),
		utils.LogAttr("endpoint", dwsm.endpointNames.logName(entry.url)),
		utils.LogAttr("connectedClients", clients),
		utils.LogAttr("write", entry.isWrite),
		utils.LogAttr("grace", grace.String()),
	)
	return true
}

// EndSubscriptionsOutOfRotation is the gRPC manager's: every live stream with clients whose url left
// rotation and stayed out for its wait while another url could take it (leftRotationURLs) is ended,
// its clients' streams with UNAVAILABLE (errSubscriptionLeftRotation), as for a stream the router
// gave up, and it returns how many it ended. The probe cycle calls it once per cycle, with the
// head-stall grace. A stream another path tears down meanwhile, or records its own end for first, is
// that path's end: its clients get its reasons, and it is not counted here (endSubscriptionFor), nor
// against its url's wait: as on the WebSocket path, the wait restarts only once a stream is ended
// (leftRotationEnded).
func (dgm *DirectGRPCSubscriptionManager) EndSubscriptionsOutOfRotation(now time.Time, grace time.Duration) int {
	urls := make(map[string]map[subscriptionFeed]struct{})
	var live []*grpcActiveSubscription
	dgm.lock.RLock()
	for _, sub := range dgm.activeSubscriptions {
		sub.lock.RLock()
		clients := len(sub.connectedClients)
		sub.lock.RUnlock()
		if sub.endpointURL == "" || clients == 0 {
			continue
		}
		if urls[sub.endpointURL] == nil {
			urls[sub.endpointURL] = make(map[subscriptionFeed]struct{})
		}
		urls[sub.endpointURL][sub.feed()] = struct{}{}
		live = append(live, sub)
	}
	dgm.lock.RUnlock()

	standings := dgm.leftRotationURLs(urls, now, grace)
	count := 0
	for _, sub := range live {
		if standing := standings[sub.endpointURL]; !standing.due || !standing.takes(sub.feed()) {
			continue
		}
		sub.lock.RLock()
		clients := len(sub.connectedClients)
		sub.lock.RUnlock()
		if !dgm.endSubscriptionFor(sub.hashedParams, sub, errSubscriptionLeftRotation, subscriptionEndLeftRotation) {
			continue // another path's end, which told its clients its own reason
		}
		dgm.leftRotationEnded(sub.endpointURL, now, grace)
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
