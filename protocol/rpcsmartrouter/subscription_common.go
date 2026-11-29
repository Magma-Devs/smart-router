package rpcsmartrouter

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"golang.org/x/time/rate"
)

// The WebSocket and gRPC subscription managers are one design with two transports. What
// does not depend on the transport lives here, once: the limits and the per-client rate
// limiter they configure, the client key, and the endpoint tiers a new subscription is
// placed on.

// SubscriptionLimits are the limits both subscription managers enforce, embedded in
// WebsocketConfig and GRPCStreamingConfig.
type SubscriptionLimits struct {
	MaxSubscriptionsPerClient int    // Max subscriptions per client connection (default: 25)
	PerClientLimitEnforcement string // "warn" or "reject" (default: "warn")
	MaxTotalSubscriptions     int    // Global subscription warning/limit threshold
	TotalLimitEnforcement     string // "warn" or "reject" (default: "warn")

	SubscriptionsPerMinutePerClient int // Max subscription creates per minute per client
	UnsubscribesPerMinutePerClient  int // Max unsubscribe requests per minute per client

	CleanupInterval time.Duration // Interval for stale subscription cleanup (default: 1 minute)
}

// EnforcementMode represents how limit violations are handled
type EnforcementMode string

const (
	EnforcementModeWarn   EnforcementMode = "warn"
	EnforcementModeReject EnforcementMode = "reject"
)

// ShouldRejectOnClientLimit returns true if per-client limit enforcement is "reject"
func (limits *SubscriptionLimits) ShouldRejectOnClientLimit() bool {
	return limits.PerClientLimitEnforcement == string(EnforcementModeReject)
}

// ShouldRejectOnTotalLimit returns true if total limit enforcement is "reject"
func (limits *SubscriptionLimits) ShouldRejectOnTotalLimit() bool {
	return limits.TotalLimitEnforcement == string(EnforcementModeReject)
}

// ClientRateLimiter manages per-client rate limiting for subscribe and unsubscribe requests.
//
// Every method is safe for concurrent use. It has to be: each client connection or stream
// calls AllowSubscribe from its own goroutine while teardown calls CleanupClient from
// another, and an unsynchronised Go map read and written at once is `fatal error:
// concurrent map read and map write`, which takes the router down.
type ClientRateLimiter struct {
	// Guards the two limiter maps. rate.Limiter is itself goroutine-safe, so this only
	// covers lookup-and-insert; it is a leaf lock and takes no other lock underneath.
	mu sync.Mutex

	subscribeLimiters   map[string]*clientLimiter
	unsubscribeLimiters map[string]*clientLimiter

	subscribeRate    rate.Limit // subscriptions per second
	unsubscribeRate  rate.Limit // unsubscribes per second
	subscribeBurst   int        // max burst for subscriptions
	unsubscribeBurst int        // max burst for unsubscribes

	// idleTTL is how long an untouched limiter is kept. It is the time a limiter needs
	// to refill a full burst, so an entry older than that decides exactly as a fresh one
	// would and can be dropped without changing any outcome (MAG-3722).
	idleTTL time.Duration
}

// clientLimiter pairs a limiter with the last time it was consulted, so SweepIdle can
// tell an abandoned entry from a live one.
type clientLimiter struct {
	limiter  *rate.Limiter
	lastSeen time.Time
}

// refillDuration is how long a limiter with the given rate takes to refill burst tokens.
func refillDuration(limit rate.Limit, burst int) time.Duration {
	if limit <= 0 || burst <= 0 {
		return time.Minute
	}
	return time.Duration(float64(burst) / float64(limit) * float64(time.Second))
}

// newClientRateLimiter builds a limiter allowing the configured requests per minute, with
// a burst of a full minute's worth.
func newClientRateLimiter(limits SubscriptionLimits) *ClientRateLimiter {
	// Convert per-minute limits to per-second rate
	subscribeRate := rate.Limit(float64(limits.SubscriptionsPerMinutePerClient) / 60.0)
	unsubscribeRate := rate.Limit(float64(limits.UnsubscribesPerMinutePerClient) / 60.0)

	// Both limiters set the burst to the per-minute allowance and the rate to that
	// allowance per second, so burst/rate is one minute for every configuration and
	// this always evaluates to a minute today. The derivation stays so a future
	// burst/rate split cannot silently shorten the sweep.
	idleTTL := max(
		refillDuration(subscribeRate, limits.SubscriptionsPerMinutePerClient),
		refillDuration(unsubscribeRate, limits.UnsubscribesPerMinutePerClient),
		time.Minute,
	)

	return &ClientRateLimiter{
		subscribeLimiters:   make(map[string]*clientLimiter),
		unsubscribeLimiters: make(map[string]*clientLimiter),
		subscribeRate:       subscribeRate,
		unsubscribeRate:     unsubscribeRate,
		subscribeBurst:      limits.SubscriptionsPerMinutePerClient, // Allow burst up to full minute's worth
		unsubscribeBurst:    limits.UnsubscribesPerMinutePerClient,
		idleTTL:             idleTTL,
	}
}

// AllowSubscribe checks if the client is allowed to create a subscription
func (crl *ClientRateLimiter) AllowSubscribe(clientKey string) bool {
	return crl.allow(crl.subscribeLimiters, crl.subscribeRate, crl.subscribeBurst, clientKey)
}

// AllowUnsubscribe checks if the client is allowed to unsubscribe
func (crl *ClientRateLimiter) AllowUnsubscribe(clientKey string) bool {
	return crl.allow(crl.unsubscribeLimiters, crl.unsubscribeRate, crl.unsubscribeBurst, clientKey)
}

func (crl *ClientRateLimiter) allow(limiters map[string]*clientLimiter, limit rate.Limit, burst int, clientKey string) bool {
	crl.mu.Lock()
	entry, exists := limiters[clientKey]
	if !exists {
		entry = &clientLimiter{limiter: rate.NewLimiter(limit, burst)}
		limiters[clientKey] = entry
	}
	entry.lastSeen = time.Now()
	crl.mu.Unlock()

	// Allow outside the lock: rate.Limiter has its own, and holding both would serialise
	// every client's admission behind one mutex for no gain.
	return entry.limiter.Allow()
}

// CleanupClient removes rate limiters for a disconnected client
func (crl *ClientRateLimiter) CleanupClient(clientKey string) {
	crl.mu.Lock()
	defer crl.mu.Unlock()
	delete(crl.subscribeLimiters, clientKey)
	delete(crl.unsubscribeLimiters, clientKey)
}

// SweepIdle drops every limiter not consulted since now minus idleTTL and reports how
// many went. It is the backstop for clients that never reached a disconnect hook.
func (crl *ClientRateLimiter) SweepIdle(now time.Time) int {
	crl.mu.Lock()
	defer crl.mu.Unlock()
	removed := 0
	for _, limiters := range []map[string]*clientLimiter{crl.subscribeLimiters, crl.unsubscribeLimiters} {
		for clientKey, entry := range limiters {
			if now.Sub(entry.lastSeen) >= crl.idleTTL {
				delete(limiters, clientKey)
				removed++
			}
		}
	}
	return removed
}

// ClientCount reports how many clients currently hold a limiter of either kind.
func (crl *ClientRateLimiter) ClientCount() int {
	crl.mu.Lock()
	defer crl.mu.Unlock()
	return len(crl.subscribeLimiters) + len(crl.unsubscribeLimiters)
}

// subscriptionClientKey is the key a client connection is tracked under: its dApp, its
// address and the connection's unique id.
func subscriptionClientKey(dappID, consumerIp, connectionUniqueId string) string {
	return dappID + ":" + consumerIp + ":" + connectionUniqueId
}

// subscriptionEndpoints holds the two endpoint tiers a manager places new subscriptions on,
// and picks one. Selection priority:
//  1. Sticky session (any tier — endpointsByURL spans both), unless a better-ranked url is left
//  2. Primary tier, urls in rotation (optimizer or first-available)
//  3. Backup tier, urls in rotation (optimizer or first-available) — only when primary is exhausted
//  4. Last chance: the primary tier's urls out of rotation, then the backup tier's, each by rank
//
// This mirrors the HTTP backup model (ConsumerSessionManager.getSessionWithProviderOrError).
// Sticky entries are written by the managers once the upstream answered, not here, so a
// primary that fails to connect does not pin the client and block the cascade.
type subscriptionEndpoints struct {
	logPrefix string // "DirectWS" or "DirectGRPC"
	// exhausted is the error selectEndpoint returns when neither tier has an endpoint to give.
	exhausted string

	optimizer   WebSocketEndpointOptimizer // can be nil: first-available selection
	stickyStore *routersession.StickySessionStore

	// rateLimitHoldoff is the hold-off registry selection reads and a subscribe's rate limit
	// is recorded into. Nil reads relayHoldoff() at the time of the call; see holdoffs.
	rateLimitHoldoff *holdoff.Registry

	// lendRank ranks a url for selection (SetURLLendRank). Unset ranks every url in rotation.
	lendRank atomic.Pointer[func(url string) int]

	// The tiers are mutable: SetEndpoints swaps them (copy-on-write) whenever the live
	// pairing changes, so a provider that was down at boot joins the tier once it recovers.
	// Guarded by tiersLock — read them via endpointsSnapshot, never directly, or selection
	// races the swap. tiersLock is a leaf lock: nothing else is taken while it is held.
	tiersLock      sync.RWMutex
	primary        []*common.NodeUrl          // Primary tier — selected first
	backup         []*common.NodeUrl          // Backup tier — used only when primary exhausted
	endpointsByURL map[string]*common.NodeUrl // Lookup by URL across both tiers (sticky-session uniformity)
}

func newSubscriptionEndpoints(logPrefix, exhausted string, primary, backup []*common.NodeUrl, optimizer WebSocketEndpointOptimizer) subscriptionEndpoints {
	return subscriptionEndpoints{
		logPrefix:      logPrefix,
		exhausted:      exhausted,
		optimizer:      optimizer,
		stickyStore:    routersession.NewStickySessionStore(),
		primary:        primary,
		backup:         backup,
		endpointsByURL: indexEndpoints(primary, backup),
	}
}

// indexEndpoints builds the URL lookup across both tiers, so sticky-session lookups by URL
// work uniformly regardless of which tier the endpoint came from.
func indexEndpoints(primary, backup []*common.NodeUrl) map[string]*common.NodeUrl {
	byURL := make(map[string]*common.NodeUrl, len(primary)+len(backup))
	for _, ep := range primary {
		byURL[ep.Url] = ep
	}
	for _, ep := range backup {
		byURL[ep.Url] = ep
	}
	return byURL
}

// holdoffs is the hold-off registry this manager reads and records into.
func (se *subscriptionEndpoints) holdoffs() *holdoff.Registry {
	if se.rateLimitHoldoff != nil {
		return se.rateLimitHoldoff
	}
	return relayHoldoff()
}

// inRotationRank is the rank ConsumerSessionManager.URLLendRank gives a url in rotation. A url
// out of rotation ranks higher, the worse its state.
const inRotationRank = 0

// SetURLLendRank gives selection the router's ranking of each url (ConsumerSessionManager.
// URLLendRank). A url switched off after node errors, or held head-stalled, is out for relays;
// without this a new subscription, a sticky client's included, could still be placed on it
// (MAG-4161).
func (se *subscriptionEndpoints) SetURLLendRank(lendRank func(url string) int) {
	se.lendRank.Store(&lendRank)
}

// rankURLs ranks every url of byURL once, so the sticky check and every pass of one selection read
// the same rank for a url. Each url is read on its own, not all of them under one lock.
func (se *subscriptionEndpoints) rankURLs(byURL map[string]*common.NodeUrl) map[string]int {
	lendRank := se.lendRank.Load()
	ranks := make(map[string]int, len(byURL))
	for url := range byURL {
		ranks[url] = inRotationRank
		if lendRank != nil && *lendRank != nil {
			ranks[url] = (*lendRank)(url)
		}
	}
	return ranks
}

// usableURLBefore reports whether selection's walk reaches a usable url before url: one in either
// tier, ranked in rotation, and not held off after a 429. A new subscription would be opened
// there, so a live subscription on url takes no new client, which opens one of its own instead
// (MAG-5405). The clients the subscription has stay on it: moving a live subscription is
// separate work.
//
// That is the case for a url out of rotation (switched off after node errors, or head-stalled)
// while a usable url is left: the managers look for a matching live subscription before they
// pick a url at all, so without this the placement MAG-4161 added would almost never run on the
// most common subscriptions, newHeads above all. It is the case too for a backup url, in rotation
// or not, while a primary is usable: selection uses the backup tier only when no primary is in
// rotation, so a client that arrived while the primaries were briefly out would otherwise send
// every later client of its feed to the backup for as long as anyone held it.
//
// A url held off after a 429 is not usable: while a live subscription is left elsewhere, a client
// joins it rather than send the url the attempt it asked to be spared. When no usable url comes
// before url, the client joins, wherever url ranks: with nothing usable in rotation, a live
// subscription is the last chance, a node behind the chain or one that kept failing beats no
// subscription at all, and a join sends nothing upstream.
//
// A url in neither tier comes after every url in them, whatever it ranks. It left the live
// pairing (a failed re-verification, a pairing reset), so selection never places a new
// subscription on it, and the session manager, which holds no endpoint for it any more, ranks it
// in rotation.
//
// With no ranking wired, nothing is ever displaced.
func (se *subscriptionEndpoints) usableURLBefore(url string) bool {
	lendRank := se.lendRank.Load()
	if lendRank == nil || *lendRank == nil {
		return false
	}
	order := se.selectionOrder(url)
	snapshot := se.endpointsSnapshot()
	registry := se.holdoffs()
	for tier, endpoints := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		if order[0] == 0 && tier >= order[1] {
			// url is in rotation, and the walk reaches no url of its own tier or a later one first.
			break
		}
		for _, ep := range endpoints {
			if ep.Url != url && (*lendRank)(ep.Url) == inRotationRank && !registry.HeldOff(ep.Url, ep.Url) {
				return true
			}
		}
	}
	return false
}

// takesNewClients reports whether a live subscription on url takes a client arriving now: no
// usable url comes before url in selection's walk (usableURLBefore).
func (se *subscriptionEndpoints) takesNewClients(url string) bool {
	return !se.usableURLBefore(url)
}

// joinableNow returns the live subscription a client arriving now joins, found false when it is
// to open one of its own: among the live subscriptions for its params that take new clients, the
// one whose url selection's walk reaches first. joinable, the one the manager offers by default,
// is listed first, so it wins a tie: the walk does not tell apart two urls at the same place in
// it, and the joinable one is the newest.
func joinableNow[S comparable](se *subscriptionEndpoints, joinable S, live []S, urlOf func(S) string) (S, bool) {
	var none S
	candidates := live
	if joinable != none {
		candidates = append([]S{joinable}, live...)
	}
	return bestBySelectionOrder(se, candidates, urlOf, se.takesNewClients)
}

// rankOf is the router's rank for url, in rotation when no ranking is wired.
func (se *subscriptionEndpoints) rankOf(url string) int {
	if lendRank := se.lendRank.Load(); lendRank != nil && *lendRank != nil {
		return (*lendRank)(url)
	}
	return inRotationRank
}

// selectionOrder is where selectEndpoint's walk reaches url: the urls in rotation first, the
// primaries' then the backups', then its last chance, the primaries' urls out of rotation by rank
// then the backups', and a url in neither tier, which the walk never reaches, after all of them.
// A lower value is reached earlier.
func (se *subscriptionEndpoints) selectionOrder(url string) [3]int {
	snapshot := se.endpointsSnapshot()
	tier := -1
	for i, endpoints := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		if slices.ContainsFunc(endpoints, func(ep *common.NodeUrl) bool { return ep.Url == url }) {
			tier = i
			break
		}
	}
	if tier < 0 {
		return [3]int{2, 0, 0}
	}
	if rank := se.rankOf(url); rank != inRotationRank {
		return [3]int{1, tier, rank}
	}
	return [3]int{0, tier, 0}
}

// bestBySelectionOrder returns the subscription among subs whose url selection reaches first,
// the earliest in subs on a tie, considering only the urls keep accepts (every url when keep is
// nil). found is false when there is none.
//
// A tie is two urls at the same place in the walk: the same tier and rank. selectEndpoint gives
// a new subscription the optimizer's pick among them, or the tier's first url, which a live
// subscription need not be on; either serves the client as selection would.
func bestBySelectionOrder[S any](se *subscriptionEndpoints, subs []S, urlOf func(S) string, keep func(url string) bool) (best S, found bool) {
	var bestOrder [3]int
	for _, sub := range subs {
		url := urlOf(sub)
		if keep != nil && !keep(url) {
			continue
		}
		order := se.selectionOrder(url)
		if !found || slices.Compare(order[:], bestOrder[:]) < 0 {
			best, bestOrder, found = sub, order, true
		}
	}
	return best, found
}

// removeSubscription returns subs without sub, the order of the rest kept.
func removeSubscription[S comparable](subs []S, sub S) []S {
	return slices.DeleteFunc(subs, func(candidate S) bool { return candidate == sub })
}

// displacedSubscriptionKeyPrefix marks the key a subscription keeps once it has been
// displaced, or the key a subscription created while a displaced one holds the params key
// takes instead. Such a key must be one no client can arrive with, or a client would find a
// subscription the manager has decided it may not join.
//
// It cannot be a params key on either manager. The WebSocket manager's keys are
// rpcclient.CreateHashFromParams' digest, which is fixed width, and this is longer than that;
// the gRPC manager's are utils.ToHexString output, which holds hex digits alone, and this
// holds bytes that are not hex digits. TestDisplacedSubscriptionKeyCannotBeAParamsKey pins
// both halves against the managers' own hashing.
const displacedSubscriptionKeyPrefix = "\x00displaced-subscription:"

// displacedSubscriptionKey is the key for the seq-th subscription of this manager that had to
// take one. The params key it was derived from is kept in the key so an operator reading a log
// line can still tell which subscription it belongs to.
func displacedSubscriptionKey(seq uint64, hashedParams string) string {
	return displacedSubscriptionKeyPrefix + strconv.FormatUint(seq, 10) + ":" + hashedParams
}

// candidateRanks are the ranks the urls have, best first.
func candidateRanks(ranks map[string]int) []int {
	var found []int
	for _, rank := range ranks {
		if !slices.Contains(found, rank) {
			found = append(found, rank)
		}
	}
	slices.Sort(found)
	return found
}

// atRank returns the endpoints of tier whose url has rank.
func atRank(tier []*common.NodeUrl, ranks map[string]int, rank int) []*common.NodeUrl {
	kept := make([]*common.NodeUrl, 0, len(tier))
	for _, ep := range tier {
		if ranks[ep.Url] == rank {
			kept = append(kept, ep)
		}
	}
	return kept
}

// endpointsSnapshot is an immutable view of both tiers plus the URL index, taken under the
// read lock. setEndpoints replaces the slices and map wholesale rather than mutating them,
// so a snapshot stays coherent for the duration of a selection — including across the
// optimizer call, which must not run while the lock is held.
type endpointsSnapshot struct {
	primary []*common.NodeUrl
	backup  []*common.NodeUrl
	byURL   map[string]*common.NodeUrl
}

func (se *subscriptionEndpoints) endpointsSnapshot() endpointsSnapshot {
	se.tiersLock.RLock()
	defer se.tiersLock.RUnlock()
	return endpointsSnapshot{
		primary: se.primary,
		backup:  se.backup,
		byURL:   se.endpointsByURL,
	}
}

// setEndpoints replaces both tiers and reports whether anything changed.
//
// The tiers are built once at boot from the providers that passed verification, so
// without this the set is frozen for the process lifetime: a chain that booted dark
// would keep the empty tiers forever and every subscribe would fail even after every
// provider recovered, and a chain that booted on backups alone would never promote a
// recovered primary back into tier 1 (MAG-2525).
//
// Callers pass only endpoints that are live in the pairing. Seeding a tier with
// configured-but-dead endpoints would be worse than an empty tier: selectEndpoint is
// called once per subscription with no retry loop, so a dead entry is handed straight
// to the client, and a non-empty primary tier suppresses the primary→backup cascade
// entirely.
//
// Existing upstream pools are not torn down here. A pool keyed by a URL that just left
// the tiers still serves its live subscriptions until they close; tearing it down here
// would kill working subscriptions on a provider that merely failed spec re-verification.
// The pool reads the URL as departed (departs), and once its last subscription leaves it
// closes every connection it holds.
func (se *subscriptionEndpoints) setEndpoints(primary, backup []*common.NodeUrl) (changed bool) {
	byURL := indexEndpoints(primary, backup)

	se.tiersLock.Lock()
	defer se.tiersLock.Unlock()

	if sameEndpointURLs(se.primary, primary) && sameEndpointURLs(se.backup, backup) {
		return false
	}

	// Copy-on-write: in-flight selections hold a snapshot of the old slices.
	se.primary = primary
	se.backup = backup
	se.endpointsByURL = byURL
	return true
}

// departs returns the departed check for the pool of url: whether url is in neither tier
// now. It reads the tiers at each call, so a URL that comes back is served again.
func (se *subscriptionEndpoints) departs(url string) func() bool {
	return func() bool {
		_, serving := se.endpointsSnapshot().byURL[url]
		return !serving
	}
}

// scaleDownDepartedPools lets the pool of each URL that left both tiers close its idle
// connections. Without it, a pool idle when its URL left would wait for a release that
// never comes. The scale-downs run in the background, so no pool's lock is taken under the
// manager's: each takes its pool's lock, which every pick and release on the endpoint takes
// too. Caller holds its manager's lock.
func scaleDownDepartedPools[P interface{ maybeScaleDown() }](se *subscriptionEndpoints, pools map[string]P) {
	byURL := se.endpointsSnapshot().byURL
	for url, pool := range pools {
		if _, serving := byURL[url]; !serving {
			go pool.maybeScaleDown()
		}
	}
}

// sameEndpointURLs reports whether two tiers hold the same URLs in the same order.
// Order matters: it is the fallback selection order when the optimizer is absent
// or returns nothing.
func sameEndpointURLs(a, b []*common.NodeUrl) bool {
	if len(a) != len(b) {
		return false
	}
	for i := range a {
		if a[i].Url != b[i].Url {
			return false
		}
	}
	return true
}

// selectEndpoint selects the endpoint a client's new subscription goes to.
func (se *subscriptionEndpoints) selectEndpoint(ctx context.Context, clientKey string) (*common.NodeUrl, error) {
	// One snapshot for the whole cascade: setEndpoints can swap the tiers underneath
	// us, and re-reading between tiers could see primary from before the swap and
	// backup from after.
	snapshot := se.endpointsSnapshot()

	// One ranking for the whole selection too: a url's state can change while it runs, and the
	// sticky check and every pass below must read the same one. Without a lookup every url
	// ranks in rotation and this is the cascade as it always was.
	ranks := se.rankURLs(snapshot.byURL)
	candidates := candidateRanks(ranks)

	// Tier 0: sticky session for this client (resolves across both tiers).
	if clientKey != "" {
		if stickySession, exists := se.stickyStore.Get(clientKey); exists {
			if stickyEndpoint, found := snapshot.byURL[stickySession.Provider]; found {
				if ranks[stickySession.Provider] == candidates[0] {
					// No url ranks better: in rotation, or as good as anything left.
					utils.FormatDebug(se.logPrefix+": using sticky session endpoint",
						utils.LogAttr("clientKey", clientKey),
						utils.LogAttr("endpoint", sanitizeEndpointURL(stickySession.Provider)),
					)
					return stickyEndpoint, nil
				}
				// Out of rotation while a better url is left (MAG-4161). The affinity stays:
				// the manager rewrites it once the subscription is up on another endpoint.
				utils.FormatDebug(se.logPrefix+": sticky endpoint out of rotation, skipping it",
					utils.LogAttr("clientKey", clientKey),
					utils.LogAttr("endpoint", sanitizeEndpointURL(stickySession.Provider)),
					utils.LogAttr("rank", ranks[stickySession.Provider]),
				)
			}
		}
	}

	// Tiers 1 and 2 over the urls in rotation. A url the router took out for relays (switched
	// off after node errors, head-stalled) is left out of them as relay selection leaves it out
	// (MAG-4161).
	inRotation := func(tier []*common.NodeUrl) []*common.NodeUrl { return atRank(tier, ranks, inRotationRank) }
	if ep, err := se.selectFromTiers(ctx, inRotation(snapshot.primary), inRotation(snapshot.backup), snapshot.byURL); err == nil {
		return ep, nil
	}

	// Last chance: no url in rotation is left. A node behind the chain, or one that kept
	// failing, beats no subscription at all, and relay selection lends such a url the same way
	// on its last chance: the primaries before the backups, and within a tier a head-stalled
	// url, still answering, before a switched-off one (lendRankLocked).
	for _, tier := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		for _, rank := range candidates {
			if rank == inRotationRank {
				continue
			}
			ep, err := se.selectFromTier(ctx, atRank(tier, ranks, rank), snapshot.byURL)
			if err != nil {
				continue
			}
			utils.FormatInfo(se.logPrefix+": no endpoint in rotation left, placing the subscription on one out of rotation",
				utils.LogAttr("endpoint", sanitizeEndpointURL(ep.Url)),
				utils.LogAttr("rank", rank),
			)
			return ep, nil
		}
	}

	return nil, fmt.Errorf("%s", se.exhausted)
}

// selectFromTiers runs tier 1 then tier 2: the backup tier is consulted only when the primary
// tier has no endpoint to give.
func (se *subscriptionEndpoints) selectFromTiers(ctx context.Context, primary, backup []*common.NodeUrl, byURL map[string]*common.NodeUrl) (*common.NodeUrl, error) {
	ep, primaryErr := se.selectFromTier(ctx, primary, byURL)
	if primaryErr == nil {
		return ep, nil
	}

	utils.FormatDebug(se.logPrefix+": primary endpoints exhausted, falling back to backup",
		utils.LogAttr("primaryReason", primaryErr.Error()),
		utils.LogAttr("backupCount", len(backup)),
	)
	return se.selectFromTier(ctx, backup, byURL)
}

// notHeldOff returns the endpoints of tier that registry is not currently holding off for a
// rate limit.
func notHeldOff(registry *holdoff.Registry, tier []*common.NodeUrl) []*common.NodeUrl {
	ready := make([]*common.NodeUrl, 0, len(tier))
	for _, ep := range tier {
		if !registry.HeldOff(ep.Url, ep.Url) {
			ready = append(ready, ep)
		}
	}
	return ready
}

// selectFromTier picks one endpoint from the given tier using the optimizer when
// available, falling back to the tier's first endpoint. Tier-agnostic — the cascade order
// is the caller's responsibility.
//
// tier and byURL come from one endpointsSnapshot so the optimizer's chosen URL is
// resolved against the same generation of the index it was offered from.
func (se *subscriptionEndpoints) selectFromTier(ctx context.Context, tier []*common.NodeUrl, byURL map[string]*common.NodeUrl) (*common.NodeUrl, error) {
	if len(tier) == 0 {
		return nil, fmt.Errorf("tier is empty")
	}

	// Rate-limit hold-off: prefer endpoints that are not currently held off after a 429.
	// Only narrows the tier when something ready remains — a subscription must still be
	// served when every endpoint is held off, so the full tier stays in that case.
	if ready := notHeldOff(se.holdoffs(), tier); len(ready) > 0 {
		tier = ready
	}

	// Single endpoint or no optimizer: the tier's first endpoint.
	if len(tier) == 1 || se.optimizer == nil {
		return tier[0], nil
	}

	// Optimizer over this tier.
	allURLs := make([]string, 0, len(tier))
	for _, ep := range tier {
		allURLs = append(allURLs, ep.Url)
	}

	// cu=1 and requestedBlock=LATEST_BLOCK (-2) are sensible defaults for subscriptions.
	selectedURLs := se.optimizer.ChooseUpstream(ctx, allURLs, nil, 1, -2)

	if len(selectedURLs) == 0 {
		// Optimizer returned nothing — fall back to the tier's first endpoint.
		return tier[0], nil
	}

	selectedURL := selectedURLs[0]
	selectedEndpoint, exists := byURL[selectedURL]
	if !exists {
		return nil, fmt.Errorf("optimizer selected unknown endpoint: %s", utils.RedactURL(selectedURL))
	}

	utils.FormatDebug(se.logPrefix+": selected endpoint via optimizer",
		utils.LogAttr("endpoint", sanitizeEndpointURL(selectedURL)),
		utils.LogAttr("tierSize", len(tier)),
	)

	return selectedEndpoint, nil
}
