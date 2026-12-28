package rpcsmartrouter

import (
	"cmp"
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	rpcclient "github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
	"golang.org/x/time/rate"
	"google.golang.org/grpc/status"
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
// Within the urls in rotation, and within the last chance's, a url that would refuse the
// subscription (refusing) comes after every one that would not.
//
// This mirrors the HTTP backup model (ConsumerSessionManager.getSessionWithProviderOrError).
// Sticky entries are written by the managers once the upstream answered, not here, so a
// primary that fails to connect does not pin the client and block the cascade.
type subscriptionEndpoints struct {
	logPrefix string // "DirectWS" or "DirectGRPC"
	// endpointNames names each endpoint's provider for relay_end and the log lines
	// (SetEndpointNames).
	endpointNames subscriptionEndpointNames
	// exhausted is the error selectEndpoint returns when neither tier has an endpoint to give.
	exhausted string
	// chainID names the chain whose scope the error registry reads a node's refusal of a
	// subscribe in (nodeAnswerVerdict). The scope is read at each refusal, not here: it is
	// registered when the spec loads (RegisterChainFamilies, RegisterEVMJSONRPCChain), which can
	// come after the manager is built.
	chainID string

	// relayRetryLimit is the retry limit a new subscription's walk stops at
	// (subscribeWithFailover). A test seam: production leaves it nil, which reads
	// relaycore.RelayRetryLimit, the --set-relay-retry-limit flag, at the time of the call.
	relayRetryLimit func() int

	optimizer   WebSocketEndpointOptimizer // can be nil: first-available selection
	stickyStore *routersession.StickySessionStore

	// rateLimitHoldoff is the hold-off registry selection reads and a subscribe's rate limit
	// is recorded into. Nil reads relayHoldoff() at the time of the call; see holdoffs.
	rateLimitHoldoff *holdoff.Registry

	// lendRank ranks a url for selection (SetURLLendRank). Unset ranks every url in rotation.
	lendRank atomic.Pointer[func(url string) int]

	// refusing reports a url that would refuse the new subscription ctx opens now, which selection
	// tries after the urls of its rotation rank that would not (selectEndpoint). ctx says what the
	// subscription is where that decides its room (withXRPLAccountSubscription). Set by a manager
	// that can tell, before its first selection; nil reports none.
	refusing func(ctx context.Context, url string) bool

	// heldOffForSubscriptions reports a url held off for subscriptions alone, after its node said it
	// serves as many subscribing clients as it allows. The join question reads it (usableURLBefore),
	// under the manager's lock, so it takes none of its own. Set by a manager that keeps such a
	// hold-off; nil reports none.
	heldOffForSubscriptions func(url string) bool

	// replacementHoldoff holds a url off for replacements alone after a replacement's attempt failed
	// there, so no replacement is sent there again until that ends: 30 s, doubling to 30 min while it
	// keeps failing, as a rate limit is held off (holdoff.InitialHoldoff, holdoff.MaxHoldoff). That is
	// the error rulebook's probe backoff, on which it checks again a url that failed a check (R-Q). It
	// holds the url off for the feeds the failure speaks for: every feed, or, after a node refused what
	// one subscription asks for, or could not have it opened, that feed or its method's
	// (refusedSubscribeFeeds on WebSocket; failedOpenFeeds and, for a stream the node ended after it
	// opened, refusedFeeds on gRPC). A subscribe the url answers clears what stands against its
	// feed (replacementAnswered). Two questions read it (heldOffForReplacements): whether a replacement
	// goes to the url (takesAReplacement), and whether the url can take the clients of one out of
	// rotation, which are ended only while another url can (anotherURLTakesASubscription, MAG-5868). It
	// never keeps a client off the url. Nor is it a rate limit: an attempt the url refused for rate is
	// held off, and counted, as a client's is. Read through replacementHoldoffs.
	replacementHoldoff     *holdoff.Registry
	replacementHoldoffOnce sync.Once

	// leftRotation is, per url out of rotation that live subscriptions with clients were on, the
	// clock leftRotationURLs keeps for ending them (MAG-5868): when the current wait began and how
	// many times the url's subscriptions were ended since it left rotation, each end doubling the
	// next wait. A url seen back in rotation is forgotten, so the next time it goes out the wait is
	// the grace again. Guarded by leftRotationLock, a leaf lock: nothing else is taken while it is
	// held.
	leftRotationLock sync.Mutex
	leftRotation     map[string]leftRotationClock

	// The tiers are mutable: SetEndpoints swaps them (copy-on-write) whenever the live
	// pairing changes, so a provider that was down at boot joins the tier once it recovers.
	// Guarded by tiersLock — read them via endpointsSnapshot, never directly, or selection
	// races the swap. tiersLock is a leaf lock: nothing else is taken while it is held.
	tiersLock      sync.RWMutex
	primary        []*common.NodeUrl          // Primary tier — selected first
	backup         []*common.NodeUrl          // Backup tier — used only when primary exhausted
	endpointsByURL map[string]*common.NodeUrl // Lookup by URL across both tiers (sticky-session uniformity)
}

func newSubscriptionEndpoints(logPrefix, exhausted, chainID string, primary, backup []*common.NodeUrl, optimizer WebSocketEndpointOptimizer) subscriptionEndpoints {
	return subscriptionEndpoints{
		logPrefix:      logPrefix,
		exhausted:      exhausted,
		chainID:        chainID,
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
// there, so a live subscription on url is not the one a client arriving now is placed on: the
// client is still served by it at once, and a replacement is opened on the usable url in the
// background (joinAtOnce, MAG-5405). The clients the subscription has stay on it, since nothing
// moves a live subscription, until its url has been out of rotation for its wait: then the probe
// cycle ends them, for them to subscribe again (EndSubscriptionsOutOfRotation, MAG-5868).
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
// joins it rather than send the url the attempt it asked to be spared. Nor is a url held off for
// subscriptions alone (heldOffForSubscriptions), after its node said it serves as many subscribing
// clients as it allows: a subscribe sent there is refused. When no usable url comes
// before url, the client joins, wherever url ranks: with nothing usable in rotation, a live
// subscription is the last chance, a node behind the chain or one that kept failing beats no
// subscription at all, and a join sends nothing upstream.
//
// A url in neither tier comes after every url in them, whatever it ranks. It left the live
// pairing (a failed re-verification, a pairing reset), so selection never places a new
// subscription on it, and the session manager, which holds no endpoint for it any more, ranks it
// in rotation.
//
// Nor is a url usable that may not take a subscription to method, the subscribe api's name
// (forMethod, MAG-5678): selection never places one there, so a url restricted to other methods
// displaces no live subscription and holds back no replacement on the url selection does place it
// on. The empty method reads every url.
//
// With no ranking wired, nothing is ever displaced.
func (se *subscriptionEndpoints) usableURLBefore(url, method string) bool {
	lendRank := se.lendRank.Load()
	if lendRank == nil || *lendRank == nil {
		return false
	}
	order := se.selectionOrder(url)
	snapshot := se.endpointsSnapshot()
	if method != "" {
		snapshot = snapshot.forMethod(method, se.endpointNames.name, se.rankURLs(snapshot.byURL))
	}
	registry := se.holdoffs()
	for tier, endpoints := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
		if order[0] == 0 && tier >= order[1] {
			// url is in rotation, and the walk reaches no url of its own tier or a later one first.
			break
		}
		for _, ep := range endpoints {
			if ep.Url != url && (*lendRank)(ep.Url) == inRotationRank && !registry.HeldOff(ep.Url, ep.Url) &&
				(se.heldOffForSubscriptions == nil || !se.heldOffForSubscriptions(ep.Url)) {
				return true
			}
		}
	}
	return false
}

// takesAReplacement reports whether a subscription opened in the background for feed, whose live
// subscriptions are all displaced, may go on url (replaceInBackground): a url in rotation that a
// client arriving now would be placed on (no usable url before it), not held off, not held off for
// replacements of the feed after one failed there (replacementHoldoff), and not refusing
// subscriptions. Never a url out of rotation: a live subscription already serves as the last chance
// there, and a second one would only add a node's worth of load. ctx is the replacement's, which says
// what it is where that decides its room (refusing).
func (se *subscriptionEndpoints) takesAReplacement(ctx context.Context, url string, feed subscriptionFeed) bool {
	if se.rankOf(url) != inRotationRank || se.usableURLBefore(url, feed.method) || se.holdoffs().HeldOff(url, url) ||
		se.heldOffForReplacements(url, feed) {
		return false
	}
	return se.refusing == nil || !se.refusing(ctx, url)
}

// replacementHoldoffs is the registry that holds a url off for replacements alone
// (replacementHoldoff).
func (se *subscriptionEndpoints) replacementHoldoffs() *holdoff.Registry {
	se.replacementHoldoffOnce.Do(func() {
		if se.replacementHoldoff == nil {
			se.replacementHoldoff = holdoff.NewUnmeteredRegistry()
		}
	})
	return se.replacementHoldoff
}

// replacementHoldoffKeys are what replacementHoldoff may hold url off by for a replacement of feed:
// for every feed, for every feed of its method, and for it alone.
func replacementHoldoffKeys(url string, feed subscriptionFeed) [3]string {
	return [...]string{
		replacementHoldoffKey(url, subscriptionFeed{}),
		replacementHoldoffKey(url, subscriptionFeed{method: feed.method}),
		replacementHoldoffKey(url, feed),
	}
}

// replacementHoldoffKey is what replacementHoldoff holds url off by for the feeds of scope, whose
// empty parts stand for any: the url itself for every feed. It is the registry's provider and its url
// alike: were url the provider, two feeds held off there would escalate to it, and hold it off for
// every feed. No url holds a NUL byte. The params key goes in as a digest: it holds the client's whole
// request, and the registry keeps an entry for an hour after its last failure.
func replacementHoldoffKey(url string, scope subscriptionFeed) string {
	if scope == (subscriptionFeed{}) {
		return url
	}
	params := sha256.Sum256([]byte(scope.params))
	return url + "\x00" + scope.method + "\x00" + string(params[:])
}

// heldOffForReplacements reports whether url is held off for a replacement of feed, whether for every
// feed, for its method's or for it alone.
func (se *subscriptionEndpoints) heldOffForReplacements(url string, feed subscriptionFeed) bool {
	for _, key := range replacementHoldoffKeys(url, feed) {
		if se.replacementHoldoffs().HeldOff(key, key) {
			return true
		}
	}
	return false
}

// replacementFailed holds url off for replacements of the feeds of scope, a part it leaves empty
// standing for any, after a replacement's attempt failed to open there with err. scope is the feeds err
// speaks for, which each manager reads off its own transport (refusedSubscribeFeeds, failedOpenFeeds).
// Without the hold-off, each client that joins a displaced subscription after an attempt ended starts
// another one, so a busy feed whose url in rotation refuses it sends that url an attempt per arriving
// client, where main sent it none; and the clients on the displaced subscription are ended after its
// grace, to subscribe again on a url that refuses them (anotherURLTakesASubscription). Clients are not
// held up meanwhile: they join the live subscription at once. Nothing is held off when ctx ended (the
// manager is closing), or when url's own pool had no room, which sent the node nothing and which
// selection reads live (refusing).
func (se *subscriptionEndpoints) replacementFailed(ctx context.Context, url string, scope subscriptionFeed, err error) {
	if ctx.Err() != nil || reserveRefusedForRoom(err) {
		return
	}
	se.holdOffReplacements(url, scope)
}

// holdOffReplacements holds url off for replacements of the feeds of scope, a part it leaves empty
// standing for any, after one failed there (replacementHoldoff). Its log line is the only sign of the
// hold-off, which no metric counts (holdoff.NewUnmeteredRegistry). There is one per failed attempt, so
// one per hold-off, but for attempts in flight together. It writes a gRPC method with a dot, as the
// method's descriptor does: the log's redaction would cut the name at its slash.
func (se *subscriptionEndpoints) holdOffReplacements(url string, scope subscriptionFeed) {
	key := replacementHoldoffKey(url, scope)
	heldFor := se.replacementHoldoffs().RecordRateLimit(key, key, 0)
	utils.FormatInfo(se.logPrefix+": a replacement failed on an endpoint, sending it no replacement for a while",
		utils.LogAttr("endpoint", se.endpointNames.logName(url)),
		utils.LogAttr("method", cmp.Or(strings.ReplaceAll(scope.method, "/", "."), "any")),
		utils.LogAttr("hashedParams", cmp.Or(utils.ToHexString(scope.params), "any")),
		utils.LogAttr("holdoff", heldFor.String()),
	)
}

// replacementAnswered clears what holds url off for replacements of feed: a subscription to it
// answered there. What holds url off for another feed, or another method, alone stands.
func (se *subscriptionEndpoints) replacementAnswered(url string, feed subscriptionFeed) {
	for _, key := range replacementHoldoffKeys(url, feed) {
		se.replacementHoldoffs().RecordAnswer(key, key)
	}
}

// takesNewClients reports whether a live subscription to method on url takes a client arriving
// now: no usable url comes before url in selection's walk (usableURLBefore).
func (se *subscriptionEndpoints) takesNewClients(url, method string) bool {
	return !se.usableURLBefore(url, method)
}

// joinableNow returns the live subscription a client arriving now joins, found false when none
// takes new clients (joinAtOnce then serves the client): among the live subscriptions for its
// params that take new clients, the one whose url selection's walk reaches first. joinable, the
// one the manager offers by default, is listed first, so it wins a tie: the walk does not tell
// apart two urls at the same place in it, and the joinable one is the newest. method is the
// params' subscribe api, which every live subscription for them shares (usableURLBefore).
func joinableNow[S comparable](se *subscriptionEndpoints, method string, joinable S, live []S, urlOf func(S) string) (S, bool) {
	var none S
	candidates := live
	if joinable != none {
		candidates = append([]S{joinable}, live...)
	}
	return bestBySelectionOrder(se, candidates, urlOf, func(url string) bool { return se.takesNewClients(url, method) })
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

// candidateRanks are the ranks the urls of byURL have, best first.
func candidateRanks(ranks map[string]int, byURL map[string]*common.NodeUrl) []int {
	var found []int
	for url := range byURL {
		if rank := ranks[url]; !slices.Contains(found, rank) {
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

// without returns the snapshot with the endpoints in tried left out of both tiers and the index.
func (snapshot endpointsSnapshot) without(tried map[string]struct{}) endpointsSnapshot {
	if len(tried) == 0 {
		return snapshot
	}
	untried := func(tier []*common.NodeUrl) []*common.NodeUrl {
		kept := make([]*common.NodeUrl, 0, len(tier))
		for _, ep := range tier {
			if _, done := tried[ep.Url]; !done {
				kept = append(kept, ep)
			}
		}
		return kept
	}
	primary, backup := untried(snapshot.primary), untried(snapshot.backup)
	return endpointsSnapshot{primary: primary, backup: backup, byURL: indexEndpoints(primary, backup)}
}

// forMethod returns the snapshot with every url left out that may not take a subscription to
// method, by the rule a relay's urls are picked by (routersession.Endpoint.servesMethod, MAG-5667):
// a url whose methods list does not name method never takes it, and a url with no list takes it
// unless a url of the same provider that names it is in rotation (ranks). The empty method, a
// subscription that resolved no api, leaves every url in.
//
// providerOf names a url's provider. Urls are grouped by it because the rule is the provider's: a
// url that names the method takes it from its own provider's urls with no list, never from another
// provider's.
func (snapshot endpointsSnapshot) forMethod(method string, providerOf func(url string) string, ranks map[string]int) endpointsSnapshot {
	if method == "" {
		return snapshot
	}
	listed := false
	claimed := map[string]bool{}
	for url, ep := range snapshot.byURL {
		listed = listed || len(ep.Methods) > 0
		if ranks[url] == inRotationRank && slices.Contains(ep.Methods, method) {
			claimed[providerOf(url)] = true
		}
	}
	if !listed {
		return snapshot
	}
	serves := func(ep *common.NodeUrl) bool {
		if len(ep.Methods) == 0 {
			return !claimed[providerOf(ep.Url)]
		}
		return slices.Contains(ep.Methods, method)
	}
	keep := func(tier []*common.NodeUrl) []*common.NodeUrl {
		kept := make([]*common.NodeUrl, 0, len(tier))
		for _, ep := range tier {
			if serves(ep) {
				kept = append(kept, ep)
			}
		}
		return kept
	}
	primary, backup := keep(snapshot.primary), keep(snapshot.backup)
	return endpointsSnapshot{primary: primary, backup: backup, byURL: indexEndpoints(primary, backup)}
}

// candidatesFor is what one selection for a subscription to method reads: the endpoints that may
// take it (forMethod) and that this subscribe has not tried (without), and every endpoint's rank,
// read once. Whether a url names the method in rotation is read before the tried urls leave, so a
// url that names it and failed this subscribe still keeps the method off its provider's urls with no
// list, as a relay that failed on a provider moves to another provider.
func (se *subscriptionEndpoints) candidatesFor(method string, tried map[string]struct{}) (endpointsSnapshot, map[string]int) {
	whole := se.endpointsSnapshot()
	ranks := se.rankURLs(whole.byURL)
	return whole.forMethod(method, se.endpointNames.name, ranks).without(tried), ranks
}

// setEndpoints replaces both tiers and reports whether anything changed.
//
// The tiers are built once at boot from the providers that passed verification, so
// without this the set is frozen for the process lifetime: a chain that booted dark
// would keep the empty tiers forever and every subscribe would fail even after every
// provider recovered, and a chain that booted on backups alone would never promote a
// recovered primary back into tier 1 (MAG-2525).
//
// Callers pass only endpoints that are live in the pairing. A configured-but-dead entry
// would cost a new subscription one of the few attempts the retry limit gives it before
// subscribeWithFailover moves past it, and where the endpoint drops packets rather than
// refusing them, that attempt lasts the whole connect timeout.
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

// selectEndpoint selects the endpoint a client's new subscription goes to. method is the subscribe
// api's name as the spec names it, which a node url's methods list is matched against (forMethod).
func (se *subscriptionEndpoints) selectEndpoint(ctx context.Context, clientKey, method string) (*common.NodeUrl, error) {
	return se.selectUntriedEndpoint(ctx, clientKey, method, nil)
}

// selectUntriedEndpoint is selectEndpoint over the endpoints not in tried, the ones this
// subscribe has not failed on (subscribeWithFailover). An endpoint that may not take method is
// left out as a tried one is (candidatesFor). A tried endpoint is left out of every
// step: a sticky one is passed over, and the ranks and the hold-off are read among the rest,
// so a held-off endpoint is tried before the backup tier when the ready one has failed. Its
// error is the exhausted sentence the endpoints were made with, or, when every url's methods
// list leaves method out, a sentence that says so; neither names an endpoint: the WebSocket
// manager tells the client that refusal as it is.
func (se *subscriptionEndpoints) selectUntriedEndpoint(ctx context.Context, clientKey, method string, tried map[string]struct{}) (*common.NodeUrl, error) {
	// One snapshot for the whole cascade: setEndpoints can swap the tiers underneath
	// us, and re-reading between tiers could see primary from before the swap and
	// backup from after.
	//
	// One ranking for the whole selection too: a url's state can change while it runs, and the
	// method rule, the sticky check and every pass below must read the same one. Without a lookup
	// every url ranks in rotation and this is the cascade as it always was.
	snapshot, ranks := se.candidatesFor(method, tried)
	if len(snapshot.byURL) == 0 && method != "" && len(tried) == 0 && len(se.endpointsSnapshot().byURL) > 0 {
		// Every url has a methods list, and none names method (forMethod): nothing is exhausted,
		// the configuration sends the subscription to no url, and the client is told so rather
		// than that every endpoint is gone.
		return nil, fmt.Errorf("no endpoint may take %s: the methods list of every url leaves it out", method)
	}
	candidates := candidateRanks(ranks, snapshot.byURL)
	// And one reading of which urls would refuse the subscription (refusing): asked once a url.
	open := se.openURLs(ctx, snapshot.byURL)

	// Tier 0: sticky session for this client (resolves across both tiers).
	if clientKey != "" {
		if stickySession, exists := se.stickyStore.Get(clientKey); exists {
			if stickyEndpoint, found := snapshot.byURL[stickySession.Provider]; found {
				switch {
				case ranks[stickySession.Provider] != candidates[0]:
					// Out of rotation while a better url is left (MAG-4161). The affinity stays:
					// the manager rewrites it once the subscription is up on another endpoint.
					utils.FormatDebug(se.logPrefix+": sticky endpoint out of rotation, skipping it",
						utils.LogAttr("clientKey", clientKey),
						utils.LogAttr("endpoint", se.endpointNames.logName(stickySession.Provider)),
						utils.LogAttr("rank", ranks[stickySession.Provider]),
					)
				case !open[stickySession.Provider]:
					utils.FormatDebug(se.logPrefix+": sticky endpoint would refuse the subscription, skipping it",
						utils.LogAttr("clientKey", clientKey),
						utils.LogAttr("endpoint", se.endpointNames.logName(stickySession.Provider)),
					)
				default:
					// No url ranks better: in rotation, or as good as anything left.
					utils.FormatDebug(se.logPrefix+": using sticky session endpoint",
						utils.LogAttr("clientKey", clientKey),
						utils.LogAttr("endpoint", se.endpointNames.logName(stickySession.Provider)),
					)
					return stickyEndpoint, nil
				}
			}
		}
	}

	// Tiers 1 and 2 over the urls in rotation. A url the router took out for relays (switched
	// off after node errors, head-stalled) is left out of them as relay selection leaves it out
	// (MAG-4161). Within them, a url that would refuse the subscription comes after every one
	// that would not, the backup tier's included, so a primary tier with no room spills to a
	// backup with room; but before any url out of rotation, as a url held off comes before a
	// ready one out of rotation. Chosen when every url in rotation would refuse, it answers the
	// subscription itself.
	inRotation := func(tier []*common.NodeUrl) []*common.NodeUrl { return atRank(tier, ranks, inRotationRank) }
	primary, backup := inRotation(snapshot.primary), inRotation(snapshot.backup)
	if ep, err := se.selectFromTiers(ctx, onlyOpen(primary, open), onlyOpen(backup, open), snapshot.byURL); err == nil {
		return ep, nil
	}
	if ep, err := se.selectFromTiers(ctx, primary, backup, snapshot.byURL); err == nil {
		return ep, nil
	}

	// Last chance: no url in rotation is left. A node behind the chain, or one that kept
	// failing, beats no subscription at all, and relay selection lends such a url the same way
	// on its last chance: the primaries before the backups, and within a tier a head-stalled
	// url, still answering, before a switched-off one (lendRankLocked). Here too a url that would
	// refuse the subscription comes after every one that would not.
	for _, keep := range []func([]*common.NodeUrl) []*common.NodeUrl{
		func(group []*common.NodeUrl) []*common.NodeUrl { return onlyOpen(group, open) },
		func(group []*common.NodeUrl) []*common.NodeUrl { return group },
	} {
		for _, tier := range [][]*common.NodeUrl{snapshot.primary, snapshot.backup} {
			for _, rank := range candidates {
				if rank == inRotationRank {
					continue
				}
				ep, err := se.selectFromTier(ctx, keep(atRank(tier, ranks, rank)), snapshot.byURL)
				if err != nil {
					continue
				}
				utils.FormatInfo(se.logPrefix+": no endpoint in rotation left, placing the subscription on one out of rotation",
					utils.LogAttr("endpoint", se.endpointNames.logName(ep.Url)),
					utils.LogAttr("rank", rank),
				)
				return ep, nil
			}
		}
	}

	return nil, fmt.Errorf("%s", se.exhausted)
}

// openURLs reports, for each url of byURL, whether it would take the new subscription ctx opens now:
// every url does when the manager tells of none that would refuse one (refusing).
func (se *subscriptionEndpoints) openURLs(ctx context.Context, byURL map[string]*common.NodeUrl) map[string]bool {
	open := make(map[string]bool, len(byURL))
	for url := range byURL {
		open[url] = se.refusing == nil || !se.refusing(ctx, url)
	}
	return open
}

// onlyOpen returns the endpoints of tier that open says would take a new subscription.
func onlyOpen(tier []*common.NodeUrl, open map[string]bool) []*common.NodeUrl {
	kept := make([]*common.NodeUrl, 0, len(tier))
	for _, ep := range tier {
		if open[ep.Url] {
			kept = append(kept, ep)
		}
	}
	return kept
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

// subscribeWithFailover opens a new subscription with subscribe on endpoint, the one
// selectEndpoint chose for clientKey, and while subscribe fails, on the next endpoint the
// cascade selects with every endpoint already tried left out: past a dead sticky endpoint,
// through the rest of the primary tier, then the backup tier. It stops at the relay retry
// limit, as an HTTP relay does, primaries and backups alike: the first attempt and at most
// --set-relay-retry-limit more (MAG-5092). With the default limit of 3 that is up to four
// endpoints besides any the walk passes for want of room, so on a chain with two primaries and
// one backup a failure every node gives is asked of all three. A url whose own pool had no room
// for the subscription is passed without spending a retry (reserveRefusedForRoom). It returns the
// endpoint subscribe succeeded on, or the error of the last one tried. A refusal every endpoint
// would repeat ends the walk at once, as it ends an HTTP relay's retries
// (everyEndpointWouldRefuse): the request's own fault, or the node's answer the error registry
// rates non-retryable.
//
// isWrite marks a subscribe whose params are a write, the client's signed transaction
// (Substrate's author_submitAndWatchExtrinsic). It moves on only past an attempt that sent the
// endpoint nothing (errSubscribeAttemptNotSent): any other attempt may have reached the node,
// and asking a second one would submit the transaction twice.
//
// The client's affinity to an endpoint ends when that endpoint failed it: no answer came back,
// or the node's answer is the endpoint's fault (endpointFailed). An answer another endpoint would
// give too leaves the affinity alone.
//
// The urls already tried reach selection at one place: selectUntriedEndpoint takes them out of
// the tiers before anything reads them, so the sticky check, the rotation ranks and the hold-off
// all see only what is left.
//
// The walk has no time budget of its own. A node that refuses or closes the connection costs an
// attempt one connection try while another endpoint is left to try (on gRPC,
// withDialGivingUpOnFailure); the last attempt waits for the node as a restore does, so a node that
// comes back within the connect timeout still takes the subscription. An endpoint that drops
// packets costs the pool's dial timeout (30 s) per attempt. On WebSocket that timeout is the
// attempt's one budget, for the dial and then the node's answer to the subscribe (subscribeWithin),
// so a node that accepts the connection and never answers the subscribe costs the attempt what the
// dial left of it, and a walk over n such nodes up to n budgets. A WebSocket client's connection
// reads nothing else meanwhile, since the subscribe runs on its read loop. ctx ends a walk mid-way
// only where the client's context ends while the client is still subscribing: a gRPC stream's
// does, a WebSocket connection's ends only after its read loop has returned.
//
// A subscribe used to try the one endpoint only, so a single refused connect failed it while
// a healthy primary or backup went untried, until re-verification demoted the dead endpoint
// about two epochs later, long after HTTP relays had failed over (MAG-4730). subscribe records
// each failure against its own endpoint, as it did when it was the only attempt.
//
// subscribe gets each attempt's context: ctx, marked so that a gRPC dial gives up on its first
// failed connection attempt while another endpoint is left to try (withDialGivingUpOnFailure).
func (se *subscriptionEndpoints) subscribeWithFailover(ctx context.Context, clientKey, method string, endpoint *common.NodeUrl, isWrite bool, subscribe func(attemptCtx context.Context, endpoint *common.NodeUrl) error) (*common.NodeUrl, error) {
	return se.continueSubscribeWalk(ctx, clientKey, method, endpoint, isWrite, nil, subscribe)
}

// subscribeWalk is where a walk stands (subscribeWithFailover): the urls it has tried and the
// retries it has spent. The gRPC manager keeps a new subscription's walk past the walk's end, until
// the stream it placed delivers its first message, so that a stream the node ends before then is
// that attempt failing and the walk goes on from where it stopped
// (DirectGRPCSubscriptionManager.moveRefusedStream, MAG-5849). One walk is used by one goroutine at
// a time.
type subscribeWalk struct {
	tried map[string]struct{}
	used  int
}

// continueSubscribeWalk is subscribeWithFailover from walk on: the urls walk tried are left out, and
// the retries it spent are spent. A nil walk starts a new one. selectPastWalk gives the walk a
// client goes on with after a replacement's failed attempts.
func (se *subscriptionEndpoints) continueSubscribeWalk(ctx context.Context, clientKey, method string, endpoint *common.NodeUrl, isWrite bool, walk *subscribeWalk, subscribe func(attemptCtx context.Context, endpoint *common.NodeUrl) error) (*common.NodeUrl, error) {
	retries := se.retryLimit()
	if walk == nil {
		walk = &subscribeWalk{}
	}
	if walk.tried == nil {
		walk.tried = make(map[string]struct{}, retries+1)
	}
	for {
		walk.tried[endpoint.Url] = struct{}{}
		// A node that refuses the connection gives way to the next endpoint at once. The last
		// attempt, the only one when no other endpoint is left or the limit allows no retry, waits
		// for the node instead, as a subscribe with one attempt always did.
		attemptCtx := ctx
		if walk.used < retries && se.untriedEndpointLeft(method, walk.tried) {
			attemptCtx = withDialGivingUpOnFailure(ctx)
		}
		err := subscribe(attemptCtx, endpoint)
		if err == nil {
			return endpoint, nil
		}
		// A client that left, or ran out of time, is served by no endpoint, and the next one
		// would be charged with a failure it did not cause.
		if ctx.Err() != nil {
			return nil, err
		}
		next := se.nextAfterFailure(ctx, clientKey, method, isWrite, walk, retries, endpoint.Url, err)
		if next == nil {
			return nil, err
		}
		endpoint = next
	}
}

// nextAfterFailure is the endpoint a walk goes on to after an attempt failed on url with err, nil
// when the walk ends there and the client gets err. It spends the retry the attempt cost (walk).
func (se *subscriptionEndpoints) nextAfterFailure(ctx context.Context, clientKey, method string, isWrite bool, walk *subscribeWalk, retries int, url string, err error) *common.NodeUrl {
	// Every endpoint asked again with a request the node refused for good would be charged a
	// failure too: one malformed subscribe would cost each of them a round trip and a failure in
	// its score.
	if se.everyEndpointWouldRefuse(err) {
		return nil
	}
	// An endpoint that failed this client is no longer its affinity, whether or not the walk
	// goes on. Selection leaves a tried url out from the start, sticky one included, which
	// holds within this walk only: left in place, the affinity would put the failed endpoint
	// first again for the client's next subscribe, at the cost of one of that walk's attempts.
	// A success rewrites the affinity to the endpoint that took the subscription.
	if se.endpointFailed(err) {
		se.stickyStore.DeleteProvider(clientKey, url)
	}
	// A write moves on only past an attempt that sent nothing. A relay of a write is not
	// retried once it may have reached the node (relaypolicy's stateful guard), and a write
	// subscription that drops is never restored (MAG-5331): either would be a second
	// submission of a transaction that may already have executed.
	if isWrite && !errors.Is(err, errSubscribeAttemptNotSent) {
		return nil
	}
	// The retry limit bounds the walk: without it one subscribe could reach every paid
	// backup, and a client whose endpoints drop packets would wait a connect timeout for each.
	// It counts what the nodes did, as an HTTP relay's limit counts node and protocol errors
	// and bounds a send that failed before any node separately. A url whose own pool had no
	// room refused before any contact with the node, so the refusal says nothing about the
	// node, and passing it spends no retry: the subscription goes to the next url at every
	// limit, 0 included. Sending nothing is not the test: a refused dial sent nothing either,
	// and it is the node's failure, which spends one.
	spendsRetry := !reserveRefusedForRoom(err)
	if spendsRetry && walk.used >= retries {
		return nil
	}
	next, selectErr := se.selectUntriedEndpoint(ctx, clientKey, method, walk.tried)
	if selectErr != nil {
		// Every endpoint failed. The client gets the last one's error, which is also the
		// attempt its relay record names.
		return nil
	}
	// A url in rotation that refused for room answers the subscription itself rather than
	// hand it to a url out of rotation, as selection places such a url before one out of
	// rotation (refusing): the last chance is for when no url in rotation is left.
	if se.refusedForRoom(ctx, url, err) && se.urlInRotation(url) && !se.urlInRotation(next.Url) {
		return nil
	}
	if spendsRetry {
		walk.used++
	}
	// The one log line for a url passed for want of room: its pool says so at debug.
	utils.FormatWarning(se.logPrefix+": subscribe failed on an endpoint, trying the next", err,
		utils.LogAttr("GUID", ctx),
		utils.LogAttr("endpoint", se.endpointNames.logName(url)),
		utils.LogAttr("next", se.endpointNames.logName(next.Url)),
		utils.LogAttr("spentRetry", spendsRetry),
		utils.LogAttr("retriesSpent", walk.used),
		utils.LogAttr("retryLimit", retries),
	)
	return next
}

// missedWalk is the failed attempts of a replacement's walk that opened nothing
// (replaceInBackground): the urls they failed on, the retries spent moving past them, and the last
// one's url and error. A client that waited on the replacement takes the walk over (selectPastWalk).
// Written by the replacement alone, before it settles its pending entry; read by its waiters once
// the settle reached them.
type missedWalk struct {
	tried   map[string]struct{}
	used    int
	lastURL string
	lastErr error
	// sent is the replacement's relay record: its last attempt that reached an upstream, and how
	// many did, as a client's walk records its own (chainlib.SubscriptionUpstream). A client that
	// takes the walk over takes it into its own record (takeOver), so its relay_end names the
	// attempt whose error it may be given and counts the tries its walk went on from (MAG-6553).
	sent chainlib.SubscriptionUpstreamRecord
}

// takeOver is the client on ctx taking missed over: the replacement's attempts that reached an
// upstream become its relay record's, as earlier tries of its own walk would be.
func (missed *missedWalk) takeOver(ctx context.Context) {
	chainlib.SubscriptionUpstreamFrom(ctx).TookOver(missed.sent)
}

// failed records an attempt that failed on url with err. The failed attempt before it, if any, was
// followed by this one, so it spent a retry unless its url's own pool had no room for it, as
// nextAfterFailure counts.
func (missed *missedWalk) failed(url string, err error) {
	if missed.tried == nil {
		missed.tried = map[string]struct{}{}
	}
	if missed.lastErr != nil && !reserveRefusedForRoom(missed.lastErr) {
		missed.used++
	}
	missed.tried[url] = struct{}{}
	missed.lastURL, missed.lastErr = url, err
}

// selectPastWalk is selectEndpoint for a client that waited on a replacement whose walk opened
// nothing (missed): the replacement's failed attempts count as the client's own. A client with no
// live subscription to join waits on a replacement as on another client's open, and it waited for
// those attempts already; trying their urls again made it wait two budgets where main, with no
// replacement, made it wait one (830-15). So its walk goes on from where the replacement's ended,
// as the walk would have gone on past the last failed attempt: the urls tried left out, the retries
// spent. It returns the endpoint the walk goes on to and the walk to go on with
// (continueSubscribeWalk), or the last attempt's error when the walk would have ended there: the
// failure is one every endpoint would repeat, the retries are spent, or no endpoint is left.
//
// Spent retries end the walk only once the client has had the attempt main would have given it:
// one on its own first choice, its affinity included. The replacement's walk has no affinity, so
// that choice can be a url it never tried, and with a retry limit of 0, or a replacement that spent
// every retry, the client would get the replacement's error where main opens the subscription
// there. So the client makes that attempt, as its last one (830-20). Where its own first choice is
// a url the replacement failed on, the replacement's attempt was that attempt.
func (se *subscriptionEndpoints) selectPastWalk(ctx context.Context, clientKey, method string, missed *missedWalk) (*common.NodeUrl, *subscribeWalk, error) {
	retries := se.retryLimit()
	walk := &subscribeWalk{tried: maps.Clone(missed.tried), used: missed.used}
	if next := se.nextAfterFailure(ctx, clientKey, method, false, walk, retries, missed.lastURL, missed.lastErr); next != nil {
		return next, walk, nil
	}
	// Ended on the retry limit alone, not on a failure every endpoint would repeat or a url's own
	// pool without room (nextAfterFailure).
	if walk.used >= retries && !se.everyEndpointWouldRefuse(missed.lastErr) && !reserveRefusedForRoom(missed.lastErr) {
		if own, err := se.selectEndpoint(ctx, clientKey, method); err == nil {
			if _, failed := walk.tried[own.Url]; !failed {
				return own, walk, nil
			}
		}
	}
	return nil, nil, missed.lastErr
}

// reserveRefusedForRoom reports whether err, a failed subscribe attempt, is its url's own pool
// refusing the subscription a connection: every connection the pool may open already carries one
// (ErrNoFreeUpstreamConnection). The router refused before any contact with the node, so the
// refusal says nothing about the node: it spends no retry (subscribeWithFailover) and ends no
// affinity (endpointFailed). A node at its subscriber limit is not this: it answered.
func reserveRefusedForRoom(err error) bool {
	return errors.Is(err, ErrNoFreeUpstreamConnection)
}

// refusedForRoom reports whether err, url's failed attempt at the subscription ctx opens, was refused
// for room: url's own pool had no connection free for it (reserveRefusedForRoom), or url would
// refuse it now (refusing), as a node at its subscriber limit does.
func (se *subscriptionEndpoints) refusedForRoom(ctx context.Context, url string, err error) bool {
	return reserveRefusedForRoom(err) || (se.refusing != nil && se.refusing(ctx, url))
}

// urlInRotation reports whether url ranks in rotation now (SetURLLendRank); without a ranking every
// url does.
func (se *subscriptionEndpoints) urlInRotation(url string) bool {
	lendRank := se.lendRank.Load()
	return lendRank == nil || *lendRank == nil || (*lendRank)(url) == inRotationRank
}

// untriedEndpointLeft reports whether an endpoint not in tried is left for selectUntriedEndpoint to
// pick for a subscription to method, in rotation or not.
func (se *subscriptionEndpoints) untriedEndpointLeft(method string, tried map[string]struct{}) bool {
	snapshot, _ := se.candidatesFor(method, tried)
	return len(snapshot.byURL) > 0
}

// retryLimit is the number of retries a new subscription gets after its first attempt fails.
// A negative limit gives none, as it gives a relay none.
func (se *subscriptionEndpoints) retryLimit() int {
	limit := relaycore.RelayRetryLimit
	if se.relayRetryLimit != nil {
		limit = se.relayRetryLimit()
	}
	return max(limit, 0)
}

// errSubscribeAttemptNotSent is what a failed subscribe attempt's error Is when the attempt sent
// the endpoint nothing: the router got no connection to it. The node cannot hold such a request,
// so a write may be tried on another endpoint after it (subscribeWithFailover).
var errSubscribeAttemptNotSent = errors.New("subscribe attempt not sent")

// attemptNotSent marks err, a failed attempt that sent nothing, with errSubscribeAttemptNotSent,
// keeping its text and its chain.
func attemptNotSent(err error) error { return attemptNotSentError{err} }

type attemptNotSentError struct{ error }

func (e attemptNotSentError) Unwrap() error        { return e.error }
func (e attemptNotSentError) Is(target error) bool { return target == errSubscribeAttemptNotSent }

// nodeAnswerVerdict returns the error registry's verdict on the node's own answer that err, a
// failed subscribe attempt, carries, and whether it carries one: a JSON-RPC error object
// (WebSocket) or a gRPC status. The answer's type names its transport, whose registry rows read
// it. The answer's own text is read, not err's: the wrapping is ours, not the node's. A JSON-RPC
// answer is read as the relay path reads it (common.JSONRPCErrorText): an internal error's data
// is part of its text, which is where CometBFT puts the reason, a subscribe query that does not
// parse included. It is read in the chain's scope (common.ChainScopeOf), as the WebSocket manager
// reads it to score the endpoint (subscribeRefusalVerdict), so the walk's end, the affinity and
// the score agree.
func (se *subscriptionEndpoints) nodeAnswerVerdict(err error) (common.NodeErrorClassification, bool) {
	scope := common.ChainScopeOf(se.chainID)
	var jsonRPCAnswer *rpcclient.JsonError
	if errors.As(err, &jsonRPCAnswer) {
		text := common.JSONRPCErrorText(jsonRPCAnswer.Code, jsonRPCAnswer.Message, jsonRPCAnswer.Data)
		return common.ClassifyNodeErrorForRetryIn(scope, common.TransportJsonRPC, jsonRPCAnswer.Code, text), true
	}
	var grpcAnswer interface{ GRPCStatus() *status.Status }
	if errors.As(err, &grpcAnswer) {
		answer := grpcAnswer.GRPCStatus()
		return common.ClassifyNodeErrorForRetryIn(scope, common.TransportGRPC, int(answer.Code()), answer.Message()), true
	}
	return common.NodeErrorClassification{}, false
}

// everyEndpointWouldRefuse reports whether err, a failed subscribe attempt, is a refusal every
// endpoint would give the same request:
//   - the request's own fault (requestFault), which the client is told is its to fix;
//   - the node's own answer that the error registry rates non-retryable: the verdict an HTTP relay
//     stops retrying on (invalid params).
//
// Anything else may succeed on another endpoint: a dial, handshake or transport failure, a
// timeout, a rate limit (whatever the registry says of its retry, such as EVM's -32005, which is
// this endpoint's limit), an answer the registry rates retryable (an unavailable node, a method
// this node does not offer), or one it does not know.
func (se *subscriptionEndpoints) everyEndpointWouldRefuse(err error) bool {
	if requestFault(err) {
		return true
	}
	verdict, answered := se.nodeAnswerVerdict(err)
	return answered && verdict.IsNonRetryable && !verdict.IsRateLimited
}

// requestFault reports whether err, a failed gRPC subscribe attempt, is the request's own fault:
// JSON the method's input message does not read, a binary request it does not decode, or a method
// the node does not describe as server-streaming. The listener answers each with its own status,
// not UNAVAILABLE, because a client that resubscribes with the same request gets the same answer
// (chainlib.grpcSubscriptionStartReply). Another endpoint would give it too.
func requestFault(err error) bool {
	return errors.Is(err, chainlib.ErrSubscriptionRequestNotValidJSON) ||
		errors.Is(err, chainlib.ErrSubscriptionRequestDoesNotDecode) ||
		errors.Is(err, chainlib.ErrSubscriptionMethodNotServerStreaming)
}

// endpointFailed reports whether err, a failed subscribe attempt, is the endpoint's own failure:
// no answer came back (a dial, handshake or transport failure, a timeout), or the node answered
// and the registry puts the endpoint at fault. An answer that is not its fault (a rate limit,
// data it does not hold, one the registry does not know) may come from every endpoint alike. A
// WebSocket upgrade answered with 429 is a rate limit too, though no JSON-RPC answer came back. And
// a url whose own pool had no room (reserveRefusedForRoom) booked nothing on the node.
func (se *subscriptionEndpoints) endpointFailed(err error) bool {
	if errors.Is(err, common.StatusCodeError429) || reserveRefusedForRoom(err) {
		return false
	}
	verdict, answered := se.nodeAnswerVerdict(err)
	return !answered || verdict.IsNodeAtFault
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
		utils.LogAttr("endpoint", se.endpointNames.logName(selectedURL)),
		utils.LogAttr("tierSize", len(tier)),
	)

	return selectedEndpoint, nil
}
