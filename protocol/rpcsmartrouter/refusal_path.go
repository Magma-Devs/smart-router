package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// The refusal path: rulebook Part I R-I, "Way in 2 - refusals" (MAG-6269).
//
// A provider that refuses the router itself (HTTP 401, 402 or 403, or gRPC PERMISSION_DENIED or
// UNAUTHENTICATED, whatever the body) is not scored for it and the request goes elsewhere (#956,
// ticket 5248). The refusal is then about the url, not the request, and this file handles it:
//
//   - Every refusal is counted (smartrouter_provider_access_refused_total) and written as an
//     access_refused event, and opens or joins the provider's refusal episode
//     (smartrouter_provider_refusal_episode{state="open"}), which the warning alert reads.
//   - The url is probed at once, one probe in flight per url: the cheapest read for its interface
//     and internal path, the latest-block read its tracker polls with, never the refused request.
//     A url not tracked by design has no polls to bring it back, and is never probed.
//   - Probe refused: the url leaves rotation (EndpointDisableAccessRefused) and the episode
//     escalates (state="escalated", the critical alert). Probe answered: the url stays. Anything
//     else: no change. The next probe a client's request or a subscription sends waits for the
//     url's probe backoff (30 s, doubling to 30 min, for the episode); a refused poll, the probe's
//     own read refused, sends one at once.
//   - The way back is the fault ejection's: healthy polls, then the probation a probe re-enable
//     starts (Endpoint.RecordProbeVerdict). A refusal on an url already out sends no probe and
//     changes nothing on it.
//   - An episode ends when every url it refused has answered since its last refusal (nothing can
//     answer a url not tracked by design, so it counts as answered) and no refusal from the
//     provider arrived for the quiet window (--refusal-episode-quiet-window); or, at once,
//     when every url it refused is out for faults, removed by a check or gone from the pairing
//     (removed from the configuration, or its provider demoted by a re-verification). It escalates
//     once, on the first refused probe.
//
// Refusals are read on every path the rulebook names: client requests (relayInnerDirect, the
// router's own health check read as a poll), the tracker's polls, the probe, the boot check and
// re-verification (check_refusals.go), and subscriptions (a WebSocket upgrade or a gRPC stream the
// node refused).
//
// A url a boot check or a re-verification refused for a refusal is out of rotation already: the
// check left it out of the pairing, and a url is never admitted unverified. It has no connection to
// probe, so its verification retry, on the retry schedule (30 s, doubling), stands in for the probe:
// a refused retry escalates the episode as a refused probe does, and a retry the node answers
// answers it. Such a url is out for the refusal, not "removed by a check": only a check that refuses
// it for another reason removes it so.

// The sources a refusal is counted under (rulebook Part I R-I, Metric: "source = client, boot,
// reverify, poll, probe, subscription").
const (
	refusalSourceClient       = "client"
	refusalSourceBoot         = "boot"
	refusalSourceReverify     = "reverify"
	refusalSourcePoll         = "poll"
	refusalSourceProbe        = "probe"
	refusalSourceSubscription = "subscription"
)

// The probe backoff (rulebook Part I R-I, "probe it on the probe backoff"): after a probe of a url,
// the next one a client's request or a subscription sends waits refusalProbeBackoffFirst, then
// twice the last wait, up to refusalProbeBackoffMax. It ends with the episode. These are the
// rulebook's probe backoff as the router keeps it elsewhere: 30 s, doubling to 30 min.
const (
	refusalProbeBackoffFirst = holdoff.InitialHoldoff
	refusalProbeBackoffMax   = holdoff.MaxHoldoff
)

// refusalEpisodeQuietWindow is --refusal-episode-quiet-window: how long a provider has to go
// without a refusal before its episode can end, "no refusal from the provider arrived for 10 min (a
// setting)" (rulebook Part I R-I; Settings, "Refusal episode quiet window | 10 min"). The default
// when it is unset, as on an embedded server, or not positive.
func refusalEpisodeQuietWindow(configured time.Duration) time.Duration {
	if configured <= 0 {
		return common.DefaultRefusalEpisodeQuietWindow
	}
	return configured
}

// refusalReplyHeadBytes is how much of a refusal's body the access_refused event carries: "the
// first 512 bytes of the body after masking" (rulebook Part I R-I, Metric).
const refusalReplyHeadBytes = 512

// EventAccessRefused is the access_refused event (rulebook Part I R-I, Metric: "INFO, every
// level"), one line per refusal.
var EventAccessRefused = utils.DeclaredEvent{Name: "access_refused", Schema: 1}

// refusalProber sends the probe: one cheap read to endpoint, through conn. A nil error is an
// answer.
type refusalProber func(ctx context.Context, endpoint *routersession.Endpoint, conn routersession.DirectRPCConnection) error

// refusalMetrics is what the refusal path publishes (metrics.SmartRouterMetricsManager).
type refusalMetrics interface {
	RecordProviderAccessRefused(spec, apiInterface, provider, endpointURL, source, status string)
	SetProviderRefusalEpisode(spec, apiInterface, provider, keyOwner string, open, escalated bool)
}

// refusal is one reply in which a url refused the router.
type refusal struct {
	provider string
	keyOwner string
	// endpoint is the url in the pairing, nil for a url a verification check refused, which has
	// none: url names it then.
	endpoint *routersession.Endpoint
	url      string
	// byCheck says a boot check or a re-verification met the refusal and its admission left the
	// url out of rotation for it.
	byCheck bool
	conn    routersession.DirectRPCConnection
	source  string
	status  int
	// method is the client request's method, as relay_end names it; empty for the router's own
	// requests, whose event leaves it out.
	method string
	body   []byte
	// ctx carries the client request's GUID; nil for the router's own requests.
	ctx context.Context
}

// refusalEpisode is one provider's open episode.
type refusalEpisode struct {
	keyOwner    string
	lastRefusal time.Time
	escalated   bool
	// urls is every url the provider refused in this episode, by node url.
	urls map[string]*refusedURL
}

// refusedURL is one url an episode holds.
type refusedURL struct {
	endpoint *routersession.Endpoint
	// answered says a probe, a poll or a verification pass got an answer from the url, and no
	// refusal, since its last refusal.
	answered bool
	// byCheck says a verification check left the url out of rotation for its refusal (the check's
	// way in, check_refusals.go); it holds until a pass admits the url again and the pairing has it.
	byCheck bool
	// removedByCheck says a later check refused the url for another reason: R-I's "removed by a
	// check".
	removedByCheck bool
	// probeAfter is when a client's or a subscription's refusal may next probe the url, and
	// probeBackoff the wait the last probe set (backOffLocked).
	probeAfter   time.Time
	probeBackoff time.Duration
}

// refusalPath is one listener's refusal path: its chain and interface, its providers' episodes and
// its urls' probes in flight.
type refusalPath struct {
	spec         string
	apiInterface string
	metrics      refusalMetrics
	probe        refusalProber
	// endpoints lists the listener's urls in the pairing with their providers; the poll side reads a
	// url's providers from it, and an episode's end whether its urls are still in the pairing.
	endpoints    func() []*routersession.EndpointWithDirectConnection
	now          func() time.Time
	probeTimeout time.Duration
	// quietWindow is how long the provider goes without a refusal before its episode can end.
	quietWindow time.Duration
	// untrackedByDesign is the listener's EndpointMonitor.IsUntrackedByDesign, once the monitor
	// exists (setUntrackedByDesign); until then every url reads as tracked.
	untrackedByDesign atomic.Pointer[func(url string) bool]
	// listenerCtx is the listener's context (ServeRPCRequests): a probe in flight ends with it. Set
	// once, before the path meets its first refusal; nil reads as context.Background.
	listenerCtx context.Context

	mu       sync.Mutex
	episodes map[string]*refusalEpisode
	probing  map[*routersession.Endpoint]struct{}
	// probes counts the probes running, for a test to wait on.
	probes sync.WaitGroup
}

// newRefusalPath is the refusal path of one listener.
func newRefusalPath(spec, apiInterface string, metrics refusalMetrics, probe refusalProber, endpoints func() []*routersession.EndpointWithDirectConnection, quietWindow time.Duration) *refusalPath {
	return &refusalPath{
		spec:         spec,
		apiInterface: apiInterface,
		metrics:      metrics,
		probe:        probe,
		endpoints:    endpoints,
		now:          time.Now,
		// A probe is the latest-block read a tracker poll sends, so it gets a poll's budget.
		probeTimeout: chaintracker.FetchTimeout(),
		quietWindow:  refusalEpisodeQuietWindow(quietWindow),
		episodes:     map[string]*refusalEpisode{},
		probing:      map[*routersession.Endpoint]struct{}{},
	}
}

// observe handles one refusal: it counts and writes it, opens or joins the provider's episode and,
// for a refusal that is not the probe's own, probes the url if it is in rotation and no probe of it
// is in flight.
func (rp *refusalPath) observe(r refusal) {
	if rp == nil {
		return
	}
	if r.endpoint != nil {
		r.url = r.endpoint.NetworkAddress
	}
	if r.url == "" {
		return
	}
	if r.keyOwner == "" {
		r.keyOwner = routersession.KeyOwnerUnknown
	}
	url := r.url
	// Read before mu: the monitor answers under its own lock.
	untracked := r.endpoint != nil && r.source != refusalSourceProbe && rp.untracked(url)
	statusText := strconv.Itoa(r.status)
	if rp.metrics != nil {
		rp.metrics.RecordProviderAccessRefused(rp.spec, rp.apiInterface, r.provider, url, r.source, statusText)
	}
	rp.writeEvent(r, statusText)

	// The gauge is written under mu, so an episode that ends (expire) and one that opens right
	// after it publish in the order they happened.
	rp.mu.Lock()
	defer rp.mu.Unlock()
	episode := rp.episodes[r.provider]
	opened := episode == nil
	if opened {
		episode = &refusalEpisode{keyOwner: r.keyOwner, urls: map[string]*refusedURL{}}
		rp.episodes[r.provider] = episode
		rp.publishEpisode(r.provider, episode)
	} else if episode.keyOwner != r.keyOwner {
		// A guard, not a path the router takes today: every source of a refusal (the sessions of
		// both tiers, the verification passes) reads the provider's one configured key-owner, and
		// the router has no configuration reload. Should two sources ever disagree, the series
		// follows the latest rather than leaving one under each key-owner.
		rp.unpublishEpisode(r.provider, episode.keyOwner)
		episode.keyOwner = r.keyOwner
		rp.publishEpisode(r.provider, episode)
	}
	episode.lastRefusal = rp.now()
	held := episode.urls[url]
	if held == nil {
		held = &refusedURL{}
		episode.urls[url] = held
	}
	if r.byCheck {
		// The check left the url out of rotation for this refusal. A url a check already held out
		// for a refusal was asked again by its verification retry, which stands in for its probe: a
		// refused one escalates as a refused probe does.
		again := held.byCheck
		held.byCheck, held.removedByCheck, held.answered = true, false, false
		if again && !episode.escalated {
			episode.escalated = true
			rp.publishEpisode(r.provider, episode)
		}
		return
	}
	held.endpoint, held.answered, held.byCheck, held.removedByCheck = r.endpoint, false, false, false
	if r.endpoint == nil {
		return
	}
	if r.source == refusalSourceProbe || rp.probe == nil || r.conn == nil || !r.endpoint.IsEnabled() {
		// The probe's own refusal is the probe's verdict, not a reason for another. A url already
		// out of rotation is not probed: its polls are its way back (rulebook Part I R-I, "a refusal
		// on an ejected url does not reset its probe backoff").
		return
	}
	if untracked {
		// A url not tracked by design has no polls, so nothing would bring it back once a refused
		// probe took it out; and when its methods list leaves the latest-block read out, the probe
		// would ask it a method the router's own traffic must not send it. It is not probed: its
		// refusals are counted and keep its episode open, and the quiet window alone ends it
		// (expire).
		return
	}
	if (r.source == refusalSourceClient || r.source == refusalSourceSubscription) && rp.now().Before(held.probeAfter) {
		// On the probe backoff (rulebook Part I R-I): a url that was probed is probed again no
		// sooner than its backoff allows, however many requests it refuses meanwhile. A refused
		// poll is the probe's own read refused, and the checks run on their own schedule: they
		// probe at once.
		return
	}
	if _, inFlight := rp.probing[r.endpoint]; inFlight {
		return
	}
	rp.probing[r.endpoint] = struct{}{}
	rp.probes.Add(1)
	go rp.runProbe(r.provider, r.endpoint, r.conn)
}

// publishEpisode writes episode's states on smartrouter_provider_refusal_episode. Caller holds mu.
func (rp *refusalPath) publishEpisode(provider string, episode *refusalEpisode) {
	if rp.metrics != nil {
		rp.metrics.SetProviderRefusalEpisode(rp.spec, rp.apiInterface, provider, episode.keyOwner, true, episode.escalated)
	}
}

// unpublishEpisode removes a provider's episode series under keyOwner. Caller holds mu.
func (rp *refusalPath) unpublishEpisode(provider, keyOwner string) {
	if rp.metrics != nil {
		rp.metrics.SetProviderRefusalEpisode(rp.spec, rp.apiInterface, provider, keyOwner, false, false)
	}
}

// runProbe sends the url its probe and applies the answer.
func (rp *refusalPath) runProbe(provider string, endpoint *routersession.Endpoint, conn routersession.DirectRPCConnection) {
	defer rp.probes.Done()
	defer func() {
		rp.mu.Lock()
		delete(rp.probing, endpoint)
		rp.backOffLocked(provider, endpoint.NetworkAddress)
		rp.mu.Unlock()
	}()
	base := rp.listenerCtx
	if base == nil {
		base = context.Background()
	}
	ctx, cancel := context.WithTimeout(base, rp.probeTimeout)
	defer cancel()
	// A probe is the router's own request (MAG-5598).
	ctx = common.WithErrorSource(ctx, common.ErrorSourceProbe)
	err := rp.probe(ctx, endpoint, conn)
	if err == nil {
		rp.answered(endpoint.NetworkAddress)
		return
	}
	statusCode, body, refused := refusalInError(err)
	if !refused {
		// A timeout, a 5xx, a 429, a bare 4xx: no change (rulebook Part I R-I). The next probe
		// waits for the url's probe backoff, unless a poll is refused.
		return
	}
	rp.mu.Lock()
	keyOwner := routersession.KeyOwnerUnknown
	if episode := rp.episodes[provider]; episode != nil {
		keyOwner = episode.keyOwner
	}
	rp.mu.Unlock()
	rp.observe(refusal{provider: provider, keyOwner: keyOwner, endpoint: endpoint, source: refusalSourceProbe, status: statusCode, body: body})
	endpoint.EjectForRefusal(rp.now())
	rp.mu.Lock()
	defer rp.mu.Unlock()
	if episode := rp.episodes[provider]; episode != nil && !episode.escalated {
		episode.escalated = true
		rp.publishEpisode(provider, episode)
	}
}

// backOffLocked starts the probe backoff of provider's url after a probe of it, or doubles it, up to
// refusalProbeBackoffMax. The backoff lives with the url in the episode, so it ends with it. Caller
// holds mu.
func (rp *refusalPath) backOffLocked(provider, url string) {
	episode := rp.episodes[provider]
	if episode == nil {
		return
	}
	held := episode.urls[url]
	if held == nil {
		return
	}
	held.probeBackoff = min(max(2*held.probeBackoff, refusalProbeBackoffFirst), refusalProbeBackoffMax)
	held.probeAfter = rp.now().Add(held.probeBackoff)
}

// observePoll reads one tracker poll of url: a refusal is handled for every provider that lists the
// url, and a clean poll answers the url's open refusals.
func (rp *refusalPath) observePoll(url string, err error) {
	if rp == nil {
		return
	}
	if err == nil {
		rp.answered(url)
		return
	}
	rp.observeURL(url, refusalSourcePoll, err)
}

// observeSubscription reads a subscription the node at url refused: a WebSocket upgrade, or a gRPC
// stream, the node answered with a refusal of the router. It is handled for every provider that
// lists the url, and the url in rotation is probed over its relay connection.
func (rp *refusalPath) observeSubscription(url string, err error) {
	rp.observeURL(url, refusalSourceSubscription, err)
}

// observeURL handles err, a request of source to url, as a refusal for every provider that lists the
// url, when it is one.
func (rp *refusalPath) observeURL(url, source string, err error) {
	if rp == nil || err == nil {
		return
	}
	statusCode, body, refused := refusalInError(err)
	if !refused || rp.endpoints == nil {
		return
	}
	for _, ep := range rp.endpoints() {
		if ep == nil || ep.Endpoint == nil || ep.Endpoint.NetworkAddress != url {
			continue
		}
		rp.observe(refusal{
			provider: ep.ProviderAddress, keyOwner: ep.KeyOwner, endpoint: ep.Endpoint, conn: ep.DirectConnection,
			source: source, status: statusCode, body: body,
		})
	}
}

// answered records a clean answer from url against every open episode that holds it.
func (rp *refusalPath) answered(url string) {
	rp.mu.Lock()
	defer rp.mu.Unlock()
	for _, episode := range rp.episodes {
		if held := episode.urls[url]; held != nil {
			held.answered = true
		}
	}
}

// expire ends every episode that is over (rulebook Part I R-I): "when every refused URL's probe has
// been answered and no refusal from the provider arrived for 10 min (a setting); or when every
// refused URL is ejected for faults, removed by a check, or deleted from the configuration". The
// second way needs no quiet window; it reads the live pairing, so a url gone from it (removed from
// the configuration, or its provider demoted by a re-verification) is gone. The probe loop calls it
// once per cycle.
func (rp *refusalPath) expire() {
	if rp == nil {
		return
	}
	rp.mu.Lock()
	idle := len(rp.episodes) == 0
	rp.mu.Unlock()
	if idle {
		return
	}
	// Read before mu: the listener's urls come from the session manager, under its own lock.
	var inPairing map[*routersession.Endpoint]struct{}
	paired := map[providerURL]*routersession.Endpoint{}
	// A url in the pairing that is not tracked by design: it can be neither probed nor polled, so
	// nothing answers its refusal (observe).
	untracked := map[string]bool{}
	if rp.endpoints != nil {
		inPairing = map[*routersession.Endpoint]struct{}{}
		for _, ep := range rp.endpoints() {
			if ep != nil && ep.Endpoint != nil {
				inPairing[ep.Endpoint] = struct{}{}
				paired[providerURL{ep.ProviderAddress, ep.Endpoint.NetworkAddress}] = ep.Endpoint
				if rp.untracked(ep.Endpoint.NetworkAddress) {
					untracked[ep.Endpoint.NetworkAddress] = true
				}
			}
		}
	}
	now := rp.now()
	rp.mu.Lock()
	defer rp.mu.Unlock()
	for provider, episode := range rp.episodes {
		for url, held := range episode.urls {
			endpoint := paired[providerURL{provider, url}]
			switch {
			case endpoint == nil:
			case held.byCheck:
				// A url a check held out for its refusal is back once a pass admitted it and the
				// pairing has it: it is held by its endpoint from then on. One the pairing has only
				// held (verification-inconclusive) is not back: no pass let it into rotation. A held
				// url a check refuses is refused at once (MAG-6424), and the pairing the refusing pass
				// has not replaced yet still has it held: it is still out for its refusal.
				if !unverifiedURL(endpoint) {
					held.endpoint, held.byCheck = endpoint, false
				}
			case held.endpoint != nil && !inPairingHas(inPairing, held.endpoint):
				// The pairing has the url under another endpoint: a re-verification rebuilt the
				// provider in place (its admitted services changed), which gives each of its urls
				// a new one. The url is still in the pairing, so it is not gone from it: it is
				// held by its new endpoint.
				held.endpoint = endpoint
			}
		}
		var reason string
		switch {
		case everyRefusedURL(episode, func(_ string, held *refusedURL) bool { return refusedURLGone(held, inPairing) }):
			reason = "out for another reason"
		case now.Sub(episode.lastRefusal) >= rp.quietWindow && everyRefusedURL(episode, func(url string, held *refusedURL) bool {
			// A url in the pairing that is not tracked by design has nothing to answer it: the
			// quiet window alone ends its part.
			return held.answered || (!held.byCheck && untracked[url])
		}):
			reason = "answered and quiet"
		default:
			continue
		}
		delete(rp.episodes, provider)
		rp.unpublishEpisode(provider, episode.keyOwner)
		utils.FormatInfo("provider refusal episode ended",
			utils.LogAttr("spec", rp.spec),
			utils.LogAttr("api_interface", rp.apiInterface),
			utils.LogAttr("provider", provider),
			utils.LogAttr("ended_by", reason),
			utils.LogAttr("escalated", episode.escalated),
			utils.LogAttr("key_owner", episode.keyOwner),
		)
	}
}

// everyRefusedURL says every url episode holds satisfies holds.
func everyRefusedURL(episode *refusalEpisode, holds func(url string, held *refusedURL) bool) bool {
	for url, held := range episode.urls {
		if !holds(url, held) {
			return false
		}
	}
	return true
}

// setUntrackedByDesign hands the path the listener's EndpointMonitor.IsUntrackedByDesign: a url it
// names has no tracker on purpose (its served collections declare no latest-block read, or its
// methods list leaves the read out while another url of its provider reads the head), so it is
// never probed, and the quiet window alone ends its part of an episode.
func (rp *refusalPath) setUntrackedByDesign(untracked func(url string) bool) {
	if rp == nil || untracked == nil {
		return
	}
	rp.untrackedByDesign.Store(&untracked)
}

// untracked says url is not tracked by design, as setUntrackedByDesign was told; false before.
func (rp *refusalPath) untracked(url string) bool {
	if rp == nil {
		return false
	}
	untracked := rp.untrackedByDesign.Load()
	return untracked != nil && (*untracked)(url)
}

// inPairingHas says endpoint is one of the listener's endpoints in the pairing; every endpoint is
// when the listener's urls cannot be read (inPairing is nil).
func inPairingHas(inPairing map[*routersession.Endpoint]struct{}, endpoint *routersession.Endpoint) bool {
	if inPairing == nil {
		return true
	}
	_, ok := inPairing[endpoint]
	return ok
}

// refusedURLGone says one refused url left the episode's reach another way: it is out of rotation
// for faults (an event-slot reason other than the refusal), held out by a check
// (verification-inconclusive), or gone from the pairing (removed from the configuration, or its
// provider demoted by a re-verification), a url a check refused included (inPairing is nil when the
// listener's urls cannot be read). A url out because its block stopped moving is not: that is
// neither a fault ejection nor a check. Nor is a held url ejected for the refusal: a held url is
// still probed and lent as a route's last url, and a check holds a url for a 5xx or a timeout
// (MAG-6424), so the hold says nothing about the refusal.
func refusedURLGone(held *refusedURL, inPairing map[*routersession.Endpoint]struct{}) bool {
	switch {
	case held.byCheck:
		// Out of rotation for the refusal itself, as an ejected url is.
		return false
	case held.removedByCheck, held.endpoint == nil:
		return true
	}
	if !inPairingHas(inPairing, held.endpoint) {
		return true
	}
	snapshot := held.endpoint.HealthSnapshot()
	if !snapshot.Enabled && snapshot.DisableReason == routersession.EndpointDisableAccessRefused {
		// Out of rotation for the refusal itself, held or not.
		return false
	}
	for _, state := range snapshot.StateReasons {
		if state.Reason == routersession.EndpointDisableVerificationInconclusive {
			return true
		}
	}
	return !snapshot.Enabled && snapshot.DisableReason != routersession.EndpointDisableAccessRefused
}

// writeEvent writes the access_refused event for r (rulebook Part I R-I, Metric): one INFO line,
// written at every level, with the fields accessRefusedAttrs lists, and the method for a client's
// request only. reply_head is the vendor's text and is untrusted.
func (rp *refusalPath) writeEvent(r refusal, statusText string) {
	var guid any = ""
	if r.ctx != nil {
		guid = r.ctx
	}
	attrs := accessRefusedAttrs(guid, rp.spec, rp.apiInterface, r.provider, metrics.URLFingerprint(r.url),
		statusText, r.source, r.keyOwner, refusalReplyHead(r.body, r.url))
	if r.source == refusalSourceClient {
		utils.FormatEvent(utils.LOG_INFO, EventAccessRefused, accessRefusedMessage, nil, append(attrs, utils.LogAttr("method", r.method))...)
		return
	}
	utils.FormatEvent(utils.LOG_INFO, EventAccessRefused, accessRefusedMessage, nil, attrs...)
}

// accessRefusedMessage is the access_refused line's message. Readers select the line by its event
// field, never by this text.
const accessRefusedMessage = "provider refused the router"

// accessRefusedAttrs are the fields every access_refused line carries, in order: the client
// request's GUID ("" for the router's own), the spec and interface, the provider, the url's
// fingerprint (never the url, which may hold a key), the status (the HTTP status, else the gRPC
// code), the source, whether it was the probe, the provider's key-owner and reply_head, the first
// refusalReplyHeadBytes of the body after masking. AccessRefusedCatalogEvent lists the same.
func accessRefusedAttrs(guid any, spec, apiInterface, provider, urlFingerprint, status, source, keyOwner, replyHead string) []utils.Attribute {
	return []utils.Attribute{
		utils.LogAttr("GUID", guid),
		utils.LogAttr("spec", spec),
		utils.LogAttr("api_interface", apiInterface),
		utils.LogAttr("provider", provider),
		utils.LogAttr("url", urlFingerprint),
		utils.LogAttr("status", status),
		utils.LogAttr("source", source),
		utils.LogAttr("probe", utils.JSONBool(source == refusalSourceProbe)), // R-I Metric: "probe (bool)"
		utils.LogAttr("key_owner", keyOwner),
		utils.LogAttr("reply_head", replyHead),
	}
}

// refusalReplyHead is body as the access_refused event carries it: masked (the node's address and
// any secret withheld, common.RedactNodeAddress), invalid UTF-8 replaced, cut to its first
// refusalReplyHeadBytes and control characters escaped (refusalEventText).
func refusalReplyHead(body []byte, nodeURL string) string {
	if len(body) == 0 {
		return ""
	}
	return refusalEventText(common.RedactNodeAddress(string(body), nodeURL), refusalReplyHeadBytes)
}

// refusalMethodBytes is how much of a method name the access_refused event carries: "cut to 64
// bytes with control characters escaped" (rulebook Part I R-I, a refusal scoped to one method).
const refusalMethodBytes = 64

// refusalMethod is the access_refused event's method: relay_end's name for the request (an unlisted
// api named by URL withheld as Default-REDACTED), cut and escaped as refusalEventText.
func refusalMethod(apiName string, namedByURL bool) string {
	return refusalEventText(relayEndMethod(apiName, namedByURL), refusalMethodBytes)
}

// refusalEventText is text as the access_refused event writes it: valid UTF-8, cut to its first
// limit bytes on a rune boundary, and each control character escaped as Go writes it in a quoted
// string ("\n", "\x1b"), so the line reads as literal text.
func refusalEventText(text string, limit int) string {
	text = strings.ToValidUTF8(text, "\uFFFD")
	if len(text) > limit {
		cut := limit
		for cut > 0 && !utf8.RuneStart(text[cut]) {
			cut--
		}
		text = text[:cut]
	}
	var out strings.Builder
	for _, r := range text {
		if unicode.IsControl(r) {
			quoted := strconv.QuoteRuneToASCII(r)
			out.WriteString(quoted[1 : len(quoted)-1])
			continue
		}
		out.WriteRune(r)
	}
	return out.String()
}

// refusalIn reads one relay attempt for a refusal of the router (rulebook Part I §1, C6): HTTP 401,
// 402 or 403 on any HTTP interface, whatever the body; on gRPC PERMISSION_DENIED (7) or
// UNAUTHENTICATED (16), or a gateway's HTTP 401, 402 or 403 in grpc-go's own status message. It
// returns the status (the HTTP status, else the gRPC code) and the body. The status decides alone:
// no vendor wording is read (R-0.2).
func refusalIn(result *common.RelayResult, err error, grpcProtocol bool) (statusCode int, body []byte, refused bool) {
	if err != nil {
		return refusalInError(err)
	}
	if result == nil {
		return 0, nil, false
	}
	var data []byte
	if result.Reply != nil {
		data = result.Reply.Data
	}
	if grpcProtocol {
		// The gRPC sender keeps a node's status as the attempt's StatusCode, the gRPC code, and its
		// message in the reply's GRPCNodeErrorResponse (handleGRPCError).
		if !result.IsNodeError {
			return 0, nil, false
		}
		message := string(data)
		var nodeError routersession.GRPCNodeErrorResponse
		if json.Unmarshal(data, &nodeError) == nil && nodeError.ErrorMessage != "" {
			message = nodeError.ErrorMessage
		}
		return grpcRefusal(result.StatusCode, message)
	}
	if common.RESTStatusRefusesRouter(result.StatusCode) {
		return result.StatusCode, data, true
	}
	return 0, nil, false
}

// refusalInError is refusalIn for an attempt that ended in err: an upstream's HTTP status error (the
// direct senders', the chainlib proxies', or a refused WebSocket upgrade's), a verification's
// refusal (chainlib.NodeRefusal), or a gRPC status.
func refusalInError(err error) (statusCode int, body []byte, refused bool) {
	if err == nil {
		return 0, nil, false
	}
	if refusal := chainlib.RefusalOf(err); refusal != nil {
		return refusal.Status, refusal.Body, true
	}
	if code, ok := rpcclient.HandshakeStatusCode(err); ok {
		// The upgrade's body is not read: the event's reply_head stays empty.
		if common.RESTStatusRefusesRouter(code) {
			return code, nil, true
		}
		return 0, nil, false
	}
	var clientErr rpcclient.HTTPError
	if errors.As(err, &clientErr) {
		if common.RESTStatusRefusesRouter(clientErr.StatusCode) {
			return clientErr.StatusCode, clientErr.Body, true
		}
		return 0, nil, false
	}
	var httpErr *routersession.HTTPStatusError
	if errors.As(err, &httpErr) {
		if common.RESTStatusRefusesRouter(httpErr.StatusCode) {
			return httpErr.StatusCode, httpErr.Body, true
		}
		return 0, nil, false
	}
	var grpcErr *routersession.GRPCStatusError
	if errors.As(err, &grpcErr) {
		return grpcRefusal(int(grpcErr.Code), grpcErr.Message)
	}
	if st, ok := status.FromError(err); ok && st.Code() != codes.OK {
		return grpcRefusal(int(st.Code()), st.Message())
	}
	return 0, nil, false
}

// grpcRefusal reads a gRPC status for a refusal (common.GRPCStatusRefusesRouter), with the status
// message as the body.
func grpcRefusal(code int, message string) (statusCode int, body []byte, refused bool) {
	statusCode, refused = common.GRPCStatusRefusesRouter(code, message)
	if !refused {
		return 0, nil, false
	}
	return statusCode, []byte(message), true
}

// refusalProbe is the server's probe: the latest-block read the url's tracker polls with, built for
// the url's interface and internal path the same way (endpointstate.EndpointPoller), and sent once.
// A url not tracked by design is never asked it (observe).
func (rpcss *RPCSmartRouterServer) refusalProbe(ctx context.Context, endpoint *routersession.Endpoint, conn routersession.DirectRPCConnection) error {
	_, err := endpointstate.NewEndpointPoller(endpoint, conn, rpcss.chainParser, rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface).FetchLatestBlockNum(ctx)
	return err
}

// directRPCEndpoints is the listener's urls with their providers, for the refusal path.
func (rpcss *RPCSmartRouterServer) directRPCEndpoints() []*routersession.EndpointWithDirectConnection {
	if rpcss.sessionManager == nil {
		return nil
	}
	return rpcss.sessionManager.GetAllDirectRPCEndpoints()
}

// observeRelayRefusal hands one relay attempt that the url refused to the refusal path: a client's
// request under source client, with its GUID and method, and the router's own health check under
// source poll. An attempt the client or a won race cancelled is nobody's refusal.
func (rpcss *RPCSmartRouterServer) observeRelayRefusal(
	ctx context.Context,
	session *routersession.SingleConsumerSession,
	endpoint *routersession.Endpoint,
	conn routersession.DirectRPCConnection,
	chainMessage chainlib.ChainMessage,
	requestData []byte,
	result *common.RelayResult,
	err error,
	routerHealthCheck bool,
) {
	if rpcss.refusals == nil || endpoint == nil || conn == nil || session == nil || session.Parent == nil {
		return
	}
	if err != nil && common.IsClientCancellation(err, ctx) {
		return
	}
	statusCode, body, refused := refusalIn(result, err, conn.GetProtocol() == routersession.DirectRPCProtocolGRPC)
	if !refused {
		return
	}
	r := refusal{
		provider: session.Parent.PublicAddress,
		keyOwner: session.Parent.KeyOwner,
		endpoint: endpoint,
		conn:     conn,
		source:   refusalSourcePoll,
		status:   statusCode,
		body:     body,
	}
	if !routerHealthCheck {
		r.source, r.ctx = refusalSourceClient, ctx
		if chainMessage != nil && chainMessage.GetApi() != nil {
			r.method = refusalMethod(chainMessage.GetApi().Name, requestNamedByURL(rpcss.listenEndpoint.ApiInterface, requestData))
		}
	}
	rpcss.refusals.observe(r)
}
