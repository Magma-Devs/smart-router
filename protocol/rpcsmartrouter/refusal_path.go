package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"strconv"
	"strings"
	"sync"
	"time"
	"unicode"
	"unicode/utf8"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chaintracker"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointstate"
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
//   - Probe refused: the url leaves rotation (EndpointDisableAccessRefused) and the episode
//     escalates (state="escalated", the critical alert). Probe answered: the url stays. Anything
//     else: no change; the next client refusal, or a refused poll, sends the next probe.
//   - The way back is the fault ejection's: healthy polls, then the probation a probe re-enable
//     starts (Endpoint.RecordProbeVerdict). A refusal on an url already out sends no probe and
//     changes nothing on it.
//   - An episode ends when every url it refused has answered since its last refusal and no refusal
//     from the provider arrived for the quiet window (--refusal-episode-quiet-window); or, at once,
//     when every url it refused is out for faults, removed by a check or gone from the
//     configuration. It escalates once, on the first refused probe.
//
// Refusals are read from client requests (relayInnerDirect, the router's own health check read as
// a poll) and from the tracker's polls. The boot check, re-verification and subscriptions do not
// feed it yet.

// The sources a refusal is counted under (rulebook Part I R-I, Metric: "source = client, boot,
// reverify, poll, probe, subscription").
const (
	refusalSourceClient = "client"
	refusalSourcePoll   = "poll"
	refusalSourceProbe  = "probe"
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
	endpoint *routersession.Endpoint
	conn     routersession.DirectRPCConnection
	source   string
	status   int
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
	// answered says a probe or a poll got a clean answer from the url since its last refusal.
	answered bool
}

// refusalPath is one listener's refusal path: its chain and interface, its providers' episodes and
// its urls' probes in flight.
type refusalPath struct {
	spec         string
	apiInterface string
	metrics      refusalMetrics
	probe        refusalProber
	// endpoints lists the listener's urls with their providers; the poll side reads a url's
	// providers from it, and an episode's end whether its urls are still configured.
	endpoints    func() []*routersession.EndpointWithDirectConnection
	now          func() time.Time
	probeTimeout time.Duration
	// quietWindow is how long the provider goes without a refusal before its episode can end.
	quietWindow time.Duration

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
	if rp == nil || r.endpoint == nil {
		return
	}
	if r.keyOwner == "" {
		r.keyOwner = routersession.KeyOwnerUnknown
	}
	url := r.endpoint.NetworkAddress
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
		// The provider's key-owner changed with a configuration reload: its series moves with it.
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
	held.endpoint, held.answered = r.endpoint, false
	if r.source == refusalSourceProbe || rp.probe == nil || r.conn == nil || !r.endpoint.IsEnabled() {
		// The probe's own refusal is the probe's verdict, not a reason for another. A url already
		// out of rotation is not probed: its polls are its way back (rulebook Part I R-I, "a refusal
		// on an ejected url does not reset its probe backoff").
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
		rp.mu.Unlock()
	}()
	ctx, cancel := context.WithTimeout(context.Background(), rp.probeTimeout)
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
		// A timeout, a 5xx, a 429, a bare 4xx: no change (rulebook Part I R-I). The next client
		// refusal, or a refused poll, sends the next probe.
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
			source: refusalSourcePoll, status: statusCode, body: body,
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
// second way needs no quiet window. The probe loop calls it once per cycle.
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
	var configured map[*routersession.Endpoint]struct{}
	if rp.endpoints != nil {
		configured = map[*routersession.Endpoint]struct{}{}
		for _, ep := range rp.endpoints() {
			if ep != nil && ep.Endpoint != nil {
				configured[ep.Endpoint] = struct{}{}
			}
		}
	}
	now := rp.now()
	rp.mu.Lock()
	defer rp.mu.Unlock()
	for provider, episode := range rp.episodes {
		var reason string
		switch {
		case everyRefusedURL(episode, func(held *refusedURL) bool { return refusedURLGone(held, configured) }):
			reason = "out for another reason"
		case now.Sub(episode.lastRefusal) >= rp.quietWindow && everyRefusedURL(episode, func(held *refusedURL) bool { return held.answered }):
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
func everyRefusedURL(episode *refusalEpisode, holds func(*refusedURL) bool) bool {
	for _, held := range episode.urls {
		if !holds(held) {
			return false
		}
	}
	return true
}

// refusedURLGone says one refused url left the episode's reach another way: it is out of rotation
// for faults (an event-slot reason other than the refusal), held out by a check
// (verification-inconclusive), or gone from the configuration, a url a check refused included
// (configured is nil when the listener's urls cannot be read). A url out because its block stopped
// moving is not: that is neither a fault ejection nor a check.
func refusedURLGone(held *refusedURL, configured map[*routersession.Endpoint]struct{}) bool {
	if configured != nil {
		if _, ok := configured[held.endpoint]; !ok {
			return true
		}
	}
	snapshot := held.endpoint.HealthSnapshot()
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
	attrs := accessRefusedAttrs(guid, rp.spec, rp.apiInterface, r.provider, metrics.URLFingerprint(r.endpoint.NetworkAddress),
		statusText, r.source, r.keyOwner, refusalReplyHead(r.body, r.endpoint.NetworkAddress))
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

// refusalInError is refusalIn for an attempt that ended in err: an upstream's HTTP status error, or a
// gRPC status.
func refusalInError(err error) (statusCode int, body []byte, refused bool) {
	if err == nil {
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

// grpcRefusal reads a gRPC status for a refusal: code 7 or 16, or a gateway's HTTP 401, 402 or 403 in
// grpc-go's "unexpected HTTP status code received from server" message, read as the error record
// reads it (common.ReadGRPCReply), whatever code grpc-go gave it.
func grpcRefusal(code int, message string) (statusCode int, body []byte, refused bool) {
	if code == int(codes.PermissionDenied) || code == int(codes.Unauthenticated) {
		return code, []byte(message), true
	}
	if code == int(codes.OK) {
		return 0, nil, false
	}
	if _, records := common.ReadGRPCReply(code, message, nil, false); len(records) > 0 && common.RESTStatusRefusesRouter(records[0].Status) {
		return records[0].Status, []byte(message), true
	}
	return 0, nil, false
}

// refusalProbe is the server's probe: the latest-block read the url's tracker polls with, built for
// the url's interface and internal path the same way (endpointstate.EndpointPoller), and sent once.
// A url whose spec has no latest-block read cannot be probed: the probe fails, which is no change.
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
