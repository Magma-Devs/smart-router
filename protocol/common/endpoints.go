package common

import (
	"bytes"
	"context"
	"fmt"
	"net/url"
	"path/filepath"
	"slices"
	"sort"
	"strings"
	"time"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
)

const (
	URL_QUERY_PARAMETERS_SEPARATOR_FROM_PATH        = "?"
	URL_QUERY_PARAMETERS_SEPARATOR_OTHER_PARAMETERS = "&"
	IP_FORWARDING_HEADER_NAME                       = "X-Forwarded-For"
	PROVIDER_ADDRESS_HEADER_NAME                    = "Router-Provider-Address"
	RETRY_COUNT_HEADER_NAME                         = "Router-Retries"
	PROVIDER_LATEST_BLOCK_HEADER_NAME               = "Provider-Latest-Block"
	GUID_HEADER_NAME                                = "Router-Guid"
	ERRORED_PROVIDERS_HEADER_NAME                   = "Router-Errored-Providers"
	NODE_ERRORS_PROVIDERS_HEADER_NAME               = "Router-Node-Errors-Providers"
	REPORTED_PROVIDERS_HEADER_NAME                  = "Router-Reported-Providers"
	RELAY_PROTOCOL_HEADER_NAME                      = "Router-Relay-Protocol"
	USER_REQUEST_TYPE                               = "router-user-request-type"
	STATEFUL_API_HEADER                             = "router-stateful-api"
	STATEFUL_ALL_PROVIDERS_HEADER_NAME              = "router-fast-tx-participants"
	REQUESTED_BLOCK_HEADER_NAME                     = "router-parsed-requested-block"
	// WRITE_OUTCOME_HEADER_NAME names a write's verdict across the copies it was sent to (Part I
	// R-L). On GraphQL (MAG-5122): accepted, unknown, rejected or not_sent; the one GraphQL write
	// reply without it is a node's reply forwarded on a chain whose write rows have not shipped
	// (MAG-4909 ships Sui's). On JSON-RPC and Tendermint RPC (MAG-5232): "unknown" when a copy may
	// have run (a 429 among them), "rejected" when every copy was refused by status (401, 402,
	// 403), and "not_sent" when no byte of it left the router. A node's own JSON-RPC answer that is
	// forwarded carries none, until the chain's write rows ship. Absent on a read and on a REST
	// write (MAG-5256). On a batch, one the router splits (a write and a read), a batch of writes
	// alone, and the router's refusal of a batch that holds a write (MAG-5279), it is one value per
	// request in the batch's order, notifications included, "-" for a read, comma-separated, the first
	// 100 and then "see-log" (Part I §2 and R-O): "-, accepted" for [read, write], "unknown, unknown"
	// for two writes that may have run.
	WRITE_OUTCOME_HEADER_NAME = "Router-Write-Outcome"
	// TX_HASH_HEADER_NAME carries the transaction's hash beside Router-Write-Outcome, when the router
	// can compute it from the request with the chain's formula: EVM's keccak-256 of the raw
	// transaction, Solana's first signature (MAG-5232), Sui's digest (MAG-5122). On a split batch it is
	// a list as Router-Write-Outcome's is: for each write the hash its part stated, or the hash the
	// router's element for it carries, computed from the write alone; "-" for a read, for a write
	// forwarded with its node's element and no hash, and for a write whose chain has no formula; absent
	// when no write has one. A batch of writes alone that is not split carries none: the router
	// computes no hash for a batch.
	TX_HASH_HEADER_NAME = "Router-Tx-Hash"
	// ROUTER_ERROR_HEADER_NAME carries, in the trailers of a reply the gRPC listener writes itself to a
	// call, the router error's name: one of chainlib.RouterReplyCodes, the names JSON-RPC publishes in
	// error.data.router_error (MAG-5131; Part I R-C). The reply's status carries the same name as the
	// reason of a google.rpc.ErrorInfo detail, for a client that reads status details; the trailer is
	// for one that cannot (gRPC-Web, Node.js). A node's reply the router passes on never carries it,
	// so it tells the router's reply from a node's with the same status. An open server stream the
	// router ends itself does not carry it yet, nor does the health service's NOT_FOUND for an
	// unknown service name (grpcproxy.RouterReplyError lists the replies that do).
	ROUTER_ERROR_HEADER_NAME = "Router-Error"
	// WRITE_REPLY_PER_REQUEST names the shape of the router's own reply to a JSON-RPC or Tendermint
	// RPC batch that holds a write (MAG-5232): a batch reply, each request with an id answered under
	// its id by its kind, a write with the outcome reply and a read with the router's no-answer error.
	// No reply carries the value: a router source that declares it is a build that answers a batch so,
	// which a test suite reading this file can tell apart from one that does not.
	WRITE_REPLY_PER_REQUEST = "per-request"
	// WRITE_BATCH_READ_REPLY_COMPACT names the shape of a read's object in that batch reply (MAG-5939):
	// a compact JSON-RPC error, its code, a short sentence about the request, and data with
	// router_error alone (the code's name), on a WebSocket frame the guid too. Each write's object is
	// the full outcome reply, write_outcome and guid among its data. On HTTP the batch's guid is in
	// Router-Guid. No reply carries the value: a router source that declares it is a build that answers
	// a batch so, which a test suite reading this file can tell apart from one that does not.
	WRITE_BATCH_READ_REPLY_COMPACT = "compact"
	// WRITE_ANSWER_FORWARDED_ALLOWLIST names the rule that reads a JSON-RPC or Tendermint RPC write
	// copy's reply under a status other than a 2xx, 401, 402, 403 and 429 (MAG-5232): it is the node's
	// answer, which goes back as it came, only when the registry flags its verdict
	// (RouterError.WriteAnswerForwarded) and does not hold it from a write's answer under a status
	// (writeAnswersHeldUnderAStatus, MAG-6471), and a copy that may have run makes the outcome unknown
	// before a reply that says the slot is used is read. No reply carries the value: a router source
	// that declares it is a build that reads a write's replies so, which a test suite reading this
	// file can tell apart from one that does not.
	WRITE_ANSWER_FORWARDED_ALLOWLIST = "allowlist"
	IDENTIFIED_NODE_ERROR_HEADER     = "router-identified-node-error"
	HEDGE_TRIGGERED_HEADER           = "router-hedge-triggered"
	SMART_ROUTER_VERSION_HEADER_NAME = "Router-Version"
	// EXTENSION_UNAVAILABLE_HEADER_NAME lists, comma-separated, the extensions the caller asked for
	// with router-extension that no node on this router offers, and, on a request that holds a write,
	// which takes none, every extension it would have taken, named or added by the router. The request
	// was served WITHOUT them — e.g. from a non-archive node — so a caller that needs the extension
	// must not trust the answer (MAG-3935). Otherwise an extension the router adds on its own, such as
	// archive for an eth_call deep behind the head, is never listed: the caller did not ask for it.
	EXTENSION_UNAVAILABLE_HEADER_NAME = "Router-Extension-Unavailable"
	// RELAY_TIMEOUT_APPLIED_HEADER_NAME answers a request that carried router-relay-timeout with the
	// attempt window the router actually used, as a Go duration (MAG-3600). See
	// appendHeadersToRelayResult.
	RELAY_TIMEOUT_APPLIED_HEADER_NAME = "Router-Relay-Timeout-Applied"
	// CACHE_BACKEND_HEADER_NAME names the cache backend that served a hit — the
	// cache-be address, or the RESP node actually dialled (the current master
	// under sentinel, the touched shard under cluster). Debug-only: it exposes
	// internal infrastructure addresses, so it is emitted ONLY under
	// --debug-relays, never to ordinary clients.
	CACHE_BACKEND_HEADER_NAME = "Router-Cache-Backend"
	// CACHE_TIER_HEADER_NAME names the cache tier that served the response
	// ("primary" | "secondary" | "none"), and CACHE_OUTCOME_HEADER_NAME gives what
	// each tier did ("primary=miss,secondary=error"). Both are emitted together
	// whenever the request carried the router-debug-relay directive — see
	// CacheLookupReport for why a header rather than the cache_tier counter, and note
	// that unlike CACHE_BACKEND_HEADER_NAME above these values name no infrastructure,
	// which is what makes a client-settable directive an acceptable gate for them.
	CACHE_TIER_HEADER_NAME    = "Router-Cache-Tier"
	CACHE_OUTCOME_HEADER_NAME = "Router-Cache-Outcome"
	// CACHE_MERGE_HEADER_NAME says whether the request waited for another request's answer to
	// its cache key, and how the wait ended ("pod=served"), "none" when it did not wait
	// (CacheMerge.HeaderValue). A router run with --inflight-merge emits it under the
	// router-debug-relay directive, beside the two above; it names nothing internal either.
	CACHE_MERGE_HEADER_NAME = "Router-Cache-Merge"
	// these headers need to be lowercase
	BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME = "router-providers-block"
	RELAY_TIMEOUT_HEADER_NAME             = "router-relay-timeout"
	EXTENSION_OVERRIDE_HEADER_NAME        = "router-extension" // RequestedExtensionNames reads its value
	FORCE_CACHE_REFRESH_HEADER_NAME       = "router-force-cache-refresh"
	DEBUG_RELAY                           = "router-debug-relay"
	LB_UNIQUE_ID_HEADER                   = "router-lb-unique-id"
	SELECTION_STATS_HEADER_NAME           = "router-selection-stats"
	STICKINESS_HEADER_NAME                = "router-stickiness"
	// SELECT_PROVIDER_HEADER_NAME names the one provider that answers the request, by its name in the
	// router's config: a primary (direct-rpc) or a backup (backup-direct-rpc) provider (MAG-6802). A
	// backup is reached by name also while the primaries are healthy. A request without the header
	// still reaches a backup only when no primary can serve it.
	SELECT_PROVIDER_HEADER_NAME = "router-select-provider"
	// SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME, set to "true" next to router-select-provider, loosens
	// the selection to the first attempt only: the named provider is tried first, and a retry, a
	// hedge or the consistency gate may then use the rest of the pool. Without it
	// router-select-provider is a strict pin: the named provider answers or the request fails, with
	// no retry, hedge or consistency-gate reroute on another provider (MAG-5711). router-stickiness
	// is always strict, and this header does not loosen it.
	SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME     = "router-select-provider-allow-retry"
	CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS    = "router-cross-validation-max-participants"
	CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD = "router-cross-validation-agreement-threshold"
	// CROSS_VALIDATION_HEADER_GROUPS names the provider groups (group-label values, separated by
	// commas) a cross-validated request may ask. A provider of any other group, primary or backup,
	// is left out of that request, the way router-providers-block leaves a named provider out. It
	// changes who can be asked and nothing else: the two numbers and an operator's policy apply
	// to the providers that remain. On a request that is not cross-validated it is refused, so a
	// caller never takes an answer from any provider for a filtered one. The exception is where the
	// caller's cross-validation headers are ignored altogether, a method in the stateful category, a
	// method with forbid-caller-cv and a subscription: there this header is ignored with them. The
	// caller tells by router-cross-validation-all-providers on the reply, which lists the providers
	// asked: it is absent, or it lists a provider outside the named groups (MAG-6214).
	CROSS_VALIDATION_HEADER_GROUPS = "router-cross-validation-groups"
	// CROSS_VALIDATION_HEADER_COMPARE_FIELD names one field of the reply by its path ("result.hash").
	// The router then compares that field alone, and a reply without it never counts toward agreement.
	// An operator's policy that mandates cross-validation for the method wins: the header is ignored
	// and the whole reply is compared. CROSS_VALIDATION_COMPARED_FIELD_HEADER on the reply names the
	// field that was compared, and is absent when the whole reply was (MAG-6645).
	CROSS_VALIDATION_HEADER_COMPARE_FIELD         = "router-cross-validation-compare-field"
	CROSS_VALIDATION_COMPARED_FIELD_HEADER        = "router-cross-validation-compared-field"
	CROSS_VALIDATION_ALL_PROVIDERS_HEADER_NAME    = "router-cross-validation-all-providers"
	CROSS_VALIDATION_STATUS_HEADER_NAME           = "router-cross-validation-status"
	CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER    = "router-cross-validation-agreeing-providers"
	CROSS_VALIDATION_DISAGREEING_PROVIDERS_HEADER = "router-cross-validation-disagreeing-providers"
	// Providers that were queried but whose response had not arrived when the quorum early-exit built the
	// reply (MAG-2187). Disagreeing-providers lists only dissent the router actually received; an empty
	// disagreeing header must mean "everyone we heard from agreed", never "we didn't hear everyone" — this
	// header carries the "didn't hear" part explicitly. Their late responses are compared against the
	// consensus asynchronously (straggler watcher) and recorded via log + metric.
	CROSS_VALIDATION_PENDING_PROVIDERS_HEADER = "router-cross-validation-pending-providers"
	CROSS_VALIDATION_FAILURE_REASON_HEADER    = "router-cross-validation-failure-reason"
	// On a failed quorum, the largest set of providers that returned the same response, and its size
	// (MAG-2192). Additive to disagreeing-providers, which keeps listing every successful provider: a
	// plurality below the client's agreement threshold is NOT a consensus, so it must not turn the
	// minority into the accused. These say who formed the plurality without claiming it is right.
	// plurality-providers is empty on a tie, which has no plurality.
	CROSS_VALIDATION_PLURALITY_SIZE_HEADER      = "router-cross-validation-plurality-size"
	CROSS_VALIDATION_PLURALITY_PROVIDERS_HEADER = "router-cross-validation-plurality-providers"
	// send http request to /router/health to see if the process is up - (ret code 200)
	DEFAULT_HEALTH_PATH                                     = "/router/health"
	MAXIMUM_ALLOWED_TIMEOUT_EXTEND_MULTIPLIER_BY_THE_CLIENT = 4
)

// FORCE_CACHE_REFRESH_SKIPS names what a request carrying FORCE_CACHE_REFRESH_HEADER_NAME skips: the
// cache lookup and the cache write, so a refresh changes nothing another caller is served
// (MAG-1765). Nothing in the router reads it. A test suite reads its declaration in a router's
// source to tell a build with this contract from an older one, whose refresh still wrote.
const FORCE_CACHE_REFRESH_SKIPS = "lookup and write"

// Legacy cached node-error marker. Cache writers from the upstream lineage embed this exact JSON
// fragment as the Error_GUID value when storing a node-error payload; on a cache hit
// the router substitutes the current request's GUID for the placeholder before
// serving. No producer exists in this repository — the constants preserve byte-exact
// compatibility with entries written by other lineages, and are the fallback signal
// for entry kind when a cache backend predates CacheRelayReply.IsNodeError.
const (
	CachedErrorGUIDKeyPrefix   = `"Error_GUID":"`
	CachedErrorGUIDPlaceholder = CachedErrorGUIDKeyPrefix + `CACHED_ERROR"`
)

// Cross-validation failure reasons, surfaced via CROSS_VALIDATION_FAILURE_REASON_HEADER so clients and
// metrics can distinguish why cross-validation failed — both quorum-time (a quorum was not reached) and
// request-time (the candidate set could not even be assembled).
const (
	// Quorum-time reasons: responses came back but did not form an acceptable quorum. A retry against a
	// different provider set may succeed.
	CrossValidationReasonInsufficientResponses = "insufficient-responses" // fewer successful responses than the agreement threshold
	CrossValidationReasonNoAgreement           = "no-agreement"           // enough responses, but none agreed up to the threshold
	CrossValidationReasonDiversityUnmet        = "diversity-unmet"        // a quorum agreed, but did not span the required number of groups
	CrossValidationReasonCompareFieldMissing   = "compare-field-missing"  // enough responses, but none carries the one field the request compares (MAG-6645)

	// Request-time (structural) reasons: the request was aborted before any relay completed because the
	// candidate provider set cannot satisfy the policy. Unlike the quorum-time reasons, a retry against
	// the same router will NOT help — the fleet structurally lacks the providers/groups — so the client
	// should fall back rather than retry.
	CrossValidationReasonInsufficientCapacity = "insufficient-capacity" // too few candidate providers/sessions for max-participants or the threshold
	CrossValidationReasonInsufficientGroups   = "insufficient-groups"   // too few distinct candidate groups for min-groups

	// Per-group-quorum reason (quorum-time): too few groups reached their own internal quorum, or the
	// per-group winners disagreed across groups. Distinct from diversity-unmet (which is about one
	// cross-group consensus spanning groups).
	CrossValidationReasonGroupQuorumUnmet = "group-quorum-unmet"
)

// Cross-validation straggler outcomes (MAG-2187): how a provider that was still in flight at the quorum
// early-exit reply (listed in CROSS_VALIDATION_PENDING_PROVIDERS_HEADER) eventually resolved. A closed
// enum — it labels the straggler metric, so the series stays bounded.
const (
	CrossValidationStragglerOutcomeAgreed        = "agreed"         // late response matched the reached consensus
	CrossValidationStragglerOutcomeDisagreed     = "disagreed"      // late response conflicted with the reached consensus
	CrossValidationStragglerOutcomeNodeError     = "node-error"     // late response was a node error
	CrossValidationStragglerOutcomeProtocolError = "protocol-error" // relay failed (transport error / relay timeout)
	CrossValidationStragglerOutcomeNotReceived   = "not-received"   // nothing arrived before the watcher deadline
)

// INTERNAL_PROBE_HEADER_NAME marks a request sent by our own monitoring (the hub's serving probes)
// rather than by a customer. Its presence is the signal; the value is ignored. Such a request is
// routed and answered like any other, but it does not count as activity for idle mode, so a probed
// chain can still go idle (MAG-4797). It is a directive header: stripped before the request is
// forwarded upstream and before the cache key is built.
const INTERNAL_PROBE_HEADER_NAME = "router-internal-probe"

var SPECIAL_DIRECTIVE_HEADERS = map[string]struct{}{
	BLOCK_PROVIDERS_ADDRESSES_HEADER_NAME:       {},
	RELAY_TIMEOUT_HEADER_NAME:                   {},
	EXTENSION_OVERRIDE_HEADER_NAME:              {},
	FORCE_CACHE_REFRESH_HEADER_NAME:             {},
	DEBUG_RELAY:                                 {},
	STICKINESS_HEADER_NAME:                      {},
	SELECT_PROVIDER_HEADER_NAME:                 {},
	SELECT_PROVIDER_ALLOW_RETRY_HEADER_NAME:     {},
	INTERNAL_PROBE_HEADER_NAME:                  {},
	CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    {},
	CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: {},
	CROSS_VALIDATION_HEADER_GROUPS:              {},
	CROSS_VALIDATION_HEADER_COMPARE_FIELD:       {},
}

type UserData struct {
	ClientIp string
	DappId   string
}

type NodeUrl struct {
	Url               string        `yaml:"url,omitempty" json:"url,omitempty" mapstructure:"url"`
	InternalPath      string        `yaml:"internal-path,omitempty" json:"internal-path,omitempty" mapstructure:"internal-path"`
	AuthConfig        AuthConfig    `yaml:"auth-config,omitempty" json:"auth-config,omitempty" mapstructure:"auth-config"`
	IpForwarding      bool          `yaml:"ip-forwarding,omitempty" json:"ip-forwarding,omitempty" mapstructure:"ip-forwarding"`
	Timeout           time.Duration `yaml:"timeout,omitempty" json:"timeout,omitempty" mapstructure:"timeout"`
	Addons            []string      `yaml:"addons,omitempty" json:"addons,omitempty" mapstructure:"addons"`
	SkipVerifications []string      `yaml:"skip-verifications,omitempty" json:"skip-verifications,omitempty" mapstructure:"skip-verifications"`
	Methods           []string      `yaml:"methods,omitempty" json:"methods,omitempty" mapstructure:"methods"`
	// StandaloneAddons declares that this url serves ONLY the collections its
	// `addons` name, instead of those plus the spec's base collection.
	//
	// It exists because a spec's add-on can mean either of two things and the
	// spec model cannot tell them apart. Usually an add-on EXTENDS the base
	// surface — an archive node still answers everything a full node does — and
	// inheriting the base collection's verifications is right. But Acala,
	// Litentry/Heima and peaq use an add-on as a DISJOINT surface: Substrate in
	// the base collection, EVM in an `evm` add-on, served by different
	// infrastructure with no method in common. There, inheriting the base
	// collection asks the node to be something it never claimed to be, and the
	// resulting failure costs the provider its place (MAG-3296).
	//
	// Default false, so every existing deployment keeps inheriting. Only an
	// operator knows which of the two a given url is, which is why this is
	// configuration and not inference — until the spec model can say it, at
	// which point this becomes redundant rather than wrong.
	//
	// Ignored on a url that declares no addons: there would be nothing left to
	// serve.
	StandaloneAddons bool `yaml:"standalone-addons,omitempty" json:"standalone-addons,omitempty" mapstructure:"standalone-addons"`
	// GrpcConfig holds gRPC-specific configuration for direct gRPC connections (smart router)
	GrpcConfig GrpcConfig `yaml:"grpc-config,omitempty" json:"grpc-config,omitempty" mapstructure:"grpc-config"`
	// AcceptEncoding is the Accept-Encoding the router sends this url's upstream:
	// AcceptEncodingIdentity (the default, also when empty) or AcceptEncodingGzip.
	// Only http(s) urls read it.
	//
	// Off by default because inflating is CPU the router pays for. On the eth
	// router, production pprof put 30-39% of CPU in the decode path, and asking for
	// identity halved its cores (MAG-1589). Gzip pays where replies are large and
	// reading them is what saturates: a Solana block is megabytes of JSON that gzip
	// shrinks several times over, and every byte saved is one that TLS, the HTTP/2
	// read loop and the socket buffers never carry (MAG-3844). Only a measurement
	// says which of the two an upstream is, so it is set per url.
	//
	// Setting the header by hand turns off net/http's transparent decoding, so the
	// router inflates gzip replies itself.
	AcceptEncoding string `yaml:"accept-encoding,omitempty" json:"accept-encoding,omitempty" mapstructure:"accept-encoding"`
}

// The values NodeUrl.AcceptEncoding takes.
const (
	AcceptEncodingIdentity = "identity"
	AcceptEncodingGzip     = "gzip"
)

// UpstreamAcceptEncoding returns the Accept-Encoding to send this url's upstream:
// AcceptEncodingGzip when the url opted in, AcceptEncodingIdentity otherwise. Never
// empty, because an empty Accept-Encoding hands the choice back to net/http, which
// asks for gzip and decodes it on the path MAG-1589 took out.
func (nurl *NodeUrl) UpstreamAcceptEncoding() string {
	if strings.EqualFold(strings.TrimSpace(nurl.AcceptEncoding), AcceptEncodingGzip) {
		return AcceptEncodingGzip
	}
	return AcceptEncodingIdentity
}

// ValidateAcceptEncoding refuses an accept-encoding the router does not implement.
// An unknown value is an error rather than identity: whoever set it expects the
// upstream to compress, and a silent identity would make any measurement of it
// read as "no difference". The error names the url by its fingerprint (URLFingerprint).
func (nurl *NodeUrl) ValidateAcceptEncoding() error {
	switch strings.ToLower(strings.TrimSpace(nurl.AcceptEncoding)) {
	case "", AcceptEncodingIdentity, AcceptEncodingGzip:
		return nil
	}
	return fmt.Errorf("node url %s: unsupported accept-encoding %q, use %q or %q",
		URLFingerprint(nurl.Url), nurl.AcceptEncoding, AcceptEncodingIdentity, AcceptEncodingGzip)
}

// SkipVerificationsWildcard is the sentinel a node-url's skip-verifications list can carry
// to suppress every verification the spec defines for that url, without enumerating
// each name. Follows the wildcard idiom the cors-* flags already use.
//
// It must be quoted in YAML (`skip-verifications: ["*"]`) — a bare * opens an alias.
const SkipVerificationsWildcard = "*"

// ShouldSkipVerification reports whether this node-url's skip-verifications list
// suppresses the named verification, honouring the SkipVerificationsWildcard wildcard.
//
// Callers must consult this before doing ANY work on behalf of a verification —
// including the shared latest-block fetch that several verifications depend on.
// Probing an upstream for a verification that is about to be skipped is what made
// skip-verifications fail to actually skip.
func (nurl NodeUrl) ShouldSkipVerification(name string) bool {
	return slices.Contains(nurl.SkipVerifications, SkipVerificationsWildcard) ||
		slices.Contains(nurl.SkipVerifications, name)
}

// ServesBaseCollection reports whether this url answers for the spec's base
// collection in addition to whatever its addons name. True for every url that
// has not opted out — see StandaloneAddons.
func (nurl NodeUrl) ServesBaseCollection() bool {
	return ServesBaseCollection(nurl.StandaloneAddons, len(nurl.Addons))
}

// ServesBaseCollection is the predicate behind NodeUrl.ServesBaseCollection, shared with
// the session layer's Endpoint, which carries copies of the same two fields: a url serves
// the base collection unless it declared standalone add-ons and named at least one.
func ServesBaseCollection(standaloneAddons bool, addonCount int) bool {
	return !standaloneAddons || addonCount == 0
}

func (nurl NodeUrl) String() string {
	urlStr := nurl.UrlStr()

	if len(nurl.Addons) > 0 {
		return urlStr + ", addons: (" + strings.Join(nurl.Addons, ",") + ")" + ", internal-path: " + nurl.InternalPath
	}
	return urlStr
}

// UrlStr renders the node-url for display — logs, error text, the health
// command. It keeps scheme://host[:port] and drops the rest, because vendors put
// the api key in the userinfo, the path (".../v2/<key>") or the query. Never use
// it to dial; NodeUrl.Url is the address.
func (nurl *NodeUrl) UrlStr() string {
	return utils.RedactURL(nurl.Url)
}

func (url *NodeUrl) GetAuthHeaders() map[string]string {
	return url.AuthConfig.AuthHeaders
}

func (url *NodeUrl) SetAuthHeaders(ctx context.Context, headerSetter func(string, string)) {
	for header, headerValue := range url.AuthConfig.AuthHeaders {
		headerSetter(header, headerValue)
	}
}

func (url *NodeUrl) SetIpForwardingIfNecessary(ctx context.Context, headerSetter func(string, string)) {
	if !url.IpForwarding {
		// not necessary
		return
	}
	peerAddress := GetIpFromGrpcContext(ctx)
	if peerAddress != "" {
		headerSetter(IP_FORWARDING_HEADER_NAME, peerAddress)
	}
}

func (url *NodeUrl) LowerContextTimeoutWithDuration(ctx context.Context, timeout time.Duration) (context.Context, context.CancelFunc) {
	if url == nil || url.Timeout <= 0 {
		return CapContextTimeout(ctx, timeout)
	}
	return CapContextTimeout(ctx, timeout+url.Timeout)
}

func (url *NodeUrl) LowerContextTimeout(ctx context.Context, processingTimeout time.Duration) (context.Context, context.CancelFunc) {
	// allowing the consumer's context to increase the timeout by up to x2
	// this allows the consumer to get extra timeout than the spec up to a threshold so
	// the provider wont be attacked by infinite context timeout
	processingTimeout *= MAXIMUM_ALLOWED_TIMEOUT_EXTEND_MULTIPLIER_BY_THE_CLIENT
	if url == nil || url.Timeout <= 0 {
		return CapContextTimeout(ctx, processingTimeout)
	}
	return CapContextTimeout(ctx, processingTimeout+url.Timeout)
}

type AuthConfig struct {
	AuthHeaders   map[string]string `yaml:"auth-headers,omitempty" json:"auth-headers,omitempty" mapstructure:"auth-headers"`
	AuthQuery     string            `yaml:"auth-query,omitempty" json:"auth-query,omitempty" mapstructure:"auth-query"`
	UseTLS        bool              `yaml:"use-tls,omitempty" json:"use-tls,omitempty" mapstructure:"use-tls"`
	AllowInsecure bool              `yaml:"allow-insecure,omitempty" json:"allow-insecure,omitempty" mapstructure:"allow-insecure"`
	KeyPem        string            `yaml:"key-pem,omitempty" json:"key-pem,omitempty" mapstructure:"key-pem"`
	CertPem       string            `yaml:"cert-pem,omitempty" json:"cert-pem,omitempty" mapstructure:"cert-pem"`
	CaCert        string            `yaml:"cacert-pem,omitempty" json:"cacert-pem,omitempty" mapstructure:"cacert-pem"`
}

func (ac *AuthConfig) GetUseTls() bool {
	if ac == nil {
		return false
	}
	return ac.UseTLS
}

// File containing client certificate (public key), to present to the
// server. + File containing client private key, to present to the server.
func (ac *AuthConfig) GetLoadingCertificateParams() (string, string) {
	if ac == nil {
		return "", ""
	}
	if ac.KeyPem == "" || ac.CertPem == "" {
		return "", ""
	}
	return ac.KeyPem, ac.CertPem
}

// File containing trusted root certificates for verifying the server.
func (ac *AuthConfig) GetCaCertificateParams() string {
	if ac == nil {
		return ""
	}
	return ac.CaCert
}

func (ac *AuthConfig) AddAuthPath(url string) string {
	// there is no auth provided
	if ac.AuthQuery == "" {
		return url
	}
	// AuthPath is expected to be added as a uri optional parameter
	if strings.Contains(url, "?") {
		// there are already optional parameters
		return url + URL_QUERY_PARAMETERS_SEPARATOR_OTHER_PARAMETERS + ac.AuthQuery
	}
	// path doesn't have query parameters
	return url + URL_QUERY_PARAMETERS_SEPARATOR_FROM_PATH + ac.AuthQuery
}

// GrpcConfig holds gRPC-specific configuration for direct gRPC connections.
// Used by the smart router for direct connections to gRPC endpoints (Cosmos SDK, Solana, etc.)
type GrpcConfig struct {
	// MaxReceiveMessageSize overrides the upstream response limit in bytes. Zero keeps 512 MiB.
	MaxReceiveMessageSize int `yaml:"max-receive-message-size,omitempty" json:"max-receive-message-size,omitempty" mapstructure:"max-receive-message-size"`

	// DescriptorSource specifies how to obtain protobuf descriptors for dynamic message handling.
	// Options:
	//   - "reflection" (default): Use gRPC server reflection to auto-discover proto definitions.
	//     The node's own service list answers, with no lookup, for services it does not list.
	//     After each read of the list, the first lookup of a service the list leaves out asks the
	//     node for it all the same, so a service the node serves and describes but leaves out of
	//     its list is still found. Another such service asked for before the next read gets no
	//     definition from that node until then, at most one ReflectionTimeout (a JSON request is
	//     tried on another provider meanwhile). "hybrid" with no usable descriptor-set-path falls
	//     back to reflection, and the list is used the same way.
	//   - "file": Load from a pre-compiled FileDescriptorSet (.pb file). Reflection is
	//     never queried, so this works against nodes that do not serve it at all.
	//   - "hybrid": Resolve from the file first, fall back to reflection for symbols the
	//     descriptor set does not contain.
	//
	// Hybrid is file-first, not reflection-first: the deployments that need it are the
	// ones whose upstream reflection is absent, partial, or rate-limited, so asking the
	// node first would pay that cost on every lookup before arriving at an answer that
	// was on local disk the whole time.
	DescriptorSource string `yaml:"descriptor-source,omitempty" json:"descriptor-source,omitempty" mapstructure:"descriptor-source"`

	// DescriptorSetPath is the path to a FileDescriptorSet file (.pb or .prototxt).
	// Required when DescriptorSource is "file" or "hybrid".
	// Can be absolute path or relative to the working directory.
	//
	// The descriptor set is static — it describes the API as of the commit it was built
	// from. If a node upgrade adds rpcs or fields the spec starts using, rebuild it, or
	// those methods fail with "symbol not found" in "file" mode. Record the source repo
	// and commit when building, and version the file next to the config referencing it.
	DescriptorSetPath string `yaml:"descriptor-set-path,omitempty" json:"descriptor-set-path,omitempty" mapstructure:"descriptor-set-path"`

	// ReflectionTimeout is the timeout for each gRPC reflection query, when DescriptorSource is
	// "reflection" or "hybrid".
	// Default: 5s
	//
	// It is also how long the router remembers what the node does not describe: a service or a
	// type the node said it does not describe ("reflection" and "hybrid"), and a method missing
	// from a service the router has read (every mode, "file" included). Where the node's
	// reflection is its whole descriptor source, it is also how long a read of the node's service
	// list is used (see DescriptorSource). A service the node starts describing is found within
	// about one reflection-timeout.
	//
	// It also bounds what the router asks a node's reflection. Once the node answers that it
	// serves no reflection, it is not asked again for one reflection-timeout. A name the node's
	// service list does not name is looked up one at a time per resolver, each waiting at most
	// one reflection-timeout for its turn; one that waits longer gets no definition from that
	// node, and a JSON request is tried on another provider. Each url has two resolvers, the
	// unary connection's and the subscription stream pool's, so a url carries at most two such
	// lookups at once. A service the node's list names, a name the descriptor set holds, and a
	// name in a file the router already holds are not held to that.
	ReflectionTimeout time.Duration `yaml:"reflection-timeout,omitempty" json:"reflection-timeout,omitempty" mapstructure:"reflection-timeout"`

	// AllowInsecure permits grpc:// (non-TLS) connections.
	// Should only be enabled for local development/testing.
	// Default: false (only grpcs://, or grpc:// with auth-config use-tls). A url that needs it and does
	// not set it is refused at boot (routersession.GRPCConfigRefusals).
	AllowInsecure bool `yaml:"allow-insecure,omitempty" json:"allow-insecure,omitempty" mapstructure:"allow-insecure"`
}

// GrpcDescriptorSource constants for DescriptorSource field
const (
	GrpcDescriptorSourceReflection = "reflection"
	GrpcDescriptorSourceFile       = "file"
	GrpcDescriptorSourceHybrid     = "hybrid"
)

// GetDescriptorSource returns the descriptor source, defaulting to "reflection"
func (gc *GrpcConfig) GetDescriptorSource() string {
	if gc == nil || gc.DescriptorSource == "" {
		return GrpcDescriptorSourceReflection
	}
	return gc.DescriptorSource
}

// GetReflectionTimeout returns the reflection timeout, defaulting to 5 seconds
func (gc *GrpcConfig) GetReflectionTimeout() time.Duration {
	if gc == nil || gc.ReflectionTimeout <= 0 {
		return 5 * time.Second
	}
	return gc.ReflectionTimeout
}

// GrpcDescriptorConfig is the descriptor resolution a gRPC node url's grpc-config asks for, as it
// behaves: its descriptor source, and the descriptor set it reads, if any.
type GrpcDescriptorConfig struct {
	Source string
	Path   string
}

func (c GrpcDescriptorConfig) String() string {
	if c.Path == "" {
		return c.Source
	}
	return c.Source + " (" + c.Path + ")"
}

// EffectiveDescriptorConfig is the descriptor resolution this grpc-config behaves as: its source,
// and the descriptor set path only where the source reads one ("file" and "hybrid"), cleaned and
// made absolute, so the same file written two ways ("./x.protoset", "/etc/router/x.protoset" run
// from /etc/router) is one config. A path a "reflection" url leaves behind is not read, and is
// not part of it. "hybrid" with no path runs as reflection alone (HybridWithoutPath), and is that.
func (gc *GrpcConfig) EffectiveDescriptorConfig() GrpcDescriptorConfig {
	if gc.HybridWithoutPath() {
		return GrpcDescriptorConfig{Source: GrpcDescriptorSourceReflection}
	}
	effective := GrpcDescriptorConfig{Source: gc.GetDescriptorSource()}
	if gc == nil || !gc.NeedsDescriptorFile() || gc.DescriptorSetPath == "" {
		return effective
	}
	effective.Path = filepath.Clean(gc.DescriptorSetPath)
	if absolute, err := filepath.Abs(effective.Path); err == nil {
		effective.Path = absolute
	}
	return effective
}

// HybridWithoutPath reports a "hybrid" grpc-config with no descriptor-set-path. It runs as
// reflection alone (DescriptorSourceForNode), as the router always ran it; the router warns of it at
// boot rather than refusing the url (MAG-5134).
func (gc *GrpcConfig) HybridWithoutPath() bool {
	return gc != nil && gc.GetDescriptorSource() == GrpcDescriptorSourceHybrid && gc.DescriptorSetPath == ""
}

// NeedsDescriptorFile returns true if descriptor source requires a file path
func (gc *GrpcConfig) NeedsDescriptorFile() bool {
	if gc == nil {
		return false
	}
	source := gc.GetDescriptorSource()
	return source == GrpcDescriptorSourceFile || source == GrpcDescriptorSourceHybrid
}

// Validate checks the GrpcConfig for correctness
func (gc *GrpcConfig) Validate() error {
	if gc == nil {
		return nil
	}

	if gc.MaxReceiveMessageSize < 0 {
		return fmt.Errorf("grpc-config.max-receive-message-size must not be negative")
	}
	// Validate descriptor source
	source := gc.GetDescriptorSource()
	switch source {
	case GrpcDescriptorSourceReflection, GrpcDescriptorSourceFile, GrpcDescriptorSourceHybrid, "":
		// Valid
	default:
		return utils.FormatError("invalid gRPC descriptor source", nil,
			utils.LogAttr("source", source),
			utils.LogAttr("valid_options", "reflection, file, hybrid"))
	}

	// Validate descriptor path is provided when needed
	// "file" reads nothing else, so it cannot run without a path. "hybrid" without one runs as
	// reflection alone (HybridWithoutPath), and is not invalid.
	if source == GrpcDescriptorSourceFile && gc.DescriptorSetPath == "" {
		return utils.FormatError("descriptor-set-path is required when descriptor-source is file", nil,
			utils.LogAttr("descriptor_source", source))
	}

	// Validate reflection timeout bounds
	if err := gc.ValidateReflectionTimeout(); err != nil {
		return err
	}

	return nil
}

// ValidateReflectionTimeout checks the reflection-timeout bounds on their own.
//
// Split out of Validate because the connection path needs exactly this check: the
// rest of Validate, an unknown descriptor-source or "file" with no path, is what
// loading the descriptor source rejects there (DescriptorSourceForNode).
// GetReflectionTimeout is what budgets gRPC descriptor lookups, so an out-of-bounds
// value there is not cosmetic: a nanosecond timeout fails every lookup on the
// endpoint, and a multi-minute one holds a pooled client for that long. Boot checks
// the whole of Validate for each gRPC node url (routersession.GRPCConfigRefusals).
func (gc *GrpcConfig) ValidateReflectionTimeout() error {
	// Bound what GetReflectionTimeout will actually return, which is the 5s default
	// for anything <= 0. Rejecting a value the getter never yields would make a
	// config invalid and harmless at the same time.
	if gc == nil || gc.ReflectionTimeout <= 0 {
		return nil
	}

	if gc.ReflectionTimeout < 100*time.Millisecond {
		return utils.FormatError("reflection-timeout too short", nil,
			utils.LogAttr("timeout", gc.ReflectionTimeout),
			utils.LogAttr("min", "100ms"))
	}
	if gc.ReflectionTimeout > 30*time.Second {
		return utils.FormatError("reflection-timeout too long", nil,
			utils.LogAttr("timeout", gc.ReflectionTimeout),
			utils.LogAttr("max", "30s"))
	}

	return nil
}

// URLFingerprint names a node url without holding any of it: the first 8 hex digits of its
// sha256. It is the url label of the per-url series (metrics.URLFingerprint) and the name a log
// line gives a url where no provider name is in reach (metrics.NodeLogName).
func URLFingerprint(rawURL string) string {
	return utils.Digest(rawURL, 4)
}

// ValidateEndpoint checks a node url's scheme for apiInterface. Its error names the url by its
// fingerprint (URLFingerprint).
func ValidateEndpoint(endpoint, apiInterface string) error {
	switch apiInterface {
	case spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL:
		parsedUrl, err := url.Parse(endpoint)
		if err != nil {
			return utils.FormatError("could not parse node url", WithNodeAddressAs(err, endpoint, URLFingerprint(endpoint)),
				utils.LogAttr("endpoint", URLFingerprint(endpoint)),
				utils.LogAttr("apiInterface", apiInterface),
			)
		}

		switch parsedUrl.Scheme {
		case "http", "https":
			return nil
		default:
			return utils.FormatError("URL scheme should be (http/https), got: "+parsedUrl.Scheme, nil,
				utils.LogAttr("endpoint", URLFingerprint(endpoint)),
				utils.LogAttr("apiInterface", apiInterface),
			)
		}
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		parsedUrl, err := url.Parse(endpoint)
		if err != nil {
			return utils.FormatError("could not parse node url", WithNodeAddressAs(err, endpoint, URLFingerprint(endpoint)),
				utils.LogAttr("endpoint", URLFingerprint(endpoint)),
				utils.LogAttr("apiInterface", apiInterface),
			)
		}

		switch parsedUrl.Scheme {
		case "http", "https":
			return nil
		case "ws", "wss":
			return nil
		default:
			return utils.FormatError("URL scheme should be websocket (ws/wss) or (http/https), got: "+parsedUrl.Scheme, nil,
				utils.LogAttr("endpoint", URLFingerprint(endpoint)),
				utils.LogAttr("apiInterface", apiInterface),
			)
		}
	case spectypes.APIInterfaceGrpc:
		if endpoint == "" {
			return utils.FormatError("invalid grpc URL, empty", nil)
		}
		parsedUrl, err := url.Parse(endpoint)
		if err == nil {
			// user provided a valid url with a scheme
			if parsedUrl.Scheme != "" && strings.Contains(endpoint, "/") {
				return utils.FormatError("grpc URL scheme should be empty and it is not, endpoint definition example: 127.0.0.1:9090 -or- my-node.com/grpc", nil, utils.Attribute{Key: "apiInterface", Value: apiInterface}, utils.Attribute{Key: "scheme", Value: parsedUrl.Scheme})
			}
			return nil
		} else {
			// user provided no scheme, make sure before returning its correct
			_, err = url.Parse("//" + endpoint)
			if err == nil {
				return nil
			}
			return utils.FormatError("invalid grpc URL, usage example: 127.0.0.1:9090 or my-node.com/grpc", nil, utils.Attribute{Key: "apiInterface", Value: apiInterface}, utils.Attribute{Key: "endpoint", Value: URLFingerprint(endpoint)})
		}
	default:
		return utils.FormatError("unsupported apiInterface", nil, utils.Attribute{Key: "apiInterface", Value: apiInterface})
	}
}

type ProviderInfo struct {
	ProviderAddress           string
	ProviderReputationSummary float64 // the number represents the average qos for this provider session
	ProviderStake             int64
	// ProviderGroup is the provider's configured group label (from RPCStaticProviderEndpoint.GroupLabel),
	// carried on each result so cross-validation group-diversity checks and mismatch metrics can read it
	// locally. Empty string means the implicit DefaultProviderGroup group.
	ProviderGroup string
}

// DefaultProviderGroup is the label used for cross-validation group-diversity counting when a provider has
// no explicit GroupLabel. An empty GroupLabel/ProviderGroup folds into this single implicit group, so every
// site that buckets providers by group must use this constant for the empty case to stay consistent.
const DefaultProviderGroup = "default"

type RelayResult struct {
	Request             *pairingtypes.RelayRequest
	Reply               *pairingtypes.RelayReply
	ProviderInfo        ProviderInfo
	Finalized           bool
	StatusCode          int
	CrossValidation     int
	ProviderTrailer     metadata.MD // the provider trailer attached to the request. used to transfer useful information (which is not signed so shouldn't be trusted completely).
	IsNodeError         bool
	ResponseHash        [32]byte // cached SHA256 hash of Reply.Data for cross-validation comparison, zero-value if not computed
	IsUnsupportedMethod bool     // Indicates this node error is an unsupported method (zero CU, cached)
	// ResponseHashComputed marks ResponseHash as computed. A zero hash is then a result, not an absence: a
	// request that compares one field hashes a reply without that field to zero (MAG-6645).
	ResponseHashComputed bool
	// CrossValidationFailureReason distinguishes WHY cross-validation failed, surfaced to the client via
	// the router-cross-validation-failure-reason header. One of CrossValidationReason* ("" on success).
	CrossValidationFailureReason string
	// CrossValidationContained is set on a cross-validation consensus that no response hash reached:
	// the reply was chosen because enough providers contain all of it.
	CrossValidationContained bool
	// IsNonRetryable is the umbrella flag the retry state machine consults:
	// it's true whenever the matched registry RouterError has Retryable=false,
	// which covers execution reverted, out of gas, invalid signature, double
	// spend, caller mistakes, etc. Retrying on another provider would just
	// reproduce the same deterministic failure. A node's refusal of its own
	// (method, route, credentials) is retryable since MAG-2771.
	// IsUnsupportedMethod is an independent subset flag derived from the
	// SubCategory and used to gate the zero-CU carve-out and caching policy.
	IsNonRetryable bool
	// IsRateLimited is true when the node error carries SubCategoryRateLimit:
	// the endpoint is healthy but busy. Callers back off but must not mark it
	// unhealthy, which is why the direct-RPC availability gate excludes it.
	// Orthogonal to IsNonRetryable — NODE_RATE_LIMITED (2005) is retryable,
	// NODE_LIMIT_EXCEEDED (2011) is not, and both set this flag.
	IsRateLimited bool
	// RetryAfter is the wait a rate-limiting upstream asked for, 0 when it asked for none. Only a
	// refusal that completes the relay sets it — a gRPC status, which returns no error — since a
	// refusal that fails the relay carries its wait on the error (common.RetryAfterFrom). The
	// hold-off reads whichever it got (MAG-4914).
	RetryAfter time.Duration
	// IsDataScope is true when the node error carries SubCategoryDataScope: the
	// endpoint answered truthfully that it does not hold the requested data
	// (pruned height, object that never existed). Retryable — an archive node may
	// hold it — but the endpoint is healthy, so the direct-RPC availability gate
	// excludes it. Orthogonal to both flags above.
	IsDataScope bool
	// IsNodeCapability — the endpoint answered truthfully that it does not offer
	// this capability: the method exists on the API surface but is switched off on
	// this node (provider tier, policy, admin config). Retryable — a node on a
	// different tier may serve it — but the endpoint is healthy, so the direct-RPC
	// availability gate excludes it. Same axis as IsDataScope, one level up.
	IsNodeCapability bool
	// IsNotFoundAnswer — the reply is an answer whose record this provider says it does not hold,
	// sent in a 2xx (a GraphQL chain not-found row, MAG-5121: Sui's null transaction looked up by its
	// digest; a JSON-RPC null for a block named by its number, MAG-5933). While a request is in
	// flight it is a data-scope node error, so one more provider is asked (MAG-4909 R23, ResultsSummary.NotFoundAnswers). When that one does not hold the record
	// either, it is served as an answer: no node-error header, and never cached, since a provider
	// that holds the record later must be asked again. A cross-validated read has already asked
	// several providers, so there it is an answer from the start, and counts toward the quorum as
	// any other reply does.
	IsNotFoundAnswer bool
	// UpstreamContentEncoding is the Content-Encoding the node's answer came in when its sender decoded
	// it (routersession.HTTPDirectRPCResponse.DecodeAnswer), its lines joined as one list: the reply
	// carries the decoded body and no Content-Encoding, so this is for the log of a relay that fails
	// on the answer's status. Empty when the answer came in no coding.
	UpstreamContentEncoding string
	// HasFailedBatchElement — the reply is a batch with at least one element that is not an answer,
	// each element read as the sender reads one reply forwarded alone, and the sender did not file it
	// as a node error: with --batch-node-error-on-any off a success masks its siblings, and under
	// either value a write batch with an accepted element is an answer. A batch the sender files as a
	// node error carries IsNodeError instead. Either way the batch is not sent again (Part I R-O), and
	// is served as the node sent it, with the node-error header, and never cached (MAG-5061 item 3),
	// the same under both values of the flag. A Tendermint abci_query's application error is an
	// answer, as one abci_query is: a batch whose failed elements are all such errors sets NeverCached
	// instead, and carries no header. The flag moves nothing on the provider and nothing reads it for
	// counting: R-O's per-class side effects are BatchReading's (ticket 5248), and R-0.3 keeps a C2
	// element from ever counting against it.
	HasFailedBatchElement bool
	// BatchWriteOutcome is set on the router's reply to a client's batch whose Router-Write-Outcome
	// lists one value per request: the worst outcome of its writes, which is what the request counts
	// under on smartrouter_requests_outcome_total (metrics.WorstWriteOutcome, Part I R-D). It is read
	// from every request, not from the header, which stops at 100 values. "" on a single request, whose
	// header is its outcome.
	BatchWriteOutcome string
	// IsNodeAtFault — positive evidence the endpoint itself is broken or unable to serve, as
	// opposed to answering truthfully about a request it cannot satisfy. This is what the
	// endpoint-health counter reads; see RouterError.EndpointAtFault for why it is not Retryable.
	IsNodeAtFault bool
	// Unscored — the reply gives its provider no score sample at all, neither the success arm's
	// positive one nor the failure arm's negative one, and says why (UnscoredReply, MAG-5248 round
	// 3). ScoredAsBefore leaves the scoring to the fault-axis flags above.
	Unscored UnscoredReply
	// IsOwnVerdict — the sender filed this reply by rows that read its body: its interface's own
	// rows (a GraphQL read, MAG-5121), a chain's write rows (a Sui write, MAG-4909), or the claim of
	// a JSON REST 500 or a 5xx no status row names (ChainClaimsServerErrorReply). The
	// flags above are that verdict, so a status-only step must not decide the reply again by its
	// status (sendRelayToDirectEndpoints).
	IsOwnVerdict bool
	// IsChainClaimedServerError — this JSON REST reply under a 500 or a 5xx no status row names was
	// claimed as the node's answer (ChainClaimsServerErrorReply), or this 500 answered a client's
	// Tendermint GET with the node's JSON-RPC error (uriServerErrorIsNodeReply). The session is then
	// scored by its verdict, as the same answer inside a 2xx would be, not by the status
	// (shouldFailSessionForResult).
	IsChainClaimedServerError bool
	// IsSlotAlreadyUsed — the reply says the write's nonce or sequence is already used, read by the
	// slot-already-used signatures (IsSlotAlreadyUsed in slot_already_used.go; PRD §5.2, MAG-5593)
	// beside the row above, not from it: this very transaction may be what used the slot, so the copy
	// may have run, is never refused, and the write is not sent again. Set on a write's copies only;
	// a read keeps its verdict and never reads it.
	IsSlotAlreadyUsed bool
	// ErrorRecords are the reply's errors as the rows see them (ErrorRecord, PRD §3.1; MAG-5595),
	// one per batch element or GraphQL error, built by the reader that classified the reply from the
	// same body and status. Nil on an answer and on a result no reader built one for. The flags
	// above are today's verdict from the same reading; the spec rows (MAG-5606) match these.
	ErrorRecords []ErrorRecord
	// ClientFacing is what the listener shows the caller when the relay ends in a protocol error:
	// the upstream's own answer when it gave one, else the kind of failure (MAG-4218, MAG-5200).
	ClientFacing *ClientFacingError
	// CacheLookup is what each cache tier did on the attempt that produced this result,
	// surfaced to the caller as Router-Cache-Tier / Router-Cache-Outcome when the request
	// carried router-debug-relay. Same shape as the per-request serving facts above that
	// headers already read (IsNodeError, StatusCode, CrossValidationFailureReason);
	// see CacheLookupReport for why the cache_tier counter could not answer this.
	CacheLookup CacheLookupReport
	// CacheWrite is what the router decided about writing this reply to its cache, set by the write
	// path before the result is handed to the relay processor and read by relay_end. The zero value
	// means no decision was made (CacheWriteDecision).
	CacheWrite CacheWriteDecision
	// AttemptLatency is how long the upstream attempt behind this result took; zero when no
	// upstream was asked (a cache hit, a result the router built itself).
	AttemptLatency time.Duration
	// WindowOutlastsBudget — the attempt behind this result had an attempt window that ran past the
	// end of the request's budget, so a cut at the budget's end came before it was silent through its
	// whole window and does not count against it (MAG-6428). False when no window or budget is known.
	WindowOutlastsBudget bool
	// TipBlock is the chain head this reply reported, when it answers a request for the chain's
	// latest block (the block number, the latest block, a Solana context slot); zero when the reply
	// reports none: a historical block, a cache hit, a result the router built itself. relay_end and
	// smartrouter_served_lag_blocks read it for the reply that reached the client, except on the
	// Solana family.
	TipBlock int64
	// FromUnverifiedURL — the result came from a url verification holds out of rotation, because a
	// check it could not run left nothing to prove the url serves the chain (MAG-5134). Its reply is
	// served to the caller and never cached, by whichever path writes the cache.
	FromUnverifiedURL bool
	// NeverCached — the reply is an answer that must not be written to the cache: a Tendermint
	// abci_query whose result.response.code is not 0 and that no chain row marks not found or behind
	// (MAG-5248 item 10). The application said no, which is an answer, but another moment's state may
	// say yes.
	NeverCached bool
	// BatchReading is a JSON-RPC or Tendermint RPC read batch's reply read element by element, each
	// by its own verdict (rulebook Part I R-O; MAG-5248 item 8), when an element failed. The flags
	// above are its worst element's verdict, the attempt's kind. The results manager files the reply
	// under that verdict, as its sender read it, and the classes the other elements hold add their
	// side effects once: a provider fault beside a rate limit still counts toward N
	// (BatchReading.HoldsProviderFault), and a rate limit among answers is no attempt refused for rate,
	// so the batch is not sent again for it (BatchReading.Mixed). Nil on every other reply.
	BatchReading *BatchReading
	// UnpairedReply is why the JSON-RPC sender found that this read's 2xx reply does not answer the
	// request it sent: it does not pair with the request ids the router sent (MAG-5279: an id the router
	// did not send, a request answered twice or not at all, more replies than requests; Part I §1), or a
	// batch reply is not the batch's shape, its element count or ids are not the batch's
	// (JSONRPCBatchReplyMismatch; MAG-5248; Part I R-O), as geth's array of one -32600 for a batch over
	// its limit, an element under an id the batch did not send, or a short array of results. That is
	// C5, the provider's fault, whatever the reply's elements say, and only the sender holds the ids and
	// the batch it sent, so the results manager files it under NODE_MALFORMED_REPLY without reading the
	// bytes. The reply is still the node's, served when no provider answers (Part IV §3.7; R-A, R-K).
	// Nil on every other reply.
	UnpairedReply error
	// ReplyCheck is the sender's record that it read Reply.Data for a node error and found none,
	// so the results manager does not read a multi-megabyte reply a second time (MAG-5810). Set it
	// with MarkReplyCheckedClean and read it with ReplyCheckedClean; a code path that copies a
	// result field by field copies this one with the reply.
	ReplyCheck CleanReplyCheck
}

// CleanReplyCheck names the reply a sender checked: the bytes by their address and length, and the
// status code they were checked under. It holds for those exact bytes only, so a reply that is
// replaced afterwards (a node error's reply is redacted, a cached reply gets its ids restored) is
// checked again. The record compares where the bytes are, not what they hold, so it cannot see an
// edit made in place: code that changes a reply's bytes assigns Reply.Data a new slice, as
// utils.RedactSecretsBytes returns one, and never writes into the slice it was handed. The zero
// value names no reply.
type CleanReplyCheck struct {
	first      *byte
	length     int
	statusCode int
	// emptyAnswer records an empty reply its sender took as the node's answer to a request that asks
	// for none (MarkEmptyReplyAnswered).
	emptyAnswer bool
}

// MarkReplyCheckedClean records that the request's CheckResponseError read this result's reply
// under this result's status code and found no error. An empty reply is not recorded.
func (rr *RelayResult) MarkReplyCheckedClean() {
	if rr == nil || rr.Reply == nil || len(rr.Reply.Data) == 0 {
		return
	}
	rr.ReplyCheck = CleanReplyCheck{first: &rr.Reply.Data[0], length: len(rr.Reply.Data), statusCode: rr.StatusCode}
}

// MarkEmptyReplyAnswered records that this result's reply, empty or white space, is the node's answer to a request
// that asks for none: a JSON-RPC notification, or a batch of them ("The Server MUST NOT reply to a
// Notification"). Only the request's sender knows the request held no id, and CheckResponseError
// reads an empty reply as malformed, so the results manager takes this record instead of reading the
// reply. A reply that is not empty is not recorded.
func (rr *RelayResult) MarkEmptyReplyAnswered() {
	if rr == nil || rr.Reply == nil || len(bytes.TrimSpace(rr.Reply.Data)) != 0 {
		return
	}
	rr.ReplyCheck = CleanReplyCheck{statusCode: rr.StatusCode, emptyAnswer: true}
}

// ReplyCheckedClean reports whether the reply and status code this result holds now are the ones
// MarkReplyCheckedClean or MarkEmptyReplyAnswered recorded.
func (rr *RelayResult) ReplyCheckedClean() bool {
	if rr != nil && rr.ReplyCheck.emptyAnswer {
		return rr.Reply != nil && len(bytes.TrimSpace(rr.Reply.Data)) == 0 && rr.StatusCode == rr.ReplyCheck.statusCode
	}
	if rr == nil || rr.ReplyCheck.first == nil || rr.Reply == nil || len(rr.Reply.Data) == 0 {
		return false
	}
	return &rr.Reply.Data[0] == rr.ReplyCheck.first &&
		len(rr.Reply.Data) == rr.ReplyCheck.length &&
		rr.StatusCode == rr.ReplyCheck.statusCode
}

// ApplyNodeErrorClassification stamps every registry-derived policy flag onto a node-error
// result in one call.
//
// Deliberately a single method rather than three assignments at each transport's call site: the
// flags are a set, and setting them individually is how IsUnsupportedMethod ended up classified
// but never assigned on the direct-RPC path — reachable in the registry, dead in production.
// Adding a flag to the set means adding it here, once, and every transport picks it up.
func (rr *RelayResult) ApplyNodeErrorClassification(family ChainFamily, transport TransportType, errorCode int, message string) {
	rr.ApplyNodeErrorClassificationIn(FamilyScope(family), transport, errorCode, message)
}

// ApplyNodeErrorClassificationIn is ApplyNodeErrorClassification for a chain known by its scope
// (ChainScopeOf).
func (rr *RelayResult) ApplyNodeErrorClassificationIn(scope ChainScope, transport TransportType, errorCode int, message string) {
	if rr == nil {
		return
	}
	rr.applyClassification(ClassifyNodeErrorForRetryIn(scope, transport, errorCode, message))
}

// ApplyRouterErrorClassification sets the same flags from a verdict the caller already holds, for a
// signal the registry cannot see in a code and a message (a gRPC rate limit only its metadata
// carries).
func (rr *RelayResult) ApplyRouterErrorClassification(classified *RouterError) {
	if rr == nil {
		return
	}
	rr.applyClassification(nodeErrorClassificationOf(classified))
}

func (rr *RelayResult) applyClassification(classification NodeErrorClassification) {
	rr.IsNonRetryable = classification.IsNonRetryable
	rr.IsUnsupportedMethod = classification.IsUnsupportedMethod
	rr.IsRateLimited = classification.IsRateLimited
	rr.IsDataScope = classification.IsDataScope
	rr.IsNodeCapability = classification.IsNodeCapability
	rr.IsNodeAtFault = classification.IsNodeAtFault
	rr.Unscored = classification.Unscored
}

func (rr *RelayResult) GetReply() *pairingtypes.RelayReply {
	if rr == nil {
		return nil
	}
	return rr.Reply
}

func (rr *RelayResult) GetStatusCode() int {
	if rr == nil {
		return 0
	}
	return rr.StatusCode
}

func (rr *RelayResult) GetProvider() string {
	if rr == nil {
		return ""
	}
	return rr.ProviderInfo.ProviderAddress
}

func GetIpFromGrpcContext(ctx context.Context) string {
	// peers should be always available
	grpcPeer, exists := peer.FromContext(ctx)
	if exists {
		return grpcPeer.Addr.String()
	}
	md, ok := metadata.FromIncomingContext(ctx)
	if ok {
		ipforwardingHeader := md.Get(IP_FORWARDING_HEADER_NAME)
		if len(ipforwardingHeader) > 0 {
			return ipforwardingHeader[0]
		}
	}
	return ""
}

// RedactMetadata renders relay metadata for logging with sensitive header values
// withheld. Relay metadata carries the same credentials as an http.Header — the
// caller's own api key inbound, the configured auth-headers outbound — so it gets
// the same treatment; see utils.RedactHeaders.
func RedactMetadata(md []pairingtypes.Metadata) string {
	sorted := make([]pairingtypes.Metadata, len(md))
	copy(sorted, md)
	sort.Slice(sorted, func(i, j int) bool { return sorted[i].Name < sorted[j].Name })

	var b strings.Builder
	b.WriteByte('{')
	for i, entry := range sorted {
		if i > 0 {
			b.WriteString(", ")
		}
		b.WriteString(entry.Name)
		b.WriteByte(':')
		b.WriteString(utils.RedactHeaderValue(entry.Name, entry.Value))
	}
	b.WriteByte('}')
	return b.String()
}

// TransportReplyHeaders are the upstream response headers a client needs to decode the
// body, and so the only ones every reply path keeps regardless of chain. They head
// UpstreamReplyHeaderAllowlist, which FilterUpstreamReplyMetadata applies on the live
// relay, on a primary cache hit and, inside performance.SanitizeForeignCacheReply, on a
// reply that crossed in from the secondary cache. Content-Length is not here: the body
// is re-stamped before it is served.
var TransportReplyHeaders = []string{"Content-Type", "Content-Encoding"}
