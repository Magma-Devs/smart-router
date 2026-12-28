package routersession

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fullstorydev/grpcurl"
	"github.com/golang/protobuf/proto"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/dynamic"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	rpcclient "github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/peer"
	reflectionv1 "google.golang.org/grpc/reflection/grpc_reflection_v1"
	"google.golang.org/grpc/status"
	protov2 "google.golang.org/protobuf/proto"
	"google.golang.org/protobuf/reflect/protodesc"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// DirectRPCProtocol represents the transport protocol for direct RPC connections
type DirectRPCProtocol string

const (
	DirectRPCProtocolHTTP  DirectRPCProtocol = "http"
	DirectRPCProtocolHTTPS DirectRPCProtocol = "https"
	DirectRPCProtocolWS    DirectRPCProtocol = "ws"  // WebSocket
	DirectRPCProtocolWSS   DirectRPCProtocol = "wss" // WebSocket Secure
	DirectRPCProtocolGRPC  DirectRPCProtocol = "grpc"
)

// DirectRPCResponse contains the response from a direct RPC request.
// This unified response type captures both data and metadata from all protocols
// (HTTP headers, gRPC metadata, etc.) for consistent handling.
type DirectRPCResponse struct {
	// Data contains the raw response bytes (JSON, protobuf, etc.)
	Data []byte

	// Metadata contains response headers/metadata from the underlying protocol.
	// For HTTP: response headers (Content-Type, X-Request-Id, etc.)
	// For gRPC: the reply's header metadata
	// For WebSocket: typically empty (metadata is per-message)
	Metadata map[string][]string

	// Trailers is a gRPC reply's trailer metadata, kept apart from Metadata so a node's trailer
	// reaches the client as a trailer (MAG-5129). Empty on every other protocol.
	Trailers map[string][]string

	// StatusCode contains the HTTP status code (for HTTP/REST) or gRPC status code.
	// For successful gRPC calls, this will be 200 (OK equivalent).
	StatusCode int
}

// DirectRPCConnection represents a direct connection to an RPC endpoint
// (no provider-relay protocol involved)
type DirectRPCConnection interface {
	// SendRequest sends the already-built raw request bytes and returns a response
	// containing both data and metadata.
	//
	// IMPORTANT: DirectRPCConnection is transport-only. It must not need to interpret JSON-RPC
	// method/params or chain semantics. Those remain in chainParser + chainMessage.
	SendRequest(ctx context.Context, data []byte, headers map[string]string) (*DirectRPCResponse, error)

	// GetProtocol returns the transport protocol being used
	GetProtocol() DirectRPCProtocol

	// Close closes the connection and cleans up resources
	Close() error

	// GetURL returns the endpoint URL
	GetURL() string

	// GetNodeUrl returns the NodeUrl configuration (for timeout overrides, auth, etc.)
	GetNodeUrl() *common.NodeUrl
}

// DirectRPCPrewarmer is an optional interface for connections that have setup
// work worth doing BEFORE the endpoint holding them is published.
//
// It exists for gRPC descriptor resolution (MAG-2860). Everything else about a
// direct connection is either free at construction or bounded by the relay that
// needs it; descriptor reflection is neither, and a relay that arrives before it
// has happened is the one that pays — which for cross-validation, needing N
// successes in one request, reads as an outage rather than a slow first call.
//
// The contract is a boundary, not a guarantee of success: Prewarm returns when
// the connection is as ready as it is going to get, and a failure is a reason to
// publish the endpoint anyway, not to withhold it. Boot must not become fatal on
// upstream health.
type DirectRPCPrewarmer interface {
	// Prewarm establishes the connection and fills whatever caches the relay path
	// would otherwise fill on demand. It is idempotent, safe to call concurrently,
	// and bounded by ctx.
	Prewarm(ctx context.Context) error
}

// GRPCDescriptorProvider is an optional interface that gRPC connections can implement
// to provide access to method descriptors. This is used for parsing gRPC responses
// to extract block heights for QoS sync tracking.
type GRPCDescriptorProvider interface {
	// GetCachedMethodDescriptor returns a cached method descriptor for the given method path.
	// Returns nil if no descriptor is cached for this method.
	// The methodPath should be in the format "service/method" (e.g., "cosmos.bank.v1beta1.Query/TotalSupply")
	GetCachedMethodDescriptor(methodPath string) *desc.MethodDescriptor
}

// GRPCMethodResolver is implemented by gRPC connections: it resolves a method's
// descriptor through the connection's cached lookup, which keeps running and
// caches its result even when ctx ends first.
type GRPCMethodResolver interface {
	// ResolveMethodDescriptor takes methodPath as "service/method".
	ResolveMethodDescriptor(ctx context.Context, methodPath string) (*desc.MethodDescriptor, error)
}

var _ GRPCMethodResolver = (*GRPCDirectRPCConnection)(nil)

// GRPCReflectionSnapshot is one consistent view of what a gRPC node serves: its
// service names and the files those services need, read in one descriptor session.
// A service whose files would clash with another build of a file is left out, so
// no path has two builds. Complete says no listed service was left out.
type GRPCReflectionSnapshot struct {
	Services []string
	Taken    time.Time
	Complete bool

	// lookup finds the file declaring a name on the node the snapshot was taken
	// from. Nil holds the snapshot to the files it was built with.
	lookup func(ctx context.Context, name string) (protoreflect.FileDescriptor, error)
	// nodeURL is the url of the node the snapshot was taken from, which its log lines name by
	// fingerprint (metrics.NodeLogName).
	nodeURL string

	// files holds the services' files and those lookups add later, under the same
	// rule, so a path keeps one build for the snapshot's life. missed records the
	// names a lookup did not add. Both are guarded by mu.
	mu     sync.RWMutex
	files  *protoregistry.Files
	missed map[protoreflect.FullName]reflectionMiss
}

// reflectionMiss is a lookup that added nothing: when it ended, and whether it failed rather than
// found the node does not describe the name (dyncodec.LookupFoundNothing).
type reflectionMiss struct {
	at     time.Time
	failed bool
}

var (
	_ grpcproxy.ReflectionSnapshot  = (*GRPCReflectionSnapshot)(nil)
	_ grpcproxy.LookupFailureMemory = (*GRPCReflectionSnapshot)(nil)
)

// reflectionLookupMisses bounds the names a snapshot remembers as missed; the
// record starts over once it is full.
const reflectionLookupMisses = 1024

// ServiceNames implements grpcproxy.ReflectionSnapshot.
func (s *GRPCReflectionSnapshot) ServiceNames() []string {
	return s.Services
}

// FindFileByPath implements grpcproxy.ReflectionSnapshot.
func (s *GRPCReflectionSnapshot) FindFileByPath(path string) (protoreflect.FileDescriptor, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.files == nil {
		return nil, protoregistry.NotFound
	}
	return s.files.FindFileByPath(path)
}

// FindDescriptorByName implements grpcproxy.ReflectionSnapshot.
func (s *GRPCReflectionSnapshot) FindDescriptorByName(name protoreflect.FullName) (protoreflect.Descriptor, error) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	if s.files == nil {
		return nil, protoregistry.NotFound
	}
	return s.files.FindDescriptorByName(name)
}

// LookupDescriptor implements grpcproxy.ReflectionSnapshot. The router's own
// reflection services are never looked up, and a name that was not added is not
// looked up again within reflectionSnapshotRetry. A lookup the node's resolver did
// not make (errLookupNotMade) says nothing about the name, and is not recorded.
func (s *GRPCReflectionSnapshot) LookupDescriptor(ctx context.Context, name protoreflect.FullName) (protoreflect.Descriptor, error) {
	if d, err := s.FindDescriptorByName(name); err == nil {
		return d, nil
	}
	if s.lookup == nil || s.files == nil || strings.HasPrefix(string(name), "grpc.reflection.") {
		return nil, protoregistry.NotFound
	}
	// The record's key is the name, or a digest of a name longer than any symbol's, held as a copy, as
	// the resolver's record of undescribed services keeps it (undescribedKey).
	key := protoreflect.FullName(undescribedKey(string(name)))
	s.mu.RLock()
	miss, missed := s.missed[key]
	s.mu.RUnlock()
	if missed && time.Since(miss.at) < reflectionSnapshotRetry {
		return nil, protoregistry.NotFound
	}

	fd, err := s.lookup(ctx, string(name))
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil {
		err = registerFileGraph(s.files, fd)
	}
	var d protoreflect.Descriptor
	if err == nil {
		d, err = s.files.FindDescriptorByName(name)
	}
	if err != nil && ctx.Err() == nil && !errors.Is(err, errLookupNotMade) {
		if s.missed == nil || len(s.missed) >= reflectionLookupMisses {
			s.missed = make(map[protoreflect.FullName]reflectionMiss)
		}
		s.missed[protoreflect.FullName(strings.Clone(string(key)))] = reflectionMiss{at: time.Now(), failed: !dyncodec.LookupFoundNothing(err)}
		utils.FormatDebug("gRPC reflection lookup added nothing",
			utils.LogAttr("name", utils.FormatLongString(string(name), undescribedNameLimit)),
			utils.LogAttr("error", metrics.NodeError(err, "", s.nodeURL).Error()),
			utils.LogAttr("endpoint", metrics.NodeLogName("", s.nodeURL)))
	}
	return d, err
}

// LookupFailedLately implements grpcproxy.LookupFailureMemory: name's last lookup failed, rather
// than found the node does not describe it, and LookupDescriptor answers name NotFound from memory
// because of it, within reflectionSnapshotRetry (MAG-4563).
func (s *GRPCReflectionSnapshot) LookupFailedLately(name protoreflect.FullName) bool {
	// The record's key is the one LookupDescriptor keeps the name under (undescribedKey).
	key := protoreflect.FullName(undescribedKey(string(name)))
	s.mu.RLock()
	defer s.mu.RUnlock()
	miss, missed := s.missed[key]
	return missed && miss.failed && time.Since(miss.at) < reflectionSnapshotRetry
}

// Current reports whether the snapshot is complete and within its TTL.
func (s *GRPCReflectionSnapshot) Current() bool {
	return s.Complete && time.Since(s.Taken) < reflectionSnapshotTTL
}

// GRPCReflectionSnapshotter is implemented by gRPC connections. The router answers
// gRPC server reflection from these snapshots and never forwards reflection upstream.
type GRPCReflectionSnapshotter interface {
	// PeekReflectionSnapshot returns the snapshot held now, or nil, and nothing else.
	PeekReflectionSnapshot() *GRPCReflectionSnapshot
	// ReflectionSnapshot returns the snapshot held now, or nil, and starts taking a
	// new one in the background when a refresh is due.
	ReflectionSnapshot() *GRPCReflectionSnapshot
	// AwaitReflectionSnapshot returns the snapshot held now or waits for one until
	// ctx ends. A snapshot being taken is kept even if the wait gives up.
	AwaitReflectionSnapshot(ctx context.Context) (*GRPCReflectionSnapshot, error)
}

var _ GRPCReflectionSnapshotter = (*GRPCDirectRPCConnection)(nil)

// A snapshot is refreshed once older than reflectionSnapshotTTL; a partial one
// already after reflectionSnapshotRetry, unless its last refresh came back partial
// too. The one held keeps being served meanwhile, and after a failure the next
// attempt waits reflectionSnapshotRetry. A partial refresh displaces a complete
// snapshot only once that one is two TTLs old.
var (
	reflectionSnapshotTTL   = 10 * time.Minute
	reflectionSnapshotRetry = 30 * time.Second
)

// errNotInitialized refuses descriptor work on a connection no relay or prewarm has
// initialized. Dialing is left to those: a lookup that dialed first would hold
// initMu, which relays wait on, and double the cost of reaching a dead node.
var errNotInitialized = errors.New("gRPC connection not initialized yet")

// HTTPDirectRPCResponse contains complete HTTP response data (Phase 4 REST support)
type HTTPDirectRPCResponse struct {
	StatusCode int                 // HTTP status code (200, 404, 500, etc.)
	Status     string              // HTTP status line text as Go reports it, e.g. "503 Service Unavailable" (MAG-4218)
	Headers    map[string][]string // Response headers (http.Header compatible)
	Body       []byte              // Response body
}

// HTTPRequestParams defines HTTP request parameters for REST support (Phase 4)
type HTTPRequestParams struct {
	Method      string                  // HTTP method: GET, POST, PUT, DELETE
	URL         string                  // Full URL (will be auth-transformed)
	Body        []byte                  // Request body (nil for GET)
	Headers     []pairingtypes.Metadata // Preserves delete semantics (empty value = delete)
	ContentType string                  // Content-Type (only for requests with body)
	// Redirects is which redirects the request follows (CheckRedirect): Go's default for the zero
	// value; the REST sender and poller set their own (MAG-5254).
	Redirects RedirectPolicy
}

// RedirectPolicy is which redirects a request follows (HTTPRequestParams.Redirects, CheckRedirect).
// A redirect a request does not follow is its reply. A REST request's is RESTRedirects', on a relay and
// on a check alike (chainlib's REST proxy sends the checks), so a url the relays cannot use fails its
// checks too.
type RedirectPolicy int

const (
	// RedirectsFollowed follows redirects anywhere, up to Go's own limit (ten requests in all), which
	// GraphQL keeps.
	RedirectsFollowed RedirectPolicy = iota
	// RedirectsSameSite is a REST read's, a REST check's and the REST poller's (rulebook Part V row 11,
	// MAG-5254; Avi, 2026-12-06: a read follows a redirect to the url's own site only).
	// It follows up to maxSameSiteRedirects hops, each to the configured url's own host or a subdomain
	// of it (the hostname, the port ignored), http to https allowed and never https to http, and each
	// hop carries the url's auth-query as the first request did. A chain's gateway can answer a read by
	// redirecting to a subdomain of its own (Arweave serves each transaction's data from a subdomain),
	// and only the site the operator configured may answer for it: a redirect anywhere else, the url's
	// headers with it, is not followed. A GET or HEAD follows any such redirect. A read of another
	// method (Tron's HTTP API reads by POST) follows a 307 or 308 only, which Go sends again with its
	// method and body; a 301, 302 or 303 would turn it into a GET without its body, another request
	// than the one the client sent (followsRedirect).
	RedirectsSameSite
	// RedirectsSameSiteResend is a REST write's and broadcast's (RESTRedirects; Avi, 2026-12-08). It
	// follows a redirect as RedirectsSameSite does, to the url's own site only, but a 307 or 308 only,
	// whatever the request's method: Go sends that hop again with the same method and body, and the
	// server that answered it says it did not take the request, so the transaction is delivered once.
	// A 301, 302 or 303 would turn the write into a GET without its body, and a redirect off the url's
	// own site would send the signed transaction somewhere the operator did not configure: neither is
	// followed (followsRedirect).
	RedirectsSameSiteResend
	// RedirectsNever follows no redirect: a JSON-RPC or Tendermint RPC request's, on a relay, a check
	// and a poll alike (rulebook Part IV, Appendix C row 16; MAG-5248 item 7). The redirect is the
	// request's reply: a POST behind a 301, 302 or 303 would become a GET without its body, and a
	// JSON-RPC url is configured to answer itself. On a relay it is the node's reply, read as unknown
	// (rulebook R-A); a check and a poll end on it as ErrRedirectNotFollowed.
	RedirectsNever
)

// ErrRedirectNotFollowed is the cause of an attempt the REST sender ends on a redirect its policy
// did not follow (MAG-5254), and of a JSON-RPC or Tendermint RPC check or poll a url answered with a
// redirect (MAG-5248): the request got no answer. Its text is the sentence of the router's own
// 502 and names no provider and nothing the redirect pointed to.
var ErrRedirectNotFollowed = errors.New("the url answered with a redirect, which the router does not follow")

// RESTRedirects is the RedirectPolicy of a REST request, by whether it is a read (RestMessage.IsRead):
// RedirectsSameSite for a read, RedirectsSameSiteResend for a write or a broadcast. The relay sender
// and chainlib's REST proxy, which sends the checks, both take it from here.
func RESTRedirects(isRead bool) RedirectPolicy {
	if isRead {
		return RedirectsSameSite
	}
	return RedirectsSameSiteResend
}

// WithRedirectPolicy returns ctx carrying the redirect policy CheckRedirect applies to a request sent
// with it, and the url's auth-query (common.AuthConfig.AuthQuery), which a followed same-site hop
// carries as the first request did.
func WithRedirectPolicy(ctx context.Context, policy RedirectPolicy, authQuery string) context.Context {
	return context.WithValue(ctx, redirectPolicyKey{}, redirectRule{policy: policy, authQuery: authQuery})
}

// RedirectOrInformational reports whether an HTTP status is a 1xx or a 3xx: no answer to a request.
// A REST request gets one only from a redirect its policy did not follow (CheckRedirect), which ends
// the request as ErrRedirectNotFollowed.
func RedirectOrInformational(status int) bool {
	return (status >= 100 && status < 200) || (status >= 300 && status < 400)
}

// redirectPolicyKey carries a request's redirectRule in its context, for CheckRedirect.
type redirectPolicyKey struct{}

// redirectRule is what CheckRedirect reads of a request: its policy, and the url's auth-query
// (common.AuthConfig.AuthQuery), which a followed same-site hop carries as the first request did.
type redirectRule struct {
	policy    RedirectPolicy
	authQuery string
}

// maxFollowedRedirects is how many requests a RedirectsFollowed request may make: Go's own limit.
const maxFollowedRedirects = 10

// maxSameSiteRedirects is how many redirects a RedirectsSameSite request may follow.
const maxSameSiteRedirects = 10

// CheckRedirect is the redirect policy of an HTTP direct connection and of chainlib's HTTP proxies, by
// the policy the request's context carries (WithRedirectPolicy, HTTPRequestParams.Redirects). A
// request that carries none follows redirects as Go's default client does. A redirect it does not
// follow is the request's reply (http.ErrUseLastResponse).
func CheckRedirect(request *http.Request, via []*http.Request) error {
	rule, _ := request.Context().Value(redirectPolicyKey{}).(redirectRule)
	switch rule.policy {
	case RedirectsNever:
		return http.ErrUseLastResponse
	case RedirectsSameSite, RedirectsSameSiteResend:
		// via holds every request already made, the first one included: len(via) redirects so far.
		if !followsRedirect(via[0].Method, request.Response, rule.policy == RedirectsSameSiteResend) || len(via) > maxSameSiteRedirects ||
			!sameSite(via[0].URL, request.URL) || downgrades(via[len(via)-1].URL, request.URL) {
			return http.ErrUseLastResponse
		}
		withAuthQuery(request.URL, rule.authQuery)
		return nil
	}
	if len(via) >= maxFollowedRedirects {
		return fmt.Errorf("stopped after %d redirects", maxFollowedRedirects)
	}
	return nil
}

// followsRedirect reports whether a request first sent with method may follow the same-site redirect
// answered by redirect (the hop's http.Request.Response). A request that must be sent again unchanged
// (resendOnly: a write, RedirectsSameSiteResend) and a read of another method than GET or HEAD follow
// a 307 or 308 only; a GET or HEAD read follows any redirect. Go sends a 307's or 308's hop with the
// first request's method and body (http.NewRequestWithContext sets GetBody for the bytes readers
// every sender here uses); a 301, 302 or 303 would turn it into a GET without its body.
func followsRedirect(method string, redirect *http.Response, resendOnly bool) bool {
	if !resendOnly && (method == http.MethodGet || method == http.MethodHead) {
		return true
	}
	return redirect != nil && (redirect.StatusCode == http.StatusTemporaryRedirect || redirect.StatusCode == http.StatusPermanentRedirect)
}

// withAuthQuery adds the url's auth-query to a followed hop's url, as AuthConfig.AddAuthPath adds it
// to the first request's: each of its parameters the hop does not already carry, as the auth-query
// writes it, so a parameter the redirect kept is not sent twice. Only a same-site hop gets it: no
// other is followed.
func withAuthQuery(hop *url.URL, authQuery string) {
	if authQuery == "" {
		return
	}
	missing := authQuery
	if _, err := url.ParseQuery(authQuery); err == nil {
		present := hop.Query()
		var pairs []string
		for _, pair := range strings.Split(authQuery, "&") {
			key, _, _ := strings.Cut(pair, "=")
			if name, err := url.QueryUnescape(key); pair != "" && (err != nil || !present.Has(name)) {
				pairs = append(pairs, pair)
			}
		}
		missing = strings.Join(pairs, "&")
	} else if strings.Contains(hop.RawQuery, authQuery) {
		missing = ""
	}
	if missing == "" {
		return
	}
	if hop.RawQuery == "" {
		hop.RawQuery = missing
	} else {
		hop.RawQuery += "&" + missing
	}
}

// sameSite reports whether target's host is configured's host or a subdomain of it, by hostname, the
// port ignored and the letter case too.
func sameSite(configured, target *url.URL) bool {
	host := strings.ToLower(configured.Hostname())
	targetHost := strings.ToLower(target.Hostname())
	return host != "" && (targetHost == host || strings.HasSuffix(targetHost, "."+host))
}

// downgrades reports whether a redirect from from to to leaves https for http.
func downgrades(from, to *url.URL) bool {
	return strings.EqualFold(from.Scheme, "https") && !strings.EqualFold(to.Scheme, "https")
}

// HTTPDirectRPCDoer is an HTTP-only extension interface for REST support (Phase 4)
// Only HTTPDirectRPCConnection implements this (not WebSocket/gRPC)
type HTTPDirectRPCDoer interface {
	DirectRPCConnection // Inherits base interface

	// DoHTTPRequest executes an HTTP request with variable method/URL
	// Returns: Complete HTTP response (status + headers + body)
	DoHTTPRequest(ctx context.Context, params HTTPRequestParams) (*HTTPDirectRPCResponse, error)
}

// HTTPDirectRPCConnection implements DirectRPCConnection for HTTP/HTTPS
type HTTPDirectRPCConnection struct {
	nodeUrl  common.NodeUrl
	protocol DirectRPCProtocol
	client   *http.Client

	// consecutive5xx counts 5xx replies since this url last answered anything
	// else, and retireConn asks the next request to retire the connection it
	// rides (MAG-4211). See markRetireIfDue.
	consecutive5xx atomic.Uint32
	retireConn     atomic.Bool
	// lastConnRetire is when a streak last armed retireConn, in Unix
	// nanoseconds (0: never). See minConnRetireInterval.
	lastConnRetire atomic.Int64

	// observer is told about the connections this url's requests open and use; nil for none.
	observer common.UpstreamConnObserver
}

// SetConnObserver gives the connection what is told about its upstream connections. Call it before
// the connection is used.
func (h *HTTPDirectRPCConnection) SetConnObserver(observer common.UpstreamConnObserver) {
	h.observer = observer
}

// consecutive5xxBeforeConnRetire is how many 5xx replies in a row, with nothing
// else in between, retire the upstream connection. It is the smallest count that
// is a streak rather than a single failure: one 5xx is something a healthy
// vendor sends now and then, and recycling its connection each time would only
// add handshakes. Erring low is cheap the other way round: a wrongly retired
// connection costs TLS-resumed dials (see minConnRetireInterval), and a stuck one
// kept an optimism-sepolia router down for 50 minutes.
const consecutive5xxBeforeConnRetire = 2

// minConnRetireInterval is the least time between two retirements of this url's
// connection. A retirement under concurrent traffic is not one dial: once the
// HTTP/2 connection is marked not-reusable, every request that needs a
// connection before a new one is up dials its own, and all but one of those are
// closed again. Without this floor, an upstream answering 5xx on every
// connection was re-dialed after every streak, which came to more than one TLS
// dial per request with 64 requests in flight, and the 5xx still arriving on a
// just-retired connection retired its replacement too. The first retirement is
// never delayed, so a connection pinned to a dead backend is still dropped on its
// first streak; the floor only spaces out the ones after it.
const minConnRetireInterval = 5 * time.Second

// markRetireIfDue sets req.Close when a 5xx streak has asked for the connection
// to be retired, so that the stuck connection is dropped and the request after
// this one dials a new one.
//
// Why this is needed: the shared transport keeps one HTTP/2 connection per host
// (or a keep-alive HTTP/1.1 pool) and only drops it on a transport error, a
// GOAWAY, or IdleConnTimeout. Under steady traffic none of those happen, and a
// 5xx is a well-formed reply that does not touch the connection. A vendor load
// balancer that pins our connection to a dead backend and answers 503 on it,
// while new connections reach healthy ones, therefore held the router on 503s
// until the pod restarted (MAG-4211).
//
// req.Close retires only the connection this request is sent on, which is why it
// works on the process-wide shared transport without affecting other hosts. On
// HTTP/2 it marks the connection not-reusable: in-flight streams finish and the
// next request dials. On HTTP/1.1 the connection closes after this response. The
// request itself still goes out on the old connection, so it probably gets
// another 5xx, and recovery takes effect from the request after it.
//
// The streak is counted per url, not per connection. That singles out the stuck
// connection on HTTP/2, where all of a host's requests share one. It does not
// when several HTTP/1.1 connections are pooled to the host: successes on the
// healthy ones end the streak, and the request carrying req.Close may ride a
// healthy one, so a single stuck connection among them can stay in the pool.
func (h *HTTPDirectRPCConnection) markRetireIfDue(req *http.Request) {
	if h.retireConn.CompareAndSwap(true, false) {
		req.Close = true
	}
}

// observeStatus counts the reply toward a 5xx streak, or ends the streak. A full
// streak starts the count over and arms one retirement, unless one was armed less
// than minConnRetireInterval ago, so that a vendor that is really down gets at
// most one fresh connection per interval and not one per streak.
func (h *HTTPDirectRPCConnection) observeStatus(statusCode int) {
	if statusCode < http.StatusInternalServerError {
		h.consecutive5xx.Store(0)
		return
	}
	n := h.consecutive5xx.Add(1)
	if n < consecutive5xxBeforeConnRetire || !h.consecutive5xx.CompareAndSwap(n, 0) {
		return
	}
	now := time.Now().UnixNano()
	last := h.lastConnRetire.Load()
	if last != 0 && now-last < int64(minConnRetireInterval) {
		return
	}
	if !h.lastConnRetire.CompareAndSwap(last, now) {
		return
	}
	h.retireConn.Store(true)
	utils.FormatWarning("upstream answered only 5xx; retiring its connection so the next request dials a new one", nil,
		utils.LogAttr("endpoint", metrics.NodeLogName("", h.nodeUrl.Url)),
		utils.LogAttr("status", statusCode),
		utils.LogAttr("consecutive5xx", n),
	)
}

// WebSocketDirectRPCConnection implements DirectRPCConnection for WebSocket/WSS.
//
// Request/response is served over a persistent JSON-RPC-over-WebSocket client
// (rpcclient.Client), dialed lazily on first SendRequest and cached. The client
// multiplexes concurrent requests by JSON-RPC id and transparently reconnects a
// dropped socket, so callers (chain-tracker polls, direct relays) get the same
// raw-bytes contract as HTTP with no WebSocket-specific handling.
//
// Subscriptions/streaming are NOT served here — those use the dedicated
// UpstreamWSPool layer.
type WebSocketDirectRPCConnection struct {
	nodeUrl  common.NodeUrl
	protocol DirectRPCProtocol
	// isJsonRPC carries the EVM-vs-Tendermint distinction for parity with the
	// HTTP/Tendermint call sites and is forwarded to CallContext. NOTE: rpcclient
	// only consumes this flag on its HTTP path (non-2xx HTTP-status handling);
	// over a WebSocket frame it is currently ignored. Kept for forward-correctness.
	isJsonRPC bool

	// xrplWebSocketFlattening is set by SetXRPLWebSocketFlattening for an XRP Ledger node url.
	// rippled's WebSocket API reads a request's fields from the top level and ignores a nested
	// "params" (MAG-5452), unlike the standard JSON-RPC-over-WS this connection otherwise sends.
	// The chain identity behind a url is known only to NewDirectRPCConnection's caller
	// (routersession.RPCProviderEndpoint.ChainID), not to NewDirectRPCConnection itself, so it is
	// set after construction instead of threading chain identity through every constructor call.
	xrplWebSocketFlattening bool

	// observer is told about the connections this url's client opens; nil for none.
	observer common.UpstreamConnObserver

	mu     sync.Mutex
	client *rpcclient.Client // lazily dialed on first SendRequest, then cached
	closed bool              // set by Close(); prevents re-dialing a closed connection

	// wireID issues a connection-unique JSON-RPC id per request, and the caller's
	// original id is restored on the reply before returning. rpcclient.Client
	// draws an id of its own for every call on a socket too; this connection keeps
	// one so that matching a reply to its request does not rest on the client alone.
	wireID atomic.Uint64
}

// GRPCDirectRPCConnection implements DirectRPCConnection for gRPC.
// It provides direct gRPC connections to RPC endpoints with:
//   - Connection pooling via GRPCConnector
//   - Dynamic protobuf handling via reflection or file descriptors
//   - Method descriptor caching for performance
//   - Proper error handling with gRPC status codes
//
// # Lifecycle and locking (MAG-2808)
//
// Lock order is initMu -> connMu. connMu is never held while acquiring initMu.
//
//	initMu  serializes lazy initialization against itself and against Close, so
//	        that once Close returns no initializer is still running: one already
//	        in flight has had its fate decided (it bails at the closed re-check
//	        under connMu and tears its own connector down) before Close's caller
//	        moves on.
//	connMu  guards the connector field. Requests hold it in read mode for the
//	        whole pool checkout, which turns "pick a connector" and "borrow one of
//	        its clients" into one step that Close must wait behind.
//
// After Close returns: connector is nil, no later write can install one, every
// borrowed client has been returned, and further requests get
// ErrGRPCConnectionClosed.
type GRPCDirectRPCConnection struct {
	nodeUrl common.NodeUrl

	// observer is told about the connections this url's pool opens; nil for none.
	observer common.UpstreamConnObserver

	// Connection pooling
	connector grpcConnectorInterface
	connMu    sync.RWMutex

	// connectorCtx bounds the pooled connector's life to THIS connection's, and
	// connectorCancel is what ends it — see newGRPCDirectRPCConnection for why it
	// cannot be the relay's context (MAG-2808).
	connectorCtx    context.Context
	connectorCancel context.CancelFunc

	// Descriptor handling
	descriptorsCache *common.SafeSyncMap[string, *desc.MethodDescriptor]

	// resolver resolves and caches method descriptors for this connection: the
	// single-flight registry, the whole-service fill and the reflection-timeout
	// budget (MAG-2860) live there. It borrows pooled clients through borrowConn. Set
	// at construction like descriptorsCache, which it shares with the warm-up sweep.
	//
	// It is this connection's own, NOT shared with the subscription stream pool: that
	// pool owns a second GRPCDescriptorResolver over a second cache, because a resolver
	// can only run reflection on a channel its owner holds and the two hold different
	// channels (MAG-4397). The rules are shared; the instance and the cache are not, so
	// a cold service is resolved once on the unary path and once on the stream path.
	resolver *GRPCDescriptorResolver

	// Reflection snapshot state, guarded by snapshotMu and usable at its zero value.
	// snapshotting is non-nil while a snapshot is being taken and closed when it
	// finishes; snapshotErr and snapshotFailedAt hold the last failure, and
	// snapshotSettledPartial says a partial snapshot was refreshed to a partial one.
	snapshotMu             sync.Mutex
	snapshot               *GRPCReflectionSnapshot
	snapshotting           chan struct{}
	snapshotErr            error
	snapshotFailedAt       time.Time
	snapshotSettledPartial bool

	// snapshotReader reads a snapshot. Production leaves it nil and gets
	// readReflectionSnapshot; tests substitute it to drive the state without a node.
	snapshotReader func() (*GRPCReflectionSnapshot, error)

	// The descriptor warm-up runs exactly once per connection, whichever path
	// triggers it: Prewarm during endpoint setup, or initialize() on a connection
	// that was never prewarmed. warmOnce is what makes it once; warmed is closed
	// when the sweep has finished, and is what Prewarm waits on — a second caller
	// must be able to WAIT for the sweep, which sync.Once alone cannot express
	// without also blocking uninterruptibly.
	warmOnce sync.Once
	warmed   chan struct{}

	// Initialization state. `initialized` latches on SUCCESS only: a failed
	// initialize is retried by the next relay rather than replayed from a cached
	// error, which would strand the connection for the life of the pairing.
	initialized atomic.Bool
	initMu      sync.Mutex

	// closed is set by Close and never cleared: a closed connection stays closed.
	// Without it, Close leaves `initialized` true with a nil connector, so
	// ensureInitialized short-circuits and SendRequest walks into the nil — and in
	// the not-yet-initialized case it would instead silently resurrect the
	// connection by building a fresh connector (MAG-2808).
	closed atomic.Bool

	// newConnector builds the pooled connector. Production leaves it nil and gets
	// newGRPCConnectorFor; tests substitute a fake, or one that blocks mid-construction
	// to pin down the Close-during-initialization ordering. It is read under initMu
	// and must be set before the first request.
	newConnector grpcConnectorFactory

	// onReflection, when set, is told how each reflection session this connection tries on its
	// node ended: the warm-up sweep, a snapshot read, a lookup of a name the snapshot lacks, and
	// each resolver lookup. It is told nil when no request the session sent the node returned an
	// error, and the first error otherwise (reflectionTrailers.failed), the node's NotFound for a
	// name included. A session that tried to send the node nothing (a protoset answered a lookup,
	// or no connection) is not told. It feeds the router's internal-operations metric (MAG-4563).
	onReflection atomic.Pointer[func(error)]
}

// SetChainDescriptors lets this connection use the method definitions the other providers of its
// chain gave when its own node gives none, and with share adds its node's to them (MAG-5134). Only
// an admitted url's connection shares (GRPCDescriptorResolver.SetChainDescriptors).
func (g *GRPCDirectRPCConnection) SetChainDescriptors(chain *ChainDescriptors, share bool) {
	g.resolver.SetChainDescriptors(chain, share)
}

// SetReflectionObserver sets the function told how each reflection session that tried to send
// the node a request ended: nil when no request it sent the node returned an error, the first
// error otherwise.
func (g *GRPCDirectRPCConnection) SetReflectionObserver(observe func(error)) {
	g.onReflection.Store(&observe)
	g.resolver.SetLookupObserver(observe)
}

// observeReflection tells the reflection observer how session ended, once it tried to send the
// node a request.
func (g *GRPCDirectRPCConnection) observeReflection(session *reflectionTrailers) {
	if !session.attempted() {
		return
	}
	if observe := g.onReflection.Load(); observe != nil && *observe != nil {
		(*observe)(session.failed())
	}
}

// newGRPCDirectRPCConnection builds a gRPC connection with its descriptor cache in
// place. The cache is a pointer with no lazy initialization, so every construction
// site has to set it or the first descriptor lookup dereferences nil.
//
// It also gives the connection its own context, which is the connector's lifetime
// (MAG-2808). chainproxy.NewGRPCConnector treats the context it is handed as
// exactly that: addClientsAsynchronouslyGrpc ends with `go connectorLoop(ctx)`,
// and connectorLoop is `<-ctx.Done(); connector.Close()`. Because the pool is
// built lazily inside the FIRST relay, passing that relay's context down bound
// the pool's life to one request — the connector was torn down the moment the
// relay that happened to initialize it returned.
//
// That used to be merely wasteful: Close was a pool drain, and the next GetRpc
// silently re-dialled, costing a reconnect per relay. Once Close became permanent
// it turned terminal — every subsequent checkout returns ErrGRPCConnectorClosed
// and the refill paths discard the dials that would have healed it, while
// endpoint.DirectConnections caches this object for the whole pairing. The
// context is deliberately rooted at Background rather than at any caller's:
// re-parenting it on a context this connection does not own is the bug.
func newGRPCDirectRPCConnection(nodeUrl common.NodeUrl) *GRPCDirectRPCConnection {
	connectorCtx, connectorCancel := context.WithCancel(context.Background())
	g := &GRPCDirectRPCConnection{
		nodeUrl:          nodeUrl,
		descriptorsCache: &common.SafeSyncMap[string, *desc.MethodDescriptor]{},
		warmed:           make(chan struct{}),
		connectorCtx:     connectorCtx,
		connectorCancel:  connectorCancel,
	}
	g.resolver = NewGRPCDescriptorResolver(connectorCtx, &g.nodeUrl.GrpcConfig, g.nodeUrl.Url, g.descriptorsCache, g.borrowConn)
	return g
}

// SetConnObserver gives the connection what is told about its upstream connections. Call it before
// the connection is used.
func (g *GRPCDirectRPCConnection) SetConnObserver(observer common.UpstreamConnObserver) {
	g.observer = observer
}

// borrowConn lends a pooled client to a descriptor lookup or a reflection query:
// checked out under connMu, so Close cannot swap the connector out from under the
// checkout, and handed back through the same connector. ErrGRPCConnectionClosed
// when there is no connector any more.
func (g *GRPCDirectRPCConnection) borrowConn(ctx context.Context) (*grpc.ClientConn, func(), error) {
	g.connMu.RLock()
	connector := g.connector
	if connector == nil {
		g.connMu.RUnlock()
		return nil, nil, ErrGRPCConnectionClosed
	}
	conn, err := connector.GetRpc(ctx, true)
	g.connMu.RUnlock()
	if err != nil {
		return nil, nil, err
	}
	return conn, func() { connector.ReturnRpc(conn) }, nil
}

// grpcConnectorFactory mirrors chainproxy.NewGRPCConnector, including its two
// contexts: lifetimeCtx owns the pool, dialCtx bounds only the initial blocking
// dial. It completes the seam grpcConnectorInterface already opens — without it,
// reaching initialize() in a test means dialing a real node.
type grpcConnectorFactory func(lifetimeCtx, dialCtx context.Context, nConns uint, nodeUrl common.NodeUrl) (grpcConnectorInterface, error)

// newGRPCConnectorFor is the production factory for the node configured as configuredURL, which
// the connector's lines name by its fingerprint, the url label of its per-url series: the nodeUrl
// it is given is the url without its scheme (initialize). It returns an explicit nil interface
// on failure: returning the (*GRPCConnector)(nil) that NewGRPCConnectorFor hands back
// alongside an error would produce a non-nil interface holding a nil pointer, and
// every downstream nil check would silently pass.
func newGRPCConnectorFor(configuredURL string, observer common.UpstreamConnObserver) grpcConnectorFactory {
	return func(lifetimeCtx, dialCtx context.Context, nConns uint, nodeUrl common.NodeUrl) (grpcConnectorInterface, error) {
		connector, err := chainproxy.NewGRPCConnectorFor(lifetimeCtx, dialCtx, nConns, nodeUrl, configuredURL, observer)
		if err != nil {
			return nil, err
		}
		return connector, nil
	}
}

// ErrGRPCConnectionClosed is returned when a request is attempted on a gRPC
// direct connection that has been closed. Callers should treat it as a normal
// relay failure and fail over, not as a fatal condition.
var ErrGRPCConnectionClosed = errors.New("gRPC connection is closed")

// ErrNoMethodDescriptor is the router holding no definition of a gRPC method: this node's lookup
// (server reflection) failed, is waiting out an earlier failure, or did not describe the method, and
// no other provider of the chain has given one either (ChainDescriptors, MAG-5134). It is not the
// provider's failure. A JSON request that needed the definition was never sent, so the relay says
// nothing about the node (MAG-5675); verification cannot run a check that needs it, and the tracker
// reports the provider's height unknown, not the provider down.
var ErrNoMethodDescriptor = errors.New("no definition of the gRPC method from any provider of the chain")

// ErrTypeLookupFailed is a JSON gRPC request the router could not convert to the method's message
// because this node failed the lookup of a type the request names, such as a google.protobuf.Any's:
// its reflection was throttled, unavailable, broken or incomplete, or the node does not serve
// reflection. Nothing was sent to the node, and another node may describe the type, so it is the
// node's gap, read as ErrNoMethodDescriptor is (MAG-5676).
var ErrTypeLookupFailed = errors.New("this node's lookup of a type the request names failed")

// ErrGRPCRequestNotValidJSON is a JSON gRPC request that is not JSON the method's message reads: it
// does not parse, it is cut short, or a value has the wrong type for its field. Every node refuses it
// the same way, so it is the caller's to fix, and the listener answers INVALID_ARGUMENT with this
// sentence. The chain parser refuses the first kinds before a provider is picked; the conversion at
// send time finds the rest, and then nothing was sent to the node (MAG-5676).
var ErrGRPCRequestNotValidJSON = errors.New("the request message is not valid JSON for the method")

// ErrFailedAfterRedirect marks a request that a server received and answered with a redirect, whose
// next hop then failed: Go's client follows a 301, 302, 303, 307 or 308 itself, and the error it
// returns is the failed hop's. A refused dial on that hop reads the same as a request that never left
// the router, so this mark says a server had it: a write so failed may have run (MAG-5256). On a
// write (WithWriteRequest) a later hop's answer is this error too, whatever its status, when a hop on
// the way was a 301, 302 or 303: Go sends the next hop a GET without the body, so that answer is not
// about the transaction. After 307 and 308 hops alone the last hop's answer is the write's own
// (redirectsKeptTheRequest).
var ErrFailedAfterRedirect = errors.New("a server answered the request with a redirect, and the next hop failed")

// writeRequestKey is the context key WithWriteRequest sets.
type writeRequestKey struct{}

// WithWriteRequest marks ctx as a write's send (MAG-5256): the HTTP sender returns
// ErrFailedAfterRedirect for an answer from a later hop of a redirect that changed the request,
// rather than that answer (redirectsKeptTheRequest).
func WithWriteRequest(ctx context.Context) context.Context {
	return context.WithValue(ctx, writeRequestKey{}, true)
}

// isWriteRequest reports whether ctx was marked by WithWriteRequest.
func isWriteRequest(ctx context.Context) bool {
	write, _ := ctx.Value(writeRequestKey{}).(bool)
	return write
}

// answeredAfterRedirect reports whether resp, the answer to req, came from a later hop of a redirect:
// Go's client made the request it sent last for a redirect (http.Request.Response), or that request is
// not req's URL.
func answeredAfterRedirect(req *http.Request, resp *http.Response) bool {
	if req == nil || req.URL == nil || resp == nil || resp.Request == nil {
		return false
	}
	return resp.Request.Response != nil || (resp.Request.URL != nil && resp.Request.URL.String() != req.URL.String())
}

// redirectsKeptTheRequest reports whether every redirect on the way to resp was a 307 or a 308, after
// which Go's client sends the next hop the same method and body (RFC 9110 sections 15.4.8 and
// 15.4.9): the server that answered such a redirect says it did not take the request, and the last
// hop's answer is the request's own. A 301, 302 or 303 on the way, or a hop Go recorded no redirect
// for, reports false. A write follows a same-site 307 or 308 (MAG-5254, Avi 2026-12-08), and is
// read by the answer it gets.
func redirectsKeptTheRequest(resp *http.Response) bool {
	if resp == nil || resp.Request == nil || resp.Request.Response == nil {
		return false
	}
	for hop := resp.Request; hop != nil && hop.Response != nil; hop = hop.Response.Request {
		switch hop.Response.StatusCode {
		case http.StatusTemporaryRedirect, http.StatusPermanentRedirect:
		default:
			return false
		}
	}
	return true
}

// failedAfterRedirect reports whether err, which sending req returned, is a later hop's: the
// *url.Error Go's client returns names the URL of the request that failed, written as the client
// writes it (urlInClientError), and a redirect's URL is not req's own. A redirect to req's own URL
// cannot be told apart, and reads as req's.
func failedAfterRedirect(req *http.Request, err error) bool {
	var urlErr *url.Error
	if req == nil || req.URL == nil || !errors.As(err, &urlErr) {
		return false
	}
	return urlErr.URL != urlInClientError(req.URL)
}

// urlInClientError is u as net/http's client writes it into the *url.Error it returns: u.String(),
// with a password replaced by "***".
func urlInClientError(u *url.URL) string {
	if _, passwordSet := u.User.Password(); passwordSet {
		return strings.Replace(u.String(), u.User.String()+"@", u.User.Username()+":***@", 1)
	}
	return u.String()
}

// RequestNeverSent reports whether err is an attempt the router gave up on before the request reached
// the node: a JSON gRPC request this node gave no method definition for (ErrNoMethodDescriptor), one
// whose type lookup this node failed (ErrTypeLookupFailed), or one that is not JSON the method's
// message reads (ErrGRPCRequestNotValidJSON). Such an attempt tested nothing about the endpoint and
// cannot have delivered a write (MAG-5134, MAG-5676).
func RequestNeverSent(err error) bool {
	return errors.Is(err, ErrNoMethodDescriptor) || errors.Is(err, ErrTypeLookupFailed) || errors.Is(err, ErrGRPCRequestNotValidJSON)
}

// DirectRPCPrewarmBudget bounds the readiness step that endpoint setup runs
// before publishing connections.
//
// It is a cap on how long setup WAITS, not on the work: a prewarm that overruns
// keeps going in the background and the endpoint is published regardless. That
// asymmetry is deliberate. Publishing an unwarmed endpoint costs at most one slow
// relay, which the detached-lookup half of MAG-2860 already makes recoverable,
// whereas letting an unreachable upstream hold up setup would make boot fatal on
// upstream health — which it must never be.
//
// Prewarms run concurrently, so this is the budget for the slowest endpoint, not
// the sum. It sits below the sweep's own 6x-reflection-timeout budget: setup
// waits for the common case and declines to wait out the pathological one.
const DirectRPCPrewarmBudget = 15 * time.Second

// PrewarmDirectConnections runs the pre-relay readiness step on every connection
// that has one, concurrently, and returns when they have all finished or the
// budget runs out.
//
// This is the boundary that makes "no relay is ever cold" true rather than
// merely likely (MAG-2860). Connections are constructed lazily — a gRPC one has
// made no network call at all when NewDirectRPCConnection returns — so without a
// step like this the first relay to an endpoint is the one that dials it and
// resolves its descriptors, and for cross-validation, which needs N successes in
// a single request, that first relay failing IS the reported bug. Call this
// before the endpoints holding these connections are published.
//
// It never returns an error and never withholds anything: a connection that
// fails or overruns is logged and left to the on-demand path.
func PrewarmDirectConnections(ctx context.Context, connections []DirectRPCConnection, budget time.Duration) {
	// Keep the connection next to its prewarmer rather than asserting back to it
	// later: the two views are of the same object, but only this loop has proof of
	// that.
	type target struct {
		connection DirectRPCConnection
		prewarmer  DirectRPCPrewarmer
	}
	targets := make([]target, 0, len(connections))
	for _, connection := range connections {
		if prewarmer, ok := connection.(DirectRPCPrewarmer); ok {
			targets = append(targets, target{connection: connection, prewarmer: prewarmer})
		}
	}
	if len(targets) == 0 {
		return
	}

	ctx, cancel := context.WithTimeout(ctx, budget)
	defer cancel()

	var wg sync.WaitGroup
	for _, t := range targets {
		wg.Add(1)
		go func(t target) {
			defer wg.Done()
			if err := t.prewarmer.Prewarm(ctx); err != nil {
				// Warning, not error: an endpoint that could not be prewarmed is still
				// a usable endpoint, and saying otherwise at boot would read as a
				// failure the operator has to act on.
				utils.FormatWarning("direct RPC connection prewarm did not complete", metrics.NodeError(err, "", t.connection.GetURL()),
					utils.LogAttr("endpoint", metrics.NodeLogName("", t.connection.GetURL())))
			}
		}(t)
	}

	// Wait on a channel rather than wg.Wait() directly. Every Prewarm honours ctx,
	// so this should be redundant — but "should" is not a bound, and setup blocking
	// forever on a misbehaving transport is precisely the failure this budget exists
	// to rule out.
	done := make(chan struct{})
	go func() {
		wg.Wait()
		close(done)
	}()

	select {
	case <-done:
	case <-ctx.Done():
		utils.FormatWarning("direct RPC prewarm budget elapsed, publishing endpoints anyway", ctx.Err(),
			utils.LogAttr("connections", len(targets)),
			utils.LogAttr("budget", budget))
	}
}

// grpcConnectorInterface is the connector seam the tests substitute: the one declaration,
// chainproxy.GRPCConnectorInterface, under the name this package's fakes use.
type grpcConnectorInterface = chainproxy.GRPCConnectorInterface

// GRPCMethodHeader is the header key for the gRPC method path
const GRPCMethodHeader = "x-grpc-method"

// GRPCContentTypeHeader is the header key for content type (proto or json)
const GRPCContentTypeHeader = "x-grpc-content-type"

// GRPCNodeErrorResponse represents a gRPC error returned as JSON
type GRPCNodeErrorResponse struct {
	// ErrorMessage is the node's status message. handleGRPCError masks it with utils.RedactSecrets,
	// as the node wrote it, before it builds the response.
	ErrorMessage string `json:"error_message"`
	ErrorCode    uint32 `json:"error_code"`
	// ErrorDetails is the node's status details, a google.rpc.Status holding only its details,
	// serialized: the listener puts them back on the status it answers the client with, so the
	// client gets the details the node sent (MAG-5129). Withheld secrets are already masked
	// (redactStatusDetails); empty when the node sent none.
	ErrorDetails []byte `json:"error_details,omitempty"`
}

// NewDirectRPCConnection creates a new direct RPC connection based on URL protocol.
// The apiInterface parameter provides context for protocol detection when URL has no scheme
// (e.g., bare "host:port" should be treated as gRPC when apiInterface is "grpc").
func NewDirectRPCConnection(
	ctx context.Context,
	nodeUrl common.NodeUrl,
	parallelConnections uint,
	apiInterface string, // Optional: used for protocol detection hint (e.g., "grpc", "rest", "jsonrpc")
) (DirectRPCConnection, error) {
	protocol, err := DetectProtocol(nodeUrl.Url, apiInterface)
	if err != nil {
		return nil, fmt.Errorf("failed to detect protocol: %w", err)
	}

	switch protocol {
	case DirectRPCProtocolHTTP, DirectRPCProtocolHTTPS:
		// Use the shared optimized client so every smart-router HTTP connection
		// benefits from:
		//   - MaxIdleConnsPerHost pooling    (reuses TCP conns under load)
		//   - TLS session cache              (faster reconnects, less handshake CPU)
		//   - ForceAttemptHTTP2              (multiplexes streams on one conn)
		//
		// Compression is not a transport setting: the transport leaves it on for
		// the chainlib proxies, and every request from this connection sets its own
		// Accept-Encoding (see SendRequest).
		//
		// The backing transport is a singleton from common.SharedHttpTransport(),
		// so all HTTPDirectRPCConnection instances share one connection pool.
		// Per-request deadlines still come from the caller's context via
		// http.NewRequestWithContext; the client's own 5-minute timeout is a
		// safety backstop.
		client := common.OptimizedHttpClient()
		client.CheckRedirect = CheckRedirect
		conn := &HTTPDirectRPCConnection{
			nodeUrl:  nodeUrl,
			protocol: protocol,
			client:   client,
		}
		return conn, nil

	case DirectRPCProtocolWS, DirectRPCProtocolWSS:
		// Request/response over WebSocket uses the shared go-ethereum-derived
		// JSON-RPC client (rpcclient), dialed lazily on first SendRequest.
		// Subscriptions/streaming continue to use the dedicated UpstreamWSPool layer.
		return &WebSocketDirectRPCConnection{
			nodeUrl:   nodeUrl,
			protocol:  protocol,
			isJsonRPC: !strings.EqualFold(apiInterface, spectypes.APIInterfaceTendermintRPC),
		}, nil

	case DirectRPCProtocolGRPC:
		return newGRPCDirectRPCConnection(nodeUrl), nil

	default:
		return nil, fmt.Errorf("unsupported protocol: %s", protocol)
	}
}

// DetectProtocol detects the RPC protocol from URL scheme.
// The apiInterface parameter provides a hint when the URL has no explicit scheme:
//   - For "grpc" interface: bare "host:port" → gRPC
//   - For other interfaces: bare "host:port" → HTTPS (default)
//
// Bare host:port is treated as gRPC for the "grpc" interface, HTTPS otherwise.
func DetectProtocol(urlStr string, apiInterface string) (DirectRPCProtocol, error) {
	// Handle bare host:port URLs (e.g. "cosmos-grpc.publicnode.com:443") before url.Parse.
	// Go's url.Parse treats "word:" as scheme:opaque, so "host.com:443" becomes
	// scheme="host.com", opaque="443" — the scheme == "" branch below is never reached.
	// Checking for "://" is sufficient: all valid scheme URLs contain it.
	if !strings.Contains(urlStr, "://") {
		if strings.ToLower(apiInterface) == spectypes.APIInterfaceGrpc {
			return DirectRPCProtocolGRPC, nil
		}
		return DirectRPCProtocolHTTPS, nil
	}

	parsed, err := url.Parse(urlStr)
	if err != nil {
		return "", fmt.Errorf("invalid URL: %w", err)
	}

	scheme := strings.ToLower(parsed.Scheme)
	switch scheme {
	case "http":
		return DirectRPCProtocolHTTP, nil
	case "https":
		return DirectRPCProtocolHTTPS, nil
	case "ws":
		return DirectRPCProtocolWS, nil
	case "wss":
		return DirectRPCProtocolWSS, nil
	case "grpc", "grpcs":
		return DirectRPCProtocolGRPC, nil
	default:
		return "", fmt.Errorf("unsupported URL scheme: %s", scheme)
	}
}

// SendRequest implements DirectRPCConnection for HTTP/HTTPS: a POST of data to the url, as
// application/json unless a caller header names another Content-Type. Callers needing another
// method or path use DoHTTPRequest; both go through do, so they set headers by the same rules.
// A 4xx/5xx reply comes back as the response and an *HTTPStatusError together.
func (h *HTTPDirectRPCConnection) SendRequest(
	ctx context.Context,
	data []byte,
	headers map[string]string,
) (*DirectRPCResponse, error) {
	callerHeaders := make([]pairingtypes.Metadata, 0, len(headers))
	for name, value := range headers {
		callerHeaders = append(callerHeaders, pairingtypes.Metadata{Name: name, Value: value})
	}
	resp, err := h.do(ctx, http.MethodPost, h.nodeUrl.Url, data, common.JSONContentType, callerHeaders)
	if err != nil {
		return nil, err
	}

	// Build response with metadata (HTTP headers)
	response := &DirectRPCResponse{
		Data:       resp.Body,
		Metadata:   resp.Headers, // http.Header is map[string][]string
		StatusCode: resp.StatusCode,
	}

	// A redirect the request's policy did not follow, or an informational status, is no answer
	// (RedirectsNever, which the poll of a JSON-RPC or Tendermint RPC url carries, MAG-5248).
	if RedirectOrInformational(resp.StatusCode) {
		return response, ErrRedirectNotFollowed
	}

	// Check HTTP status code and return error for non-2xx responses
	// Note: For JSON-RPC, status 200 with RPC error in body is common and valid
	// We return the response in both cases - the caller will check for RPC errors
	if resp.StatusCode >= 400 {
		return response, NewHTTPStatusError(resp.StatusCode, resp.Status, resp.Headers, resp.Body)
	}

	return response, nil
}

// maxPresizedResponseBytes is the largest Content-Length readResponseBody trusts for its one
// up-front allocation. It sits above the block replies these routers serve today: a Solana block
// reply is 5–7 MB, and Tendermint's default block.max_bytes is 21 MB. A chain can raise
// block.max_bytes past it (CometBFT allows 100 MB), and a reply is larger than the block it
// carries. It exists because the length is the upstream's claim: without a bound, a wrong one
// would allocate memory before the transport finds out the body is shorter. A longer
// announcement is read as it arrives, as it was before.
const maxPresizedResponseBytes = 32 << 20

// readResponseBody reads an upstream response body. When the upstream announced a length, the
// body is read into one buffer of exactly that size (MAG-3845). io.ReadAll cannot know the
// size, so it reads into a chain of growing buffers and then copies them all into a final one:
// for a 5.9 MB Solana block that is 14.6 MB allocated and a full extra copy, against 5.9 MB and
// none. A body with no announced length goes through readUnsizedBody, and one announced above
// maxPresizedResponseBytes through io.ReadAll. Read errors, including a body shorter than
// announced, come back as they did before.
func readResponseBody(resp *http.Response) ([]byte, error) {
	size := resp.ContentLength
	if size <= 0 {
		return readUnsizedBody(resp.Body)
	}
	if size > maxPresizedResponseBytes {
		return io.ReadAll(resp.Body)
	}
	// One spare byte, so a body of exactly the announced length reaches EOF without growing
	// the buffer (the same approach as os.ReadFile).
	body := make([]byte, 0, size+1)
	for {
		n, err := resp.Body.Read(body[len(body):cap(body)])
		body = body[:len(body)+n]
		if err != nil {
			if errors.Is(err, io.EOF) {
				return body, nil
			}
			return body, err
		}
		if len(body) == cap(body) {
			// Longer than announced. The transport enforces Content-Length, so this should not
			// happen; grow rather than cut the body short if it ever does.
			body = append(body, 0)[:len(body)]
		}
	}
}

// HTTPStatusError represents an HTTP error response (4xx/5xx)
type HTTPStatusError struct {
	StatusCode int
	// Status is the upstream's own status line, "503 Service Temporarily Unavailable" from an nginx
	// front, "503 Service Unavailable" from another. It is for the client reply only and is kept out
	// of Error(), see there. Empty when the producer had no status line.
	Status string
	// Body is the upstream's body as the router reads it: decoded from the content codings its
	// Content-Encoding names (NewHTTPStatusError), so every reading of it (the classification, the
	// error records, the masking, the log) reads what the node wrote and not its encoded bytes
	// (rulebook Part I R-A, MAG-6466). Nil when BodyUndecodable.
	Body []byte
	// ContentType is the upstream's Content-Type, so its body reaches the client labelled as the
	// upstream labelled it (MAG-4481). Empty when the upstream sent none.
	ContentType string
	// ContentEncoding is the upstream's Content-Encoding, its lines joined as one list, when it names
	// a coding other than identity: for the log, beside the body read decoded. Empty for a body sent in
	// no coding, and for a lone gzip the transport inflated before anything read it
	// (readHTTPResponseBody). A reply that forwards the body sends it decoded, without a
	// Content-Encoding (MAG-6466).
	ContentEncoding string
	// BodyUndecodable is set when the body cannot be read (readNodeBody): ContentEncoding names a
	// coding the router does not decode on a body that is not JSON as it came, or the body does not
	// decode as it says, or its decode runs past maxDecodedBodyBytes. It can be neither read nor masked,
	// so no reply forwards it.
	BodyUndecodable bool
	// RetryAfter is what a rate-limiting upstream asked for, or 0 when it sent no usable
	// Retry-After. Read it through common.RetryAfterFrom rather than the field, so a caller
	// works the same whichever path produced the error.
	RetryAfter time.Duration
	// RetryAfterHeader is the upstream's Retry-After as it sent it, for the reply that forwards its
	// answer (rulebook Part I R-A: forwarded as is). Empty when it sent none.
	RetryAfterHeader string
}

// Forwardable reports whether a reply may forward the upstream's answer: its status, and its body
// when the router can read it. An answer whose body it cannot read (BodyUndecodable) is not forwarded,
// but for a 429: the node's throttle goes back as the node's 429 with its Retry-After whatever its
// body, the body dropped (rulebook Part I R-K: the router never stamps its own status over a node's
// throttle; MAG-6466).
func (e *HTTPStatusError) Forwardable() bool {
	return !e.BodyUndecodable || e.StatusCode == http.StatusTooManyRequests
}

func (e *HTTPStatusError) Error() string {
	// One text per status code, whatever the vendor: the best-error picker groups failed providers
	// by this string and the classifier scans it, so the upstream's own reason phrase (Status)
	// must not reach it. Two vendors' 503s that read differently stop counting as the same error,
	// and the picker then chooses between them at random (MAG-4218).
	if text := http.StatusText(e.StatusCode); text != "" {
		return fmt.Sprintf("HTTP %d %s", e.StatusCode, text)
	}
	return fmt.Sprintf("HTTP %d", e.StatusCode)
}

// upstreamBodyLogCap bounds an upstream's text logged as a field: its body (MAG-4481), and the
// Content-Encoding it named (MAG-6466).
const upstreamBodyLogCap = 256

// upstreamLogCut is an upstream's text as a log field carries it: its first upstreamBodyLogCap
// bytes, without a character the cut splits.
func upstreamLogCut(text []byte) string {
	if len(text) > upstreamBodyLogCap {
		text = text[:upstreamBodyLogCap]
	}
	return strings.ToValidUTF8(string(text), "")
}

// UpstreamAnswerLogAttrs returns the upstream's own status line and body as log fields when err
// carries an upstream answer, and nothing otherwise. Error() is canonical and carries neither
// (see there), so a log line that wants them asks for them here. The body is cut at 256 bytes and
// redacted, as any other log field, and so is the Content-Encoding the upstream named: a header can
// name any number of codings.
func UpstreamAnswerLogAttrs(err error) []utils.Attribute {
	return UpstreamAnswerLogAttrsLogged(err, nil)
}

// UpstreamAnswerLogAttrsLogged is UpstreamAnswerLogAttrs with the body rewritten by logged before
// the cut, so a cut cannot leave a piece of what logged takes out: a GraphQL write's signed bytes
// (MAG-5122). nil leaves the body as is.
func UpstreamAnswerLogAttrsLogged(err error, logged func(string) string) []utils.Attribute {
	var httpErr *HTTPStatusError
	if !errors.As(err, &httpErr) {
		return nil
	}
	status := httpErr.Status
	if status == "" {
		status = strconv.Itoa(httpErr.StatusCode)
	}
	body := httpErr.Body
	if logged != nil {
		body = []byte(logged(string(body)))
	}
	attrs := []utils.Attribute{
		utils.LogAttr("upstream_status", status),
		utils.LogAttr("upstream_body", utils.RedactSecrets(upstreamLogCut(body))),
	}
	if httpErr.ContentEncoding != "" {
		// The body above is the decoded one; empty when it could not be decoded.
		attrs = append(attrs, utils.LogAttr("upstream_content_encoding", upstreamLogCut([]byte(httpErr.ContentEncoding))))
	}
	return attrs
}

// Unwrap presents a 429 as the shared rate-limit error, so errors.Is(err,
// common.StatusCodeError429) and common.RetryAfterFrom read the same on the direct path as
// on the chainlib proxies. Any other status has nothing to unwrap to.
func (e *HTTPStatusError) Unwrap() error {
	if e.StatusCode != http.StatusTooManyRequests {
		return nil
	}
	return &common.RateLimitedError{RetryAfter: e.RetryAfter}
}

// NewHTTPStatusError builds the error for a 4xx/5xx reply, with ContentType and the Retry-After read
// from the reply's headers, and the body read by its Content-Encoding (readNodeBody, MAG-6466). Every
// producer goes through it, so the error reads the same whichever path saw the status.
func NewHTTPStatusError(statusCode int, status string, header map[string][]string, body []byte) *HTTPStatusError {
	retryAfter, _ := common.ParseRetryAfter(header, time.Now())
	httpErr := &HTTPStatusError{
		StatusCode:       statusCode,
		Status:           status,
		Body:             body,
		ContentType:      http.Header(header).Get("Content-Type"),
		RetryAfter:       retryAfter,
		RetryAfterHeader: http.Header(header).Get("Retry-After"),
	}
	if len(contentCodings(header)) == 0 {
		return httpErr
	}
	httpErr.ContentEncoding = strings.Join(http.Header(header).Values("Content-Encoding"), ", ")
	decoded, reading := readNodeBody(header, body)
	httpErr.Body, httpErr.BodyUndecodable = decoded, reading == readNothing
	return httpErr
}

func (h *HTTPDirectRPCConnection) GetProtocol() DirectRPCProtocol {
	return h.protocol
}

func (h *HTTPDirectRPCConnection) Close() error {
	return nil
}

func (h *HTTPDirectRPCConnection) GetURL() string {
	return h.nodeUrl.Url
}

func (h *HTTPDirectRPCConnection) GetNodeUrl() *common.NodeUrl {
	return &h.nodeUrl
}

// ErrBuildHTTPRequest marks a request DoHTTPRequest could not even build, so nothing was sent.
// The senders wrap it like any error from the wire, so the router's protocol-error count needs this
// mark to leave the router's own failure out (MAG-3536, MAG-4718). The message is unchanged.
var ErrBuildHTTPRequest = errors.New("failed to build HTTP request")

// DoHTTPRequest implements HTTPDirectRPCDoer for REST support (Phase 4)
// Executes HTTP request with variable method (GET/POST/PUT/DELETE)
func (h *HTTPDirectRPCConnection) DoHTTPRequest(
	ctx context.Context,
	params HTTPRequestParams,
) (*HTTPDirectRPCResponse, error) {
	// Don't return error for 4xx/5xx - client needs the response
	ctx = WithRedirectPolicy(ctx, params.Redirects, h.nodeUrl.AuthConfig.AuthQuery)
	return h.do(ctx, params.Method, params.URL, params.Body, params.ContentType, params.Headers)
}

// do sends one request to the node and reads the whole reply, inflated if the upstream gzipped
// it. Both senders use it, so headers are applied in one order for JSON-RPC and REST alike:
//   - the url's auth headers, then the client's address when the url asks for IP forwarding;
//   - contentType, for a request with a body, BEFORE the caller's headers, so a spec-supplied
//     content-type wins over this default instead of being overwritten by it. Stellar's REST
//     POST collection overrides it to application/x-www-form-urlencoded (Horizon rejects
//     anything else on /transactions with 415). This matches the chainlib REST proxy;
//   - the caller's headers, where an empty value deletes the header (the spec's nullify);
//   - the router's User-Agent, for a request none of these gave one;
//   - Accept-Encoding last, so no caller header can override it.
func (h *HTTPDirectRPCConnection) do(
	ctx context.Context,
	method, url string,
	body []byte,
	contentType string,
	headers []pairingtypes.Metadata,
) (*HTTPDirectRPCResponse, error) {
	var bodyReader io.Reader
	if body != nil {
		bodyReader = bytes.NewReader(body)
	}

	ctx = common.WithHTTPConnTrace(ctx, h.observer, h.protocol == DirectRPCProtocolHTTPS)

	// Apply auth path transformation (e.g., prepend /api/v1 if configured)
	req, err := http.NewRequestWithContext(ctx, method, h.nodeUrl.AuthConfig.AddAuthPath(url), bodyReader)
	if err != nil {
		// NewRequestWithContext only fails on malformed URL / method — a programmer
		// error, not a transport failure or upstream outage.
		return nil, fmt.Errorf("%w: %w", ErrBuildHTTPRequest, err)
	}

	h.nodeUrl.SetAuthHeaders(ctx, req.Header.Set)
	h.nodeUrl.SetIpForwardingIfNecessary(ctx, req.Header.Set)
	if body != nil && contentType != "" {
		req.Header.Set("Content-Type", contentType)
	}
	for _, header := range headers {
		if header.Value == "" {
			req.Header.Del(header.Name)
		} else {
			req.Header.Set(header.Name, header.Value)
		}
	}
	common.SetDefaultUserAgent(req.Header)
	// Accept-Encoding is the url's own (NodeUrl.AcceptEncoding): identity unless
	// the operator opted it in to gzip. Setting any value keeps Go's http client
	// from adding `gzip` and decoding it on its own. That path cost the eth router
	// ~30-39% of its CPU (http2gzipReader → compress/flate.decompressor), and
	// asking for identity took it from 2.47 cores to 1.23 (MAG-1589). This
	// scoping is smart-router-only: the shared transport still lets provider
	// chain proxies keep their standard auto-gzip behavior. A gzip reply is
	// inflated by readHTTPResponseBody instead.
	req.Header.Set("Accept-Encoding", h.nodeUrl.UpstreamAcceptEncoding())
	h.markRetireIfDue(req)

	resp, err := h.client.Do(req)
	if err != nil {
		if failedAfterRedirect(req, err) {
			return nil, fmt.Errorf("http request failed: %w: %w", ErrFailedAfterRedirect, err)
		}
		return nil, fmt.Errorf("http request failed: %w", err)
	}
	defer resp.Body.Close()
	if isWriteRequest(ctx) && answeredAfterRedirect(req, resp) && !redirectsKeptTheRequest(resp) {
		// The server the write went to answered with a redirect that changed the request, and the
		// answer is a later hop's: after a 301, 302 or 303 a GET without the body, so its status says
		// nothing of the transaction the first server may have run (MAG-5256). After 307 and 308 hops
		// alone the same request went on, and the answer is the write's own.
		return nil, fmt.Errorf("http request failed: %w: a later hop answered %d", ErrFailedAfterRedirect, resp.StatusCode)
	}
	h.observeStatus(resp.StatusCode)

	respBody, err := readHTTPResponseBody(resp)
	if err != nil {
		return nil, fmt.Errorf("failed reading response: %w", err)
	}

	return &HTTPDirectRPCResponse{
		StatusCode: resp.StatusCode,
		Status:     resp.Status,
		Headers:    resp.Header,
		Body:       respBody,
	}, nil
}

// SendRequest implements DirectRPCConnection for WebSocket/WSS.
//
// It ships the already-built request body as a single JSON-RPC frame over a
// persistent WebSocket connection and waits for the id-correlated response
// frame, presenting the same raw-bytes-in / raw-bytes-out contract as the HTTP
// transport. This is request/response only — subscriptions/streaming use the
// dedicated UpstreamWSPool layer.
func (w *WebSocketDirectRPCConnection) SendRequest(
	ctx context.Context,
	data []byte,
	headers map[string]string,
) (*DirectRPCResponse, error) {
	client, err := w.ensureClient(ctx)
	if err != nil {
		return nil, fmt.Errorf("failed to dial WebSocket %s: %w", w.nodeUrl.UrlStr(), err)
	}

	// Decode the already-built request body to recover id/method/params for the
	// typed client API. Params is interface{}, so a JSON array decodes to
	// []interface{} and an object to map[string]interface{} — exactly the shapes
	// CallContext accepts.
	var reqMsg rpcInterfaceMessages.JsonrpcMessage
	if err := json.Unmarshal(data, &reqMsg); err != nil {
		return nil, fmt.Errorf("failed to parse JSON-RPC request for WebSocket %s: %w", w.nodeUrl.UrlStr(), err)
	}

	// Call under a connection-unique id rather than the caller's, so concurrent
	// requests cannot collide, then restore the caller's id on the reply.
	wireID := json.RawMessage(strconv.FormatUint(w.wireID.Add(1), 10))

	reply, err := w.callUpstream(ctx, client, wireID, reqMsg)
	if err != nil {
		return nil, err
	}

	// Restore the caller's id on a copy of the reply, so that this does not
	// depend on the client handing back a message of its own.
	out := *reply
	out.ID = reqMsg.ID // caller's id (omitted/empty for notifications)

	respBytes, err := json.Marshal(&out)
	if err != nil {
		return nil, fmt.Errorf("failed to marshal WebSocket response for %s: %w", w.nodeUrl.UrlStr(), err)
	}
	utils.FormatTrace("WebSocket SendRequest succeeded",
		utils.LogAttr("endpoint", metrics.NodeLogName("", w.nodeUrl.Url)),
		utils.LogAttr("method", reqMsg.Method),
		utils.LogAttr("responseBytes", len(respBytes)),
	)
	return &DirectRPCResponse{Data: respBytes, StatusCode: http.StatusOK}, nil
}

// SetConnObserver gives the connection what is told about its upstream connections, the client's own
// reconnects included. Call it before the connection is used.
func (w *WebSocketDirectRPCConnection) SetConnObserver(observer common.UpstreamConnObserver) {
	w.observer = observer
}

// SetXRPLWebSocketFlattening marks this connection as talking to an XRP Ledger node over
// wss://, so SendRequest flattens a request's single params object to the message's top
// level instead of sending it nested, as rippled's WebSocket API requires (MAG-5452).
func (w *WebSocketDirectRPCConnection) SetXRPLWebSocketFlattening() {
	w.xrplWebSocketFlattening = true
}

// callUpstream sends reqMsg over client, flattening it first when this connection is talking to
// an XRP Ledger node over wss:// (see SetXRPLWebSocketFlattening) and the request has rippled's
// usual single params object or no arguments. Malformed parameter shapes
// use the ordinary nested-params path, and on an XRP Ledger connection the reply's
// error is read as rippled writes it, as the flattened path reads it (rpcclient.ReadRippledError).
func (w *WebSocketDirectRPCConnection) callUpstream(ctx context.Context, client *rpcclient.Client, wireID json.RawMessage, reqMsg rpcInterfaceMessages.JsonrpcMessage) (*rpcclient.JsonrpcMessage, error) {
	if w.xrplWebSocketFlattening {
		if fields, ok := rpcInterfaceMessages.FlattenXRPLWebSocketParams(reqMsg.Params); ok {
			return client.CallContextFlat(ctx, wireID, reqMsg.Method, fields)
		}
	}
	resp, err := client.CallContext(ctx, wireID, reqMsg.Method, reqMsg.Params, w.isJsonRPC, false)
	if err == nil && w.xrplWebSocketFlattening {
		resp = rpcclient.ReadRippledError(resp)
	}
	return resp, err
}

// ensureClient lazily dials the WebSocket on first use and caches the resulting
// rpcclient.Client. The client owns reconnection internally (Client.write ->
// reconnect, using each call's context), so a single successful dial survives
// transient socket drops; only a failed initial dial leaves client nil, and the
// next call retries the dial. The dial context is used only to establish the
// connection — it does not bound the connection's lifetime.
func (w *WebSocketDirectRPCConnection) ensureClient(ctx context.Context) (*rpcclient.Client, error) {
	w.mu.Lock()
	defer w.mu.Unlock()
	if w.closed {
		return nil, fmt.Errorf("WebSocket connection is closed for endpoint %s", w.nodeUrl.UrlStr())
	}
	if w.client != nil {
		return w.client, nil
	}

	headers := make(map[string]string)
	for k, v := range w.nodeUrl.GetAuthHeaders() {
		headers[k] = v
	}
	endpoint := w.nodeUrl.AuthConfig.AddAuthPath(w.nodeUrl.Url)

	client, err := rpcclient.DialWebsocket(common.WithUpstreamConnObserver(ctx, w.observer), endpoint, headers)
	if err != nil {
		return nil, err
	}
	w.client = client
	return client, nil
}

func (w *WebSocketDirectRPCConnection) GetProtocol() DirectRPCProtocol {
	return w.protocol
}

func (w *WebSocketDirectRPCConnection) Close() error {
	w.mu.Lock()
	defer w.mu.Unlock()
	w.closed = true
	if w.client != nil {
		w.client.Close()
		w.client = nil
	}
	return nil
}

func (w *WebSocketDirectRPCConnection) GetURL() string {
	return w.nodeUrl.Url
}

func (w *WebSocketDirectRPCConnection) GetNodeUrl() *common.NodeUrl {
	return &w.nodeUrl
}

// SendRequest implements DirectRPCConnection for gRPC.
// The method path should be provided in headers via GRPCMethodHeader ("x-grpc-method").
// The data can be either JSON or binary protobuf format.
func (g *GRPCDirectRPCConnection) SendRequest(
	ctx context.Context,
	data []byte,
	headers map[string]string,
) (*DirectRPCResponse, error) {
	// Validate required headers before initialization
	// This allows early validation without connecting to the server
	methodPath, ok := headers[GRPCMethodHeader]
	if !ok || methodPath == "" {
		return nil, fmt.Errorf("gRPC method path not provided in headers (expected %s header)", GRPCMethodHeader)
	}

	// Lazy initialization on first request. A connection that could not be set up opened no
	// stream, so no node saw the call: it is undelivered, as a refused dial on a pooled
	// connection is (MAG-5130). Unwrapped it was an error no row names, so the client got its
	// text instead of the router's no-answer status. A connection this router closed keeps its
	// own error.
	if err := g.ensureInitialized(ctx); err != nil {
		if errors.Is(err, ErrGRPCConnectionClosed) {
			return nil, err
		}
		return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
	}

	// Hold connMu in read mode across the whole checkout, not just the field read.
	// A bare `g.connector.GetRpc(...)` raced Close()'s write straight into a nil
	// dereference, which takes the whole process down and every chain on the pod
	// with it — but snapshotting the pointer alone is not enough either: it keeps
	// the pointer alive without keeping the pool alive, so Close could still drain
	// the connector in the gap before GetRpc reached it (MAG-2808).
	//
	// Keeping the read lock until GetRpc returns closes that gap. Close blocks on
	// the write lock until the checkout finishes, and by then GRPCConnector has
	// incremented usedClients, which makes its own Close wait for the ReturnRpc
	// below. The borrowed conn is therefore valid for the entire request. GetRpc
	// honours ctx, so this bounds Close by the caller's deadline rather than
	// indefinitely.
	g.connMu.RLock()
	connector := g.connector
	if connector == nil {
		g.connMu.RUnlock()
		return nil, ErrGRPCConnectionClosed
	}
	conn, err := connector.GetRpc(ctx, true)
	g.connMu.RUnlock()

	if err != nil {
		// The line logged here names the node by its fingerprint; the error, which relay_end
		// records, holds no address of it.
		return nil, common.WithoutNodeAddress(g.logNodeError(utils.FormatError, "gRPC get connection failed", err), g.nodeUrl.Url)
	}

	// Return the conn to the same connector that issued it. Go evaluates and saves
	// a deferred call's receiver when the defer statement runs, so this pins the
	// local — the hazard in `defer g.connector.ReturnRpc(conn)` was the second
	// unguarded read of the field here at registration time, not a re-read at exit.
	defer connector.ReturnRpc(conn)

	// Build metadata context from headers
	metadataMap := make(map[string]string)
	for k, v := range headers {
		// Skip internal headers
		if k == GRPCMethodHeader || k == GRPCContentTypeHeader {
			continue
		}
		if v != "" {
			metadataMap[k] = v
		}
	}
	if len(metadataMap) > 0 {
		md := metadata.New(metadataMap)
		ctx = metadata.NewOutgoingContext(ctx, md)
	}

	// A binary request goes to the node as the caller's bytes, and the reply comes
	// back as the node's bytes. Nothing here reads either, so no descriptor is
	// needed; only a JSON body has to be converted through the method's descriptor.
	if !isJSONRequest(data) {
		return g.invokeRaw(ctx, conn, methodPath, data)
	}

	// Parse service and method name
	svc, methodName := rpcInterfaceMessages.ParseSymbol(methodPath)

	// Get method descriptor (with caching)
	methodDescriptor, err := g.resolver.MethodDescriptor(ctx, svc, methodName)
	if err != nil {
		// A lookup the relay's own context ended is left as the cancellation the resolver reports.
		// The resolver names a missing definition itself; any other failure of a live lookup is one.
		if ctx.Err() == nil && !errors.Is(err, ErrNoMethodDescriptor) {
			err = fmt.Errorf("%w: %w", ErrNoMethodDescriptor, err)
		}
		// The lookup asks the node, so its failure can name the node: a dial that was refused, or
		// the url of a client it could not borrow. The line logged here names it; the error, which
		// relay_end records, does not.
		//
		// A missing definition is logged at debug, not error: it is the router's gap, not the node's
		// failure, and it repeats on every request for the method and on every tracker poll of a url
		// held for it (MAG-5134), which the hold itself logs once.
		if errors.Is(err, ErrNoMethodDescriptor) {
			utils.FormatDebug("no definition of the gRPC method, request not sent",
				utils.LogAttr("method", methodPath),
				utils.LogAttr("error", g.nodeError(err).Error()),
				utils.LogAttr("endpoint", g.logName()))
			return nil, common.WithoutNodeAddress(utils.FormatErrorSilent("failed to get method descriptor", err,
				utils.LogAttr("method", methodPath)), g.nodeUrl.Url)
		}
		// Otherwise the relay's own context ended the wait: the relay records its end, so the line is
		// at debug.
		return nil, common.WithoutNodeAddress(g.logNodeError(debugError, "failed to get method descriptor", err,
			utils.LogAttr("method", methodPath)), g.nodeUrl.Url)
	}

	// dynamic.NewMessage, not the message factory, as the stream path does: the factory hands back
	// the linked Go type for a message the router links (google.protobuf.Any among them), and the
	// JSON parser then reads that message's Anys with the descriptor source alone. A dynamic message
	// reads every Any the same way, whatever the method's input type, so a conversion's failure
	// reads the same for every method (parseInputMessage).
	inputMsg := dynamic.NewMessage(methodDescriptor.GetInputType())

	// Parse input data (JSON or binary proto)
	if len(data) > 0 {
		if err := g.parseInputMessage(ctx, data, inputMsg); err != nil {
			// The conversion can ask the node too, for a type a google.protobuf.Any in the body
			// names. Its error keeps none of the node's text (parseInputMessage); the node's
			// address is taken out here as well, as from the method lookup's error above. The
			// failure is the request's own (a body the method does not read) or the node's gap (a
			// type it did not give), and the request's record says which, so the line is at debug.
			return nil, common.WithoutNodeAddress(g.logNodeError(debugError, "failed to parse input message", err,
				utils.LogAttr("method", methodPath)), g.nodeUrl.Url)
		}
	}

	if grpcTransactionMethod(methodPath) {
		encoded, err := proto.Marshal(inputMsg)
		if err != nil {
			return nil, err
		}
		return g.invokeTransaction(ctx, methodPath, encoded)
	}
	// Create output message
	msgFactory := dynamic.NewMessageFactoryWithDefaults()
	outputMsg := msgFactory.NewMessage(methodDescriptor.GetOutputType())

	// Invoke gRPC method - capture the response headers and trailers, both returned to the
	// client (the trailer is also where a failed call's rate-limit wait may ride, see
	// handleGRPCError). The peer and the status frame say how far a failed call got
	// (grpcCallReachOf).
	var respHeaders, respTrailers metadata.MD
	var nodePeer peer.Peer
	callCtx, statusFrame := common.WithGRPCStatusFrame(ctx)
	err = conn.Invoke(callCtx, "/"+methodPath, inputMsg, outputMsg, grpc.Header(&respHeaders), grpc.Trailer(&respTrailers), grpc.Peer(&nodePeer))
	if err != nil {
		// Handle gRPC error - pass respHeaders for metadata in error response
		return g.handleGRPCError(ctx, err, respHeaders, respTrailers, grpcCallReachOf(&nodePeer, statusFrame))
	}

	// Marshal response to binary proto
	respBytes, err := proto.Marshal(outputMsg)
	if err != nil {
		return nil, utils.FormatError("failed to marshal gRPC response", err,
			utils.LogAttr("method", methodPath))
	}

	// Return response with metadata from gRPC headers
	return &DirectRPCResponse{
		Data:       respBytes,
		Metadata:   respHeaders, // gRPC metadata.MD is map[string][]string
		Trailers:   WithoutStatusDetails(respTrailers),
		StatusCode: http.StatusOK,
	}, nil
}

// ensureInitialized performs lazy initialization of the gRPC connection.
// This includes creating the connection pool and setting up descriptor sources.
func (g *GRPCDirectRPCConnection) ensureInitialized(ctx context.Context) error {
	// A closed connection must never lazily re-initialize itself. Close() does not
	// clear `initialized`, so a connection closed AFTER init short-circuits below
	// and is caught by the nil-connector check in SendRequest; but one closed
	// BEFORE its first request would otherwise build a fresh connector here and
	// silently come back to life (MAG-2808).
	if g.closed.Load() {
		return ErrGRPCConnectionClosed
	}

	if g.initialized.Load() {
		return nil
	}

	g.initMu.Lock()
	defer g.initMu.Unlock()

	// Re-check closed now that we hold initMu. The load above is only a fast path:
	// Close may have run in full while we waited here, and initializing behind it
	// would publish a connector nobody is left to tear down.
	if g.closed.Load() {
		return ErrGRPCConnectionClosed
	}

	// Double-check after acquiring lock
	if g.initialized.Load() {
		return nil
	}

	// This relay may have spent its whole budget queued behind another
	// initializer's dial. Starting a fresh one on a context that is already spent
	// would hold initMu for a full dial budget while every relay behind us waits,
	// so fail this one and leave the attempt to a relay that still has time. This
	// is what keeps the retry below from turning a dead endpoint into a serialized
	// dial storm.
	if err := ctx.Err(); err != nil {
		return err
	}

	if err := g.initialize(ctx); err != nil {
		// Deliberately NOT latched. `initialized` used to be stored regardless of
		// outcome, with the error cached in an initErr field and replayed to every
		// later request — so a node that happened to be down when the FIRST relay
		// arrived poisoned the connection permanently, and endpoint.DirectConnections
		// caches this object until the pairing is rebuilt. Same "dead until the
		// pairing changes" shape as the connector-lifetime bug (MAG-2808).
		//
		// A failed dial is transient, so the next relay retries it. Every error path
		// in initialize() leaves no connector installed — the one that dials
		// successfully and then finds the connection closed tears its own connector
		// down — so retrying cannot leak a pool or publish twice. Taking a genuinely
		// dead endpoint out of rotation is session_manager's job (endpoint
		// health, connection refusals, probe re-enable), not a latch here.
		return err
	}
	g.initialized.Store(true)
	return nil
}

// initialize performs the actual initialization
func (g *GRPCDirectRPCConnection) initialize(ctx context.Context) error {
	// Validate gRPC URL
	if err := g.validateURL(); err != nil {
		return err
	}

	// Bound reflection-timeout before anything derives a context from it. It budgets
	// every descriptor lookup (lookupService) and, multiplied, the warm-up sweep, so
	// an out-of-bounds value is not cosmetic: a nanosecond fails every lookup on the
	// endpoint for as long as it is configured.
	//
	// Boot checks the url and the whole grpc-config (GRPCNodeURLError and
	// common.GrpcConfig.Validate, through GRPCConfigRefusals) and keeps an invalid
	// url only where its chain has no valid static url. validateURL above and this
	// are what fail such a url, and any connection a test or a tool builds, before
	// it dials. The rest of Validate is the descriptor source's own load below.
	if err := g.nodeUrl.GrpcConfig.ValidateReflectionTimeout(); err != nil {
		return err
	}

	// Resolve the descriptor source before dialing. It needs no connection — it
	// only reads config and the process-wide protoset cache — and failing here
	// keeps a misconfigured endpoint from spending a dial budget it can never use.
	if err := g.initializeDescriptorSource(); err != nil {
		return err
	}

	// Create connection pool
	// Extract host from URL for GRPCConnector (it expects host:port without scheme)
	parsedURL, err := url.Parse(g.nodeUrl.Url)
	if err != nil {
		return g.logNodeError(utils.FormatError, "failed to parse gRPC URL", err)
	}

	// GRPCConnector expects URL without scheme prefix for internal handling
	connectorNodeUrl := g.nodeUrl
	connectorNodeUrl.Url = parsedURL.Host
	if parsedURL.Path != "" && parsedURL.Path != "/" {
		connectorNodeUrl.Url += parsedURL.Path
	}

	// Determine TLS based on scheme
	if parsedURL.Scheme == "grpcs" {
		connectorNodeUrl.AuthConfig.UseTLS = true
	}

	newConnector := g.newConnector
	if newConnector == nil {
		newConnector = newGRPCConnectorFor(g.nodeUrl.Url, g.observer)
	}
	// The two contexts are the whole point of MAG-2808's second half:
	//
	//	g.connectorCtx  owns the pool. The relay's context here is what tore the
	//	                connector down the moment that relay returned; Close cancels
	//	                this one instead, so a teardown racing this call aborts it
	//	                rather than waiting it out.
	//	ctx             is this relay's, and bounds only the blocking dial below.
	//	                Without it the caller waits out createConnection's own retry
	//	                budget instead of its own deadline — and because initMu is
	//	                held across this call, every relay queued behind waits too,
	//	                which delays failover for all of them.
	connector, err := newConnector(g.connectorCtx, ctx, 10, connectorNodeUrl)
	if err != nil {
		return utils.FormatErrorSilent("failed to create gRPC connector", err)
	}

	// Publish under connMu: this write is serialized against other initializers by
	// initMu, but Close() guards the same field with connMu only — so without this
	// the two had no lock in common and raced on g.connector outright.
	//
	// Constructing the connector can take a while (NewGRPCConnector dials), so
	// re-check closed while holding connMu before installing it. Close waits on
	// initMu and would tear this connector down anyway, but bailing here means a
	// connection closed mid-construction never sets up a descriptor source it will
	// not use, and never leaves a dialed pool alive for the length of that setup.
	g.connMu.Lock()
	if g.closed.Load() {
		g.connMu.Unlock()
		connector.Close()
		return ErrGRPCConnectionClosed
	}
	g.connector = connector
	g.connMu.Unlock()

	// descriptorsCache is set at construction, not here: re-assigning it would be
	// an unsynchronized pointer write to a field getMethodDescriptor and
	// GetCachedMethodDescriptor read without holding initMu.

	utils.FormatDebug("gRPC direct connection initialized",
		utils.LogAttr("endpoint", g.logName()),
		utils.LogAttr("tls", connectorNodeUrl.AuthConfig.UseTLS))

	// Start the descriptor sweep behind this call. On the prewarmed path Prewarm has
	// already started it and is waiting on it; this is the fallback for a connection
	// that reached its first relay without one — the lazily-initialized paths, and
	// any endpoint whose prewarm ran out of budget at setup.
	//
	// Deliberately after the connector is published (the sweep borrows from that
	// pool), and deliberately not awaited: initMu is held across initialize(), so
	// waiting here would make every relay queued behind sit through a reflection
	// sweep. The boundary that actually removes the cold relay is Prewarm.
	g.startDescriptorWarmup()

	return nil
}

// Prewarm implements DirectRPCPrewarmer: it dials the endpoint and resolves its
// descriptors, so that by the time this connection is reachable by a relay the
// work a relay would otherwise trigger is already done.
//
// This is the boundary MAG-2860 turns on. Detaching descriptor lookups from the
// relay deadline stops a slow endpoint being permanently unusable, but it still
// leaves the FIRST request paying — and cross-validation needs N successes in one
// request, so a first request that fails is the reported bug, not a slow start.
// Calling this before the endpoint is published is what removes the cold relay
// rather than merely making it recoverable.
//
// Idempotent and concurrency-safe: the sweep runs once per connection whoever
// asks, and later callers wait for the running one rather than starting another.
// Bounded by ctx — an expired ctx abandons the WAIT, never the sweep, which
// carries on against its own budget and caches what it finds.
func (g *GRPCDirectRPCConnection) Prewarm(ctx context.Context) error {
	if err := g.ensureInitialized(ctx); err != nil {
		return err
	}

	select {
	case <-g.startDescriptorWarmup():
		return nil
	case <-ctx.Done():
		return ctx.Err()
	}
}

// startDescriptorWarmup starts the one descriptor sweep this connection will ever
// run and returns the channel closed when it finishes.
//
// Once-ness is the point: Prewarm and initialize() both reach here, and a second
// sweep would re-resolve, on a node likely chosen for this treatment because its
// reflection is slow, everything the first one already cached.
func (g *GRPCDirectRPCConnection) startDescriptorWarmup() <-chan struct{} {
	g.warmOnce.Do(func() {
		go func() {
			defer close(g.warmed)
			g.warmDescriptorCache()
		}()
	})
	return g.warmed
}

// descriptorWarmupBudgetFactor scales grpc-config's per-lookup reflection-timeout
// into a budget for the warm-up, which resolves the node's whole service list
// rather than one symbol.
//
// It is a backstop, not a target: nobody waits on the warm, whatever it finishes
// is cached, and anything it misses still resolves on demand. What the bound is
// actually for is the pooled client the sweep holds — without it, one hung
// reflection stream keeps that client checked out until Close.
const descriptorWarmupBudgetFactor = 6

// warmDescriptorCache resolves every service the node serves. It runs at most
// once per connection — see startDescriptorWarmup — and is what Prewarm waits on.
//
// It stays transport-only: the node's own reflection lists what it serves, so
// nothing here has to know which chain it is or which methods a spec will call.
//
// Each service is claimed through the same registry the on-demand path uses, so
// the two never resolve the same service twice, and a relay that arrives mid-sweep
// waits on the sweep's claim for ITS service rather than on the sweep as a whole.
func (g *GRPCDirectRPCConnection) warmDescriptorCache() {
	// Nothing to warm in "file" mode: it never touches the network, and
	// initializeDescriptorSource has already loaded the protoset into the
	// process-wide cache that backs it. Hybrid still warms — reflection is the half
	// it falls back to, and that half is the slow one.
	// The snapshot is still taken here, from the protoset alone.
	if g.nodeUrl.GrpcConfig.GetDescriptorSource() == common.GrpcDescriptorSourceFile {
		if fileSource, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(&g.nodeUrl.GrpcConfig, nil); err == nil {
			g.keepWarmSnapshot(fileSource)
		}
		return
	}

	ctx, cancel := context.WithTimeout(g.connectorCtx,
		descriptorWarmupBudgetFactor*g.nodeUrl.GrpcConfig.GetReflectionTimeout())
	defer cancel()

	conn, release, err := g.borrowConn(ctx)
	if err != nil {
		utils.FormatDebug("gRPC descriptor warm-up skipped, no connection",
			utils.LogAttr("error", g.nodeError(err).Error()),
			utils.LogAttr("endpoint", g.logName()))
		return
	}
	defer release()

	// One reflection client for the whole sweep. grpcreflect caches the file
	// descriptors it downloads per client, and services on a node share most of
	// their imports, so resolving them together costs roughly one descriptor set
	// rather than one per service — which matters on the gateways that throttle
	// reflection in the first place.
	session := &reflectionTrailers{ClientConnInterface: conn}
	cl := grpcreflect.NewClientAuto(ctx, session)
	defer cl.Reset()
	// The sweep is one session, counted once as the router's own request when it ends (MAG-4563):
	// failed when a request it sent the node returned an error (the service list, a service's
	// lookup, the snapshot's own reads), or the budget ended the sweep before its snapshot. On a
	// hybrid url, the node's refusal to serve reflection is no failure (sourceFor): there the
	// protoset is the url's definitions, and a hybrid node without reflection is a supported
	// configuration.
	defer g.observeReflection(session)
	descriptorSource, node, err := session.sourceFor(&g.nodeUrl.GrpcConfig, cl)
	if err != nil {
		return
	}

	services, err := node.ListServices()
	if err != nil {
		// Not an error: a node that does not serve reflection is a supported
		// configuration ("file"/"hybrid" with a protoset), and one that is merely
		// slow or unreachable right now still resolves on demand later. A node that
		// answered that it serves no reflection is not asked again for one
		// reflection-timeout (askNode), unless a stream of the sweep failed for a
		// passing reason first (saysNoReflection).
		if session.saysNoReflection(err) {
			g.resolver.noteNodeServesNoReflection()
		}
		utils.FormatDebug("gRPC descriptor warm-up could not list services",
			utils.LogAttr("error", g.nodeError(err).Error()),
			utils.LogAttr("endpoint", g.logName()))
		return
	}
	// The node's own list answers, for one reflection-timeout, every service it does not list.
	g.resolver.noteServiceList(services)

	started := time.Now()
	warmed, methods, skipped := 0, 0, 0
	for _, service := range services {
		if ctx.Err() != nil {
			break
		}
		// Reflection's own service is never relayed, so resolving it is pure cost.
		if strings.HasPrefix(service, "grpc.reflection.") {
			continue
		}

		// Claim the service through the same registry the on-demand path uses. A
		// relay that got here first already owns this one and is resolving it on its
		// own client; resolving it again would be exactly the duplicate reflection
		// this sweep exists to avoid, against a node whose reflection is the reason
		// we are sweeping at all. Skip it and move on — the sweep has other services
		// to reach, and waiting would only serialize the two.
		resolution, claimed := g.resolver.claimServiceResolution(service)
		if !claimed {
			skipped++
			continue
		}

		serviceDescriptor, err := resolveServiceFrom(descriptorSource, service)
		// The node's answer that it serves no reflection is read as askNode reads a lookup's.
		// It is remembered as the node serving none, unless a stream of the sweep failed
		// for a passing reason first: grpcreflect then asked v1alpha, which a v1-only node
		// does not serve. Then the lookup fails as that failure did, and neither the node
		// nor the service is remembered.
		if servesNoReflection(err) {
			if session.saysNoReflection(err) {
				g.resolver.noteNodeServesNoReflection()
			} else {
				err = fmt.Errorf("%w (then: %v)", errReflectionFailedFirst, err)
			}
		}
		// A failure the sweep's own budget caused is not the node's, and is not held
		// against the service (noteLookupOutcome).
		if !warmBudgetSpent(ctx) {
			g.resolver.noteLookupOutcome(service, err)
		}
		if err == nil {
			g.resolver.cacheServiceMethods(serviceDescriptor)
			warmed++
			methods += len(serviceDescriptor.GetMethods())
		} else {
			// One unresolvable service must not abandon the rest; it falls back to an
			// on-demand lookup like any other cache miss.
			utils.FormatDebug("gRPC descriptor warm-up skipped a service",
				utils.LogAttr("service", service),
				utils.LogAttr("error", g.nodeError(err).Error()),
				utils.LogAttr("endpoint", g.logName()))
		}

		// Always publish: relays that joined this claim mid-sweep are waiting on it.
		g.resolver.publishServiceResolution(service, resolution, serviceDescriptor, err)
	}

	utils.FormatDebug("gRPC descriptor cache warmed",
		utils.LogAttr("services", warmed),
		utils.LogAttr("methods", methods),
		utils.LogAttr("alreadyResolving", skipped),
		utils.LogAttr("duration", time.Since(started)),
		utils.LogAttr("endpoint", g.logName()))

	if err := ctx.Err(); err != nil {
		// The budget, or the connection's closing, ended the sweep before its snapshot.
		session.note(err)
		return
	}
	g.keepWarmSnapshot(descriptorSource)
}

// warmBudgetSpent reports whether the warm-up's budget has run out: ctx is done, or its
// deadline has passed though ctx has yet to say so. The deadline travels with each lookup
// (grpc-timeout), and the node's copy of it can end the lookup a moment before ctx is
// done; that lookup was cut off by the budget too.
func warmBudgetSpent(ctx context.Context) bool {
	if ctx.Err() != nil {
		return true
	}
	deadline, ok := ctx.Deadline()
	return ok && !time.Now().Before(deadline)
}

// keepWarmSnapshot builds the reflection snapshot from the warm-up's own session
// and holds it, unless one was taken or started meanwhile. That session already
// holds every file the sweep downloaded, so the snapshot costs the node one more
// ListServices, not a second sweep.
//
// Without it the first snapshot is taken on demand, and the gRPC listener parses
// block numbers from snapshots (MAG-4217): the first request after every boot
// would wait for a whole sweep of the node, about 4s on a public Cosmos Hub node.
func (g *GRPCDirectRPCConnection) keepWarmSnapshot(source grpcurl.DescriptorSource) {
	snapshot, err := buildReflectionSnapshot(source, g.nodeUrl.Url)
	if err != nil {
		utils.FormatDebug("gRPC reflection snapshot not taken with the warm-up",
			utils.LogAttr("error", g.nodeError(err).Error()),
			utils.LogAttr("endpoint", g.logName()))
		return
	}
	snapshot.lookup = g.lookupReflectionSymbol

	g.snapshotMu.Lock()
	defer g.snapshotMu.Unlock()
	if g.snapshot != nil || g.snapshotting != nil {
		return
	}
	g.snapshot = snapshot
	utils.FormatDebug("gRPC reflection snapshot taken with the warm-up",
		utils.LogAttr("services", len(snapshot.Services)),
		utils.LogAttr("complete", snapshot.Complete),
		utils.LogAttr("endpoint", g.logName()))
}

// resolveServiceFrom pulls one service descriptor out of an already-built
// descriptor source. It is the half of lookupService that does not own a
// connection, shared so the sweep and the on-demand path cannot drift on what
// counts as a resolved service.
func resolveServiceFrom(descriptorSource grpcurl.DescriptorSource, service string) (*desc.ServiceDescriptor, error) {
	descriptor, err := descriptorSource.FindSymbol(service)
	if err != nil {
		return nil, err
	}

	serviceDescriptor, ok := descriptor.(*desc.ServiceDescriptor)
	if !ok {
		// The name is a request's, so the line is at debug: the request's own record says the method
		// had no definition.
		return nil, debugError("descriptor is not a ServiceDescriptor", errNotDescribed,
			utils.LogAttr("service", utils.FormatLongString(service, undescribedNameLimit)))
	}

	return serviceDescriptor, nil
}

// logName names the connection's node url in its log lines by its fingerprint
// (metrics.NodeLogName): a connection holds no provider name.
func (g *GRPCDirectRPCConnection) logName() string {
	return metrics.NodeLogName("", g.nodeUrl.Url)
}

// nodeError is err with the node named by its url's fingerprint (metrics.NodeError), for a log
// line. An error a relay's sender returns names the node by provider instead.
func (g *GRPCDirectRPCConnection) nodeError(err error) error {
	return metrics.NodeError(err, "", g.nodeUrl.Url)
}

// logNodeError writes description's line through log with err and the node named by its url's
// fingerprint, and returns the error log returns for err as given, word for word
// (utils.FormatErrorSilent): the relay's sender names the node in that one by provider.
func (g *GRPCDirectRPCConnection) logNodeError(log func(string, error, ...utils.Attribute) error, description string, err error, attributes ...utils.Attribute) error {
	log(description, g.nodeError(err), append(attributes[:len(attributes):len(attributes)], utils.LogAttr("endpoint", g.logName()))...)
	return utils.FormatErrorSilent(description, err, attributes...)
}

// validateURL refuses a url the router does not relay to as written (GRPCNodeURLError).
func (g *GRPCDirectRPCConnection) validateURL() error {
	if err := GRPCNodeURLError(&g.nodeUrl); err != nil {
		return g.logNodeError(utils.FormatError, "invalid gRPC URL", err)
	}
	return nil
}

// The faults GRPCNodeURLError finds in a gRPC node url that parses.
var (
	errGRPCURLScheme   = errors.New("the url needs a grpcs:// scheme, or grpc:// for a node without TLS")
	errGRPCURLInsecure = errors.New("grpc:// sends in plaintext, which needs grpc-config allow-insecure: true, or auth-config use-tls: true for a node with TLS")
)

// GRPCNodeURLError is why the router does not relay to a gRPC node url as it is written, nil when it
// does. The scheme says whether the connection is TLS, and nothing else does: the router does not guess
// it for a url without one, and sends in plaintext only where the config allows it.
//
// Every path to a node takes this one rule. Boot refuses the url for it (GRPCConfigRefusals), before
// anything asks the node, and the connection a relay takes checks it again before it dials, for a url
// boot kept. The rule used to be the relay's alone: boot verification and the chain tracker dial a bare
// host:port, so a provider written that way was admitted and then failed every relay (MAG-6219).
//
// The error may quote the url, so a caller names the node in it (metrics.NodeError).
func GRPCNodeURLError(nodeUrl *common.NodeUrl) error {
	// url.Parse reads "host.example:443" as scheme "host.example", and refuses "127.0.0.1:9090".
	if !strings.Contains(nodeUrl.Url, "://") {
		return errGRPCURLScheme
	}
	parsed, err := url.Parse(nodeUrl.Url)
	if err != nil {
		return err
	}
	switch strings.ToLower(parsed.Scheme) {
	case "grpcs":
		return nil
	case "grpc":
		if nodeUrl.GrpcConfig.AllowInsecure || nodeUrl.AuthConfig.UseTLS {
			return nil
		}
		return errGRPCURLInsecure
	default:
		return errGRPCURLScheme
	}
}

// initializeDescriptorSource loads and validates the configured descriptor source
// at connect time, so a bad descriptor-set-path surfaces here rather than at the
// first relay.
//
// It deliberately goes through the same loader the request path uses. The previous
// version validated with dyncodec's parser and then threw the result away, while
// resolution went through reflection regardless — so the check proved nothing about
// what would actually be consumed, and in "file" mode nothing was consumed at all
// (MAG-2350). Loading here now also warms the per-path cache, making the first
// relay's descriptor lookup free.
//
// A failure is fatal to initialize(), not advisory. It used to be logged as "will
// use reflection", which was true only while every path resolved through reflection
// anyway: in "file" mode getMethodDescriptor and parseInputMessage now go through
// this same loader and return this same error, and LoadProtoset caches failures, so
// there is no fallback and nothing recovers. Warning and continuing buys one line at
// boot followed by total relay failure on the endpoint — the silent-misconfiguration
// shape MAG-2350 exists to remove. It cannot fire for the reflection default:
// DescriptorSourceForGrpcConfig only errors for "file" and for an unrecognised
// descriptor-source, both of which are operator config.
//
// The load is not retained on the struct: the cache is keyed by path and shared
// process-wide, so re-resolving per request is a map hit.
func (g *GRPCDirectRPCConnection) initializeDescriptorSource() error {
	grpcConfig := &g.nodeUrl.GrpcConfig

	// A nil server source is safe to pass: reflection-mode returns it untouched and
	// no descriptor lookup happens here. Only the file half is being exercised.
	if _, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(grpcConfig, nil); err != nil {
		return err
	}

	return nil
}

// GetCachedMethodDescriptor returns a cached method descriptor for the given method path.
// This implements the GRPCDescriptorProvider interface.
// The methodPath should be in format "service/method" (e.g., "cosmos.bank.v1beta1.Query/TotalSupply")
// Returns nil if no descriptor is cached. The warm-up sweep, a JSON request and
// ResolveMethodDescriptor fill the cache; a binary request does not, because it goes to
// the node without a descriptor (see invokeRaw). With none cached from this node, the
// definition another provider of the chain gave is returned (MAG-5134).
func (g *GRPCDirectRPCConnection) GetCachedMethodDescriptor(methodPath string) *desc.MethodDescriptor {
	// Parse the method path to get the full name used in cache
	svc, methodName := rpcInterfaceMessages.ParseSymbol(methodPath)
	fullMethodName := svc + "." + methodName

	if methodDesc, found, _ := g.descriptorsCache.Load(fullMethodName); found {
		return methodDesc
	}
	if methodDesc, ok := g.resolver.ChainMethod(svc, methodName); ok {
		return methodDesc
	}
	return nil
}

// ResolveMethodDescriptor implements GRPCMethodResolver. It never dials: see
// errNotInitialized.
func (g *GRPCDirectRPCConnection) ResolveMethodDescriptor(ctx context.Context, methodPath string) (*desc.MethodDescriptor, error) {
	if !g.initialized.Load() {
		return nil, errNotInitialized
	}
	service, method := rpcInterfaceMessages.ParseSymbol(methodPath)
	return g.resolver.MethodDescriptor(ctx, service, method)
}

// PeekReflectionSnapshot implements GRPCReflectionSnapshotter.
func (g *GRPCDirectRPCConnection) PeekReflectionSnapshot() *GRPCReflectionSnapshot {
	g.snapshotMu.Lock()
	defer g.snapshotMu.Unlock()
	return g.snapshot
}

// ReflectionSnapshot implements GRPCReflectionSnapshotter.
func (g *GRPCDirectRPCConnection) ReflectionSnapshot() *GRPCReflectionSnapshot {
	g.snapshotMu.Lock()
	defer g.snapshotMu.Unlock()
	g.refreshSnapshotLocked()
	return g.snapshot
}

// ReflectionSnapshotFailing reports whether the connection holds no snapshot and its last attempt
// to take one failed. It stays true while a retry is being taken, which answers an ended wait with
// the wait's own error (MAG-4563).
func (g *GRPCDirectRPCConnection) ReflectionSnapshotFailing() bool {
	g.snapshotMu.Lock()
	defer g.snapshotMu.Unlock()
	return g.snapshot == nil && g.snapshotErr != nil
}

// AwaitReflectionSnapshot implements GRPCReflectionSnapshotter.
func (g *GRPCDirectRPCConnection) AwaitReflectionSnapshot(ctx context.Context) (*GRPCReflectionSnapshot, error) {
	g.snapshotMu.Lock()
	g.refreshSnapshotLocked()
	snapshot, taking, lastErr := g.snapshot, g.snapshotting, g.snapshotErr
	g.snapshotMu.Unlock()

	if snapshot != nil {
		return snapshot, nil
	}
	if taking == nil {
		// Nothing is being taken: the last attempt failed within
		// reflectionSnapshotRetry, the connection is closed, or it is not initialized.
		switch {
		case lastErr != nil:
			return nil, lastErr
		case g.closed.Load():
			return nil, ErrGRPCConnectionClosed
		default:
			return nil, errNotInitialized
		}
	}
	select {
	case <-taking:
	case <-ctx.Done():
		return nil, ctx.Err()
	}

	g.snapshotMu.Lock()
	defer g.snapshotMu.Unlock()
	if g.snapshot != nil {
		return g.snapshot, nil
	}
	return nil, g.snapshotErr
}

// refreshSnapshotLocked starts taking a snapshot when one is due (see
// reflectionSnapshotTTL). It does not while one is being taken, once the
// connection is closed, before a relay or prewarm has initialized it (see
// errNotInitialized), or within reflectionSnapshotRetry of a failure. Callers
// hold snapshotMu.
func (g *GRPCDirectRPCConnection) refreshSnapshotLocked() {
	if g.snapshotting != nil || g.closed.Load() || !g.initialized.Load() {
		return
	}
	now := time.Now()
	if g.snapshotErr != nil && now.Sub(g.snapshotFailedAt) < reflectionSnapshotRetry {
		return
	}
	if held := g.snapshot; held != nil {
		age := now.Sub(held.Taken)
		partialDue := !held.Complete && !g.snapshotSettledPartial && age >= reflectionSnapshotRetry
		if age < reflectionSnapshotTTL && !partialDue {
			return
		}
	}
	done := make(chan struct{})
	g.snapshotting = done
	go g.takeReflectionSnapshot(done)
}

// errPartialRefresh records a refresh that resolved fewer services than the
// complete snapshot it would have replaced.
var errPartialRefresh = errors.New("gRPC reflection snapshot refresh came back partial")

func (g *GRPCDirectRPCConnection) takeReflectionSnapshot(done chan struct{}) {
	read := g.readReflectionSnapshot
	if g.snapshotReader != nil {
		read = g.snapshotReader
	}
	snapshot, err := read()

	g.snapshotMu.Lock()
	switch {
	case err != nil:
		// A failed refresh leaves the snapshot it would have replaced in service.
		g.snapshotErr, g.snapshotFailedAt = err, time.Now()
	case !snapshot.Complete && g.snapshot != nil && g.snapshot.Complete && time.Since(g.snapshot.Taken) < 2*reflectionSnapshotTTL:
		// A complete snapshot outlasts partial refreshes for one TTL past its own,
		// retried on the failure spacing; after that the partial one takes over.
		g.snapshotErr, g.snapshotFailedAt = errPartialRefresh, time.Now()
	default:
		g.snapshotSettledPartial = !snapshot.Complete && g.snapshot != nil && !g.snapshot.Complete
		g.snapshot, g.snapshotErr = snapshot, nil
	}
	g.snapshotting = nil
	g.snapshotMu.Unlock()
	close(done)
}

// readReflectionSnapshot reads the node through one session of its configured
// descriptor source, on the warm-up sweep's budget. The snapshot looks up names it
// does not hold through lookupReflectionSymbol.
func (g *GRPCDirectRPCConnection) readReflectionSnapshot() (*GRPCReflectionSnapshot, error) {
	ctx, cancel := context.WithTimeout(context.Background(),
		descriptorWarmupBudgetFactor*g.nodeUrl.GrpcConfig.GetReflectionTimeout())
	defer cancel()

	var snapshot *GRPCReflectionSnapshot
	err := g.withDescriptorSource(ctx, func(source grpcurl.DescriptorSource) (err error) {
		snapshot, err = buildReflectionSnapshot(source, g.nodeUrl.Url)
		return err
	})
	if err != nil {
		return nil, g.logNodeError(utils.FormatWarning, "gRPC reflection snapshot failed", err)
	}
	if !snapshot.Complete {
		utils.FormatWarning("gRPC reflection snapshot is partial", nil,
			utils.LogAttr("services", len(snapshot.Services)),
			utils.LogAttr("endpoint", g.logName()))
	}
	snapshot.lookup = g.lookupReflectionSymbol
	return snapshot, nil
}

// lookupReflectionSymbol finds the file declaring name on the node, under the rules the
// connection's resolver keeps for its own lookups (lookupSymbol): the descriptor set
// first, one running lookup per name, and the node's reflection asked within its
// bounds. Its error is the router's reflection answer for name, so it writes the
// node's address as [address], as the router's other gRPC errors do.
func (g *GRPCDirectRPCConnection) lookupReflectionSymbol(ctx context.Context, name string) (protoreflect.FileDescriptor, error) {
	if !g.initialized.Load() {
		return nil, errNotInitialized
	}
	fd, err := g.resolver.lookupSymbol(ctx, name)
	return fd, common.WithoutNodeAddress(err, g.nodeUrl.Url)
}

// withDescriptorSource runs use on one session of the node's configured descriptor
// source over a pooled client. The session ends with ctx or the connection, and
// never dials: it needs a connection a relay or prewarm has initialized. A session
// that tried to send the node a request is told to the reflection observer with how
// it ended (MAG-4563).
func (g *GRPCDirectRPCConnection) withDescriptorSource(ctx context.Context, use func(grpcurl.DescriptorSource) error) error {
	if !g.initialized.Load() {
		return errNotInitialized
	}
	if g.connectorCtx != nil {
		var cancel context.CancelFunc
		ctx, cancel = context.WithCancel(ctx)
		defer cancel()
		defer context.AfterFunc(g.connectorCtx, cancel)()
	}

	conn, release, err := g.borrowConn(ctx)
	if err != nil {
		if errors.Is(err, ErrGRPCConnectionClosed) {
			return err
		}
		return fmt.Errorf("no connection: %w", err)
	}
	defer release()

	session := &reflectionTrailers{ClientConnInterface: conn}
	cl := grpcreflect.NewClientAuto(ctx, session)
	defer cl.Reset()
	defer g.observeReflection(session)
	source, _, err := session.sourceFor(&g.nodeUrl.GrpcConfig, cl)
	if err != nil {
		return err
	}
	return use(source)
}

// buildReflectionSnapshot resolves every service the source lists and registers
// the files each needs. A service that does not resolve, or whose files clash with
// a build already registered, is left out, and the snapshot is partial. nodeURL is the url of
// the node source reads, which the snapshot's log lines name by fingerprint.
func buildReflectionSnapshot(source grpcurl.DescriptorSource, nodeURL string) (*GRPCReflectionSnapshot, error) {
	names, err := source.ListServices()
	if err != nil {
		return nil, err
	}
	snapshot := &GRPCReflectionSnapshot{files: new(protoregistry.Files), Complete: true, nodeURL: nodeURL}
	for _, name := range names {
		// The router describes its own reflection services.
		if strings.HasPrefix(name, "grpc.reflection.") {
			continue
		}
		serviceDescriptor, err := resolveServiceFrom(source, name)
		if err == nil {
			err = registerFileGraph(snapshot.files, serviceDescriptor.GetFile().UnwrapFile())
		}
		if err != nil {
			snapshot.Complete = false
			utils.FormatDebug("gRPC reflection snapshot left out a service",
				utils.LogAttr("service", name),
				utils.LogAttr("error", metrics.NodeError(err, "", nodeURL).Error()),
				utils.LogAttr("endpoint", metrics.NodeLogName("", nodeURL)))
			continue
		}
		snapshot.Services = append(snapshot.Services, name)
	}
	if len(snapshot.Services) == 0 {
		return nil, fmt.Errorf("none of the %d listed services resolved", len(names))
	}
	snapshot.Taken = time.Now()
	return snapshot, nil
}

// registerFileGraph registers fd and the files it imports that files lacks, or
// nothing. Every path in the graph must be new to files, or hold this build or one
// with the same content, down to the leaves: reflection serializes a file's imports
// from the file itself, so a matching file that imports a changed one would still
// deliver a second build. One path, one build. The well-known types are exempt,
// being identical in every build. Unresolved imports are skipped, as reflection
// serialization skips them.
func registerFileGraph(files *protoregistry.Files, fd protoreflect.FileDescriptor) error {
	visited := make(map[string]protoreflect.FileDescriptor)
	var fresh []protoreflect.FileDescriptor
	var walk func(fd protoreflect.FileDescriptor) error
	walk = func(fd protoreflect.FileDescriptor) error {
		if fd.IsPlaceholder() {
			return nil
		}
		if seen, ok := visited[fd.Path()]; ok {
			return oneBuild(seen, fd)
		}
		visited[fd.Path()] = fd
		registered, err := files.FindFileByPath(fd.Path())
		if err == nil {
			if err := oneBuild(registered, fd); err != nil {
				return err
			}
		}
		imports := fd.Imports()
		for i := 0; i < imports.Len(); i++ {
			if err := walk(imports.Get(i).FileDescriptor); err != nil {
				return err
			}
		}
		if registered == nil {
			fresh = append(fresh, fd)
		}
		return nil
	}
	if err := walk(fd); err != nil {
		return err
	}
	for _, fd := range fresh {
		if err := files.RegisterFile(fd); err != nil {
			return err
		}
	}
	return nil
}

// oneBuild refuses b where a, another build of its path, is already taken.
func oneBuild(a, b protoreflect.FileDescriptor) error {
	if a == b || strings.HasPrefix(b.Path(), "google/protobuf/") || sameFileContent(a, b) {
		return nil
	}
	return fmt.Errorf("a second build of %q", b.Path())
}

// sameFileContent reports whether two builds of one file declare the same thing.
// Source info is left out of the comparison: a protoset compiled with it and a
// node's reflection without it are still one file, as hybrid mode produces.
func sameFileContent(a, b protoreflect.FileDescriptor) bool {
	content := func(fd protoreflect.FileDescriptor) protov2.Message {
		fdp := protodesc.ToFileDescriptorProto(fd)
		fdp.SourceCodeInfo = nil
		return fdp
	}
	return protov2.Equal(content(a), content(b))
}

// parseInputMessage parses the input data into the dynamic message.
// The msg parameter must be a proto.Message that was created via dynamic.NewMessage().
func (g *GRPCDirectRPCConnection) parseInputMessage(
	ctx context.Context,
	data []byte,
	msg proto.Message,
) error {
	// Detect if input is JSON or binary proto
	if isJSONRequest(data) {
		// JSON input - use grpcurl parser. The parser resolves any message types the
		// request references, so it needs the same descriptor source as the method
		// lookup did — reflection-only here would defeat "file" mode (MAG-2350). In "file"
		// mode that is the protoset alone. Otherwise the types are looked up through the
		// connection's resolver (resolverSource), which reads the descriptor set first in
		// "hybrid" mode and asks the node under the same rules as its own lookups.
		descriptorSource, lookups, err := g.conversionSource(ctx)
		if err != nil {
			return err
		}

		rp, _, err := grpcurl.RequestParserAndFormatter(
			grpcurl.FormatJSON,
			descriptorSource,
			bytes.NewReader(data),
			grpcurl.FormatOptions{
				EmitJSONDefaultFields: false,
				IncludeTextSeparator:  false,
				AllowUnknownFields:    true,
			},
		)
		if err != nil {
			return fmt.Errorf("failed to create JSON parser: %w", err)
		}

		if err := rp.Next(msg); err != nil {
			// A conversion the relay's own context ended is left as that cancellation.
			if ctxErr := conversionContextErr(ctx); ctxErr != nil {
				return fmt.Errorf("failed to parse JSON input: %w", ctxErr)
			}
			// The conversion failed for want of a lookup the node failed, such as the type a
			// google.protobuf.Any in the body names: its reflection was throttled, unavailable, broken
			// or incomplete. The parser reports only that the type is unknown, so without this the
			// request read as the caller's mistake and was refused, though a node whose reflection
			// answers could serve it (MAG-5676). It is that node's gap, as a missing method definition
			// is: tried on another provider. Only the lookup's status is kept, since the node's text
			// can name its address.
			if lookups != nil {
				if failed := lookups.failedLookupBehind(err); failed != nil {
					return fmt.Errorf("%w (%s)", ErrTypeLookupFailed, status.Code(failed))
				}
			}
			// The caller's mistake (MAG-5676). The parser's error is kept as text only: a cut-short
			// body's io.ErrUnexpectedEOF must not read as a connection the node dropped.
			return fmt.Errorf("%w: %v", ErrGRPCRequestNotValidJSON, err)
		}
	} else {
		// Binary proto input
		if err := proto.Unmarshal(data, msg); err != nil {
			return fmt.Errorf("failed to unmarshal proto input: %w", err)
		}
	}

	return nil
}

// conversionContextErr is the error of the context a JSON conversion ran under: ctx.Err(), or
// context.DeadlineExceeded once ctx's deadline has passed. ctx.Err() alone is set by the context's
// own timer, and a node that enforces the deadline the call carries can end a lookup with
// DEADLINE_EXCEEDED before that timer has fired. Read as a lookup the node failed, the attempt
// would be released as never sent, not as one its deadline cut off.
func conversionContextErr(ctx context.Context) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	if deadline, ok := ctx.Deadline(); ok && !time.Now().Before(deadline) {
		return context.DeadlineExceeded
	}
	return nil
}

// reflectionLookups is the node's reflection as a JSON request's conversion reads it, keeping each
// lookup the node failed. The JSON parser resolves each google.protobuf.Any in the body through
// FindSymbol, and the library reports a failure there only as an unknown type. Every failure is
// kept except the node's answer that it does not describe the symbol at all (NotFound for the symbol
// itself): a throttled, unavailable or broken reflection service, one the node does not serve, a
// reply that does not parse, and a file the node serves without a file it imports. A name no node
// can describe (nodeMayDescribe) is answered here, without asking the node.
type reflectionLookups struct {
	grpcurl.DescriptorSource
	failed map[string]error
}

// conversionSource is the descriptor source a JSON request's conversion reads types from, and the
// watch on the node's lookups below it: the protoset alone in "file" mode (no node is asked, and lookups
// is nil), and otherwise the connection's resolver (resolverSource).
func (g *GRPCDirectRPCConnection) conversionSource(ctx context.Context) (grpcurl.DescriptorSource, *reflectionLookups, error) {
	if g.nodeUrl.GrpcConfig.GetDescriptorSource() == common.GrpcDescriptorSourceFile {
		source, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(&g.nodeUrl.GrpcConfig, nil)
		return source, nil, err
	}
	lookups := &reflectionLookups{DescriptorSource: resolverSource{ctx: ctx, resolver: g.resolver}}
	return lookups, lookups, nil
}

// resolverSource is a descriptor source over the connection's resolver (lookupSymbol): a type is read
// from the descriptor set or the files the resolver holds, or looked up on the node under the
// resolver's rules, one running lookup per name. ctx bounds the wait, not the lookup.
type resolverSource struct {
	ctx      context.Context
	resolver *GRPCDescriptorResolver
}

func (s resolverSource) ListServices() ([]string, error) {
	return nil, errors.New("the resolver lists no services")
}

func (s resolverSource) FindSymbol(fullyQualifiedName string) (desc.Descriptor, error) {
	fd, err := s.resolver.lookupSymbol(s.ctx, fullyQualifiedName)
	if err != nil {
		return nil, err
	}
	file, err := desc.WrapFile(fd)
	if err != nil {
		return nil, err
	}
	if descriptor := file.FindSymbol(fullyQualifiedName); descriptor != nil {
		return descriptor, nil
	}
	return nil, status.Errorf(codes.NotFound, "symbol not found: %s", fullyQualifiedName)
}

// AllExtensionsForType returns the extensions of typeName a "hybrid" url's descriptor set declares and
// those the resolver's held files declare, each once. The type was found first (FindSymbol), so its file
// and imports are among them; the node is asked which extensions of the type it declares, under the
// resolver's rules (readNodeExtensions), so an extension another node file declares is held too.
func (s resolverSource) AllExtensionsForType(typeName string) ([]*desc.FieldDescriptor, error) {
	s.resolver.readNodeExtensions(s.ctx, typeName)
	extensions := s.resolver.setExtensionsOf(typeName)
	seen := make(map[string]struct{}, len(extensions))
	for _, extension := range extensions {
		seen[extension.GetFullyQualifiedName()] = struct{}{}
	}
	for _, extension := range s.resolver.heldExtensionsOf(typeName) {
		if _, found := seen[extension.GetFullyQualifiedName()]; !found {
			extensions = append(extensions, extension)
		}
	}
	return extensions, nil
}

// errNoNodeDescribesTypeName is reflectionLookups' answer, given without asking the node, for a type
// name no node can describe (nodeMayDescribe).
var errNoNodeDescribesTypeName = errors.New("no node describes a type by this name")

func (r *reflectionLookups) FindSymbol(fullyQualifiedName string) (desc.Descriptor, error) {
	if !nodeMayDescribe(fullyQualifiedName) {
		return nil, errNoNodeDescribesTypeName
	}
	descriptor, err := r.DescriptorSource.FindSymbol(fullyQualifiedName)
	if err != nil && !nodeDoesNotDescribe(err, fullyQualifiedName) {
		if r.failed == nil {
			r.failed = map[string]error{}
		}
		r.failed[fullyQualifiedName] = err
	}
	return descriptor, err
}

// defaultGRPCServerMaxReceiveMessageSize is the largest message a gRPC server accepts unless it is
// configured otherwise: 4 MiB in grpc-go (defaultServerMaxReceiveMessageSize in its server.go), and
// the same in grpc-java and tonic. A node with the default refuses a larger request with
// RESOURCE_EXHAUSTED.
const defaultGRPCServerMaxReceiveMessageSize = 4 * 1024 * 1024

// nodeMayDescribe reports whether asking a node's reflection about a type by this name can tell
// anything: the name is a protobuf full name, and the reflection request that asks for it fits the
// message size a gRPC server accepts by default. No node describes another name, and a node with the
// default refuses a larger request whatever it describes, which would read as its failed lookup.
func nodeMayDescribe(name string) bool {
	request := &reflectionv1.ServerReflectionRequest{
		MessageRequest: &reflectionv1.ServerReflectionRequest_FileContainingSymbol{FileContainingSymbol: name},
	}
	return protov2.Size(request) <= defaultGRPCServerMaxReceiveMessageSize && protoreflect.FullName(name).IsValid()
}

// failedLookupBehind returns the failed lookup the conversion's error came from, or nil: the parser's
// report that it could not resolve the looked-up type, `unknown message type "<name>"`, compared whole
// after one nestedAnyPrefix for each Any the type sits in. A lookup that failed while the parser found
// the type elsewhere (a well-known type) did not cause the failure, which is then the request's.
//
// The parser reads every Any of the dynamic input message (SendRequest) through jhump's resolver,
// which reports a failed lookup only that way. An error that wraps the lookup's own error is matched
// too, as a guard for a parser that passes the lookup's error on.
func (r *reflectionLookups) failedLookupBehind(conversionErr error) error {
	report := withoutNestedAnyPrefixes(conversionErr.Error())
	for name, lookupErr := range r.failed {
		if errors.Is(conversionErr, lookupErr) || report == fmt.Sprintf("unknown message type %q", name) {
			return lookupErr
		}
	}
	return nil
}

// nestedAnyPrefix begins the error golang/protobuf's jsonpb gives for a message nested in a
// google.protobuf.Any: "can't unmarshal Any nested proto <type url>: <the nested message's error>".
const nestedAnyPrefix = "can't unmarshal Any nested proto "

// withoutNestedAnyPrefixes is text without its leading nestedAnyPrefix and type url, as often as
// they repeat.
func withoutNestedAnyPrefixes(text string) string {
	for strings.HasPrefix(text, nestedAnyPrefix) {
		_, nested, found := strings.Cut(strings.TrimPrefix(text, nestedAnyPrefix), ": ")
		if !found {
			break
		}
		text = nested
	}
	return text
}

// nodeDoesNotDescribe reports whether err is the node's reflection answering that it does not describe
// symbol: NotFound for the symbol itself. grpcreflect reports a file the symbol's file imports and the
// node could not give as the same error type with that file as its cause, which is the node's
// reflection being incomplete, not an answer about the symbol. The error is compared whole with the
// text grpcreflect gives for the symbol itself.
func nodeDoesNotDescribe(err error, symbol string) bool {
	if st, isStatus := status.FromError(err); isStatus {
		return st.Code() == codes.NotFound
	}
	return grpcreflect.IsElementNotFoundError(err) && err.Error() == "Symbol not found: "+symbol
}

// isJSONRequest reports whether a gRPC request body is JSON rather than binary
// protobuf. A protobuf message never starts with '{' or '[': both are start-group
// tags, which proto3 encoders do not emit.
func isJSONRequest(data []byte) bool {
	return len(data) > 0 && (data[0] == '{' || data[0] == '[')
}

// GRPCRequestNeedsDescriptor reports whether SendRequest has to resolve the method's
// descriptor to send this body: true for a JSON body, false for a binary one, which
// goes to the node unchanged (see invokeRaw).
func GRPCRequestNeedsDescriptor(data []byte) bool {
	return isJSONRequest(data)
}

// invokeRaw sends a binary request to the node unchanged and returns the node's
// reply unchanged, with the response headers and trailers. It needs no descriptor, so it
// works whether or not the node serves reflection.
func (g *GRPCDirectRPCConnection) invokeRaw(ctx context.Context, conn *grpc.ClientConn, methodPath string, data []byte) (*DirectRPCResponse, error) {
	if grpcTransactionMethod(methodPath) {
		return g.invokeTransaction(ctx, methodPath, data)
	}
	var reply []byte
	var respHeaders, respTrailers metadata.MD
	var nodePeer peer.Peer
	callCtx, statusFrame := common.WithGRPCStatusFrame(ctx)
	err := conn.Invoke(callCtx, "/"+methodPath, data, &reply, grpc.ForceCodec(rawProtoCodec{}), grpc.Header(&respHeaders), grpc.Trailer(&respTrailers), grpc.Peer(&nodePeer))
	if err != nil {
		return g.handleGRPCError(ctx, err, respHeaders, respTrailers, grpcCallReachOf(&nodePeer, statusFrame))
	}
	return &DirectRPCResponse{
		Data:       reply,
		Metadata:   respHeaders,
		Trailers:   WithoutStatusDetails(respTrailers),
		StatusCode: http.StatusOK,
	}, nil
}

// rawProtoCodec carries protobuf messages as their wire bytes. It is named "proto"
// so calls go out as application/grpc+proto, which every gRPC server reads.
type rawProtoCodec struct{}

func (rawProtoCodec) Marshal(v any) ([]byte, error) {
	b, ok := v.([]byte)
	if !ok {
		return nil, fmt.Errorf("raw proto codec: cannot marshal %T", v)
	}
	return b, nil
}

// Unmarshal keeps data as the reply: grpc-go hands a codec of this kind its own
// copy of the message, so nothing else reuses the slice.
func (rawProtoCodec) Unmarshal(data []byte, v any) error {
	b, ok := v.(*[]byte)
	if !ok {
		return fmt.Errorf("raw proto codec: cannot unmarshal into %T", v)
	}
	*b = data
	return nil
}

func (rawProtoCodec) Name() string { return "proto" }

// grpcCallReach is how far a failed gRPC call got, which decides whose status grpc-go returned.
type grpcCallReach int

const (
	// grpcCallUndelivered: no stream to the node was opened. grpc-go refused the call itself, and
	// no node saw it (MAG-4355).
	grpcCallUndelivered grpcCallReach = iota
	// grpcCallUnanswered: the stream was open, and no status frame came back from the node.
	grpcCallUnanswered
	// grpcCallAnswered: the node's status frame arrived.
	grpcCallAnswered
)

// grpcCallReachOf reads how far a failed call got. grpc-go sets the grpc.Peer call option only once
// a stream to the node is open, and statusFrame records the frame that carries the node's status.
func grpcCallReachOf(nodePeer *peer.Peer, statusFrame *common.GRPCStatusFrame) grpcCallReach {
	switch {
	case statusFrame.Received():
		return grpcCallAnswered
	case nodePeer.Addr != nil:
		return grpcCallUnanswered
	default:
		return grpcCallUndelivered
	}
}

// grpcNonGRPCReplyPrefixes start the status grpc-go writes for a reply that was not gRPC: a
// gateway's HTTP error page, for example (internal/transport/http2_client.go, operateHeaders).
// Something on the node's side did answer, so the status stays a reply.
var grpcNonGRPCReplyPrefixes = []string{
	"unexpected HTTP status code received from server",
	"malformed header: missing HTTP",
	"transport: received unexpected content-type",
	"transport: malformed http-status",
}

// grpcLibraryEndedTheCall reports whether err is a status grpc-go wrote because the connection or
// the stream ended, for a call whose node sent no status: UNAVAILABLE (a reset, a closed socket, a
// failed keepalive, a draining connection), a stream the server reset without a status, or a
// stream it closed without one (MAG-5130). That includes the server asking the router to slow
// down: a stream reset with ENHANCE_YOUR_CALM, or a call still in flight when the server sent a
// GOAWAY with it and closed the connection ("received prior goaway: code: ENHANCE_YOUR_CALM").
// Both come only on a stream the server took, so the request may have reached the node, and the
// classifier reads them as a rate limit that may have: the endpoint is held off, not counted as
// unreachable, and a write cut off this way may have run (MAG-5865).
//
// Statuses the client writes about a reply it did receive (too large, undecodable, a second
// message for a one-reply call) are not on the list: the node answered.
func grpcLibraryEndedTheCall(err error) bool {
	st := status.Convert(err)
	msg := st.Message()
	for _, prefix := range grpcNonGRPCReplyPrefixes {
		if strings.HasPrefix(msg, prefix) {
			return false
		}
	}
	switch {
	case strings.HasPrefix(msg, "stream terminated by RST_STREAM"):
		return true
	case msg == "server closed the stream without sending trailers":
		return true
	default:
		return st.Code() == codes.Unavailable
	}
}

// handleGRPCError handles gRPC errors and returns an appropriate response.
//
// reach is how far the call got (grpcCallReachOf). A status is the node's answer only when the
// node's status frame arrived, or when the status is not one grpc-go writes for a broken call.
//
// respHeaders and respTrailers are the reply's header and trailer metadata. Both are read to
// recognise a rate limit, and both go back in the response, as the node sent them.
func (g *GRPCDirectRPCConnection) handleGRPCError(ctx context.Context, err error, respHeaders, respTrailers metadata.MD, reach grpcCallReach) (*DirectRPCResponse, error) {
	// A relay the router itself cancelled — a loser of a stateful fan-out race,
	// or a client that disconnected — is not a node failure and must not be
	// scored as one. grpc-go reports this as status.Error(codes.Canceled, ...),
	// which does NOT wrap context.Canceled, so re-attach the sentinel that
	// common.IsClientCancellation looks for.
	//
	// Returning a NIL response is the load-bearing half: sendGRPCRelay only takes
	// its error-with-response arm when response != nil, so a nil response is what
	// routes cancellation through classifyAndWrap like every other transport
	// instead of recording it as a successful relay with fabricated latency
	// (MAG-2687).
	// Match on context.Canceled specifically rather than `ctx.Err() != nil`: a ctx
	// whose DEADLINE expired is also non-nil, and relabelling a timeout as a client
	// cancellation would let a genuinely slow endpoint escape being blamed.
	//
	// The LOCAL context is the whole test. Pairing it with `status.Code(err) ==
	// codes.Canceled` was a hole of the same class this branch exists to close: when
	// the router cancels and grpc-go surfaces something other than Canceled — most
	// often Unavailable from a connection torn down in the same instant — the
	// conjunct fails, sendGRPCRelay takes its node-error arm and returns (result,
	// nil), and the `err != nil` guard at the relay-race carve-out never fires. A
	// relay we abandoned is then scored against a healthy endpoint. The risk is
	// asymmetric: missing a local cancel penalises an endpoint that did nothing
	// wrong, while over-detecting one only skips scoring for a relay whose result we
	// were going to discard anyway.
	//
	// Both errors are wrapped. context.Canceled is the sentinel
	// common.IsClientCancellation resolves; err keeps the originating gRPC status so
	// logs can still say what the endpoint was doing when we pulled the plug.
	if errors.Is(ctx.Err(), context.Canceled) {
		return nil, fmt.Errorf("gRPC relay cancelled: %w: %w", context.Canceled, err)
	}

	// The router's own deadline passed: a timeout, as on every HTTP transport, and the
	// endpoint is still blamed for it. It is not the node's answer, so no response. When the
	// deadline bounding ctx is the caller's own grpc-timeout instead, the same error comes back,
	// and common.IsClientCancellation is what keeps that one off the endpoint (D10). A node
	// that sends DEADLINE_EXCEEDED or CANCELED itself, while the router's deadline is still
	// open, did answer, and stays a node error below.
	//
	// The deadline is read from the clock as well as from ctx.Err(): the node's server
	// enforces the router's deadline too, and reports it back as a status of its own — either
	// DEADLINE_EXCEEDED or, when the node's own handler notices the deadline and aborts the
	// call by hand, CANCELED. See routerDeadlineEchoed.
	if errors.Is(ctx.Err(), context.DeadlineExceeded) || routerDeadlineEchoed(ctx, err, time.Now()) {
		return nil, fmt.Errorf("gRPC relay timed out: %w: %w", context.DeadlineExceeded, err)
	}

	// The node sent a second reply, or ended with OK and no reply at all, to a call the router made
	// as a single-reply call: the method streams its replies, and no definition the router held
	// said so. grpc-go ends such a call itself, with INTERNAL "cardinality violation". That is not
	// the node's answer, nor its fault: the router asked the wrong way. So there is no response,
	// and the error is the refusal the listener gives a stream it knows of (MAG-5133): never
	// retried, no provider blamed. It is read before the call's reach: grpc-go ends the
	// second-reply call without filling in the node's address, so it would otherwise pass for a
	// call that never reached the node, and disable the endpoint. The empty stream does reach the
	// node, and would otherwise be the node's INTERNAL, which counts toward --bench-after.
	if singleReplyCallStreamed(err) {
		return nil, fmt.Errorf("%w: %w", common.UnservedGRPCCallError, err)
	}

	// No stream to the node was ever opened: grpc-go refused the call itself, for a connection
	// it could not use (a refused dial, a name that does not resolve, a failed TLS handshake),
	// and worded it UNAVAILABLE, the code a node also sends when it is shutting down. The code
	// cannot tell the two apart; the stream can. A node that sent UNAVAILABLE did answer, and
	// stays a node error below. No node saw this call, so it carries no response, and the
	// classifier reads the wrapper as a connection fault, which disables the endpoint as
	// `unreachable`, as the same fault on JSON-RPC does (MAG-4355).
	if reach == grpcCallUndelivered {
		return nil, common.NewGRPCCallUndeliveredError(err, g.nodeUrl.Url)
	}

	// The stream was open, and the connection or the stream ended before the node sent its status:
	// grpc-go wrote the status, UNAVAILABLE "error reading from server: ... connection reset by
	// peer", for example. The node said nothing, so this is "no reply", not the node's answer
	// (MAG-5130), whether the cut came before any reply byte or after the reply's headers. Like an
	// undelivered call it carries no response, and the classifier reads it as a connection fault,
	// so another provider is asked and this endpoint is counted. Unlike one, the request may have
	// reached the node: a write it carried may have run, and it is not sent again.
	if reach == grpcCallUnanswered && grpcLibraryEndedTheCall(err) {
		return nil, common.NewGRPCReplyLostError(err)
	}

	var errorCode uint32 = common.GRPCStatusCodeOnFailedMessages
	var errorMessage string
	var errorDetails []byte

	if statusErr, ok := status.FromError(err); ok {
		errorCode = uint32(statusErr.Code())
		errorMessage = statusErr.Message()
		errorDetails = marshalStatusDetails(redactStatusDetails(statusErr.Code(), statusErr.Proto().GetDetails()))
	} else {
		errorMessage = err.Error()
	}

	// Return error as JSON response. The message is masked as the node wrote it, with
	// utils.RedactSecrets, before the reply is built. The details are masked before it too
	// (redactStatusDetails), and a stream's ending status masks its message with the same function
	// as here (ClientStatus). The error returned below keeps the node's text, for the classifier and
	// the log.
	resp := GRPCNodeErrorResponse{
		ErrorMessage: utils.RedactSecrets(errorMessage),
		ErrorCode:    errorCode,
		ErrorDetails: errorDetails,
	}

	respBytes, marshalErr := json.Marshal(resp)
	if marshalErr != nil {
		return nil, utils.FormatError("failed to marshal gRPC error response", marshalErr)
	}

	// Return the error response with metadata
	// The caller can inspect the response to determine if it's an error
	response := &DirectRPCResponse{
		Data:       respBytes,
		Metadata:   respHeaders, // Include any headers received before the error
		Trailers:   WithoutStatusDetails(respTrailers),
		StatusCode: int(errorCode),
	}
	// A node's rate-limit wait may arrive in either block. A reply that is only a status has no
	// header block at all, and grpc-go's own retry reads grpc-retry-pushback-ms from the trailer;
	// read in the header alone, a wait sent there was never seen, and the refusal was scored as a
	// node failure (MAG-4915).
	return response, NewGRPCStatusError(errorCode, errorMessage, err, metadata.Join(respHeaders, respTrailers))
}

// grpcStreamedReplyText begins the status text grpc-go gives a single-reply call whose server sent
// a second message (clientStreamWrapper.RecvMsg in grpc-go's stream.go).
const grpcStreamedReplyText = "cardinality violation: expected <EOF> for non server-streaming RPCs"

// grpcEmptyStreamText is the status text grpc-go gives a single-reply call whose server ended with
// OK and sent no message (csAttempt.recvMsg in grpc-go's stream.go): a server stream with no item.
const grpcEmptyStreamText = "cardinality violation: received no response message from non-server-streaming RPC"

// singleReplyCallStreamed reports whether err is grpc-go's own end of a single-reply call whose
// server streamed: more than one reply, or none.
func singleReplyCallStreamed(err error) bool {
	statusErr, ok := status.FromError(err)
	if !ok || statusErr.Code() != codes.Internal {
		return false
	}
	message := statusErr.Message()
	return strings.HasPrefix(message, grpcStreamedReplyText) || strings.HasPrefix(message, grpcEmptyStreamText)
}

// NewGRPCStatusError builds the error for a status a node sent. A corroborated rate limit — a
// known rate-limit text, or RESOURCE_EXHAUSTED with a retry delay in the metadata — types the
// error, so errors.Is(err, common.StatusCodeError429) and common.RetryAfterFrom read the same on
// gRPC as on every HTTP transport (see GRPCStatusError.Unwrap).
func NewGRPCStatusError(code uint32, message string, cause error, md map[string][]string) *GRPCStatusError {
	retryAfter, rateLimited := common.RateLimitFromGRPC(code, message, md)
	return &GRPCStatusError{
		Code:        code,
		Message:     message,
		cause:       cause,
		rateLimited: rateLimited,
		retryAfter:  retryAfter,
	}
}

// routerDeadlineEchoed reports whether a status from the node is the router's own deadline coming
// back: a DEADLINE_EXCEEDED or CANCELED read once the clock has passed the deadline of the call's
// context.
//
// gRPC sends the router's deadline to the node in the grpc-timeout header. A server whose own
// library enforces that deadline ends the call with a DEADLINE_EXCEEDED status of its own (grpc-go
// words it "context deadline exceeded"; the provider simulator's Python server, "Deadline
// Exceeded"). A handler that instead gives up on the call by hand can just as well answer
// CANCELED. The provider simulator's `hang` fault mode does: it does not read the deadline, but
// holds the call for a fixed 30 s, the router's default attempt deadline, then aborts it CANCELED
// ("hang timeout"). It starts that clock only when the call arrives, so its CANCELED lands at or
// just after the router's deadline, in the same gap. That is why the first fix here
// (DEADLINE_EXCEEDED only) kept failing verify-bug-fix after it merged (MAG-4925). Either way the
// call is ended from two sides at the same instant, by the router's own timer and by the node's
// status, and grpc-go hands back whichever arrives first. A deadline context reports no error
// until the runtime has run its timer, so a status that arrived in that gap met a live context and was taken for the node's answer, through the node-error arm of
// handleGRPCError: nothing counts a node error against the endpoint, and the status went to the
// caller as the node's reply. Under a burst a few attempts in a hundred took the gap, and a
// provider that never answered was left on, short of the disable threshold.
//
// The clock settles it, for either code. The node's deadline is never earlier than the router's:
// grpc-go rounds the remaining time up when it writes the header, and the node starts its clock
// only when the header arrives. So a DEADLINE_EXCEEDED or CANCELED read at or after the router's
// deadline is that deadline, echoed; one read before it is the node's own (a query that timed out
// or was cancelled inside the node) and stays a node error
// (TestHandleGRPCError_NodeOwnDeadlineBeforeTheRoutersStaysANodeError,
// TestHandleGRPCError_NodeOwnCanceledBeforeTheRoutersStaysANodeError). No other status is
// reinterpreted: a node that answered anything else at that instant did answer, as on every HTTP
// transport.
func routerDeadlineEchoed(ctx context.Context, err error, now time.Time) bool {
	switch status.Code(err) {
	case codes.DeadlineExceeded, codes.Canceled:
	default:
		return false
	}
	deadline, ok := ctx.Deadline()
	return ok && !now.Before(deadline)
}

// GRPCStatusError represents a gRPC status error.
//
// cause preserves the originating error. Without it this type was a dead end for
// errors.Is / errors.As: every sentinel carried by the underlying grpc-go error
// was lost the moment we rebuilt the error from just a code and a message, which
// is what made gRPC cancellations invisible to the relay-race carve-out
// (MAG-2687).
type GRPCStatusError struct {
	Code    uint32
	Message string
	cause   error
	// rateLimited + retryAfter are set by handleGRPCError when the failure is a
	// corroborated upstream rate refusal (common.RateLimitFromGRPC). They scope Unwrap
	// so the typed rate-limit error is visible on the gRPC path too.
	rateLimited bool
	retryAfter  time.Duration
}

func (e *GRPCStatusError) Error() string {
	return fmt.Sprintf("gRPC error %d: %s", e.Code, e.Message)
}

// RateLimited reports whether the node's status was a corroborated rate limit, including the one
// shape only the metadata shows: RESOURCE_EXHAUSTED with a retry delay and no rate-limit text.
func (e *GRPCStatusError) RateLimited() bool {
	return e.rateLimited
}

// Unwrap exposes the originating error so errors.Is / errors.As see through this
// wrapper. Note this makes status.Code(err) resolve to the underlying gRPC code
// rather than Unknown; SessionOutOfSyncGRPCCode is 677 and so cannot collide with
// any real code, which grpc_status_error_test.go pins.
//
// A corroborated rate limit unwraps to common.RateLimitedError instead, mirroring
// HTTPStatusError: rate-limit is the terminal classification, and the typed sentinel is
// what every consumer keys on.
func (e *GRPCStatusError) Unwrap() error {
	if e.rateLimited {
		return &common.RateLimitedError{RetryAfter: e.retryAfter}
	}
	return e.cause
}

func (g *GRPCDirectRPCConnection) GetProtocol() DirectRPCProtocol {
	return DirectRPCProtocolGRPC
}

func (g *GRPCDirectRPCConnection) Close() error {
	// 1. Publish the intent first, so ensureInitialized turns away every request
	//    that has not yet started initializing.
	g.closed.Store(true)

	// 2. End the connector's lifetime. This is what closing the connection means
	//    to the pool: connectorLoop is parked on this context and closes the
	//    connector when it ends, which also releases that goroutine. Doing it
	//    before taking initMu keeps teardown prompt — an initializer already
	//    dialing with grpc.WithBlock() aborts on the cancellation instead of making
	//    step 3 wait out a full dial. Cancel is idempotent, so repeated Close calls
	//    are fine.
	g.connectorCancel()

	// 3. Wait out any initialization already in flight. Setting closed does not
	//    stop an initializer that is already past its own check. Taking initMu
	//    means that once Close returns, no initialization is still running: the
	//    initializer either bailed at its closed re-check under connMu, tearing its
	//    own fresh connector down, or published one that we tear down below.
	g.initMu.Lock()
	defer g.initMu.Unlock()

	// 4. Detach under connMu. The write lock waits for every in-flight pool
	//    checkout to finish, so once it is acquired no GetRpc can be running, and
	//    once the field is nil none can start.
	g.connMu.Lock()
	connector := g.connector
	g.connector = nil
	g.connMu.Unlock()

	// 5. Drain outside connMu. GRPCConnector.Close blocks until every borrowed
	//    client has been handed back, which can take as long as the requests
	//    holding them; holding connMu across that would stall new requests instead
	//    of letting them fail fast with ErrGRPCConnectionClosed. Closing here
	//    rather than leaving it to connectorLoop makes the drain synchronous with
	//    this call; the loop's own Close then finds nothing left to do.
	if connector != nil {
		connector.Close()
	}

	return nil
}

func (g *GRPCDirectRPCConnection) GetURL() string {
	return g.nodeUrl.Url
}

func (g *GRPCDirectRPCConnection) GetNodeUrl() *common.NodeUrl {
	return &g.nodeUrl
}
