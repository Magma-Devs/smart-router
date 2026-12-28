package routersession

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/fullstorydev/grpcurl"
	"github.com/jhump/protoreflect/desc"
	"github.com/jhump/protoreflect/grpcreflect"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/chainlib/grpcproxy/dyncodec"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"
	"google.golang.org/protobuf/reflect/protoreflect"
	"google.golang.org/protobuf/reflect/protoregistry"
)

// errNotDescribed marks an answer that the node's descriptor source does not describe a service or
// a method: the symbol is not there, it is not a service, the service lacks the method, or the
// node's service list leaves the service out (where the list decides, and once that list read's one
// lookup of such a service has been made). It is what the resolver remembers. A node that serves no
// reflection, and any other failure of a lookup (a timeout, an unreachable node, a closed
// connection), is not: those are held off as failed lookups (noteLookupOutcome).
var errNotDescribed = errors.New("not described by the node")

// errDescriptorBorrowFailed is a lookup that could not borrow a connection of the router's own: it
// says nothing about the node, so it is neither remembered nor held off.
var errDescriptorBorrowFailed = errors.New("gRPC get connection failed")

// errLookupNotMade is a lookup the resolver did not make: for the whole of its wait, another lookup
// of a name the node's service list does not hold was asking the node's reflection (askNode). It says
// nothing about the node, so it is neither remembered nor held off, and the request gets no
// definition from this node (it is tried on another provider). A reflection snapshot reads it as a
// lookup not sent (dyncodec.ErrLookupNotSent), not as the node's failure.
var errLookupNotMade error = &markedError{
	text:   "gRPC descriptor lookup not made, the node's reflection was answering another lookup",
	marker: dyncodec.ErrLookupNotSent,
}

// markedError is an error with its own text that errors.Is also matches to marker, a sentinel of a
// package that reads the error (dyncodec), and whose chain goes on with wrapped.
type markedError struct {
	text    string
	marker  error
	wrapped error
}

func (e *markedError) Error() string        { return e.text }
func (e *markedError) Is(target error) bool { return target == e.marker }
func (e *markedError) Unwrap() error        { return e.wrapped }

// errNoReflectionRemembered answers a lookup without asking the node, for one reflection-timeout
// after the node's own reflection answered that it serves none (reflectionHeldOff). It reads as that
// answer did: grpcurl.ErrReflectionNotSupported, with the Unimplemented status.
var errNoReflectionRemembered = fmt.Errorf("%w: %w", grpcurl.ErrReflectionNotSupported,
	status.Error(codes.Unimplemented, "the node answered within the last reflection-timeout that it serves none"))

// errReflectionFailedFirst is a lookup whose session met a passing failure (the node unavailable, a
// stream cut, a deadline) before the Unimplemented it returned (reflectionTrailers.saysNoReflection).
// That Unimplemented can be grpcreflect's next request, on the v1alpha service a v1-only node does not
// serve, so it says nothing about the reflection the node serves. The lookup reads as the passing
// failure it met: neither the node nor the name is remembered as serving or describing nothing.
var errReflectionFailedFirst = status.Error(codes.Unavailable, "the node's reflection failed before it answered that it serves none")

// descriptorResolution is a single in-flight service-descriptor lookup, shared by
// every relay that asks for the same service while it runs.
//
// svc and err are written once, before done is closed, and read only after it —
// the close is the happens-before edge, so no lock is needed on them.
type descriptorResolution struct {
	done chan struct{}
	svc  *desc.ServiceDescriptor // nil unless err == nil
	err  error
}

// symbolResolution is a single in-flight lookup of a symbol for the router's own reflection answers
// (lookupSymbol), shared, like descriptorResolution, by everyone who asks for the name while it runs.
// file and err are written once, before done is closed.
type symbolResolution struct {
	done chan struct{}
	file protoreflect.FileDescriptor
	err  error
}

// GRPCDescriptorResolver resolves a node's gRPC method descriptors through its
// configured descriptor source (reflection, file, or hybrid) and caches them for the
// life of its owner. The MAG-2860 rules live here, so every owner gets them: a cold
// service is resolved once however many callers ask for it (claimServiceResolution),
// one lookup caches the whole service (cacheServiceMethods), and the lookup runs on
// grpc-config's reflection-timeout rooted at the owner's lifetime rather than at the
// caller's deadline (lookupService). The stream path used to carry a copy of the
// pre-MAG-2860 shape: one reflection client per call, one method cached, the caller's
// context as the only bound, so N cold subscriptions opened N reflection streams
// against a slow node with no deadline of their own (MAG-4278 #18).
//
// There are TWO instances per endpoint, not one, and they do not share a cache: the
// unary GRPCDirectRPCConnection owns one, and the subscription stream pool owns the
// other for all of its channels (MAG-4397). They are separate because their borrow
// sources are — a resolver can only run reflection on a channel its owner holds.
//
// borrow hands out a client to run reflection on and the way to give it back: the
// unary connection borrows from its pooled connector, the stream pool lends any
// healthy channel of its endpoint.
type GRPCDescriptorResolver struct {
	grpcConfig *common.GrpcConfig
	url        string
	lifetime   context.Context
	borrow     func(ctx context.Context) (conn *grpc.ClientConn, release func(), err error)
	cache      *common.SafeSyncMap[string, *desc.MethodDescriptor]

	// inflight holds the one running descriptor lookup per service, so N concurrent
	// callers that miss on the same cold service wait on one lookup instead of each
	// opening their own. It is keyed as undescribed is (undescribedKey). An entry lives while its
	// lookup runs; how many lookups may wait for the node is bounded in askNode (queued).
	// resolveMu guards it.
	resolveMu sync.Mutex
	inflight  map[string]*descriptorResolution
	// symbols holds the one running lookup per symbol name for the router's own reflection answers
	// and a request's JSON conversion (lookupSymbol), keyed as undescribed is (undescribedKey). As in
	// inflight, an entry lives while its lookup runs. resolveMu guards it.
	symbols map[string]*symbolResolution
	// extensionReads holds the one running read of the extensions the node declares of a type
	// (readNodeExtensions), keyed and kept as symbols is. resolveMu guards it.
	extensionReads map[string]*symbolResolution

	// place is the node's reflection, held by one lookup at a time of a name the node's service list
	// does not hold (askNode): the resolver asks such names one at a time, as it reads the node's list
	// one read at a time (nodeListsService) and as the warm-up sweep resolves the node's services in
	// one session. Its one slot is taken by sending on it.
	place chan struct{}
	// queued counts the lookups waiting for the place or holding it. At most undescribedLimit do: a
	// lookup past that is not made (askNode). Only a lookup that is to ask the node counts; what the
	// resolver answers without the node (the descriptor set, held files, memory) never does.
	queued atomic.Int32

	// failed holds each service whose last lookup failed, until it may be looked up again
	// (MAG-5134): for the router's own lookups (WithBackgroundLookup), a node that offers no
	// lookup, is slow, or limits it is asked again only after reflectionSnapshotRetry, or after
	// the wait it named. Meanwhile the method comes from another provider of the chain, or not at
	// all. A customer's request asks the node again. resolveMu guards it.
	failed map[string]lookupFailure

	// chain is the chain's shared store (MAG-5134): a method this resolver has no definition of
	// is taken from it, and, with share set, every service resolved here is added to it. Nil
	// shares nothing.
	chain atomic.Pointer[ChainDescriptors]
	share atomic.Bool
	// shareMu orders adding to the chain's store against forgetting what this resolver added, once
	// its owner's lifetime ends (SetChainDescriptors): a lookup that finishes as the connection
	// closes cannot add after the forget.
	shareMu sync.Mutex

	// onLookup, when set, is told how each lookup this resolver tried on its node ended, for the
	// router's internal-operations metric (MAG-4563): nil when no request the lookup sent the node
	// returned an error, the first error otherwise (reflectionTrailers.failed), the node's NotFound
	// included. A lookup that tried to send the node nothing is not told (lookupService).
	onLookup atomic.Pointer[func(error)]

	// now is the clock failed is kept on; nil is time.Now. Tests substitute it.
	now func() time.Time

	// What the node does not describe, remembered for one reflection-timeout. The in-flight dedup
	// above shares a lookup's answer with everyone who asks while it runs; this shares a "not
	// described" answer for one more lookup budget after it, so repeated requests for a method the
	// node lacks cost it one lookup per reflection-timeout, not one per request. It is never
	// longer: a service the node starts describing is found within about one reflection-timeout.
	// memoryMu guards every field below.
	memoryMu sync.Mutex
	// undescribed is when the node last said it does not describe a service, keyed by
	// undescribedKey. Its names come from requests, so rememberNotDescribed bounds how many it holds
	// and how long each key may be.
	undescribed map[string]time.Time
	// undescribedSymbols is the same for a symbol looked up by name (lookupSymbol): a message, an enum
	// or a service the node said it does not describe, kept and bounded as undescribed is.
	undescribedSymbols map[string]time.Time
	// extensionsRead is when the node last answered which extensions it declares of a type
	// (readNodeExtensions), kept and bounded as undescribed is.
	extensionsRead map[string]time.Time
	// noReflectionSince is when the node began answering that it serves no reflection, zero while its
	// reflection answers. A service remembered as undescribed from then on is remembered for that
	// reason (rememberedNotDescribed): a node that serves no reflection says nothing about a method,
	// which it may still serve (MAG-5134). Only the node's reflection moves it (noteReflectionServed,
	// noteServiceList): a hybrid url's descriptor set answering a service says nothing about it.
	noReflectionSince time.Time
	// noReflectionAt is when the node's reflection last answered that it serves none, zero once it
	// answers again. For one reflection-timeout after it the node's reflection is not asked at all
	// (reflectionHeldOff): every name is answered as that answer was. A timeout never sets it, so a
	// slow node's lookups are not answered this way.
	noReflectionAt time.Time
	// listRead is closed each time a read of the node's service list succeeds, and replaced: a lookup
	// waiting for its turn (takePlace) then checks whether the list names what it asks for.
	listRead chan struct{}
	// described is when a service's descriptor was last read. A method it lacks is not described:
	// cacheServiceMethods stores every method of the service at that moment.
	described map[string]time.Time
	// listed is the node's own service list, read at listedAt (listKnown is false when the read
	// failed), used where the node's reflection is its whole descriptor source (listDecides). A
	// service the node does not list is not described, so names it has never heard of cost no
	// lookup of their own. Each read of the list, by a lookup or by the warm-up sweep, lets one
	// lookup of a service the list leaves out ask the node for it all the same (listAsked records
	// that it has been made), so a service the node serves and describes but leaves out of its list
	// is still found. Between them, the names a list leaves out cost the node at most one list read
	// and one symbol lookup per reflection-timeout; any other such name asked for before the next
	// read is answered without asking the node. listing is closed when the running list read ends,
	// and nil when none runs.
	listed    map[string]struct{}
	listedAt  time.Time
	listKnown bool
	listAsked bool
	listing   chan struct{}
	// prunedAt is when lapsed entries were last dropped.
	prunedAt time.Time

	listDecidesOnce  sync.Once
	listDecidesValue bool

	// held is every file the resolver holds from the node's own answers, by path: the files of the
	// services and symbols it looked up, and their imports. A name one of them describes is answered
	// from it, with no node asked (fromHeld); a name none describes, such as a method a held service
	// lacks, is asked of the node as before, and the node's newer answer replaces the file at its
	// path (hold). heldExtensions indexes the held files' extensions by the message they extend, then
	// by file path. heldMu guards both.
	heldMu         sync.RWMutex
	held           map[string]*desc.FileDescriptor
	heldExtensions map[string]map[string][]*desc.FieldDescriptor
}

// lookupFailure is a failed lookup and the time the service may be looked up again.
type lookupFailure struct {
	err     error
	retryAt time.Time
}

// backgroundLookupKey marks a context whose method lookups serve the router's own work, with no
// customer's request waiting on them (WithBackgroundLookup).
type backgroundLookupKey struct{}

// WithBackgroundLookup marks ctx's method lookups as the router's own (MAG-5134): a tracker poll, or
// the lookup a binary request starts for the next call. Only such a lookup waits out the hold a
// failed lookup of the service left on the node (reflectionSnapshotRetry, or the wait the node
// named). A customer's request is not held: during the hold it reads the chain's store first, and
// asks the node again only when the store lacks the method (MAG-5134 test 7).
func WithBackgroundLookup(ctx context.Context) context.Context {
	return context.WithValue(ctx, backgroundLookupKey{}, true)
}

// IsBackgroundLookup reports whether ctx's lookups are the router's own (WithBackgroundLookup).
func IsBackgroundLookup(ctx context.Context) bool {
	background, _ := ctx.Value(backgroundLookupKey{}).(bool)
	return background
}

// NewGRPCDescriptorResolver builds a resolver over cache, which the owner keeps a
// handle on (the warm-up sweep fills it; tests seed it). lifetime bounds every
// lookup and must be the connection's own context, never a caller's (MAG-2808).
func NewGRPCDescriptorResolver(
	lifetime context.Context,
	grpcConfig *common.GrpcConfig,
	url string,
	cache *common.SafeSyncMap[string, *desc.MethodDescriptor],
	borrow func(ctx context.Context) (*grpc.ClientConn, func(), error),
) *GRPCDescriptorResolver {
	return &GRPCDescriptorResolver{
		grpcConfig:  grpcConfig,
		url:         url,
		lifetime:    lifetime,
		borrow:      borrow,
		cache:       cache,
		inflight:    map[string]*descriptorResolution{},
		symbols:     map[string]*symbolResolution{},
		place:       make(chan struct{}, 1),
		undescribed: map[string]time.Time{},
		described:   map[string]time.Time{},
		failed:      map[string]lookupFailure{},
		held:        map[string]*desc.FileDescriptor{},

		heldExtensions:     map[string]map[string][]*desc.FieldDescriptor{},
		undescribedSymbols: map[string]time.Time{},
		extensionReads:     map[string]*symbolResolution{},
		extensionsRead:     map[string]time.Time{},
	}
}

// SetChainDescriptors lets this resolver read the definitions the other providers of its chain
// gave (MAG-5134), and with share adds its own node's to them. Only an admitted url's resolver
// shares: a url verification holds out of rotation, or has not settled on, may be a node of
// another chain, and its definitions would then be read for every provider of this one.
//
// What a sharing resolver added is dropped from the store when its owner's lifetime ends (the
// connection closes): a url refused, held or demoted later is rebuilt or removed, and the chain
// stops reading what its node gave.
func (r *GRPCDescriptorResolver) SetChainDescriptors(chain *ChainDescriptors, share bool) {
	r.share.Store(share)
	r.chain.Store(chain)
	if share && chain != nil {
		go func() {
			<-r.lifetime.Done()
			r.shareMu.Lock()
			defer r.shareMu.Unlock()
			chain.Forget(r)
		}()
	}
}

// SetLookupObserver sets the function told how each lookup this resolver tries on its node ended:
// nil when no request it sent the node returned an error, the first error otherwise.
func (r *GRPCDescriptorResolver) SetLookupObserver(observe func(error)) {
	r.onLookup.Store(&observe)
}

// ChainMethod returns the definition another provider of the chain gave for service.method.
func (r *GRPCDescriptorResolver) ChainMethod(service, method string) (*desc.MethodDescriptor, bool) {
	return r.chain.Load().Method(service, method)
}

// MethodDescriptor retrieves the method descriptor from cache, or waits on a
// lookup against the node's configured descriptor source (reflection, file, or
// hybrid). What the node said it does not describe is answered from memory for
// one reflection-timeout, without asking the node again (answerFromMemory).
//
// The WAIT is bounded by the caller's ctx. The LOOKUP is not (MAG-2860): it runs
// on its own budget and caches what it finds even if this caller has already given
// up, so the cost of a cold cache is paid once for the endpoint rather than once
// per attempt. See resolveService.
func (r *GRPCDescriptorResolver) MethodDescriptor(
	ctx context.Context,
	service, methodName string,
) (*desc.MethodDescriptor, error) {
	fullMethodName := service + "." + methodName

	// Check cache first
	if methodDesc, found, _ := r.cache.Load(fullMethodName); found {
		return methodDesc, nil
	}
	// Then a held file that describes the method: a service declared in a file the resolver holds
	// for another lookup. Only a method the file describes is answered here; one it lacks is asked
	// of the node as before, so a method the node adds later is found.
	if methodDesc := r.heldMethod(service, methodName); methodDesc != nil {
		r.cache.Store(fullMethodName, methodDesc)
		return methodDesc, nil
	}

	// What the node said it does not describe is answered without asking it again. The caller's
	// own context still wins over that answer, for the reason given below: a relay the router has
	// ended must keep its cancellation, and the send path adds ErrNoMethodDescriptor only to a
	// live relay's error, so without the sentinel the answer would be scored as the endpoint's.
	if methodDesc, answered, err := r.answerFromMemory(service, methodName); answered {
		if err == nil {
			return methodDesc, nil
		}
		if ctxErr := ctx.Err(); ctxErr != nil {
			return nil, fmt.Errorf("gRPC descriptor not looked up, the relay had ended: %w", ctxErr)
		}
		// Another provider of the chain may describe it (MAG-5134).
		return r.fromChain(service, methodName, err)
	}

	// While a failed lookup of the service is held against the node (MAG-5134):
	//   - the router's own lookups (WithBackgroundLookup) do not ask it again: the method comes from
	//     another provider of the chain, or not at all;
	//   - a customer's request reads the chain's store first, so a definition another provider gave
	//     serves it at once rather than after another lookup of a node that just failed one (MAG-5134
	//     test 7). Only when the store lacks the method does it ask the node again, as it always
	//     has, and concurrent ones share one lookup (resolveService).
	// Outside the hold the node's own definition comes first, so a sibling's build stands in for it
	// for at most the hold.
	if lastErr := r.recentFailure(service); lastErr != nil {
		if IsBackgroundLookup(ctx) {
			// The caller's own context wins over the held failure too, as it does over a remembered
			// answer above: a poll the router has ended keeps its cancellation.
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, fmt.Errorf("gRPC descriptor not looked up, the relay had ended: %w", ctxErr)
			}
			return r.fromChain(service, methodName, lastErr)
		}
		if methodDesc, ok := r.ChainMethod(service, methodName); ok {
			return methodDesc, nil
		}
	}

	resolution := r.resolveService(service)

	var finished bool
	select {
	case <-resolution.done:
		finished = true
	case <-ctx.Done():
		// Both cases can be ready at once, and select picks among ready cases at
		// RANDOM — so landing here proves nothing about the lookup. Ask again before
		// deciding anything, or roughly half of the races report whichever outcome
		// the runtime happened to choose.
		select {
		case <-resolution.done:
			finished = true
		default:
		}
	}

	// A lookup that SUCCEEDED is used whatever the caller's context now says. The
	// descriptor is in hand and costs nothing to return; discarding it would fail a
	// relay we can still serve, and the cancellation will be noticed by the caller
	// on its own terms anyway.
	if finished && resolution.err == nil {
		methodDescriptor := resolution.svc.FindMethodByName(methodName)
		if methodDescriptor == nil {
			// The caller's own context wins over this answer too, as it does over a remembered one
			// (above) and over a lookup's error (below).
			if ctxErr := ctx.Err(); ctxErr != nil {
				return nil, fmt.Errorf("gRPC method definition not used, the relay had ended: %w", ctxErr)
			}
			return r.fromChain(service, methodName, debugError("method not found in service", errNotDescribed,
				utils.LogAttr("service", utils.FormatLongString(service, undescribedNameLimit)),
				utils.LogAttr("method", utils.FormatLongString(methodName, undescribedNameLimit))))
		}
		return methodDescriptor, nil
	}

	// Some other resolution — the warm-up sweep, or another caller's lookup — may
	// have cached this method while we waited. A descriptor is a descriptor.
	if methodDesc, found, _ := r.cache.Load(fullMethodName); found {
		return methodDesc, nil
	}

	// From here the lookup has given us nothing, so the question is only which
	// error to report. The caller's own context wins over the lookup's error
	// whenever both are available.
	//
	// This is not cosmetic. common.IsClientCancellation matches on the
	// context.Canceled SENTINEL, and a relay the router itself abandoned — a loser
	// of a stateful fan-out race, or a client that hung up — must not be scored
	// against the endpoint. Reporting the lookup's generic failure instead drops
	// that sentinel and hands endpoint health a node error that never happened.
	// The risk is asymmetric in the same way handleGRPCError's cancellation branch
	// is: over-reporting cancellation only skips scoring a relay whose result we
	// were discarding, while under-reporting it penalises an endpoint that did
	// nothing wrong.
	//
	// Passing ctx.Err() through rather than flattening it into a message is what
	// keeps the sentinel reachable by errors.Is.
	if ctxErr := ctx.Err(); ctxErr != nil {
		// A definition another provider gave is in hand and costs nothing to return.
		if methodDesc, ok := r.ChainMethod(service, methodName); ok {
			return methodDesc, nil
		}
		// The lookup itself is NOT abandoned here — it runs on its own budget and
		// caches what it finds, so the next caller on this endpoint is not cold. That
		// is what stops one slow endpoint being permanently unusable (MAG-2860).
		//
		// The log line names the node; the error does not, since a relay's error can
		// reach its caller.
		utils.FormatWarning("gRPC descriptor lookup outlived the relay, continuing in background", ctxErr,
			utils.LogAttr("service", service),
			utils.LogAttr("method", methodName),
			utils.LogAttr("endpoint", metrics.NodeLogName("", r.url)))
		return nil, fmt.Errorf("gRPC descriptor lookup outlived the relay, continuing in background: %w", ctxErr)
	}

	// Unreachable unless the lookup finished: the select above only returns on one
	// of the two channels, and a live ctx means it was resolution.done.
	return r.fromChain(service, methodName, resolution.err)
}

// fromChain returns the definition another provider of the chain gave for service.method, when
// this provider's own lookup gave none, and otherwise ErrNoMethodDescriptor with cause, the reason
// this provider gave none.
func (r *GRPCDescriptorResolver) fromChain(service, method string, cause error) (*desc.MethodDescriptor, error) {
	if methodDescriptor, ok := r.ChainMethod(service, method); ok {
		return methodDescriptor, nil
	}
	return nil, fmt.Errorf("%w: %w", ErrNoMethodDescriptor, cause)
}

// recentFailure returns the error of the last lookup of service while that lookup is still
// held against it, and nil once it may be looked up again.
func (r *GRPCDescriptorResolver) recentFailure(service string) error {
	key := undescribedKey(service)
	r.resolveMu.Lock()
	defer r.resolveMu.Unlock()
	failure, ok := r.failed[key]
	if !ok {
		return nil
	}
	if !r.clock().Before(failure.retryAt) {
		delete(r.failed, key)
		return nil
	}
	return failure.err
}

// noteLookupOutcome records how a lookup of service ended. A success clears an earlier failure.
// A failure holds the service off for reflectionSnapshotRetry, the spacing the reflection
// snapshot keeps after a failure, or for the wait the node named when it limited the lookup,
// whichever is longer (MAG-5134). A lookup the connection's closing ended, or that could not
// borrow a connection, is not the node's doing and is not held.
//
// The names come from requests, so the record is bounded as the memory of what the node does not
// describe is (rememberNotDescribed): keys of at most undescribedNameLimit bytes, held as copies
// (undescribedKey), and at most reflectionLookupMisses of them. Once it is full, what has lapsed is
// dropped, and only if that frees nothing does it start over, as the snapshot's does: a client can
// name any service.
func (r *GRPCDescriptorResolver) noteLookupOutcome(service string, err error) {
	key := undescribedKey(service)
	r.resolveMu.Lock()
	defer r.resolveMu.Unlock()
	if err == nil {
		delete(r.failed, key)
		return
	}
	// The node saying it lacks the service is not a failure: the memory of what it does not describe
	// answers for it (rememberNotDescribed).
	if NodeSaysNotDescribed(err) {
		delete(r.failed, key)
		return
	}
	if errors.Is(err, ErrGRPCConnectionClosed) || errors.Is(err, errDescriptorBorrowFailed) || errors.Is(err, errLookupNotMade) ||
		r.lifetime.Err() != nil {
		return
	}
	now := r.clock()
	wait := reflectionSnapshotRetry
	if named, ok := common.RetryAfterFrom(err); ok && named > wait {
		wait = named
	}
	if _, found := r.failed[key]; !found && len(r.failed) >= reflectionLookupMisses {
		for name, failure := range r.failed {
			if !now.Before(failure.retryAt) {
				delete(r.failed, name)
			}
		}
		if len(r.failed) >= reflectionLookupMisses {
			r.failed = map[string]lookupFailure{}
		}
	}
	r.failed[strings.Clone(key)] = lookupFailure{err: err, retryAt: now.Add(wait)}
}

func (r *GRPCDescriptorResolver) clock() time.Time {
	if r.now != nil {
		return r.now()
	}
	return time.Now()
}

// observeLookup tells the lookup observer how the lookup session ended (reflectionTrailers.failed),
// once it tried to send the node a request.
func (r *GRPCDescriptorResolver) observeLookup(session *reflectionTrailers) {
	if !session.attempted() {
		return
	}
	if observe := r.onLookup.Load(); observe != nil && *observe != nil {
		(*observe)(session.failed())
	}
}

// resolveService starts — or joins — the one running lookup of `service` on this
// endpoint, and returns the handle to wait on.
//
// Deduplicating matters here for the same reason detaching does: a cold service is
// cold for every caller at once, and letting each of them open its own reflection
// stream turns one slow lookup into N concurrent ones against a node that is
// already too slow to answer inside a relay timeout.
func (r *GRPCDescriptorResolver) resolveService(service string) *descriptorResolution {
	resolution, claimed := r.claimServiceResolution(service)
	if claimed {
		go r.runServiceResolution(service, resolution)
	}
	return resolution
}

// claimServiceResolution registers the caller as the one resolving `service`, or
// hands back the resolution already running for it.
//
// The claim is what keeps the warm-up sweep and the on-demand path from resolving
// the same service twice: whichever reaches a service first owns it, and the
// other either waits on it (a relay) or skips it (the sweep, which has other
// services to get on with).
//
// The services come from requests, so they are keyed as the record of undescribed services is
// (undescribedKey). How many may wait for the node is bounded where they would ask it (askNode).
func (r *GRPCDescriptorResolver) claimServiceResolution(service string) (resolution *descriptorResolution, claimed bool) {
	key := undescribedKey(service)
	r.resolveMu.Lock()
	defer r.resolveMu.Unlock()

	if existing, ok := r.inflight[key]; ok {
		return existing, false
	}

	resolution = &descriptorResolution{done: make(chan struct{})}
	r.inflight[strings.Clone(key)] = resolution
	return resolution, true
}

// publishServiceResolution ends a claimed resolution, waking every waiter.
//
// It must be reached on every path out of a claimed lookup, including failures:
// a claim that is never published is a resolution every future waiter blocks on
// until its own context expires.
func (r *GRPCDescriptorResolver) publishServiceResolution(
	service string,
	resolution *descriptorResolution,
	serviceDescriptor *desc.ServiceDescriptor,
	err error,
) {
	resolution.svc, resolution.err = serviceDescriptor, err
	// What the node's descriptor source says it does not describe is remembered for one
	// reflection-timeout: its own answer that it lacks the service, and its answer that it serves no
	// reflection at all. Its methods may still come from another provider of the chain
	// (fromChain), since it can still serve them. A node that serves no reflection is also held off
	// as a failed lookup, for the router's own lookups (noteLookupOutcome). Whether the node's
	// reflection answered is recorded where it was asked (askNode).
	if definitelyNotDescribed(err) {
		r.rememberNotDescribed(service)
	}

	// Drop the entry BEFORE publishing, so a caller that arrives after a failed
	// lookup starts a fresh one instead of joining a finished one and being handed
	// its stale error. Waiters already holding this resolution still get the real
	// answer. The cost is a short window in which a second lookup can start while
	// this one is finishing; the cache check in MethodDescriptor makes that a
	// no-op as soon as one of them succeeds.
	key := undescribedKey(service)
	r.resolveMu.Lock()
	if r.inflight[key] == resolution {
		delete(r.inflight, key)
	}
	r.resolveMu.Unlock()

	close(resolution.done)
}

// runServiceResolution performs one claimed service lookup and publishes it.
func (r *GRPCDescriptorResolver) runServiceResolution(service string, resolution *descriptorResolution) {
	started := time.Now()

	serviceDescriptor, err := r.lookupService(service)
	r.noteLookupOutcome(service, err)
	if err == nil {
		// Cache before publishing: a waiter woken by the close below re-checks the
		// cache, and finding it already filled is one less way to race.
		r.cacheServiceMethods(serviceDescriptor)

		utils.FormatDebug("gRPC service descriptor resolved",
			utils.LogAttr("service", service),
			utils.LogAttr("methods", len(serviceDescriptor.GetMethods())),
			utils.LogAttr("duration", time.Since(started)),
			utils.LogAttr("endpoint", metrics.NodeLogName("", r.url)))
	}

	r.publishServiceResolution(service, resolution, serviceDescriptor, err)
}

// lookupService resolves one service descriptor on a budget of its own.
//
// The context is rooted at the connection's lifetime, never at a relay's. A relay's
// deadline is how long the CALLER waits, not how long the lookup may take; bounding
// the lookup by it meant a node whose reflection is slower than one relay could
// never finish one, and so could never cache one. Rooting it at the connection's
// lifetime keeps Close prompt all the same — the cancellation in Close aborts this
// and releases the borrowed client below before the drain waits on it.
//
// The budget itself is grpc-config's reflection-timeout (default 5s, validated to
// 100ms..30s). That knob was defined and validated but never applied to anything;
// this is the call it was written for.
//
// The bounds are checked here, before the context is derived, because not every
// owner checks them first: the unary connection refuses an out-of-bounds value in
// initialize, but the subscription stream pool has no such step. Without the check
// a unitless "reflection-timeout: 5" (5ns) times out every reflection lookup on the
// stream path, where the unary path refuses the value and names the config.
//
// A descriptor set answers first, with no node asked ("file" mode, and "hybrid" mode's own half).
// Only a name it does not hold is asked of the node's reflection, under askNode's bounds.
func (r *GRPCDescriptorResolver) lookupService(service string) (*desc.ServiceDescriptor, error) {
	if err := r.grpcConfig.ValidateReflectionTimeout(); err != nil {
		return nil, err
	}
	if descriptor, answered, err := r.fromDescriptorSet(service); answered {
		if err != nil {
			return nil, err
		}
		return asServiceDescriptor(descriptor, service)
	}

	// A service the node's list names is asked for at once; any other name waits until no other such
	// lookup is asking the node (askNode).
	var serviceDescriptor *desc.ServiceDescriptor
	err := r.askNode(service, func(ctx context.Context, node grpcurl.DescriptorSource) error {
		// Where the node's reflection is its whole descriptor source (listDecides), the node's own
		// service list says whether it describes the service. The list is read on this same
		// reflection stream, so a cold lookup still opens one stream, and reused for one
		// reflection-timeout. The first lookup of a service the list leaves out after each read still
		// asks the node for it (claimUnlistedLookup), so a service the node describes but leaves out
		// of its list is found; any other such lookup before the next read is answered without
		// asking the node.
		if r.listDecides() && !r.nodeListed(service) {
			listed, known := r.nodeListsService(ctx, node, service)
			if r.reflectionHeldOff() {
				return errNoReflectionRemembered
			}
			if known && !listed && !r.claimUnlistedLookup() {
				return fmt.Errorf("%w: service %s is not in the node's service list", errNotDescribed, service)
			}
		}
		var err error
		serviceDescriptor, err = resolveServiceFrom(node, service)
		return err
	})
	if err != nil {
		// The service is the caller's name, cut as the record keeps it: the error is held off with
		// the service (noteLookupOutcome), and a long name must not be held whole in it. The node's
		// answer that it does not describe a name, and a lookup not made, are logged at debug: they are
		// what a name the node lacks gets, and the request's own record says so. Any other failure is a
		// warning.
		attributes := []utils.Attribute{
			utils.LogAttr("service", utils.FormatLongString(service, undescribedNameLimit)),
			utils.LogAttr("descriptor-source", r.grpcConfig.GetDescriptorSource()),
			utils.LogAttr("reflection-timeout", r.grpcConfig.GetReflectionTimeout()),
		}
		// The line names the node by its url's fingerprint; the error, which a relay's sender names
		// the node in by provider, is the one the line would return for err as given.
		logLine := utils.FormatWarning
		if definitelyNotDescribed(err) || errors.Is(err, errLookupNotMade) {
			logLine = debugError
		}
		logLine("failed to find service descriptor", metrics.NodeError(err, "", r.url),
			append(attributes[:len(attributes):len(attributes)], utils.LogAttr("endpoint", metrics.NodeLogName("", r.url)))...)
		return nil, utils.FormatErrorSilent("failed to find service descriptor", err, attributes...)
	}
	return serviceDescriptor, nil
}

// asServiceDescriptor is descriptor as the service it was asked for, or the answer that the source
// does not describe a service of that name.
func asServiceDescriptor(descriptor desc.Descriptor, service string) (*desc.ServiceDescriptor, error) {
	serviceDescriptor, ok := descriptor.(*desc.ServiceDescriptor)
	if !ok {
		return nil, fmt.Errorf("%w: %s is not a service", errNotDescribed, service)
	}
	return serviceDescriptor, nil
}

// fromDescriptorSet looks name up in the url's descriptor set, with no node asked. answered is false
// where the node's reflection is to be asked: in "reflection" mode, and in "hybrid" mode when the set
// cannot be read or does not hold the name, as the hybrid source falls back. In "file" mode the set's
// answer is the whole answer.
func (r *GRPCDescriptorResolver) fromDescriptorSet(name string) (descriptor desc.Descriptor, answered bool, err error) {
	switch r.grpcConfig.GetDescriptorSource() {
	case common.GrpcDescriptorSourceFile:
		source, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(r.grpcConfig, nil)
		if err != nil {
			return nil, true, err
		}
		descriptor, err := source.FindSymbol(name)
		return descriptor, true, err
	case common.GrpcDescriptorSourceHybrid:
		if r.grpcConfig.DescriptorSetPath == "" {
			return nil, false, nil
		}
		// A set that cannot be read, or that does not hold the name, leaves the name to the node's
		// reflection, as the hybrid source falls back.
		if source, err := rpcInterfaceMessages.LoadProtoset(r.grpcConfig.DescriptorSetPath); err == nil {
			if descriptor, err := source.FindSymbol(name); err == nil {
				return descriptor, true, nil
			}
		}
		return nil, false, nil
	default:
		return nil, false, nil
	}
}

// askNode runs ask, a lookup of name, on one reflection session of the node, on a reflection-timeout of
// its own rooted at the owner's lifetime, and records what the node's reflection answered. Two bounds
// hold:
//
//   - For one reflection-timeout after the node's reflection answered that it serves none, the node is
//     not asked: the lookup gets errNoReflectionRemembered (reflectionHeldOff).
//   - Unless the node's service list names it, the lookup first waits, for at most one
//     reflection-timeout, until no other such lookup is asking the node (takePlace). One that waits
//     longer is not made (errLookupNotMade). So the node carries one such lookup at a time per
//     resolver, however many names are asked, and a node whose reflection never answers in time one
//     such stream. A lookup that learns, once it has its place, that the node answered meanwhile that
//     it serves no reflection does not ask it either.
//
// At most undescribedLimit lookups wait for the place or hold it (queued); past that, a lookup is not
// made, at once. A lookup the resolver answers without the node never reaches here, so it never
// counts.
//
// A service the node lists is not bounded this way: its lookups are bounded by the list. So that the
// list can say so wherever it does not decide (a "hybrid" url with a descriptor set), a lookup that has
// its place reads it, on a session of its own, when no read was made within the last
// reflection-timeout, so a service the node lists later is named within about one reflection-timeout;
// it is never used to refuse there. A lookup waiting for its turn is let through as soon as a list
// read names it.
func (r *GRPCDescriptorResolver) askNode(name string, ask func(ctx context.Context, node grpcurl.DescriptorSource) error) error {
	if r.reflectionHeldOff() {
		return errNoReflectionRemembered
	}
	if !r.nodeListed(name) {
		if !r.enterQueue() {
			return errLookupNotMade
		}
		defer r.queued.Add(-1)
		release, err := r.takePlace(name)
		if err != nil {
			return err
		}
		defer release()
		if r.reflectionHeldOff() {
			return errNoReflectionRemembered
		}
	}

	ctx, cancel := context.WithTimeout(r.lifetime, r.grpcConfig.GetReflectionTimeout())
	defer cancel()

	// Borrow a client of our own rather than reusing the one the triggering relay
	// holds: that relay hands its client back the moment it gives up on us, and a
	// handed-back client can be closed outright (ReturnRpc closes it when the pool
	// is over-full or being torn down). Borrowing keeps the owner's accounting
	// true for exactly as long as we use it. It comes after the wait for a place, so
	// a waiting lookup holds none of the pool's clients.
	conn, release, err := r.borrow(ctx)
	if err != nil {
		if errors.Is(err, ErrGRPCConnectionClosed) {
			return err
		}
		// The log line names the node; the error does not, since a relay's error can reach
		// its caller. A warning: the router's pool had no client for the lookup, which the lookup's
		// own bounds keep to one a time for names the node does not list.
		utils.FormatWarning("gRPC get connection failed for descriptor lookup", metrics.NodeError(err, "", r.url),
			utils.LogAttr("name", utils.FormatLongString(name, undescribedNameLimit)),
			utils.LogAttr("endpoint", metrics.NodeLogName("", r.url)))
		return fmt.Errorf("%w for descriptor lookup: %w", errDescriptorBorrowFailed, err)
	}
	defer release()

	if !r.listDecides() && r.listLapsed() {
		answered := r.readListToVouch(conn, name)
		if r.reflectionHeldOff() {
			return errNoReflectionRemembered
		}
		if answered {
			// The node answered the list read, on a reflection-timeout of its own, so the lookup keeps
			// its whole one. After a read the node did not answer, the lookup has what is left of its
			// own: a node that did not answer in time is not asked again at once.
			var cancelLookup context.CancelFunc
			ctx, cancelLookup = context.WithTimeout(r.lifetime, r.grpcConfig.GetReflectionTimeout())
			defer cancelLookup()
		}
	}

	// The client runs on a recorder of its streams' trailers, where a node that limits lookups names
	// its wait.
	trailers := &reflectionTrailers{ClientConnInterface: conn}
	cl := grpcreflect.NewClientAuto(ctx, trailers)
	defer cl.Reset()
	// The lookup is the router's own request to the node only when it tried to open a stream on
	// it (MAG-4563): one the node's remembered service list answered, or a protoset answered, sent
	// the node nothing.
	defer r.observeLookup(trailers)

	// ask reads the node's reflection through a source that notes the error of each request it sends
	// the node on the lookup's session (reflectionTrailers.note), for the lookup observer. A name the
	// descriptor set answers never reaches here, so in "hybrid" mode too every request this source
	// sends is one the set could not answer, and the node's refusal to serve reflection is noted
	// like any other error, as the configured source notes it (sourceFor).
	err = ask(ctx, notingNodeSource{DescriptorSource: rpcInterfaceMessages.DescriptorSourceFromServer(cl), session: trailers})
	switch {
	case NodeSaysNotDescribed(err) && !errors.Is(err, errNotDescribed):
		// The node's reflection answered that it does not describe the name. errNotDescribed is the
		// resolver's own reading (the node's list), which says nothing new.
		r.noteReflectionServed(true)
	case servesNoReflection(err) && trailers.metPassingFailure():
		// The Unimplemented followed a passing failure in this session (saysNoReflection): the lookup
		// fails as that passing failure did, and its text is kept for the log alone.
		err = fmt.Errorf("%w (then: %v)", errReflectionFailedFirst, err)
	case servesNoReflection(err):
		r.noteNodeServesNoReflection()
	}
	if err != nil {
		return rateLimitedLookup(err, trailers.last())
	}
	return nil
}

// takePlace waits, for at most one reflection-timeout, until no other lookup of a name the node's list
// does not hold is asking the node's reflection, and holds that place until release. A read of the
// node's list that names name while it waits lets it through without the place (release is then a
// no-op). errLookupNotMade when the wait runs out, or when the owner's lifetime ends first.
func (r *GRPCDescriptorResolver) takePlace(name string) (release func(), err error) {
	wait := time.NewTimer(r.grpcConfig.GetReflectionTimeout())
	defer wait.Stop()
	for {
		listRead := r.listReadSignal()
		// A read that named name after askNode looked, and before this wait took the signal, closed the
		// signal before it: it lets name through here, or the wait would run until the next read.
		if r.nodeListed(name) {
			return func() {}, nil
		}
		select {
		case r.place <- struct{}{}:
			return func() { <-r.place }, nil
		case <-listRead:
			if r.nodeListed(name) {
				return func() {}, nil
			}
		case <-wait.C:
			return nil, errLookupNotMade
		case <-r.lifetime.Done():
			return nil, errLookupNotMade
		}
	}
}

// enterQueue counts a lookup among those waiting for the place or holding it, unless undescribedLimit
// already are.
func (r *GRPCDescriptorResolver) enterQueue() bool {
	for {
		queued := r.queued.Load()
		if queued >= undescribedLimit {
			return false
		}
		if r.queued.CompareAndSwap(queued, queued+1) {
			return true
		}
	}
}

// listReadSignal returns the channel the next successful read of the node's list closes.
func (r *GRPCDescriptorResolver) listReadSignal() <-chan struct{} {
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	if r.listRead == nil {
		r.listRead = make(chan struct{})
	}
	return r.listRead
}

// listLapsed reports whether no read of the node's list, successful or failed, was made within the
// last reflection-timeout: the list held, if any, is older than that, and is read again (askNode), as
// it is where the list decides (nodeListsService).
func (r *GRPCDescriptorResolver) listLapsed() bool {
	memory := r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	return r.listedAt.IsZero() || time.Since(r.listedAt) >= memory
}

// readListToVouch reads the node's service list on conn, on a session and a reflection-timeout of its
// own, so the list can name services wherever it does not decide (askNode). Its answer is recorded as
// any read's is (nodeListsService). It reports whether the node answered with its list.
//
// The read is a request of the router's own to the node, so the lookup observer is told how it ended
// (observeLookup). It runs only for a name the descriptor set could not answer, so the node's refusal
// to serve reflection is noted like any other error: the name's lookup fails on it.
func (r *GRPCDescriptorResolver) readListToVouch(conn grpc.ClientConnInterface, name string) (answered bool) {
	ctx, cancel := context.WithTimeout(r.lifetime, r.grpcConfig.GetReflectionTimeout())
	defer cancel()
	session := &reflectionTrailers{ClientConnInterface: conn}
	cl := grpcreflect.NewClientAuto(ctx, session)
	defer cl.Reset()
	defer r.observeLookup(session)
	_, answered = r.nodeListsService(ctx, notingNodeSource{DescriptorSource: rpcInterfaceMessages.DescriptorSourceFromServer(cl), session: session}, name)
	return answered
}

// nodeListed reports whether the node's service list, at its last successful read, held service: a
// name the node itself named, whose lookups are bounded by the list and need no place (askNode).
func (r *GRPCDescriptorResolver) nodeListed(service string) bool {
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	_, listed := r.listed[service]
	return listed
}

// reflectionHeldOff reports whether the node's reflection answered, within the last
// reflection-timeout, that it serves none.
func (r *GRPCDescriptorResolver) reflectionHeldOff() bool {
	memory := r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	return !r.noReflectionAt.IsZero() && time.Since(r.noReflectionAt) < memory
}

// noteNodeServesNoReflection records the node's reflection answering that it serves none.
func (r *GRPCDescriptorResolver) noteNodeServesNoReflection() {
	now := time.Now()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	if r.noReflectionSince.IsZero() {
		r.noReflectionSince = now
	}
	r.noReflectionAt = now
}

// lookupSymbol finds the file declaring name, for a name the router's reflection snapshot does not hold
// (the router's own reflection answers, and its gRPC listener's reading of requests) and for a type a
// request's JSON names (resolverSource). It keeps the resolver's rules: the url's descriptor set, the
// files the resolver holds and its memory of what the node does not describe answer first, a running
// lookup of the name is shared by everyone who asks for it meanwhile, and the node's reflection is
// asked under askNode's bounds. The lookup runs on its own
// budget and keeps running for the others when a caller's ctx ends; the caller waits only as long as
// its ctx allows.
func (r *GRPCDescriptorResolver) lookupSymbol(ctx context.Context, name string) (protoreflect.FileDescriptor, error) {
	key := undescribedKey(name)
	r.resolveMu.Lock()
	resolution, running := r.symbols[key]
	if !running {
		resolution = &symbolResolution{done: make(chan struct{})}
		key = strings.Clone(key)
		r.symbols[key] = resolution
	}
	r.resolveMu.Unlock()
	if !running {
		go r.runSymbolLookup(key, strings.Clone(name), resolution)
	}

	select {
	case <-resolution.done:
	case <-ctx.Done():
		// As in MethodDescriptor: both can be ready at once, and select picks at random.
		select {
		case <-resolution.done:
		default:
			return nil, ctx.Err()
		}
	}
	return resolution.file, resolution.err
}

// runSymbolLookup performs one shared symbol lookup and publishes it, dropping it from symbols first
// so a caller that arrives after it starts a fresh one.
func (r *GRPCDescriptorResolver) runSymbolLookup(key, name string, resolution *symbolResolution) {
	file, err := r.findSymbol(name)
	resolution.file, resolution.err = file, err
	r.resolveMu.Lock()
	if r.symbols[key] == resolution {
		delete(r.symbols, key)
	}
	r.resolveMu.Unlock()
	close(resolution.done)
}

// findSymbol is one lookup of name: the descriptor set first, then the node's reflection (askNode).
// The node's service list names services only, so a message or an enum is never vouched for.
func (r *GRPCDescriptorResolver) findSymbol(name string) (protoreflect.FileDescriptor, error) {
	if err := r.grpcConfig.ValidateReflectionTimeout(); err != nil {
		return nil, err
	}
	if descriptor, answered, err := r.fromDescriptorSet(name); answered {
		if err != nil {
			return nil, err
		}
		return descriptor.GetFile().UnwrapFile(), nil
	}
	if descriptor, held := r.fromHeld(name); held {
		return descriptor.GetFile().UnwrapFile(), nil
	}
	if r.symbolRememberedNotDescribed(name) {
		return nil, errSymbolNotDescribedRemembered
	}
	var file protoreflect.FileDescriptor
	err := r.askNode(name, func(_ context.Context, node grpcurl.DescriptorSource) error {
		descriptor, err := node.FindSymbol(name)
		if err != nil {
			return err
		}
		r.hold(descriptor.GetFile())
		file = descriptor.GetFile().UnwrapFile()
		return nil
	})
	// Only the node's answer about the symbol itself is remembered: not an import of its file the node
	// could not give, which is the node's reflection being incomplete (nodeDoesNotDescribe). So the
	// remembered answer is read as the node's own was.
	if nodeDoesNotDescribe(err, name) {
		r.rememberSymbolNotDescribed(name)
	}
	return file, err
}

// errSymbolNotDescribedRemembered answers a symbol the node said, within the last reflection-timeout,
// that it does not describe. It reads as that answer did (nodeDoesNotDescribe): not described, with
// the NotFound status, and, for a reflection snapshot, as the node finding nothing
// (dyncodec.ErrUpstreamSaidNotDescribed), not as a failed lookup.
var errSymbolNotDescribedRemembered error = func() error {
	answer := fmt.Errorf("%w: %w", errNotDescribed,
		status.Error(codes.NotFound, "the node answered within the last reflection-timeout that it does not describe the symbol"))
	return &markedError{text: answer.Error(), marker: dyncodec.ErrUpstreamSaidNotDescribed, wrapped: answer}
}()

// symbolRememberedNotDescribed reports whether the node said, within the last reflection-timeout, that
// it does not describe name.
func (r *GRPCDescriptorResolver) symbolRememberedNotDescribed(name string) bool {
	key, now, memory := undescribedKey(name), time.Now(), r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.pruneLocked(now, memory)
	at, found := r.undescribedSymbols[key]
	return found && now.Sub(at) < memory
}

// rememberSymbolNotDescribed records that the node does not describe name, bounded as
// rememberNotDescribed bounds the record of services.
func (r *GRPCDescriptorResolver) rememberSymbolNotDescribed(name string) {
	key, now, memory := undescribedKey(name), time.Now(), r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.pruneLocked(now, memory)
	if _, found := r.undescribedSymbols[key]; !found && len(r.undescribedSymbols) >= undescribedLimit {
		r.undescribedSymbols = make(map[string]time.Time)
	}
	r.undescribedSymbols[strings.Clone(key)] = now
}

// heldMethod returns the method a held file's service describes, or nil. A service the url's descriptor
// set answers for is left to the set (lookupService): a held file can be the node's own build of the
// service's file, held for another lookup, and in "hybrid" mode the set answers first.
func (r *GRPCDescriptorResolver) heldMethod(service, method string) *desc.MethodDescriptor {
	if _, answered, _ := r.fromDescriptorSet(service); answered {
		return nil
	}
	descriptor, held := r.fromHeld(service)
	if !held {
		return nil
	}
	serviceDescriptor, ok := descriptor.(*desc.ServiceDescriptor)
	if !ok {
		return nil
	}
	return serviceDescriptor.FindMethodByName(method)
}

// fromHeld answers name from what the resolver already holds, with no node asked: the files of the
// node's own answers (held), and the well-known types under google/protobuf/, which the router links
// and which every node's build matches (oneBuild reads them as one build). It answers only a name a
// file describes: a name none describes is not answered, and is asked of the node.
func (r *GRPCDescriptorResolver) fromHeld(name string) (desc.Descriptor, bool) {
	r.heldMu.RLock()
	for _, file := range r.held {
		if descriptor := file.FindSymbol(name); descriptor != nil {
			r.heldMu.RUnlock()
			return descriptor, true
		}
	}
	r.heldMu.RUnlock()

	known, err := protoregistry.GlobalFiles.FindDescriptorByName(protoreflect.FullName(name))
	if err != nil || !strings.HasPrefix(known.ParentFile().Path(), "google/protobuf/") {
		return nil, false
	}
	file, err := desc.WrapFile(known.ParentFile())
	if err != nil {
		return nil, false
	}
	descriptor := file.FindSymbol(name)
	return descriptor, descriptor != nil
}

// hold adds file and its imports to what the resolver holds (fromHeld). The node's answer is its
// newest, so a file it gives replaces the one held at that path, and with it that file's extensions.
// The files are the node's own, so how many there are is bounded by what the node describes.
func (r *GRPCDescriptorResolver) hold(file *desc.FileDescriptor) {
	r.heldMu.Lock()
	defer r.heldMu.Unlock()
	seen := map[string]bool{}
	pending := []*desc.FileDescriptor{file}
	for len(pending) > 0 {
		next := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		path := next.GetName()
		if seen[path] {
			continue
		}
		seen[path] = true
		pending = append(pending, next.GetDependencies()...)
		previous, found := r.held[path]
		if found && previous == next {
			continue
		}
		if found {
			for _, extension := range declaredExtensions(previous) {
				delete(r.heldExtensions[extension.GetOwner().GetFullyQualifiedName()], path)
			}
		}
		r.held[path] = next
		for _, extension := range declaredExtensions(next) {
			extendee := extension.GetOwner().GetFullyQualifiedName()
			if r.heldExtensions[extendee] == nil {
				r.heldExtensions[extendee] = map[string][]*desc.FieldDescriptor{}
			}
			r.heldExtensions[extendee][path] = append(r.heldExtensions[extendee][path], extension)
		}
	}
}

// declaredExtensions returns every extension file declares, at its top level and inside its messages.
func declaredExtensions(file *desc.FileDescriptor) []*desc.FieldDescriptor {
	extensions := append([]*desc.FieldDescriptor(nil), file.GetExtensions()...)
	pending := append([]*desc.MessageDescriptor(nil), file.GetMessageTypes()...)
	for len(pending) > 0 {
		message := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		extensions = append(extensions, message.GetNestedExtensions()...)
		pending = append(pending, message.GetNestedMessageTypes()...)
	}
	return extensions
}

// heldExtensionsOf returns the extensions of typeName the held files declare.
func (r *GRPCDescriptorResolver) heldExtensionsOf(typeName string) []*desc.FieldDescriptor {
	r.heldMu.RLock()
	defer r.heldMu.RUnlock()
	var extensions []*desc.FieldDescriptor
	for _, declared := range r.heldExtensions[typeName] {
		extensions = append(extensions, declared...)
	}
	return extensions
}

// setExtensionsOf returns the extensions of typeName a "hybrid" url's descriptor set declares, as the
// hybrid source gave them with the node's: the set answers a type first, so its extensions of the type
// are read with it. None in other modes, or when the set cannot be read.
func (r *GRPCDescriptorResolver) setExtensionsOf(typeName string) []*desc.FieldDescriptor {
	if r.grpcConfig.GetDescriptorSource() != common.GrpcDescriptorSourceHybrid || r.grpcConfig.DescriptorSetPath == "" {
		return nil
	}
	source, err := rpcInterfaceMessages.LoadProtoset(r.grpcConfig.DescriptorSetPath)
	if err != nil {
		return nil
	}
	extensions, err := source.AllExtensionsForType(typeName)
	if err != nil {
		return nil
	}
	return extensions
}

// readNodeExtensions asks the node which extensions of typeName it declares, and holds the files that
// declare them (hold), so heldExtensionsOf reads them: an extension a node file other than the type's
// own declares is read with the type, as when a conversion read the node's reflection directly. Only a
// message with an extension range can have extensions, so a type without one, every proto3 message
// among them, asks the node nothing. The read keeps the resolver's rules: one running read per type is
// shared by everyone who asks meanwhile, it goes through askNode's bounds, and the node's answer is
// remembered for one reflection-timeout, a type the node does not describe included. ctx bounds the
// wait, not the read, which keeps running for the others.
func (r *GRPCDescriptorResolver) readNodeExtensions(ctx context.Context, typeName string) {
	if !r.mayHaveExtensions(typeName) {
		return
	}
	key := undescribedKey(typeName)
	if r.extensionsReadLately(key) {
		return
	}
	r.resolveMu.Lock()
	read, running := r.extensionReads[key]
	if !running {
		read = &symbolResolution{done: make(chan struct{})}
		key = strings.Clone(key)
		r.extensionReads[key] = read
	}
	r.resolveMu.Unlock()
	if !running {
		go r.runExtensionRead(key, strings.Clone(typeName), read)
	}
	select {
	case <-read.done:
	case <-ctx.Done():
	}
}

// mayHaveExtensions reports whether typeName, as the descriptor set or a held file describes it, is a
// message with an extension range: only such a message can have extensions.
func (r *GRPCDescriptorResolver) mayHaveExtensions(typeName string) bool {
	descriptor, answered, err := r.fromDescriptorSet(typeName)
	if !answered || err != nil {
		var held bool
		if descriptor, held = r.fromHeld(typeName); !held {
			return false
		}
	}
	message, isMessage := descriptor.(*desc.MessageDescriptor)
	return isMessage && len(message.GetExtensionRanges()) > 0
}

// runExtensionRead performs one shared read of the extensions the node declares of typeName, and
// publishes it, dropping it from extensionReads first so a caller that arrives after it starts a fresh
// one.
func (r *GRPCDescriptorResolver) runExtensionRead(key, typeName string, read *symbolResolution) {
	if read.err = r.grpcConfig.ValidateReflectionTimeout(); read.err == nil {
		read.err = r.askNode(typeName, func(_ context.Context, node grpcurl.DescriptorSource) error {
			extensions, err := node.AllExtensionsForType(typeName)
			if err != nil {
				return err
			}
			for _, extension := range extensions {
				r.hold(extension.GetFile())
			}
			return nil
		})
		if read.err == nil || nodeDoesNotDescribe(read.err, typeName) {
			r.noteExtensionsRead(key)
		}
	}
	r.resolveMu.Lock()
	if r.extensionReads[key] == read {
		delete(r.extensionReads, key)
	}
	r.resolveMu.Unlock()
	close(read.done)
}

// extensionsReadLately reports whether the node answered, within the last reflection-timeout, which
// extensions it declares of the type key names.
func (r *GRPCDescriptorResolver) extensionsReadLately(key string) bool {
	now, memory := time.Now(), r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.pruneLocked(now, memory)
	at, found := r.extensionsRead[key]
	return found && now.Sub(at) < memory
}

// noteExtensionsRead records the node's answer about the extensions of the type key names, bounded as
// rememberNotDescribed bounds the record of services.
func (r *GRPCDescriptorResolver) noteExtensionsRead(key string) {
	now, memory := time.Now(), r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.pruneLocked(now, memory)
	if _, found := r.extensionsRead[key]; !found && len(r.extensionsRead) >= undescribedLimit {
		r.extensionsRead = make(map[string]time.Time)
	}
	r.extensionsRead[key] = now
}

// debugError logs description and err at debug and returns the error FormatError would, without its
// error line: for an answer a caller's request can produce, which the request's own record covers.
func debugError(description string, err error, attributes ...utils.Attribute) error {
	utils.FormatDebug(description, append(attributes, utils.LogAttr("error", err.Error()))...)
	return utils.FormatErrorSilent(description, err, attributes...)
}

// cacheServiceMethods stores every method of a resolved service under
// service.method, so one lookup serves every method of the service, and, where the resolver
// shares (SetChainDescriptors), adds the service to the chain's store for the chain's other
// providers (MAG-5134).
func (r *GRPCDescriptorResolver) cacheServiceMethods(serviceDescriptor *desc.ServiceDescriptor) {
	service := serviceDescriptor.GetFullyQualifiedName()
	for _, method := range serviceDescriptor.GetMethods() {
		r.cache.Store(service+"."+method.GetName(), method)
	}
	r.hold(serviceDescriptor.GetFile())
	if r.share.Load() {
		r.shareMu.Lock()
		if r.lifetime.Err() == nil {
			r.chain.Load().AddService(r, serviceDescriptor)
		}
		r.shareMu.Unlock()
	}

	// After the methods, so a reader that sees the service as read finds every method it has.
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.described[service] = time.Now()
	delete(r.undescribed, undescribedKey(service))
}

// reflectionTrailers is the client connection a reflection session runs on. It keeps the trailer
// of the last stream it tried to open, where a node that limits reflection names its wait
// (grpc-retry-pushback-ms, or retry-after from a fronting proxy), and so whether the session tried
// to open a stream at all (attempted). It also keeps the first error a request of the session
// returned (note, failed): how the session counts on rpc_endpoint_internal_operations_total
// (MAG-4563). And it keeps whether a stream of the session failed for a passing reason
// (metPassingFailure), which the node's answer that it serves no reflection must not follow
// (saysNoReflection).
type reflectionTrailers struct {
	grpc.ClientConnInterface

	mu      sync.Mutex
	trailer *metadata.MD
	failure error
	// passing is set once a stream of the session failed with a status other than Unimplemented or
	// NotFound: the node unavailable, the stream cut, a deadline.
	passing bool
}

func (t *reflectionTrailers) NewStream(ctx context.Context, streamDesc *grpc.StreamDesc, method string, opts ...grpc.CallOption) (grpc.ClientStream, error) {
	trailer := new(metadata.MD)
	t.mu.Lock()
	t.trailer = trailer
	t.mu.Unlock()
	stream, err := t.ClientConnInterface.NewStream(ctx, streamDesc, method, append(opts, grpc.Trailer(trailer))...)
	if err != nil {
		t.noteStreamFailure(err)
		return nil, err
	}
	return sessionStream{ClientStream: stream, session: t}, nil
}

// sessionStream is a stream of a reflection session that tells the session how it failed
// (noteStreamFailure). grpcreflect's client sends a request again on a new stream after a stream
// fails, on the v1alpha service when the v1 stream failed Unimplemented or Unavailable, so the
// error a lookup returns can be a later stream's: a v1-only node that was briefly unavailable then
// answers the v1alpha request Unimplemented.
type sessionStream struct {
	grpc.ClientStream
	session *reflectionTrailers
}

func (s sessionStream) SendMsg(m any) error {
	err := s.ClientStream.SendMsg(m)
	if err != nil && err != io.EOF {
		s.session.noteStreamFailure(err)
	}
	return err
}

func (s sessionStream) RecvMsg(m any) error {
	err := s.ClientStream.RecvMsg(m)
	if err != nil && err != io.EOF {
		s.session.noteStreamFailure(err)
	}
	return err
}

// noteStreamFailure records how a stream of the session failed. Unimplemented (the node serves no
// such reflection service) and NotFound are answers about reflection; any other failure is passing
// (metPassingFailure).
func (t *reflectionTrailers) noteStreamFailure(err error) {
	switch status.Code(err) {
	case codes.Unimplemented, codes.NotFound:
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	t.passing = true
}

// metPassingFailure reports whether a stream of the session failed for a passing reason
// (noteStreamFailure).
func (t *reflectionTrailers) metPassingFailure() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.passing
}

// saysNoReflection reports whether err, an error a request of the session returned, is the node
// answering that it serves no reflection (servesNoReflection), with no stream of the session having
// failed for a passing reason before it. After a passing failure, an Unimplemented can be the
// v1alpha service a v1-only node does not serve (sessionStream), which says nothing about the
// reflection the node does serve, so the resolver does not remember it.
func (t *reflectionTrailers) saysNoReflection(err error) bool {
	return servesNoReflection(err) && !t.metPassingFailure()
}

// sessionSaysNoReflection is saysNoReflection for err, an error node returned, when node runs on a
// reflection session (notingNodeSource); for any other source, servesNoReflection.
func sessionSaysNoReflection(node grpcurl.DescriptorSource, err error) bool {
	if noting, ok := node.(notingNodeSource); ok && noting.session != nil {
		return noting.session.saysNoReflection(err)
	}
	return servesNoReflection(err)
}

// attempted reports whether the session tried to open a stream on the node. One that tried none
// sent the node nothing. One that tried is counted even when the stream never opened and the node
// saw nothing (the node unreachable, its listener closed). It reads whether a trailer was set up,
// never the trailer itself, which grpc fills from a goroutine of its own as the stream ends.
func (t *reflectionTrailers) attempted() bool {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.trailer != nil
}

// sourceFor is the descriptor source grpcConfig builds over the node's reflection on cl, and node,
// the node's reflection alone, on which a session reads the node's service list. Each notes the
// error of every request it sends the node (note), whatever the error, the node's NotFound for a
// name included: one rule for every operation, failed is a request that returned an error.
//
// The one exception is a url whose source has a protoset in front of the node (hybrid). A node that
// serves no reflection there is a supported configuration, so node leaves its refusal
// (servesNoReflection) unnoted, and the configured source notes a request only when the protoset
// could not answer it either (notingConfiguredSource). Where the node is the whole source, its
// refusal is noted like any other error.
func (t *reflectionTrailers) sourceFor(grpcConfig *common.GrpcConfig, cl *grpcreflect.Client) (source, node grpcurl.DescriptorSource, err error) {
	behind := notingNodeSource{DescriptorSource: rpcInterfaceMessages.DescriptorSourceFromServer(cl), session: t, behindProtoset: true}
	configured, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(grpcConfig, behind)
	if err != nil {
		return nil, nil, err
	}
	if configured == grpcurl.DescriptorSource(behind) {
		whole := notingNodeSource{DescriptorSource: behind.DescriptorSource, session: t}
		return whole, whole, nil
	}
	return notingConfiguredSource{DescriptorSource: configured, session: t}, behind, nil
}

// note keeps err, the error a request of the session returned, or the error that ended the session
// before its work was done, as the session's failure when it has none yet. A nil err is no failure.
func (t *reflectionTrailers) note(err error) {
	if err == nil {
		return
	}
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.failure == nil {
		t.failure = err
	}
}

// failed returns the first error a request of the session returned, or nil when none returned one.
func (t *reflectionTrailers) failed() error {
	t.mu.Lock()
	defer t.mu.Unlock()
	return t.failure
}

// notingNodeSource is the node's reflection as a descriptor source that notes the error of each
// request it sends the node on its session (reflectionTrailers.note). It sits below the descriptor
// source a url's grpc-config builds, so a hybrid source's protoset answering a request the node
// failed does not hide the node's error. behindProtoset leaves a node's refusal to serve reflection
// to the configured source to note (sourceFor).
type notingNodeSource struct {
	grpcurl.DescriptorSource
	session        *reflectionTrailers
	behindProtoset bool
}

func (s notingNodeSource) note(err error) {
	if s.behindProtoset && err != nil && servesNoReflection(err) {
		return
	}
	s.session.note(err)
}

func (s notingNodeSource) ListServices() ([]string, error) {
	services, err := s.DescriptorSource.ListServices()
	s.note(err)
	return services, err
}

func (s notingNodeSource) FindSymbol(fullyQualifiedName string) (desc.Descriptor, error) {
	descriptor, err := s.DescriptorSource.FindSymbol(fullyQualifiedName)
	s.note(err)
	return descriptor, err
}

func (s notingNodeSource) AllExtensionsForType(typeName string) ([]*desc.FieldDescriptor, error) {
	extensions, err := s.DescriptorSource.AllExtensionsForType(typeName)
	s.note(err)
	return extensions, err
}

// notingConfiguredSource is the descriptor source a url's grpc-config builds with a protoset in
// front of the node (hybrid), noting the error of each request neither half answered: one the
// protoset answered is no failure, though the node behind it serves no reflection, and one the
// protoset left to such a node is.
type notingConfiguredSource struct {
	grpcurl.DescriptorSource
	session *reflectionTrailers
}

func (s notingConfiguredSource) ListServices() ([]string, error) {
	services, err := s.DescriptorSource.ListServices()
	s.session.note(err)
	return services, err
}

func (s notingConfiguredSource) FindSymbol(fullyQualifiedName string) (desc.Descriptor, error) {
	descriptor, err := s.DescriptorSource.FindSymbol(fullyQualifiedName)
	s.session.note(err)
	return descriptor, err
}

func (s notingConfiguredSource) AllExtensionsForType(typeName string) ([]*desc.FieldDescriptor, error) {
	extensions, err := s.DescriptorSource.AllExtensionsForType(typeName)
	s.session.note(err)
	return extensions, err
}

// last returns the trailer of the last stream, filled once that stream has ended.
func (t *reflectionTrailers) last() metadata.MD {
	t.mu.Lock()
	defer t.mu.Unlock()
	if t.trailer == nil {
		return nil
	}
	return *t.trailer
}

// rateLimitedLookup types a lookup the node refused for rate as a rate limit carrying the wait it
// named, read the way a relay's refusal is (common.RateLimitFromGRPC), so the resolver holds the
// service off for that wait. Any other error comes back as it is.
func rateLimitedLookup(err error, trailer metadata.MD) error {
	st, ok := status.FromError(err)
	if !ok {
		return err
	}
	if wait, limited := common.RateLimitFromGRPC(uint32(st.Code()), st.Message(), trailer); limited {
		return common.RateLimited(err, wait)
	}
	return err
}

// memoryFor is how long the resolver remembers what the node does not describe: one
// reflection-timeout, the budget of the lookup that found it out.
func (r *GRPCDescriptorResolver) memoryFor() time.Duration {
	return r.grpcConfig.GetReflectionTimeout()
}

// answerFromMemory answers a method whose cache check missed from what the resolver remembers.
// answered is false when memory has no answer, and the caller asks the node. Otherwise err is the
// node's "not described", or nil with the method's descriptor: a lookup that ended after the
// caller's cache check stored it. cacheServiceMethods stores a service's methods before it marks
// the service read, so once memory has been read the cache is definitive, and a method of a
// service just read is not refused as one the service lacks.
func (r *GRPCDescriptorResolver) answerFromMemory(service, methodName string) (methodDesc *desc.MethodDescriptor, answered bool, err error) {
	notDescribed := r.rememberedNotDescribed(service, methodName)
	if notDescribed == nil {
		return nil, false, nil
	}
	if methodDesc, found, _ := r.cache.Load(service + "." + methodName); found {
		return methodDesc, true, nil
	}
	return nil, true, notDescribed
}

// rememberedNotDescribed answers, from memory, a method the node does not describe: a service it
// said it does not describe, a method missing from a service read within the memory, or a service
// missing from its service list read within the memory, once that read's one lookup of a service
// the list leaves out has been made. nil when memory has no answer, and the caller asks the node.
func (r *GRPCDescriptorResolver) rememberedNotDescribed(service, methodName string) error {
	key, now, memory, listDecides := undescribedKey(service), time.Now(), r.memoryFor(), r.listDecides()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.pruneLocked(now, memory)

	if at, found := r.undescribed[key]; found && now.Sub(at) < memory {
		if !r.noReflectionSince.IsZero() && !at.Before(r.noReflectionSince) {
			return fmt.Errorf("%w: service %s: %w", errNotDescribed, service, grpcurl.ErrReflectionNotSupported)
		}
		return fmt.Errorf("%w: service %s", errNotDescribed, service)
	}
	if at, found := r.described[service]; found && now.Sub(at) < memory {
		return fmt.Errorf("%w: method %s of service %s", errNotDescribed, methodName, service)
	}
	if listDecides && r.listKnown && r.listAsked && now.Sub(r.listedAt) < memory {
		if _, listed := r.listed[service]; !listed {
			return fmt.Errorf("%w: service %s is not in the node's service list", errNotDescribed, service)
		}
	}
	return nil
}

// undescribedLimit bounds how many service names the resolver remembers as undescribed. The record
// starts over once it is full, as the reflection snapshot's record of missed names does: a name it
// dropped is asked of the node again.
const undescribedLimit = 1024

// undescribedNameLimit is the longest service name the resolver keeps as it is, far longer than any
// service's fully-qualified name. A longer name is kept as a digest of it (undescribedKey).
const undescribedNameLimit = 512

// undescribedKey is service's key in the record: the name itself, or, for a name longer than
// undescribedNameLimit, a fixed-size digest of it. So a long name is remembered too, but the record
// never holds more than undescribedNameLimit bytes of one. The digest starts with a NUL byte, which
// no service name has, so it cannot be another name's key.
func undescribedKey(service string) string {
	if len(service) <= undescribedNameLimit {
		return service
	}
	digest := sha256.Sum256([]byte(service))
	return "\x00" + string(digest[:])
}

// rememberNotDescribed records that the node does not describe service. The names come from
// requests, so the record is bounded in size as well as in time (pruneLocked): at most
// undescribedLimit keys of at most undescribedNameLimit bytes each, held as copies, since a name cut
// from a request's method path would keep the whole path alive.
func (r *GRPCDescriptorResolver) rememberNotDescribed(service string) {
	key := undescribedKey(service)
	now, memory := time.Now(), r.memoryFor()
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.pruneLocked(now, memory)
	if _, found := r.undescribed[key]; !found && len(r.undescribed) >= undescribedLimit {
		r.undescribed = make(map[string]time.Time)
	}
	r.undescribed[strings.Clone(key)] = now
}

// noteReflectionServed records whether the node's reflection answered a lookup (served), or answered
// that the node serves no reflection: from the first such answer until reflection answers again, what
// the resolver remembers as undescribed is remembered as the node serving no reflection.
func (r *GRPCDescriptorResolver) noteReflectionServed(served bool) {
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	switch {
	case served:
		r.noReflectionSince, r.noReflectionAt = time.Time{}, time.Time{}
	case r.noReflectionSince.IsZero():
		r.noReflectionSince = time.Now()
	}
}

// pruneLocked drops what has lapsed, at most once per memory span. An entry older than the memory is
// never used, and it is dropped by the first read or write of the memory after a span has passed,
// so the memory holds the names asked for within about two spans, whether or not new names keep
// arriving. How many names a span can hold is bounded by rememberNotDescribed. memoryMu is held.
func (r *GRPCDescriptorResolver) pruneLocked(now time.Time, memory time.Duration) {
	if now.Sub(r.prunedAt) < memory {
		return
	}
	for name, at := range r.undescribed {
		if now.Sub(at) >= memory {
			delete(r.undescribed, name)
		}
	}
	for name, at := range r.described {
		if now.Sub(at) >= memory {
			delete(r.described, name)
		}
	}
	for name, at := range r.undescribedSymbols {
		if now.Sub(at) >= memory {
			delete(r.undescribedSymbols, name)
		}
	}
	for name, at := range r.extensionsRead {
		if now.Sub(at) >= memory {
			delete(r.extensionsRead, name)
		}
	}
	r.prunedAt = now
}

// claimUnlistedLookup claims the one lookup of a service the node's list leaves out that the list
// read held allows, and reports whether this caller has it.
func (r *GRPCDescriptorResolver) claimUnlistedLookup() bool {
	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	if r.listAsked {
		return false
	}
	r.listAsked = true
	return true
}

// listDecides reports whether the node's service list decides which services are looked up: the
// node's config resolves its descriptor source to its reflection alone. That is "reflection" mode,
// and "hybrid" mode with no descriptor set or one that cannot be read, which falls back to
// reflection. With a descriptor set, the set can describe a service the node's reflection leaves
// out of its list, which is what "hybrid" is for, and the list read here is the node's own
// (ListServices on its reflection), never the merged one; "file" mode never asks the node.
func (r *GRPCDescriptorResolver) listDecides() bool {
	r.listDecidesOnce.Do(func() {
		source, err := rpcInterfaceMessages.DescriptorSourceForGrpcConfig(r.grpcConfig, reflectionAlone{})
		r.listDecidesValue = err == nil && source == grpcurl.DescriptorSource(reflectionAlone{})
	})
	return r.listDecidesValue
}

// reflectionAlone stands in for the node's reflection when listDecides asks what the node's config
// resolves to: it resolves to the node's reflection alone exactly when it hands this value back.
type reflectionAlone struct{}

func (reflectionAlone) ListServices() ([]string, error) { return nil, errNotDescribed }

func (reflectionAlone) FindSymbol(string) (desc.Descriptor, error) { return nil, errNotDescribed }

func (reflectionAlone) AllExtensionsForType(string) ([]*desc.FieldDescriptor, error) {
	return nil, errNotDescribed
}

// noteServiceList records the node's service list, read by a lookup or by the warm-up sweep. A
// listed service is no longer remembered as undescribed.
func (r *GRPCDescriptorResolver) noteServiceList(services []string) {
	listed := make(map[string]struct{}, len(services))
	for _, service := range services {
		listed[service] = struct{}{}
	}

	r.memoryMu.Lock()
	defer r.memoryMu.Unlock()
	r.listed, r.listedAt, r.listKnown, r.listAsked = listed, time.Now(), true, false
	r.noReflectionSince, r.noReflectionAt = time.Time{}, time.Time{}
	if r.listRead != nil {
		close(r.listRead)
	}
	r.listRead = make(chan struct{})
	for service := range listed {
		delete(r.undescribed, undescribedKey(service))
	}
}

// nodeListsService reports whether the node's service list holds service, reading the list from
// node (the node's reflection on the lookup's session) when the one held is older than the memory.
// One read runs at a time; a lookup that arrives while it runs waits for it rather than opening its
// own. known is false when the list could not be read, and a failed read is not retried within the
// memory either: the lookup then asks for the symbol itself, as it did before the list was used.
func (r *GRPCDescriptorResolver) nodeListsService(ctx context.Context, node grpcurl.DescriptorSource, service string) (listed, known bool) {
	for {
		memory := r.memoryFor()
		r.memoryMu.Lock()
		if !r.listedAt.IsZero() && time.Since(r.listedAt) < memory {
			_, listed = r.listed[service]
			known = r.listKnown
			r.memoryMu.Unlock()
			return listed, known
		}
		if running := r.listing; running != nil {
			r.memoryMu.Unlock()
			select {
			case <-running:
				continue
			case <-ctx.Done():
				return false, false
			}
		}
		running := make(chan struct{})
		r.listing = running
		r.memoryMu.Unlock()

		services, err := node.ListServices()

		if err == nil {
			r.noteServiceList(services)
		}
		r.memoryMu.Lock()
		if err != nil {
			// The last list read is kept for nodeListed; listKnown says it does not answer now.
			r.listedAt, r.listKnown = time.Now(), false
		}
		r.listing = nil
		r.memoryMu.Unlock()
		close(running)

		if err != nil {
			// The node's answer that it serves no reflection is recorded as the warm-up sweep's is
			// (askNode then asks it nothing more for one reflection-timeout), unless a stream of the
			// session failed for a passing reason first (sessionSaysNoReflection); any other failure
			// leaves the symbol to be looked up.
			if sessionSaysNoReflection(node, err) {
				r.noteNodeServesNoReflection()
			}
			utils.FormatDebug("gRPC service list not read",
				utils.LogAttr("error", metrics.NodeError(err, "", r.url).Error()),
				utils.LogAttr("endpoint", metrics.NodeLogName("", r.url)))
			return false, false
		}
	}
}

// NodeSaysNotDescribed reports whether a lookup's error is the node's descriptor source answering
// that it does not describe the symbol (definitelyNotDescribed), and not a node that serves no
// reflection at all. The first is the node's answer about the symbol; the second says nothing about
// it, and the node may still serve the method (MAG-5134). Verification reads it the same way: a
// node whose reflection answers that it lacks the method a check calls fails the check.
func NodeSaysNotDescribed(err error) bool {
	return definitelyNotDescribed(err) && !servesNoReflection(err)
}

// NodeGivesNoDefinition reports whether err is the router left without a method's definition
// (ErrNoMethodDescriptor) by the node's own answer: its descriptor source does not describe the method
// (NodeSaysNotDescribed), or it serves no reflection at all. The node was reached and did not refuse
// the router. A lookup that failed (a timeout, an unreachable node, a refused key) is neither.
func NodeGivesNoDefinition(err error) bool {
	return errors.Is(err, ErrNoMethodDescriptor) && definitelyNotDescribed(err)
}

// servesNoReflection reports whether err is a node that does not serve reflection: grpcurl's
// ErrReflectionNotSupported, or an Unimplemented status anywhere in the chain.
func servesNoReflection(err error) bool {
	if errors.Is(err, grpcurl.ErrReflectionNotSupported) {
		return true
	}
	pending := []error{err}
	for len(pending) > 0 {
		e := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if withStatus, ok := e.(interface{ GRPCStatus() *status.Status }); ok && withStatus.GRPCStatus().Code() == codes.Unimplemented {
			return true
		}
		switch wrapped := e.(type) {
		case interface{ Unwrap() []error }:
			pending = append(pending, wrapped.Unwrap()...)
		case interface{ Unwrap() error }:
			if next := wrapped.Unwrap(); next != nil {
				pending = append(pending, next)
			}
		}
	}
	return false
}

// definitelyNotDescribed reports whether a lookup's error is the node's descriptor source saying it
// does not describe the symbol: errNotDescribed, reflection's "not found" (a NotFound status, or
// grpcreflect's own not-found error), or a node that does not serve reflection (an Unimplemented
// status: a lookup makes no call but reflection's). A timeout, an unreachable node, a closed
// connection or a borrow that failed is none of these.
func definitelyNotDescribed(err error) bool {
	if err == nil {
		return false
	}
	if errors.Is(err, errNotDescribed) || errors.Is(err, grpcurl.ErrReflectionNotSupported) {
		return true
	}
	pending := []error{err}
	for len(pending) > 0 {
		e := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		if grpcreflect.IsElementNotFoundError(e) {
			return true
		}
		if withStatus, ok := e.(interface{ GRPCStatus() *status.Status }); ok {
			if code := withStatus.GRPCStatus().Code(); code == codes.NotFound || code == codes.Unimplemented {
				return true
			}
		}
		switch wrapped := e.(type) {
		case interface{ Unwrap() []error }:
			pending = append(pending, wrapped.Unwrap()...)
		case interface{ Unwrap() error }:
			if next := wrapped.Unwrap(); next != nil {
				pending = append(pending, next)
			}
		}
	}
	return false
}
