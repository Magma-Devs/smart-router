package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"slices"
	"sync"
	"sync/atomic"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// readFaultHolder holds, for one client request, the endpoint strikes of the read faults its attempts
// got that another provider may answer: a GraphQL read's fault from an errors document (MAG-5417,
// rpcInterfaceMessages.ReadFaultInErrorsDocument), a JSON-RPC or Tendermint RPC error object or a
// REST JSON error body the node wrote as its own error document (readFaultInErrorsDocument; a read
// batch reply that is not the batch's shape but carries the node's error object is one,
// markUnpairedReply), a REST read's 2xx that is not the node's answer, and a REST read's redirect
// the sender did not follow (MAG-5254; heldReadFault, restReadRedirectNotFollowed).
//
// Such a fault counts toward --bench-after only once a different provider has answered the same
// request: then this provider failed a read another one served, which is what the count is for. An
// answer from another url of the same provider settles none of that provider's own faults, as for
// gRPC (routersession.RequestEndpointHealth): a provider is the configured provider name across all
// its urls. A not-found the not-found rule treats as the answer is such an answer too, as the relay
// processor counts it (relaycore.WithNotFoundAnswerHook, MAG-6332), unless the request itself
// carries a not-found row's words (common.RequestCarriesNotFoundWords).
// When no provider answers, the request failed the same way everywhere, and no provider is
// counted for it. A strike held when a different provider's answer arrives is applied then, once;
// a fault that arrives after such an answer (a hedge's slower attempt) is not held and counts at
// once. Once two providers have answered, every later fault counts at once. A strike belongs to the
// endpoint's run of refusals it was observed in (routersession.Endpoint.HeldStrike): one held across
// a reset of the endpoint's health (a relay it served, a probe's re-enable, an operator's reset)
// does nothing when applied. Every other part of a fault is unchanged: the read is still retried on
// another provider, and the provider's score still takes the failure.
//
// One holder lives in the context of one client request (ProcessRelaySend), shared by its attempts,
// retries and hedges. A context without one (the router's own relays, direct callers in tests)
// holds nothing, so every fault there counts at once, as before.
type readFaultHolder struct {
	mu sync.Mutex
	// answeredBy is the first provider that answered the request, "" while none has, and
	// answeredByTwo whether a second, different one has too: a fault of any provider then has a
	// different provider's answer.
	answeredBy    string
	answeredByTwo bool
	held          []heldStrike
	// heldCount is how many faults the request has had held, applied or not, and otherFailures how
	// many of its attempts failed in any other way (noteOtherFailure). Together they open a read's
	// deciding attempt (onlyHeldFaults).
	heldCount     int
	otherFailures int
}

// heldStrike is one held fault: the provider that gave it and the strike that counts it.
type heldStrike struct {
	provider string
	strike   func()
}

// hold keeps strike, the fault provider gave, until a different provider answers the request, and
// reports whether it did. It returns false when a different provider has already answered, when the
// provider is not named, or when there is no holder: the caller then strikes at once.
func (h *readFaultHolder) hold(provider string, strike func()) bool {
	if h == nil || provider == "" {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.answeredByTwo || (h.answeredBy != "" && h.answeredBy != provider) {
		return false
	}
	h.held = append(h.held, heldStrike{provider: provider, strike: strike})
	h.heldCount++
	return true
}

// noteOtherFailure records that one of the request's attempts failed with something this holder
// does not hold: a transport failure, a timeout, a fault counted at once, a node error that is no
// fault. The relay path records it for each such attempt before its result reaches the request's
// results, so a decision that reads those results sees it here too.
func (h *readFaultHolder) noteOtherFailure() {
	if h == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	h.otherFailures++
}

// onlyHeldFaults reports whether the request is unanswered, has had a fault held, and has had no
// failure of another kind: what makes a read's deciding attempt worth making
// (relaycore.DecidingAttemptGate).
func (h *readFaultHolder) onlyHeldFaults() bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return h.answeredBy == "" && h.heldCount > 0 && h.otherFailures == 0
}

// answer records that provider answered the request, with data or with a not-found the not-found
// rule treats as the answer, and applies every strike held so far for a different provider, each
// once. The strikes of provider's own faults stay held: another of its urls answering does not
// settle them. Later faults of other providers then count at once (hold returns false). An answer
// with no provider named settles nothing.
func (h *readFaultHolder) answer(provider string) {
	if h == nil || provider == "" {
		return
	}
	h.mu.Lock()
	if h.answeredByTwo || h.answeredBy == provider {
		h.mu.Unlock()
		return
	}
	if h.answeredBy == "" {
		h.answeredBy = provider
	} else {
		h.answeredByTwo = true
	}
	var settled []func()
	h.held = slices.DeleteFunc(h.held, func(held heldStrike) bool {
		if held.provider == provider {
			return false
		}
		settled = append(settled, held.strike)
		return true
	})
	h.mu.Unlock()
	for _, strike := range settled {
		strike()
	}
}

type readFaultHolderKey struct{}

type attemptHeldKey struct{}

// withAttemptHeldMark gives one attempt's context a mark that holdReadFault sets when the attempt's
// fault is held, so the relay path can tell a held failure from a failure of another kind.
func withAttemptHeldMark(ctx context.Context, held *atomic.Bool) context.Context {
	return context.WithValue(ctx, attemptHeldKey{}, held)
}

// holdReadFault holds strike, the fault provider gave, on the request's readFaultHolder and reports
// whether it did, as readFaultHolder.hold does, and marks the attempt as held (withAttemptHeldMark)
// when it did.
//
// The relay path holds every fault through it. A fault held by calling hold directly leaves its
// attempt unmarked, so the relay path also records it as a failure of another kind
// (noteOtherFailure), and the read never makes its deciding attempt.
func holdReadFault(ctx context.Context, provider string, strike func()) bool {
	if !readFaultHolderOf(ctx).hold(provider, strike) {
		return false
	}
	if held, ok := ctx.Value(attemptHeldKey{}).(*atomic.Bool); ok {
		held.Store(true)
	}
	return true
}

// withReadFaultHolder gives a client request its readFaultHolder.
func withReadFaultHolder(ctx context.Context) context.Context {
	return context.WithValue(ctx, readFaultHolderKey{}, &readFaultHolder{})
}

// readFaultHolderOf is the request's readFaultHolder, nil when it has none.
func readFaultHolderOf(ctx context.Context) *readFaultHolder {
	holder, _ := ctx.Value(readFaultHolderKey{}).(*readFaultHolder)
	return holder
}

// heldReadFault reports whether a node error result is a read fault a readFaultHolder holds: a read's
// fault the node wrote as its own error document (readFaultInErrorsDocument), or a REST read's 2xx
// that is not the node's answer (rpcInterfaceMessages.RestMessage.IsNotTheNodesAnswer, MAG-5254).
// apiInterface is the interface the request came in on. A redirect the REST sender did not follow on
// a read is held on the relay's error path instead (restReadRedirectNotFollowed).
func heldReadFault(apiInterface string, chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	return readFaultInErrorsDocument(apiInterface, chainMessage, result) || restReadNotTheNodesAnswer(chainMessage, result)
}

// restReadRedirectNotFollowed reports whether err ends a REST read's attempt on a redirect the sender
// did not follow (routersession.ErrRedirectNotFollowed, MAG-5254): a read fault the holder holds. A
// write's or a broadcast's redirect is not held: its strike counts at once, as every other write
// failure's does (MAG-6236). A write's copy may also have run (unclearWriteOutcomeFor).
func restReadRedirectNotFollowed(chainMessage chainlib.ChainMessage, err error) bool {
	if chainMessage == nil || !errors.Is(err, routersession.ErrRedirectNotFollowed) {
		return false
	}
	restMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	return ok && restMessage.IsRead()
}

// restReadNotTheNodesAnswer reports whether result is a REST read's 2xx that is not the node's answer.
func restReadNotTheNodesAnswer(chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	if chainMessage == nil || result == nil || result.Reply == nil {
		return false
	}
	restMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	return ok && restMessage.IsNotTheNodesAnswer(result.Reply.GetData(), result.StatusCode)
}

// readFaultInErrorsDocument reports whether result, a reply already filed as the endpoint's fault,
// is a read's fault the node wrote as its own error document, the kind of fault a readFaultHolder
// holds. apiInterface is the interface the request came in on.
//
//   - GraphQL: an errors list the read rows file as a fault (ReadFaultInErrorsDocument; a mutation
//     is a write).
//   - JSON-RPC and Tendermint RPC: a JSON-RPC reply that carries an error object, alone or in a
//     batch (rpcInterfaceMessages.IsJsonrpcErrorReply), as the sender kept it: inside a 2xx or a
//     4xx, or a Tendermint GET's under a 500. A read batch's 2xx that is not the batch's shape is
//     one when it carries the node's error object (geth's array of one -32600, an error element
//     under an id the batch did not send; markUnpairedReply), and a short array of results is not.
//     A JSON-RPC POST's 5xx reaches the error arm instead (readFaultInServerErrorDocument).
//   - REST: a JSON object body the sender kept as the node's reply: under a 2xx or a 4xx, or a 5xx
//     the registry does not read as a gateway's. A REST 502 or 504 fails on its status before this
//     is asked, and counts at once.
//
// Not held, so counted at once as before: a write (a stateful api), any other interface's reply
// (gRPC reconciles an INTERNAL by provider name instead, routersession.RequestEndpointHealth), and
// a body that is not such a document: an HTML page, an empty or text body, a string error, a
// JSON-RPC reply with only results.
func readFaultInErrorsDocument(apiInterface string, chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	if chainMessage == nil || result == nil || result.Reply == nil {
		return false
	}
	if graphQLMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage); ok {
		return graphQLMessage.ReadFaultInErrorsDocument(result.Reply.GetData(), result.StatusCode)
	}
	if !isReadRequest(chainMessage) {
		return false
	}
	body := result.Reply.GetData()
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		return rpcInterfaceMessages.IsJsonrpcErrorReply(body)
	case spectypes.APIInterfaceRest:
		return isJSONObject(body) && json.Valid(body)
	}
	return false
}

// readFaultInServerErrorDocument reports whether err, a JSON-RPC or Tendermint RPC read's failure
// filed as the endpoint's fault, is a 5xx the node answered with its own JSON-RPC error: a JSON-RPC
// error reply (rpcInterfaceMessages.IsJsonrpcErrorReply) under a status the registry does not read
// as a gateway's (rpcInterfaceMessages.ServerErrorIsNodeReply). The JSON-RPC sender fails the
// attempt on any 5xx, so the fault reaches the error arm, not the reply's; it is held as the same
// error object inside a 2xx is. Under a 502, a 504 or a status the registry does not list, the
// reply may come from a gateway that never reached the node, whatever its body says, so it counts
// at once.
func readFaultInServerErrorDocument(apiInterface string, chainMessage chainlib.ChainMessage, err error) bool {
	if apiInterface != spectypes.APIInterfaceJsonRPC && apiInterface != spectypes.APIInterfaceTendermintRPC {
		return false
	}
	var httpErr *routersession.HTTPStatusError
	if !errors.As(err, &httpErr) || !isReadRequest(chainMessage) {
		return false
	}
	return rpcInterfaceMessages.ServerErrorIsNodeReply(httpErr.StatusCode, httpErr.Body) &&
		rpcInterfaceMessages.IsJsonrpcErrorReply(httpErr.Body)
}

// isReadRequest reports whether chainMessage is a read: its api is known and is not stateful, the
// category writes are routed by.
func isReadRequest(chainMessage chainlib.ChainMessage) bool {
	if chainMessage == nil {
		return false
	}
	api := chainMessage.GetApi()
	return api != nil && api.Category.Stateful != common.CONSISTENCY_SELECT_ALL_PROVIDERS
}

// decidingAttemptRead reports whether chainMessage is a read that may make a deciding attempt: a read
// (isReadRequest) that, on REST, is neither a write nor a broadcast (RestMessage.IsRead). A broadcast
// the spec does not list, a POST to Cosmos SDK's broadcast path, is relayed and retried as a read,
// and a fault of it can be held (a JSON error body the node wrote, readFaultInErrorsDocument; a
// redirect not followed is held on a read only, restReadRedirectNotFollowed), but it sends a
// transaction: it makes no attempt past its retry budget.
func decidingAttemptRead(chainMessage chainlib.ChainMessage) bool {
	if !isReadRequest(chainMessage) {
		return false
	}
	restMessage, isREST := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	return !isREST || restMessage.IsRead()
}

var _ relaycore.DecidingAttemptGate = (*readDecidingAttemptGate)(nil)

// readDecidingAttemptGate is a client request's relaycore.DecidingAttemptGate.
type readDecidingAttemptGate struct {
	ctx             context.Context
	sessionManager  *routersession.ConsumerSessionManager
	protocolMessage chainlib.ProtocolMessage
	usedProviders   *routersession.UsedProviders
	holder          *readFaultHolder
	slots           *decidingAttemptSlots
}

type decidingDispatchKey struct{}

// withDecidingDispatch marks the context of the one dispatch that sends a read's deciding attempt
// (relaycore.RelayStateSendInstructions.DecidingAttempt). The mark rides on that dispatch, not on
// the request, so no other dispatch of the request can carry it.
func withDecidingDispatch(ctx context.Context) context.Context {
	return context.WithValue(ctx, decidingDispatchKey{}, true)
}

// isDecidingDispatch reports whether ctx is the context of a read's deciding attempt's dispatch.
func isDecidingDispatch(ctx context.Context) bool {
	deciding, _ := ctx.Value(decidingDispatchKey{}).(bool)
	return deciding
}

// decidingAttemptSlots holds, per provider, the one read's deciding attempt that may run on after its
// read at a time (decidingAttemptContext). A decision needs one answer from a provider, so a second
// deciding attempt to a provider already running one is not sent: the read is decided without it,
// as a read with nobody left to ask is. The zero value is ready to use.
type decidingAttemptSlots struct {
	mu   sync.Mutex
	busy map[string]struct{}
}

// take reserves provider's slot and reports whether it was free.
func (s *decidingAttemptSlots) take(provider string) bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if _, taken := s.busy[provider]; taken {
		return false
	}
	if s.busy == nil {
		s.busy = map[string]struct{}{}
	}
	s.busy[provider] = struct{}{}
	return true
}

// release frees provider's slot.
func (s *decidingAttemptSlots) release(provider string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	delete(s.busy, provider)
}

// busyProviders is the providers whose slot is taken.
func (s *decidingAttemptSlots) busyProviders() []string {
	s.mu.Lock()
	defer s.mu.Unlock()
	providers := make([]string, 0, len(s.busy))
	for provider := range s.busy {
		providers = append(providers, provider)
	}
	return providers
}

// newReadDecidingAttemptGate is the gate of the request whose context is ctx, with its
// readFaultHolder already in it.
func (rpcss *RPCSmartRouterServer) newReadDecidingAttemptGate(ctx context.Context, protocolMessage chainlib.ProtocolMessage, usedProviders *routersession.UsedProviders) *readDecidingAttemptGate {
	return &readDecidingAttemptGate{
		ctx:             ctx,
		sessionManager:  rpcss.sessionManager,
		protocolMessage: protocolMessage,
		usedProviders:   usedProviders,
		holder:          readFaultHolderOf(ctx),
		slots:           &rpcss.decidingSlots,
	}
}

// untried is the providers not yet asked for the request that could take it, by tier, leaving out
// the ones running another read's deciding attempt, and whether the request has reached the backup
// tier (ConsumerSessionManager.UntriedProvidersForRequest). busy is the providers left out.
func (g *readDecidingAttemptGate) untried() (primaries, backups []string, backupTried bool, busy []string) {
	if g.sessionManager == nil {
		return nil, nil, false, nil
	}
	busy = g.slots.busyProviders()
	// The providers the request blocks (router-providers-block) are in its unwanted set from the
	// start, but were never asked: they are left out as busy ones are, and a blocked backup does not
	// make the request one that has reached the backup tier.
	blocked := g.protocolMessage.GetBlockedProviders()
	tried := slices.DeleteFunc(g.usedProviders.AllUnwantedAddresses(), func(address string) bool {
		return slices.Contains(blocked, address)
	})
	primaries, backups, backupTried = g.sessionManager.UntriedProvidersForRequest(chainlib.GetAddon(g.protocolMessage),
		common.GetExtensionNames(g.protocolMessage.GetExtensions()), g.protocolMessage.GetApi().GetName(),
		tried, append(slices.Clone(busy), blocked...), g.ctx)
	return primaries, backups, backupTried, busy
}

// Open: a read may make its deciding attempt when every failure so far is a fault its
// readFaultHolder holds, none has been answered, and a provider not yet asked, and not running
// another read's deciding attempt, could take it now. A request that is no read makes none
// (decidingAttemptRead).
func (g *readDecidingAttemptGate) Open() bool {
	if !decidingAttemptRead(g.protocolMessage) || !g.holder.onlyHeldFaults() {
		return false
	}
	primaries, backups, _, _ := g.untried()
	return len(primaries)+len(backups) > 0
}

// Aim sends the deciding attempt to the backup tier when the request has asked primaries only and a
// backup could take it: the primaries not yet asked are set aside for the request, so selection,
// which offers primaries first, offers the backups. Otherwise selection picks as usual, from the
// tier the request is in. Providers running another read's deciding attempt are set aside too.
func (g *readDecidingAttemptGate) Aim() {
	primaries, backups, backupTried, busy := g.untried()
	setAside := busy
	if !backupTried && len(backups) > 0 {
		setAside = append(setAside, primaries...)
	}
	keys := []routersession.RouterKey{routersession.NewRouterKeyFromExtensions(g.protocolMessage.GetExtensions()), routersession.GetEmptyRouterKey()}
	for _, provider := range setAside {
		for _, key := range keys {
			g.usedProviders.AddUnwantedAddresses(provider, key)
		}
	}
	if len(setAside) > 0 {
		utils.FormatDebug("deciding attempt: providers set aside", utils.LogAttr("setAside", setAside), utils.LogAttr("GUID", g.ctx))
	}
}
