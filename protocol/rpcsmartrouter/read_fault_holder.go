package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// readFaultHolder holds, for one client request, the endpoint strikes of the read faults its
// attempts got from the node's own error document: a GraphQL errors list (MAG-5417,
// rpcInterfaceMessages.ReadFaultInErrorsDocument), a JSON-RPC or Tendermint RPC error object, or a
// REST JSON error body (readFaultInErrorsDocument).
//
// Such a fault counts toward --bench-after only once another provider has answered the same
// request: then this provider failed a read another one served, which is what the count is for.
// When no provider answers, the request failed the same way everywhere, and no provider is
// counted for it. A strike held when an answer arrives is applied then, once; a fault that arrives
// after an answer (a hedge's slower attempt) is not held and counts at once. Every other part of a
// fault is unchanged: the read is still retried on another provider, and the provider's score
// still takes the failure.
//
// One holder lives in the context of one client request (ProcessRelaySend), shared by its attempts,
// retries and hedges. A context without one (the router's own relays, direct callers in tests)
// holds nothing, so every fault there counts at once, as before.
type readFaultHolder struct {
	mu       sync.Mutex
	answered bool
	held     []func()
	// heldCount is how many faults the request has had held, applied or not.
	heldCount int
}

// hold keeps strike until the request is answered and reports whether it did. It returns false when
// the request is already answered, or when there is no holder: the caller then strikes at once.
func (h *readFaultHolder) hold(strike func()) bool {
	if h == nil {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.answered {
		return false
	}
	h.held = append(h.held, strike)
	h.heldCount++
	return true
}

// onlyHeldFaults reports whether the request is unanswered and every one of its failures so far,
// failures of them, is a fault this holder holds: what makes a read's deciding attempt worth making
// (relaycore.DecidingAttemptGate). A fault held before its attempt is counted as a failure can make
// heldCount the larger; that still means no failure of another kind.
func (h *readFaultHolder) onlyHeldFaults(failures int) bool {
	if h == nil || failures <= 0 {
		return false
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	return !h.answered && h.heldCount >= failures
}

// answer records that a provider answered the request, and applies every strike held so far, each
// once. Later faults of the same request then count at once (hold returns false).
func (h *readFaultHolder) answer() {
	if h == nil {
		return
	}
	h.mu.Lock()
	h.answered = true
	held := h.held
	h.held = nil
	h.mu.Unlock()
	for _, strike := range held {
		strike()
	}
}

type readFaultHolderKey struct{}

// withReadFaultHolder gives a client request its readFaultHolder.
func withReadFaultHolder(ctx context.Context) context.Context {
	return context.WithValue(ctx, readFaultHolderKey{}, &readFaultHolder{})
}

// readFaultHolderOf is the request's readFaultHolder, nil when it has none.
func readFaultHolderOf(ctx context.Context) *readFaultHolder {
	holder, _ := ctx.Value(readFaultHolderKey{}).(*readFaultHolder)
	return holder
}

// readFaultInErrorsDocument reports whether result, a reply already filed as the endpoint's fault,
// is a read's fault the node wrote as its own error document, the kind of fault a readFaultHolder
// holds. apiInterface is the interface the request came in on.
//
//   - GraphQL: an errors list the read rows file as a fault (ReadFaultInErrorsDocument; a mutation
//     is a write).
//   - JSON-RPC and Tendermint RPC: a JSON-RPC reply that carries an error object, alone or in a
//     batch (rpcInterfaceMessages.IsJsonrpcErrorReply), as the sender kept it: inside a 2xx or a
//     4xx, or a Tendermint GET's under a 500. A JSON-RPC POST's 5xx reaches the error arm instead
//     (readFaultInServerErrorDocument).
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

// decidingAttemptGate is the request's relaycore.DecidingAttemptGate: a read may make its deciding
// attempt when every failure so far is a fault its readFaultHolder holds, none has been answered,
// and a provider not yet asked for it could take it now.
func (rpcss *RPCSmartRouterServer) decidingAttemptGate(ctx context.Context, protocolMessage chainlib.ProtocolMessage, usedProviders *routersession.UsedProviders) relaycore.DecidingAttemptGate {
	holder := readFaultHolderOf(ctx)
	return func(failures int) bool {
		if !holder.onlyHeldFaults(failures) || rpcss.sessionManager == nil {
			return false
		}
		return rpcss.sessionManager.HasUntriedProviderForRequest(chainlib.GetAddon(protocolMessage),
			common.GetExtensionNames(protocolMessage.GetExtensions()), protocolMessage.GetApi().GetName(),
			usedProviders.AllUnwantedAddresses(), ctx)
	}
}
