package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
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
	return true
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
//     batch (rpcInterfaceMessages.IsJsonrpcErrorReply), whatever status it came under.
//   - REST: a JSON object body, whatever status it came under.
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
// as a gateway's (rpcInterfaceMessages.ServerErrorIsNodeReply, so not a 502, a 504 or a status it
// does not list). The JSON-RPC sender fails the attempt on such a status, so the fault reaches the
// error arm, not the reply's; it is held as the same error object inside a 2xx is.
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
// category a write is relayed to every provider by.
func isReadRequest(chainMessage chainlib.ChainMessage) bool {
	if chainMessage == nil {
		return false
	}
	api := chainMessage.GetApi()
	return api != nil && api.Category.Stateful != common.CONSISTENCY_SELECT_ALL_PROVIDERS
}
