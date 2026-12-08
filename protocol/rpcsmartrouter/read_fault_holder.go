package rpcsmartrouter

import (
	"context"
	"sync"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
)

// readFaultHolder holds, for one client request, the endpoint strikes of the read faults its attempts
// got that another provider may answer: a GraphQL read's fault from an errors document (MAG-5417,
// rpcInterfaceMessages.ReadFaultInErrorsDocument), and a REST read's 2xx that is not the node's
// answer, and a redirect the REST, JSON-RPC or Tendermint RPC sender did not follow (MAG-5254,
// MAG-5248; heldReadFault, routersession.ErrRedirectNotFollowed).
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

// heldReadFault reports whether a node error result is a read fault a readFaultHolder holds: a GraphQL
// read's fault from an errors document, or a REST read's 2xx that is not the node's answer
// (rpcInterfaceMessages.RestMessage.IsNotTheNodesAnswer, MAG-5254). A redirect a sender did not
// follow is held on the relay's error path instead.
func heldReadFault(chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	return readFaultInErrorsDocument(chainMessage, result) || restReadNotTheNodesAnswer(chainMessage, result)
}

// restReadNotTheNodesAnswer reports whether result is a REST read's 2xx that is not the node's answer.
func restReadNotTheNodesAnswer(chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	if chainMessage == nil || result == nil || result.Reply == nil {
		return false
	}
	restMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.RestMessage)
	return ok && restMessage.IsNotTheNodesAnswer(result.Reply.GetData(), result.StatusCode)
}

// readFaultInErrorsDocument reports whether result is a GraphQL read's fault read from an errors
// document.
func readFaultInErrorsDocument(chainMessage chainlib.ChainMessage, result *common.RelayResult) bool {
	if chainMessage == nil || result == nil || result.Reply == nil {
		return false
	}
	graphQLMessage, ok := chainMessage.GetRPCMessage().(*rpcInterfaceMessages.GraphQLMessage)
	if !ok {
		return false
	}
	return graphQLMessage.ReadFaultInErrorsDocument(result.Reply.GetData(), result.StatusCode)
}
