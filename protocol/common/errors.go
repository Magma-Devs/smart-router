package common

import (
	"errors"
)

var (
	ContextDeadlineExceededError = errors.New("context deadline exceeded")
	StatusCodeError504           = errors.New("Disallowed status code error (504)")
	StatusCodeError429           = errors.New("Disallowed status code error (429)")
	StatusCodeErrorStrict        = errors.New("Disallowed status code error (800)")
	APINotSupportedError         = errors.New("api not supported")
	SubscriptionNotFoundError    = errors.New("subscription not found")

	// UnservedGRPCCallError marks a gRPC call the router refuses itself because it does not serve
	// the call's shape: a client stream, a two-way stream, or a server stream the chain spec does
	// not name as a subscription (MAG-5133). Every provider would be asked the same call, so it is
	// never retried, and no provider is blamed for it. Its text is the whole sentence the gRPC
	// listener gives the caller, with status UNIMPLEMENTED.
	UnservedGRPCCallError = errors.New("The router does not serve this gRPC call type: it serves single-reply calls, and the server streams the chain spec names as subscriptions")

	// GRPCRequestNotSentError marks a JSON gRPC request the router sent to no node because the lookup
	// of a definition it needs failed on a provider it asked without the node answering that it lacks
	// it: a node that serves no reflection, a timeout, a rate limit, a transport failure, or a type the
	// request names that the node's lookup failed (MAG-5134). No node received it, so a write
	// can be sent again, and another lookup may succeed: its text is the whole sentence the gRPC
	// listener gives the caller, with status UNAVAILABLE, the status a caller retries.
	GRPCRequestNotSentError = errors.New("The request was not sent: no provider gave the router the definitions needed to build it")

	// GRPCMethodNotDescribedError marks a JSON gRPC request the router sent to no node because every
	// provider it asked answered, through its reflection, that it does not describe the method
	// (MAG-5134): another lookup would answer the same. No node received it,
	// so a write can be sent again. Its text is the whole sentence the gRPC listener gives the caller,
	// with status UNIMPLEMENTED, the status a binary call to the same method gets from the node.
	GRPCMethodNotDescribedError = errors.New("The request was not sent: no provider asked describes this method")
)

// RouterSentence is an error whose sentence the router wrote for the caller: a refusal the router
// made itself, from fixed words or from the caller's own request, or its advice after a write whose
// outcome it cannot tell. The gRPC listener answers a failed relay whose error carries one with that
// sentence alone, without the text around it, and every other failure it has no reply of its own
// for with one fixed sentence. Implement it only on an error whose sentence holds nothing an
// endpoint's dial or answer produced.
type RouterSentence interface {
	error
	RouterSentence() string
}

// routerSentence is a RouterSentence whose sentence is its whole text.
type routerSentence struct{ text string }

func (e *routerSentence) Error() string          { return e.text }
func (e *routerSentence) RouterSentence() string { return e.text }

// NewRouterSentence returns an error whose text is text, the router's sentence for the caller
// (RouterSentence). Each call returns a distinct error, so a package-level one is a sentinel that
// errors.Is matches.
func NewRouterSentence(text string) error {
	return &routerSentence{text: text}
}
