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

	// APIDisabledError marks a request for an api the spec switches off. The REST listener refuses
	// it with 400 and REQUEST_REFUSED (MAG-5255).
	APIDisabledError = errors.New("api is disabled")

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

// WriteOutcomeUnknown is the error a write ends with when no copy served it and at least one may
// have run: the transaction may have been broadcast. A listener that states no write verdict of its
// own reads it to answer with OUTCOME_UNKNOWN and this sentence, never with a fault of the router,
// which a client may read as "not sent" (MAG-5255).
type WriteOutcomeUnknown interface {
	error
	// WriteOutcomeUnknownMessage is the sentence the client is told.
	WriteOutcomeUnknownMessage() string
}
