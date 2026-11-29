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

	// GRPCRequestNotSentError marks a JSON gRPC request the router sent to no node: every provider
	// it asked gave no definition of the method, or of a type the request names, to build it with
	// (MAG-5134). No node received it, so a write can be sent again. The want is often a lookup held
	// off for a while, so its text is the whole sentence the gRPC listener gives the caller, with
	// status UNAVAILABLE, the status a caller retries.
	GRPCRequestNotSentError = errors.New("The request was not sent: no provider gave the router the definitions needed to build it")
)
