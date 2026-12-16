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

// RouterSentence is an error whose sentence the router wrote for the caller: a refusal the router
// made itself, from fixed words or from the caller's own request, or its advice after a write whose
// outcome it cannot tell. The gRPC listener answers a failed relay whose error carries one with that
// sentence alone, without the text around it, and every other failure it has no reply of its own
// for with one fixed sentence. When the error chain carries more than one, the outermost is the
// one answered: the router's own words around a sentinel say more than the sentinel does
// (WithRouterSentence). A sentence that refuses a request the caller must fix (NewCallerRefusal) is
// answered INVALID_ARGUMENT; any other gets the status of the router error the listener reads from
// the failure (MAG-5131). Implement it only on an error whose sentence holds nothing an endpoint's
// dial or answer produced and no provider's name.
type RouterSentence interface {
	error
	RouterSentence() string
}

// routerSentence is a RouterSentence whose sentence is its whole text. callerRefusal marks a
// refusal of a request the caller must fix (NewCallerRefusal, IsCallerRefusal).
type routerSentence struct {
	text          string
	callerRefusal bool
}

func (e *routerSentence) Error() string          { return e.text }
func (e *routerSentence) RouterSentence() string { return e.text }

// NewRouterSentence returns an error whose text is text, the router's sentence for the caller
// (RouterSentence). Each call returns a distinct error, so a package-level one is a sentinel that
// errors.Is matches.
func NewRouterSentence(text string) error {
	return &routerSentence{text: text}
}

// NewCallerRefusal is NewRouterSentence for a refusal of a request the caller must fix, a value it
// sent that the router cannot use: the gRPC listener answers it INVALID_ARGUMENT, the status gRPC
// gives a wrong request, with text alone, in masked builds too. text holds only the caller's own
// input or fixed words.
func NewCallerRefusal(text string) error {
	return &routerSentence{text: text, callerRefusal: true}
}

// IsCallerRefusal reports whether sentence refuses a request the caller must fix
// (NewCallerRefusal).
func IsCallerRefusal(sentence RouterSentence) bool {
	refusal, ok := sentence.(*routerSentence)
	return ok && refusal.callerRefusal
}

// HoldsCallerRefusal reports whether err's chain holds a refusal of a request the caller must fix
// (NewCallerRefusal), wherever it sits in the chain, a joined error's branches included.
func HoldsCallerRefusal(err error) bool {
	switch e := err.(type) {
	case nil:
		return false
	case *routerSentence:
		if e.callerRefusal {
			return true
		}
	}
	switch wrapped := err.(type) {
	case interface{ Unwrap() error }:
		return HoldsCallerRefusal(wrapped.Unwrap())
	case interface{ Unwrap() []error }:
		for _, branch := range wrapped.Unwrap() {
			if HoldsCallerRefusal(branch) {
				return true
			}
		}
	}
	return false
}

// withRouterSentence is err with a sentence of the router's for the caller (WithRouterSentence).
type withRouterSentence struct {
	sentence string
	err      error
}

func (e *withRouterSentence) Error() string          { return e.err.Error() }
func (e *withRouterSentence) Unwrap() error          { return e.err }
func (e *withRouterSentence) RouterSentence() string { return e.sentence }

// WithRouterSentence returns err with sentence as the router's sentence for the caller
// (RouterSentence), for a refusal whose own fixed words say more than the sentinel it wraps. Its
// text is err's, so the router's log lines read as before, and errors.Is and errors.As see through
// it to err. sentence is fixed words only: no field of the log line, no provider's name and nothing
// an endpoint wrote. A nil err stays nil.
func WithRouterSentence(sentence string, err error) error {
	if err == nil {
		return nil
	}
	return &withRouterSentence{sentence: sentence, err: err}
}

// RouterFault is implemented by an error that marks a failure of the router's own machinery, as
// opposed to the request, the provider pool or an upstream: relay_end writes the relay's outcome as
// router_error, and the gRPC listener answers a read that ends on one INTERNAL, with the router error
// ROUTER_FAULT (MAG-5131).
type RouterFault interface {
	error
	RouterFault()
}

// IsRouterFault reports whether err, or an error it wraps, marks a failure of the router's own
// machinery (RouterFault).
func IsRouterFault(err error) bool {
	var fault RouterFault
	return errors.As(err, &fault)
}
