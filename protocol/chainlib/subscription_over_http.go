package chainlib

import (
	"bytes"
	"errors"
	"fmt"
	"net/http"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	types "github.com/magma-Devs/smart-router/types/spec"
)

// ErrSubscriptionOverHTTP is why a JSON-RPC or Tendermint RPC request for a subscription method sent
// over HTTP is refused before any provider is asked (MAG-5279; rulebook Part I R-C, Part IV check
// J9): a subscription lives on a connection, and an HTTP request has none to deliver its
// notifications on. The WebSocket listener serves the same methods as today.
var ErrSubscriptionOverHTTP = errors.New("a subscription method over HTTP is refused: subscriptions are served over WebSocket")

// ErrSubscriptionInBatchOverHTTP is ErrSubscriptionOverHTTP for a batch that holds a subscription
// method: the whole batch is refused, and nothing in it is sent.
var ErrSubscriptionInBatchOverHTTP = fmt.Errorf("%w: the batch holds one, and nothing in it is sent", ErrSubscriptionOverHTTP)

// ErrSubscriptionInWriteBatchOverHTTP is ErrSubscriptionInBatchOverHTTP for a batch that also holds a
// write, which is not sent either.
var ErrSubscriptionInWriteBatchOverHTTP = fmt.Errorf("%w, its write included", ErrSubscriptionInBatchOverHTTP)

// SubscriptionOverHTTPStatus is the HTTP status of the router's refusal of a subscription method over
// HTTP: a refused request is 400 REQUEST_REFUSED (rulebook Part I R-C).
const SubscriptionOverHTTPStatus = http.StatusBadRequest

// The one sentence each refusal carries.
const (
	subscriptionOverHTTPSentence     = "Subscriptions are served over WebSocket only: open a WebSocket connection to subscribe or unsubscribe."
	subscriptionInBatchSentence      = "This batch holds a subscription method: subscriptions are served over WebSocket only - nothing in this batch was sent."
	subscriptionInWriteBatchSentence = "This batch holds a subscription method: subscriptions are served over WebSocket only - nothing in this batch was sent, this transaction included."
)

// subscriptionRefusalSentence is the sentence of the router's refusal err, an ErrSubscriptionOverHTTP:
// one for a batch that holds a write, one for any other batch, one for a single request.
func subscriptionRefusalSentence(err error) string {
	switch {
	case errors.Is(err, ErrSubscriptionInWriteBatchOverHTTP):
		return subscriptionInWriteBatchSentence
	case errors.Is(err, ErrSubscriptionInBatchOverHTTP):
		return subscriptionInBatchSentence
	}
	return subscriptionOverHTTPSentence
}

// IsSubscriptionMethod reports whether chainMessage is one of the spec's subscription methods: its
// parse directive carries the SUBSCRIBE, UNSUBSCRIBE or UNSUBSCRIBE_ALL tag (eth_subscribe and
// eth_unsubscribe, Tendermint's subscribe, unsubscribe and unsubscribe_all). The tag is the spec's
// only way to declare a subscription (IsGrpcSubscription). A batch is read request by request
// (SubscriptionOverHTTPRefusal): its own api, its methods' names joined, has no parse directive.
func IsSubscriptionMethod(chainMessage ChainMessageForSend) bool {
	if chainMessage == nil {
		return false
	}
	return isSubscriptionDirective(chainMessage.GetParseDirective())
}

// isSubscriptionDirective reports whether parseDirective tags a subscription method.
func isSubscriptionDirective(parseDirective *types.ParseDirective) bool {
	if parseDirective == nil {
		return false
	}
	switch parseDirective.FunctionTag {
	case types.FUNCTION_TAG_SUBSCRIBE, types.FUNCTION_TAG_UNSUBSCRIBE, types.FUNCTION_TAG_UNSUBSCRIBE_ALL:
		return true
	}
	return false
}

// SubscriptionOverHTTPRefusal is why chainMessage, a JSON-RPC or Tendermint RPC request an HTTP
// listener received, is refused as a subscription over HTTP: ErrSubscriptionOverHTTP for a
// subscription method, ErrSubscriptionInBatchOverHTTP for a batch holding one wherever it sits,
// ErrSubscriptionInWriteBatchOverHTTP when that batch holds a write too, with which requests are
// writes (a RequestWritesError). nil for any other request. A batch is read from its requests as the
// parser recorded them (BatchElements).
func SubscriptionOverHTTPRefusal(chainMessage ChainMessageForSend) error {
	if chainMessage == nil {
		return nil
	}
	elements, isBatch := BatchElements(chainMessage)
	if !isBatch {
		if IsSubscriptionMethod(chainMessage) {
			return ErrSubscriptionOverHTTP
		}
		return nil
	}
	subscription, write := false, false
	writes := make([]bool, len(elements))
	for i, element := range elements {
		subscription = subscription || element.Subscription
		write = write || element.Write
		writes[i] = element.Write
	}
	switch {
	case !subscription:
		return nil
	case write:
		// The refusal states not_sent for each write (jsonRPCRefusalFor, RequestWritesError).
		return &RequestWritesError{Writes: writes, err: ErrSubscriptionInWriteBatchOverHTTP}
	default:
		return ErrSubscriptionInBatchOverHTTP
	}
}

// isBatchBody reports whether requestBody opens a JSON array, a batch.
func isBatchBody(requestBody []byte) bool {
	trimmed := bytes.TrimSpace(rpcInterfaceMessages.TrimUTF8BOM(requestBody))
	return len(trimmed) > 0 && trimmed[0] == '['
}
