package chainlib

import (
	"errors"

	"github.com/gofiber/fiber/v2"

	types "github.com/magma-Devs/smart-router/types/spec"
)

// ErrSubscriptionOverHTTP is why a JSON-RPC or Tendermint RPC request for a subscription method sent
// over HTTP is refused before any provider is asked (MAG-5279; rulebook Part IV check J9): a
// subscription lives on a connection, and an HTTP request has none to deliver its notifications on.
// The WebSocket listener serves the same methods as today.
var ErrSubscriptionOverHTTP = errors.New("a subscription method over HTTP is refused: subscriptions are served over WebSocket")

// subscriptionOverHTTPSentence is the one sentence the refusal carries.
const subscriptionOverHTTPSentence = "Subscriptions are served over WebSocket only: open a WebSocket connection to subscribe or unsubscribe."

// IsSubscriptionMethod reports whether chainMessage is one of the spec's subscription methods: its
// parse directive carries the SUBSCRIBE, UNSUBSCRIBE or UNSUBSCRIBE_ALL tag (eth_subscribe and
// eth_unsubscribe, Tendermint's subscribe, unsubscribe and unsubscribe_all). The tag is the spec's
// only way to declare a subscription (IsGrpcSubscription).
func IsSubscriptionMethod(chainMessage ChainMessageForSend) bool {
	if chainMessage == nil {
		return false
	}
	for _, tag := range []types.FUNCTION_TAG{types.FUNCTION_TAG_SUBSCRIBE, types.FUNCTION_TAG_UNSUBSCRIBE, types.FUNCTION_TAG_UNSUBSCRIBE_ALL} {
		if IsFunctionTagOfType(chainMessage, tag) {
			return true
		}
	}
	return false
}

// subscriptionOverHTTPReply is the router's reply to a subscription method sent over HTTP
// (ErrSubscriptionOverHTTP): HTTP 400 and a JSON-RPC error object with REQUEST_REFUSED, the
// caller's id (-1 for a Tendermint GET, which has no id), one sentence, and the request's guid in
// error.data and in Router-Guid. ok is false for any other error.
func subscriptionOverHTTPReply(err error, guid string, requestBody []byte) (failedRelayReply, bool) {
	if !errors.Is(err, ErrSubscriptionOverHTTP) {
		return failedRelayReply{}, false
	}
	body := ConvertToJsonRpcRouterError(requestBody, RouterReplyRequestRefused, subscriptionOverHTTPSentence, map[string]string{"guid": guid})
	return failedRelayReply{status: fiber.StatusBadRequest, body: body, guid: guid}, true
}
