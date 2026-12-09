package chainlib

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"

	"github.com/gofiber/fiber/v2"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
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

// subscriptionInWriteBatch is ErrSubscriptionInWriteBatchOverHTTP for one batch: which of its
// requests are writes, in the batch's order, for the reply's Router-Write-Outcome.
type subscriptionInWriteBatch struct{ writes []bool }

func (refusal *subscriptionInWriteBatch) Error() string {
	return ErrSubscriptionInWriteBatchOverHTTP.Error()
}

func (refusal *subscriptionInWriteBatch) Unwrap() error { return ErrSubscriptionInWriteBatchOverHTTP }

// maxWriteOutcomeValues is how many values a batch's Router-Write-Outcome lists before see-log
// (rulebook Part I R-O: "Each list holds at most 100 values").
const maxWriteOutcomeValues = 100

// subscriptionBatchWriteOutcomes is the Router-Write-Outcome of a refused batch that holds a write
// (rulebook Part I R-C: "Lava-Write-Outcome then carries one value per element, not_sent for each
// write element"): one value per request in the batch's order, not_sent for a write and - for any
// other (R-O), comma-separated; past 100 values, the first 100 and then see-log. Empty for any
// other error: a refused read is no write reply, and carries none.
func subscriptionBatchWriteOutcomes(err error) string {
	var refusal *subscriptionInWriteBatch
	if !errors.As(err, &refusal) || len(refusal.writes) == 0 {
		return ""
	}
	values := make([]string, 0, min(len(refusal.writes), maxWriteOutcomeValues)+1)
	for i, write := range refusal.writes {
		if i == maxWriteOutcomeValues {
			values = append(values, "see-log")
			break
		}
		if write {
			values = append(values, "not_sent")
		} else {
			values = append(values, "-")
		}
	}
	return strings.Join(values, ", ")
}

// SubscriptionOverHTTPStatus is the HTTP status of the router's refusal of a subscription method over
// HTTP: a refused request is 400 REQUEST_REFUSED (rulebook Part I R-C).
const SubscriptionOverHTTPStatus = http.StatusBadRequest

// The one sentence each refusal carries.
const (
	subscriptionOverHTTPSentence     = "Subscriptions are served over WebSocket only: open a WebSocket connection to subscribe or unsubscribe."
	subscriptionInBatchSentence      = "This batch holds a subscription method: subscriptions are served over WebSocket only - nothing in this batch was sent."
	subscriptionInWriteBatchSentence = "This batch holds a subscription method: subscriptions are served over WebSocket only - nothing in this batch was sent, this transaction included."
)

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
// writes. nil for any other request. A batch is read from its requests as the parser recorded them
// (BatchElements).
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
		return &subscriptionInWriteBatch{writes: writes}
	default:
		return ErrSubscriptionInBatchOverHTTP
	}
}

// subscriptionOverHTTPReply is the router's reply to a subscription method sent over HTTP
// (ErrSubscriptionOverHTTP): HTTP 400 and a JSON-RPC error object with REQUEST_REFUSED, one sentence,
// and the request's guid in error.data and in Router-Guid. A single request's object carries the
// caller's id (-1 for a Tendermint GET, which has no id). A batch holding one gets one object, not an
// array, under id null, with data.write_outcome: not_sent when the batch holds a write (rulebook Part
// I R-C, "A refused batch gets one JSON-RPC error object (not an array), id: null"), and then
// Router-Write-Outcome with one value per request (subscriptionBatchWriteOutcomes). ok is false for
// any other error.
func subscriptionOverHTTPReply(err error, guid string, requestBody []byte) (failedRelayReply, bool) {
	if !errors.Is(err, ErrSubscriptionOverHTTP) {
		return failedRelayReply{}, false
	}
	fields := map[string]string{"guid": guid}
	var body []byte
	switch {
	case errors.Is(err, ErrSubscriptionInBatchOverHTTP) || isBatchBody(requestBody):
		message := subscriptionInBatchSentence
		if errors.Is(err, ErrSubscriptionInWriteBatchOverHTTP) {
			message = subscriptionInWriteBatchSentence
			fields["write_outcome"] = "not_sent"
		}
		element := RouterReplyElement{Code: RouterReplyRequestRefused, Message: message, Fields: fields}
		body = marshalOr(fiber.Map{"jsonrpc": "2.0", "id": json.RawMessage("null"), "error": element.errorObject()}, routerReplyMarshalFailed)
	default:
		body = ConvertToJsonRpcRouterError(requestBody, RouterReplyRequestRefused, subscriptionOverHTTPSentence, fields)
	}
	reply := failedRelayReply{status: SubscriptionOverHTTPStatus, body: body, guid: guid}
	if outcomes := subscriptionBatchWriteOutcomes(err); outcomes != "" {
		reply.headers = []pairingtypes.Metadata{{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: outcomes}}
	}
	return reply, true
}

// isBatchBody reports whether requestBody opens a JSON array, a batch.
func isBatchBody(requestBody []byte) bool {
	trimmed := bytes.TrimSpace(rpcInterfaceMessages.TrimUTF8BOM(requestBody))
	return len(trimmed) > 0 && trimmed[0] == '['
}
