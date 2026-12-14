package chainlib

import (
	"encoding/json"

	"github.com/magma-Devs/smart-router/protocol/common"
	types "github.com/magma-Devs/smart-router/types/spec"
)

func GetAddon(chainMessage ChainMessageForSend) string {
	return chainMessage.GetApiCollection().CollectionData.AddOn
}

func IsHangingApi(chainMessage ChainMessageForSend) bool {
	return chainMessage.GetApi().Category.HangingApi
}

func GetComputeUnits(chainMessage ChainMessageForSend) uint64 {
	return chainMessage.GetApi().ComputeUnits
}

func GetStateful(chainMessage ChainMessageForSend) uint32 {
	return chainMessage.GetApi().Category.Stateful
}

// SendsOnce reports whether chainMessage is a write its spec marks send-once (SpecCategory.SendOnce,
// MAG-5975): it goes to one provider, once, instead of to every provider at once. Only a write can
// be one. The router loads a send-once api stateful whatever the spec says (keeper's write-method
// lock), so a send-once method never reaches the read path, where it would be retried and hedged.
func SendsOnce(chainMessage ChainMessageForSend) bool {
	category := chainMessage.GetApi().Category
	return category.SendOnce && category.Stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS
}

// BatchElement is one request of a JSON-RPC or Tendermint RPC batch as the parser read it: whether
// the spec makes it a write, whether it is a subscription method (its parse directive's tag,
// IsSubscriptionMethod), the add-on its method's collection needs ("" for none), and its id as the
// client wrote it, nil for a request with none (a notification, a null member).
type BatchElement struct {
	Write        bool
	Subscription bool
	AddOn        string
	ID           json.RawMessage
}

// BatchElements is a JSON-RPC or Tendermint RPC batch's requests as the parser read them when it
// parsed the batch, in the batch's order, a null member included, so a reader of one of them needs no
// parse of its own. ok is false for a request that is no batch, and for a message the parser did not
// build.
func BatchElements(chainMessage ChainMessageForSend) (elements []BatchElement, ok bool) {
	if protocolMessage, isProtocolMessage := chainMessage.(*BaseProtocolMessage); isProtocolMessage {
		chainMessage = protocolMessage.ChainMessage
	}
	container, isContainer := chainMessage.(*baseChainMessageContainer)
	if !isContainer || len(container.batchElements) == 0 {
		return nil, false
	}
	return container.batchElements, true
}

// IsGrpcSubscription reports whether this message targets a gRPC server-streaming
// method, from the SUBSCRIBE parse directive its API carries in the spec.
//
// The spec is what decides routing, not a live reflection lookup. Reflection is
// throttled or switched off on many public gRPC gateways (the header of
// config/smartrouter_examples/smartrouter_cosmos.yml calls this out), and a router
// that could only learn streaming-ness from reflection fell back to a unary Invoke
// whenever the lookup failed. A unary invoke on a server-streaming method reads one
// message and then errors on the second, so the caller got a truncated stream after
// waiting out the hanging_api timeout — a silent wrong answer rather than a refusal
// (MAG-2643). Reading it from the spec means the classification is available before
// any upstream is touched, and is identical whether or not reflection answers.
//
// The signal is the SUBSCRIBE function tag — the same one the WebSocket path uses,
// and the only sanctioned way to declare a subscription: `category.subscription` is
// on lava-specs' removed-fields list and its CI rejects any spec carrying it.
//
// The interface check keeps this gRPC-scoped. A tendermintrpc collection carries
// SUBSCRIBE directives too, and those belong to the WebSocket path.
func IsGrpcSubscription(chainMessage ChainMessageForSend) bool {
	if chainMessage == nil {
		return false
	}
	if chainMessage.GetApiCollection().GetCollectionData().ApiInterface != types.APIInterfaceGrpc {
		return false
	}
	return IsFunctionTagOfType(chainMessage, types.FUNCTION_TAG_SUBSCRIBE)
}

// signedBytesRedactor is a request whose interface knows the encoding its signed bytes take
// (rpcInterfaceMessages.GraphQLMessage, MAG-5122; a REST write's RestMessage, MAG-5256).
type signedBytesRedactor interface {
	RedactSignedBytes(text string) string
}

// signedBytesCarrier is a signedBytesRedactor that knows whether this request carries signed bytes at
// all: a REST message does only when it is a write.
type signedBytesCarrier interface {
	CarriesSignedBytes() bool
}

// SignedBytesRedactor is what takes the signed bytes out of a request or reply that a log line of
// chainMessage carries, when the message's interface knows their encoding; nil for every other
// interface, and for a request that carries none (a REST read), whose text is logged as is.
func SignedBytesRedactor(chainMessage ChainMessageForSend) func(text string) string {
	if chainMessage == nil {
		return nil
	}
	if redactor, ok := chainMessage.GetRPCMessage().(signedBytesRedactor); ok {
		if carrier, ok := redactor.(signedBytesCarrier); ok && !carrier.CarriesSignedBytes() {
			return nil
		}
		return redactor.RedactSignedBytes
	}
	return nil
}

// RedactSignedBytesForLog is text through SignedBytesRedactor, or text as is when there is none.
func RedactSignedBytesForLog(chainMessage ChainMessageForSend, text string) string {
	if redact := SignedBytesRedactor(chainMessage); redact != nil {
		return redact(text)
	}
	return text
}

func GetParseDirective(api *types.Api, apiCollection *types.ApiCollection) *types.ParseDirective {
	chainMessageApiName := api.Name
	for _, parseDirective := range apiCollection.GetParseDirectives() {
		if parseDirective.ApiName == chainMessageApiName {
			return parseDirective
		}
	}
	return nil
}

func IsFunctionTagOfType(chainMessage ChainMessageForSend, functionTag types.FUNCTION_TAG) bool {
	parseDirective := chainMessage.GetParseDirective()
	if parseDirective != nil {
		return parseDirective.FunctionTag == functionTag
	}
	return false
}
