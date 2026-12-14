package chainlib

import (
	"bytes"
	"encoding/json"
	"errors"

	gojson "github.com/goccy/go-json"
	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/parser"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/tidwall/gjson"
	"github.com/tidwall/sjson"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// noAnswerShape is the error body a listener's router-made replies already use: a JSON-RPC 2.0
// error object (JSON-RPC, Tendermint POST), {"error": "..."} (Tendermint GET), or the router's own
// GraphQL error (GraphQL). REST writes its own (restFailedRelayReply).
type noAnswerShape int

const (
	noAnswerJsonRpc noAnswerShape = iota
	noAnswerJsonError
	// noAnswerGraphQL is the router's own GraphQL error (MAG-5119): one error with the code
	// NO_PROVIDER_ANSWER, the guid in extensions and in Router-Guid, no data key, and a sentence
	// that names no provider (noProviderAnswerMessage).
	noAnswerGraphQL
)

// graphQLNoProviderAnswerCode is the extensions.code of the GraphQL reply when no provider answered:
// 502 when a provider refused or dropped the connection, 504 when every provider timed out (the
// GraphQL chapter's cases T9 and T10).
const graphQLNoProviderAnswerCode = "NO_PROVIDER_ANSWER"

// failedRelayReply is what the client reads for a failed relay.
type failedRelayReply struct {
	status      int
	body        []byte
	contentType string // empty: keep the listener's own Content-Type
	// fromUpstream is true when the body is the upstream's answer rather than the router's text.
	fromUpstream bool
	// guid, when set, is also sent as Router-Guid, after the relay's own reply headers, so the header
	// always equals the guid the body carries (the GraphQL shape, and a refused request).
	guid string
	// listenerAnswer is true when the listener's own requestError built the reply. The HTTP
	// handlers write no failure line for it, as before MAG-4478.
	listenerAnswer bool
	// headers are the reply's own headers, sent after the relay's (a refused write batch's
	// Router-Write-Outcome). A WebSocket frame has none: its error.data carries the same.
	headers []pairingtypes.Metadata
}

// failedRelayShape is how a listener answers a request that failed. One value serves the
// listener's HTTP handler and its WebSocket frames alike (MAG-4478), so a change to an answer is
// made once and both transports get it.
type failedRelayShape struct {
	// requestError is the listener's own answer to an error it names (a batch over the size
	// limit, a method the spec does not declare, a body that is not JSON); nil or ok false falls
	// through to the shared rules.
	requestError func(err error) (status int, body []byte, ok bool)
	// noAnswer is the shape of the router's own 502/504 when no node answered (MAG-4481).
	noAnswer noAnswerShape
	// errorBody builds the listener's error body around the router's masked error envelope.
	errorBody func(errMasking string, requestBody []byte) []byte
	// frameOnly is set on WebSocket, where a reply is a frame with no status and no headers. An
	// upstream answer that is not JSON-RPC (a bare 429, an HTML page) has no frame form there, so
	// the router's masked error goes instead (MAG-4478, the known gap).
	frameOnly bool
	// routerReply, when set, is the whole answer after requestError: the listener writes every
	// reply of its own in one shape and decides it from err itself (REST, restFailedRelayReply).
	// noAnswer and errorBody are then not read.
	routerReply func(relayResult *common.RelayResult, err error, guid string, logger *metrics.RPCConsumerLogs) failedRelayReply
}

// failedRelayReplyFor is the reply to a request that failed with err, on every listener and every
// transport that relays one. relayResult is nil when the request failed before it was relayed (a
// parse error). In order:
//
//   - the listener's own answer to an error it names (shape.requestError);
//   - on REST, the listener's own reply to every other error (shape.routerReply), and nothing below;
//   - a subscription method sent over HTTP (subscriptionOverHTTPReply): a 400 with the router's
//     REQUEST_REFUSED under the caller's id;
//   - the router refused the request itself (refusedRequestMessage): a 400 with one fixed sentence,
//     never err's text, in masked mode too;
//   - an upstream answered, or none did (buildFailedRelayReply);
//   - a router-select-provider pin the router cannot use (pinRefusalSentence): the router's sentence
//     for it alone in the listener's error body, in masked mode too, as the gRPC listener answers
//     it, with the request's guid in Router-Guid. The fields the router logs beside the sentence
//     stay in its log line;
//   - anything else: the router's masked error envelope in the listener's error body.
//
// On WebSocket (shape.frameOnly) every error the router wrote itself is a JSON-RPC error object
// (jsonFrameErrorBody) under the caller's id (withCallersID), with the request's guid in error.data
// (withGUIDInErrorData): a frame has no Router-Guid header to carry it.
func failedRelayReplyFor(relayResult *common.RelayResult, err error, guid string, requestBody []byte, shape failedRelayShape, logger *metrics.RPCConsumerLogs) failedRelayReply {
	reply := failedRelayReplyOf(relayResult, err, guid, requestBody, shape, logger)
	if shape.frameOnly && !reply.fromUpstream {
		reply.body = withCallersID(withGUIDInErrorData(reply.body, guid), requestBody)
	}
	return reply
}

func failedRelayReplyOf(relayResult *common.RelayResult, err error, guid string, requestBody []byte, shape failedRelayShape, logger *metrics.RPCConsumerLogs) failedRelayReply {
	if shape.requestError != nil {
		if status, body, ok := shape.requestError(err); ok {
			return failedRelayReply{status: status, body: body, listenerAnswer: true}
		}
	}
	if shape.routerReply != nil {
		return shape.routerReply(relayResult, err, guid, logger)
	}
	if reply, ok := subscriptionOverHTTPReply(err, guid, requestBody); ok {
		return reply
	}
	errorBody := shape.errorBody
	if shape.frameOnly {
		errorBody = jsonFrameErrorBody(shape.errorBody)
	}
	if message, ok := refusedRequestMessage(err); ok {
		return failedRelayReply{status: fiber.StatusBadRequest, body: errorBody(refusalEnvelope(message, guid), requestBody), guid: guid}
	}
	sentence, pinRefused := pinRefusalSentence(err)
	var errMasking string
	if pinRefused {
		errMasking = logger.GetUniqueGuidResponseWithMessage(err, sentence, guid)
	} else {
		errMasking = logger.GetUniqueGuidResponseForError(err, guid)
	}
	if reply, ok := buildFailedRelayReply(relayResult, guid, requestBody, shape.noAnswer); ok {
		if !shape.frameOnly || !reply.fromUpstream || rpcInterfaceMessages.IsJsonrpcReply(reply.body) {
			return reply
		}
	}
	reply := failedRelayReply{status: failedRelayStatus(relayResult), body: errorBody(errMasking, requestBody)}
	if pinRefused {
		reply.guid = guid
	}
	return reply
}

// pinRefusalSentence is the router's sentence for err when err is a router-select-provider pin the
// router cannot use, the router error PROVIDER_UNAVAILABLE (NotServedRouterReplyCode): the outermost
// sentence err carries (common.RouterSentence), such as "Selected provider not available". ok is
// false for any other failure.
func pinRefusalSentence(err error) (sentence string, ok bool) {
	if NotServedRouterReplyCode(err, false) != RouterReplyProviderUnavailable {
		return "", false
	}
	var routerSentence common.RouterSentence
	if !errors.As(err, &routerSentence) {
		return "", false
	}
	return routerSentence.RouterSentence(), true
}

// jsonFrameErrorBody is errorBody for a WebSocket frame, which is always a JSON-RPC error object.
// The Tendermint error body is the bare text "Internal Error" for a request that is not one JSON
// object (a batch, a malformed frame), with no guid; a frame gets the JSON-RPC error instead.
func jsonFrameErrorBody(errorBody func(errMasking string, requestBody []byte) []byte) func(errMasking string, requestBody []byte) []byte {
	return func(errMasking string, requestBody []byte) []byte {
		if body := errorBody(errMasking, requestBody); json.Valid(body) {
			return body
		}
		return convertToJsonRpcError(errMasking, requestBody)
	}
}

// withCallersID is body, a JSON-RPC error object the router wrote for a WebSocket frame, under the
// caller's id (MAG-4478). Many requests share one socket, so the error templates' own id (1, -1)
// would answer a different request the client may have sent with that id. The id is read the way
// the POST reply reads it (jsonRPCReplyTo): a UTF-8 byte order mark dropped, then encoding/json, so
// the frame and the POST reply carry the same id. A request with no id of its own, a batch or a
// body that is not valid JSON gets null (JSON-RPC 2.0 §5). Any other body (a batch reply) is
// returned as is.
func withCallersID(body, requestBody []byte) []byte {
	if !gjson.GetBytes(body, "error").IsObject() {
		return body
	}
	id := requestIDOrNull(bytes.TrimSpace(rpcInterfaceMessages.TrimUTF8BOM(requestBody)))
	out, err := sjson.SetRawBytes(body, "id", id)
	if err != nil {
		return body
	}
	return out
}

// withGUIDInErrorData is body, a JSON-RPC error object the router wrote, with guid in error.data,
// where the WebSocket rule puts it (MAG-4478). An error.data object gets a guid member unless it
// has one; a text error.data (the parse error's sentence) moves under error.data.error, the member
// the router's masked error keeps its sentence in (convertToJsonRpcError); no error.data becomes
// {"guid": ...}. Any other body (a batch reply, which carries its guid already) is returned as is.
func withGUIDInErrorData(body []byte, guid string) []byte {
	if guid == "" || !gjson.GetBytes(body, "error").IsObject() {
		return body
	}
	data := gjson.GetBytes(body, "error.data")
	var (
		out []byte
		err error
	)
	switch {
	case data.IsObject():
		if data.Get("guid").Exists() {
			return body
		}
		out, err = sjson.SetBytes(body, "error.data.guid", guid)
	case !data.Exists() || data.Type == gjson.Null:
		out, err = sjson.SetBytes(body, "error.data", map[string]string{"guid": guid})
	default:
		out, err = sjson.SetBytes(body, "error.data", map[string]any{"error": data.Value(), "guid": guid})
	}
	if err != nil {
		return body
	}
	return out
}

// buildFailedRelayReply decides the reply for a failed relay that carries a client-facing verdict
// (MAG-4218, MAG-4481). The router is a proxy:
//
//   - An upstream answered: its status and body go back as is, on every interface, in masked mode
//     too. The body is not rewritten: no envelope, no added fields, and no GUID (that stays in
//     the Router-Guid reply header). The router forwards the caller's own request bytes, so the id
//     in a JSON-RPC body is already the caller's.
//   - No upstream answered: the router's own 502 or 504 and one sentence, in the listener's own
//     error shape. Masked mode (ReturnMaskedErrors) masks both: ok is false and the listener sends
//     its masked reply with failedRelayStatus.
//
// ok is false when the relay carries no verdict, and the listener keeps its own reply.
func buildFailedRelayReply(relayResult *common.RelayResult, guid string, requestBody []byte, shape noAnswerShape) (reply failedRelayReply, ok bool) {
	cf := relayResult.GetClientFacing()
	if cf == nil {
		return failedRelayReply{}, false
	}
	if cf.UpstreamStatus != 0 {
		return failedRelayReply{
			status:       cf.UpstreamStatus,
			body:         cf.UpstreamBody,
			contentType:  cf.UpstreamContentType,
			fromUpstream: true,
		}, true
	}
	if metrics.ReturnMaskedErrors != "false" {
		return failedRelayReply{}, false
	}
	if shape == noAnswerGraphQL {
		// The router speaks for itself here, so the sentence is its own and names no provider. The
		// transport cause carries a provider's url and address, and a url can carry an API key;
		// it stays in the router's log line, under the same guid (MAG-5119).
		return failedRelayReply{
			status:      relayResult.GetStatusCode(),
			body:        convertToGraphQLError(noProviderAnswerMessage(cf), graphQLNoProviderAnswerCode, guid),
			contentType: fiber.MIMEApplicationJSONCharsetUTF8,
			guid:        guid,
		}, true
	}
	// The sentence is the router's own text, built from the failure's code: nothing in it came
	// from the transport error, so there is nothing to redact (MAG-5200).
	message := cf.NoAnswerMessage()
	var body []byte
	switch shape {
	case noAnswerJsonRpc:
		data := map[string]any{}
		if guid != "" {
			data["guid"] = guid
		}
		if cf.RouterErrorName != "" {
			data["router_error_code"] = cf.RouterErrorCode
			data["router_error_name"] = cf.RouterErrorName
		}
		// A batch gets the error once for each request that has an id (jsonRPCReplyTo).
		errorObject := fiber.Map{"code": -32000, "message": message, "data": data}
		body = jsonRPCReplyTo(requestBody, func([]byte) any { return errorObject },
			`{"jsonrpc":"2.0","id":null,"error":{"code":-32603,"message":"Failed to marshal error response"}}`)
	default:
		body = convertToJsonError(message)
	}
	return failedRelayReply{status: relayResult.GetStatusCode(), body: body, contentType: fiber.MIMEApplicationJSONCharsetUTF8}, true
}

// grpcNoAnswerStatus is the router's own gRPC status when no provider answered (MAG-5130):
// UNAVAILABLE, or DEADLINE_EXCEEDED when a provider timed out and none answered, with the GraphQL
// sentence. Like the HTTP reply it names no provider, no address and no transport error, which stay
// in the router's log under the request's guid. ok is false when the relay carries no such
// verdict, and in masked mode, where the listener keeps its masked reply, as the HTTP listeners do.
func grpcNoAnswerStatus(relayResult *common.RelayResult) (st *status.Status, ok bool) {
	cf := relayResult.GetClientFacing()
	if cf == nil || cf.UpstreamStatus != 0 || metrics.ReturnMaskedErrors != "false" {
		return nil, false
	}
	code := codes.Unavailable
	if cf.TimedOut {
		code = codes.DeadlineExceeded
	}
	return status.New(code, noProviderAnswerMessage(cf)), true
}

// noProviderAnswerMessage is the router's no-answer sentence on GraphQL and gRPC. It names the
// request's timeout when every provider timed out, and nothing else: no provider, no address, no
// transport error.
func noProviderAnswerMessage(cf *common.ClientFacingError) string {
	if cf.TimedOut {
		if cf.Timeout > 0 {
			return "no provider answered within " + cf.Timeout.String()
		}
		return "no provider answered within the request's timeout"
	}
	return "no provider answered the request"
}

// failedRelayStatus is the status of a failed relay's reply when buildFailedRelayReply did not
// build it. A masked no-answer is masked in its status too, so it reads 500 like any other masked
// router error.
func failedRelayStatus(relayResult *common.RelayResult) int {
	if cf := relayResult.GetClientFacing(); cf != nil && cf.UpstreamStatus == 0 {
		return fiber.StatusInternalServerError
	}
	if status := relayResult.GetStatusCode(); status != 0 {
		return status
	}
	return fiber.StatusInternalServerError
}

// sendFailedRelayReply writes a reply buildFailedRelayReply built.
func sendFailedRelayReply(fiberCtx *fiber.Ctx, reply failedRelayReply, metadata []pairingtypes.Metadata) error {
	fiberCtx.Status(reply.status)
	if reply.contentType != "" {
		fiberCtx.Set(fiber.HeaderContentType, reply.contentType)
	} else if reply.fromUpstream {
		// The upstream sent no Content-Type: do not label its body as JSON on its behalf.
		fiberCtx.Response().Header.Del(fiber.HeaderContentType)
	}
	if len(reply.headers) > 0 {
		metadata = append(append([]pairingtypes.Metadata(nil), metadata...), reply.headers...)
	}
	if reply.guid != "" {
		// Last, so it wins over a Router-Guid among the relay's own reply headers.
		metadata = append(append([]pairingtypes.Metadata(nil), metadata...), pairingtypes.Metadata{Name: common.GUID_HEADER_NAME, Value: reply.guid})
	}
	return addHeadersAndSendBytes(fiberCtx, metadata, reply.body)
}

// loggedReply is the reply as the request log records it: capped, and redacted, as any other
// log field. The cap redacts what it cuts (parser.CapStringLen); the log layer redacts the rest.
func loggedReply(body string) string {
	return parser.CapStringLen(body)
}

func marshalOr(value any, fallback string) []byte {
	out, err := json.Marshal(value)
	if err != nil {
		return []byte(fallback)
	}
	return out
}

// requestIDOrNull extracts the caller's id so the reply correlates; null when absent or unparseable.
func requestIDOrNull(requestBody []byte) json.RawMessage {
	if len(requestBody) > 0 {
		var probe struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(requestBody, &probe); err == nil && len(probe.ID) > 0 {
			return probe.ID
		}
	}
	return json.RawMessage("null")
}

// requestErrorAnswer is a listener's own answer to one error it names, for failedRelayShape's
// requestError; ok false when err is not that error.
type requestErrorAnswer func(err error) (status int, body []byte, ok bool)

// firstRequestError is the first of answers that answers err.
func firstRequestError(answers ...requestErrorAnswer) func(err error) (int, []byte, bool) {
	return func(err error) (int, []byte, bool) {
		for _, answer := range answers {
			if status, body, ok := answer(err); ok {
				return status, body, true
			}
		}
		return 0, nil, false
	}
}

// jsonRPCBatchTooLarge answers a batch over the operator's size limit with 429.
func jsonRPCBatchTooLarge(err error) (int, []byte, bool) {
	if !errors.Is(err, ErrBatchRequestSizeExceeded) {
		return 0, nil, false
	}
	return fiber.StatusTooManyRequests, marshalOr(common.JsonRpcBatchSizeExceededError, ""), true
}

// jsonRPCBatchRefused answers a batch the chain cannot take (an XRPL submit inside one). The node
// itself would refuse it with a 400, so the caller gets the same verdict, as a JSON-RPC invalid
// request. JSON-RPC only: Tendermint batches carry no chain rule that refuses them.
func jsonRPCBatchRefused(err error) (int, []byte, bool) {
	if !errors.Is(err, rpcInterfaceMessages.ErrJsonrpcBatchRefused) {
		return 0, nil, false
	}
	refused := common.JsonRpcInvalidRequestError
	refused.Error.Data = rpcInterfaceMessages.ErrJsonrpcBatchRefused.Error()
	return fiber.StatusBadRequest, marshalOr(refused, ""), true
}

// jsonRPCMethodNotFound answers an api the spec does not declare with JSON-RPC's method-not-found
// error.
func jsonRPCMethodNotFound(err error) (int, []byte, bool) {
	if !errors.Is(err, common.APINotSupportedError) {
		return 0, nil, false
	}
	return fiber.StatusOK, marshalOr(common.JsonRpcMethodNotFoundError, ""), true
}

// jsonRPCParseError answers a body the JSON-RPC parser could not read as JSON with JSON-RPC's parse
// error. The parser reads with goccy/go-json, so its SyntaxError is that package's.
func jsonRPCParseError(err error) (int, []byte, bool) {
	if _, ok := err.(*gojson.SyntaxError); !ok {
		return 0, nil, false
	}
	return fiber.StatusOK, marshalOr(common.JsonRpcParseError, ""), true
}

// jsonRPCFailedRelay is how the JSON-RPC listener answers a failed request, over POST and over
// WebSocket. The error body is a JSON-RPC 2.0 error object under the caller's id
// (convertToJsonRpcError).
var jsonRPCFailedRelay = failedRelayShape{
	requestError: firstRequestError(jsonRPCBatchTooLarge, jsonRPCBatchRefused, jsonRPCMethodNotFound, jsonRPCParseError),
	noAnswer:     noAnswerJsonRpc,
	errorBody:    convertToJsonRpcError,
}

// tendermintRPCFailedRelay is how the Tendermint RPC listener answers a failed JSON-RPC request,
// over POST and over WebSocket.
var tendermintRPCFailedRelay = failedRelayShape{
	requestError: firstRequestError(jsonRPCBatchTooLarge, jsonRPCMethodNotFound),
	noAnswer:     noAnswerJsonRpc,
	errorBody: func(errMasking string, requestBody []byte) []byte {
		return []byte(rpcInterfaceMessages.ConvertToTendermintError(errMasking, requestBody))
	},
}

// jsonErrorBody is the {"error": "..."} error body of the GraphQL and Tendermint GET listeners
// (convertToJsonError).
func jsonErrorBody(errMasking string, _ []byte) []byte {
	return convertToJsonError(errMasking)
}
