package chainlib

import (
	"bytes"
	"encoding/json"
	"errors"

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

// noAnswerShape is the error body of the router's own reply when no node answered, for a listener
// without router replies of its own (failedRelayShape.routerReply): GraphQL's. REST, JSON-RPC and
// Tendermint RPC write their own (restFailedRelayReply, jsonRPCFailedRelayReply).
type noAnswerShape int

const (
	// noAnswerNone is a shape with no no-answer reply of its own: the listener keeps its masked
	// reply. No listener uses it; it is the zero value of a socket built without a shape.
	noAnswerNone noAnswerShape = iota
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
	// encoding is the upstream's own bytes in their Content-Encoding, for a body decoded from them:
	// sendFailedRelayReply sends them in body's place, with that coding, while body is still the body
	// they decoded to (common.UpstreamEncoding.Reply, MAG-6466). The zero value sends body as it is.
	encoding common.UpstreamEncoding
	// fromUpstream is true when the body is the upstream's answer rather than the router's text.
	fromUpstream bool
	// guid, when set, is also sent as Router-Guid, after the relay's own reply headers, so the header
	// always equals the guid the body carries (the GraphQL shape, and a refused request).
	guid string
	// listenerAnswer is true for a refusal the listener answered before MAG-5247 too (a parse error,
	// a batch over the size limit or one the chain does not take; jsonRPCRouterReply.listenerAnswer).
	// The HTTP handlers write no failure line for it, as before MAG-4478.
	listenerAnswer bool
	// headers are sent after the relay's own reply headers: the Router-Write-Outcome of a refused
	// request that holds a write, which no relay result carries (jsonRPCRefusalFor). A WebSocket
	// frame has none: its error.data carries the same.
	headers []pairingtypes.Metadata
}

// failedRelayShape is how a listener answers a request that failed. One value serves the
// listener's HTTP handler and its WebSocket frames alike (MAG-4478), so a change to an answer is
// made once and both transports get it.
type failedRelayShape struct {
	// noAnswer is the shape of the router's own 502/504 when no node answered (MAG-4481).
	noAnswer noAnswerShape
	// errorBody builds the listener's error body around the router's masked error envelope.
	errorBody func(errMasking string, requestBody []byte) []byte
	// frameOnly is set on WebSocket, where a reply is a frame with no status and no headers. An
	// upstream answer that is not JSON-RPC (a bare 429, an HTML page) has no frame form there, so
	// the router's own error goes instead (MAG-4478, the known gap).
	frameOnly bool
	// routerReply, when set, is the whole answer: the listener writes every reply of its own in one
	// shape and decides it from err itself (REST, restFailedRelayReply; JSON-RPC and Tendermint RPC,
	// over HTTP and in a WebSocket frame, jsonRPCFailedRelayReply). noAnswer and errorBody are then
	// not read. frame is shape.frameOnly.
	routerReply func(relayResult *common.RelayResult, err error, guid string, requestBody []byte, frame bool, logger *metrics.RPCConsumerLogs) failedRelayReply
}

// failedRelayReplyFor is the reply to a request that failed with err, on every listener and every
// transport that relays one. relayResult is nil when the request failed before it was relayed (a
// parse error). A listener with router replies of its own (shape.routerReply: REST, JSON-RPC,
// Tendermint RPC) decides the whole reply. Otherwise (GraphQL), in order:
//
//   - the router refused the request itself (refusedRequestMessage): a 400 with one fixed sentence,
//     never err's text, in masked mode too;
//   - an upstream answered, or none did (buildFailedRelayReply);
//   - a failure that carries a sentence of the router's (routerSentenceOf), such as a
//     router-select-provider pin the router cannot use, a cross-validation it cannot staff or an
//     empty pool: that sentence alone in the listener's error body, in masked mode too, as the gRPC
//     listener answers it, with the request's guid in Router-Guid. The fields the router logs beside
//     the sentence stay in its log line;
//   - anything else: the router's masked error envelope in the listener's error body.
//
// On WebSocket (shape.frameOnly) every error the router wrote itself is a JSON-RPC error object
// under the caller's id (withCallersID), with the request's guid in error.data
// (withGUIDInErrorData): a frame has no Router-Guid header to carry it.
func failedRelayReplyFor(relayResult *common.RelayResult, err error, guid string, requestBody []byte, shape failedRelayShape, logger *metrics.RPCConsumerLogs) failedRelayReply {
	reply := failedRelayReplyOf(relayResult, err, guid, requestBody, shape, logger)
	if shape.frameOnly && !reply.fromUpstream {
		reply.body = withCallersID(withGUIDInErrorData(reply.body, guid), requestBody)
	}
	return reply
}

func failedRelayReplyOf(relayResult *common.RelayResult, err error, guid string, requestBody []byte, shape failedRelayShape, logger *metrics.RPCConsumerLogs) failedRelayReply {
	if shape.routerReply != nil {
		return shape.routerReply(relayResult, err, guid, requestBody, shape.frameOnly, logger)
	}
	if message, ok := refusedRequestMessage(err); ok {
		return failedRelayReply{status: fiber.StatusBadRequest, body: shape.errorBody(refusalEnvelope(message, guid), requestBody), guid: guid}
	}
	sentence, hasSentence := routerSentenceOf(err)
	var errMasking string
	if hasSentence {
		errMasking = logger.GetUniqueGuidResponseWithMessage(err, sentence, guid)
	} else {
		errMasking = logger.GetUniqueGuidResponseForError(err, guid)
	}
	if reply, ok := buildFailedRelayReply(relayResult, guid, shape.noAnswer); ok {
		return reply
	}
	reply := failedRelayReply{status: failedRelayStatus(relayResult), body: shape.errorBody(errMasking, requestBody)}
	if hasSentence {
		reply.guid = guid
	}
	return reply
}

// routerSentenceOf is the outermost sentence of the router's that err carries (common.RouterSentence),
// the one the gRPC listener answers it with (grpcRelayFailedReply): "Selected provider not
// available" for a pin the router cannot use, "No pairings available." for an empty pool, or a
// cross-validation refusal's own sentence. Each is fixed words; the fields the router logs beside
// it are not part of it. ok is false for a failure that carries none.
func routerSentenceOf(err error) (sentence string, ok bool) {
	var routerSentence common.RouterSentence
	if !errors.As(err, &routerSentence) {
		return "", false
	}
	return routerSentence.RouterSentence(), true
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
// has one; a text error.data moves under error.data.error; no error.data becomes {"guid": ...}. Any other body (a batch reply, which carries its guid already) is returned as is.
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
//     in a JSON-RPC body is already the caller's. A body in a content coding goes in that coding,
//     or decoded when anything changed it after it was decoded, a masked secret included, and the
//     upstream's Retry-After goes with it as it came (upstreamFailedRelayReply, MAG-6466).
//   - No upstream answered: on GraphQL (noAnswerGraphQL), the router's own 502 or 504 and one
//     sentence; a shape with no no-answer reply of its own keeps the listener's reply. Masked mode
//     (ReturnMaskedErrors) masks both: ok is false and the listener sends its masked reply with
//     failedRelayStatus.
//
// ok is false when the relay carries no verdict, and the listener keeps its own reply.
func buildFailedRelayReply(relayResult *common.RelayResult, guid string, shape noAnswerShape) (reply failedRelayReply, ok bool) {
	cf := relayResult.GetClientFacing()
	if cf == nil {
		return failedRelayReply{}, false
	}
	if cf.UpstreamStatus != 0 {
		return upstreamFailedRelayReply(cf), true
	}
	if metrics.ReturnMaskedErrors != "false" {
		return failedRelayReply{}, false
	}
	if shape != noAnswerGraphQL {
		return failedRelayReply{}, false
	}
	// The router speaks for itself here, so the sentence is its own and names no provider. The
	// transport cause carries a provider's url and address, and a url can carry an API key; it stays
	// in the router's log line, under the same guid (MAG-5119).
	return failedRelayReply{
		status:      relayResult.GetStatusCode(),
		body:        convertToGraphQLError(noProviderAnswerMessage(cf), graphQLNoProviderAnswerCode, guid),
		contentType: fiber.MIMEApplicationJSONCharsetUTF8,
		guid:        guid,
	}, true
}

// upstreamFailedRelayReply is the HTTP reply that forwards cf's upstream answer as it came: its
// status, its Content-Type, its Retry-After as it sent it (rulebook Part I R-A: "Retry-After is
// always on that list and is forwarded as is"), and its body. The body goes in the upstream's own
// coding while it is the body as decoded, and decoded otherwise (encoding, MAG-6466). A WebSocket
// frame carries cf.UpstreamBody instead: it has no header to name a coding.
func upstreamFailedRelayReply(cf *common.ClientFacingError) failedRelayReply {
	reply := failedRelayReply{
		status:       cf.UpstreamStatus,
		body:         cf.UpstreamBody,
		contentType:  cf.UpstreamContentType,
		encoding:     cf.UpstreamEncoding,
		fromUpstream: true,
	}
	if cf.UpstreamRetryAfter != "" {
		reply.headers = []pairingtypes.Metadata{{Name: fiber.HeaderRetryAfter, Value: cf.UpstreamRetryAfter}}
	}
	return reply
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

// sendFailedRelayReply writes a failed relay's reply. untyped is the listener's reading of a node's
// body that came with no Content-Type (httpRelaySpec.untypedReplyContentType), nil for none.
func sendFailedRelayReply(fiberCtx *fiber.Ctx, reply failedRelayReply, metadata []pairingtypes.Metadata, untyped func(body []byte) string) error {
	fiberCtx.Status(reply.status)
	// Decided here, on the body about to be sent: the upstream's own bytes go in its coding only while
	// the body is still the body they decoded to, so no change made to it on the way here goes out
	// under a coding its bytes are not in (MAG-6466).
	body, contentEncoding := reply.encoding.Reply(reply.body)
	if contentEncoding != "" {
		// The upstream's bytes in the upstream's coding go with its Content-Encoding, and the listener
		// reads them as an encoded reply, as it reads a relayed one (labelUntypedReply).
		metadata = append(append([]pairingtypes.Metadata(nil), metadata...), pairingtypes.Metadata{Name: fiber.HeaderContentEncoding, Value: contentEncoding})
	}
	if reply.contentType != "" {
		fiberCtx.Set(fiber.HeaderContentType, reply.contentType)
	} else if reply.fromUpstream {
		var labelled bool
		if metadata, labelled = labelUntypedReply(fiberCtx, untyped, metadata, body); !labelled {
			// The upstream sent no Content-Type and the listener reads none off the body: the body is
			// not labelled as JSON on the upstream's behalf.
			fiberCtx.Response().Header.Del(fiber.HeaderContentType)
		}
	}
	if len(reply.headers) > 0 {
		metadata = append(append([]pairingtypes.Metadata(nil), metadata...), reply.headers...)
	}
	if reply.guid != "" {
		// Last, so it wins over a Router-Guid among the relay's own reply headers.
		metadata = append(append([]pairingtypes.Metadata(nil), metadata...), pairingtypes.Metadata{Name: common.GUID_HEADER_NAME, Value: reply.guid})
	}
	return addHeadersAndSendBytes(fiberCtx, metadata, body)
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

// jsonRPCFailedRelay is how the JSON-RPC listener answers a failed request, over POST and over
// WebSocket: the router's own replies (jsonRPCFailedRelayReply, MAG-5247).
var jsonRPCFailedRelay = failedRelayShape{routerReply: jsonRPCFailedRelayReply}

// tendermintRPCFailedRelay is how the Tendermint RPC listener answers a failed JSON-RPC request,
// over POST and over WebSocket: JSON-RPC's replies (jsonRPCFailedRelayReply, MAG-5247), the router's
// codes in place of Tendermint's 555.
var tendermintRPCFailedRelay = failedRelayShape{routerReply: jsonRPCFailedRelayReply}

// jsonErrorBody is the {"error": "..."} error body of the GraphQL listener (convertToJsonError): the
// one listener left without router replies of its own.
func jsonErrorBody(errMasking string, _ []byte) []byte {
	return convertToJsonError(errMasking)
}
