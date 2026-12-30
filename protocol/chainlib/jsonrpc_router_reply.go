package chainlib

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strconv"
	"strings"

	gojson "github.com/goccy/go-json"
	"github.com/gofiber/fiber/v3"
	"github.com/valyala/fasthttp"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
)

// The JSON-RPC and Tendermint RPC listeners' own replies over HTTP (MAG-5247; Part I R-C, the
// JSON-RPC chapter's sections 1, 2.1 and 4, Appendix F row F1). Whenever the router answers such a
// request itself, rather than forwarding a node's answer, the body is a JSON-RPC 2.0 error object:
// the router's code (RouterReplyCodes, -32090 to -32099; never -32000, which clients read as a
// node's error, and never Tendermint's 555), one plain sentence, and error.data with router_error
// (the code's name) and the request's guid, the value Router-Guid carries. The sentence names no
// provider, no address and no transport or internal error: those stay in the router's log line under
// the same guid.
//
//	The body is not JSON, a Tendermint POST with no body           400   -32700 [1]
//	The body is JSON but no request (a number, a string, an array
//	of them), an empty batch, a request that names no method (a
//	Tendermint GET of the root too) or a batch no request of which
//	names one, a batch over the size limit, a batch the chain does
//	not take, a batch whose requests need different add-ons, a path
//	no collection of the spec serves, a method the spec switches
//	off, a named provider not configured, unusable cross-validation
//	headers, cross-validation only the caller's own headers make
//	impossible, a subscription method sent over HTTP or a batch
//	that holds one                                                 400   REQUEST_REFUSED [1]
//	GET without a WebSocket upgrade, HEAD, PUT, PATCH, DELETE,
//	TRACE, CONNECT, a method the web framework does not know
//	(JSON-RPC)                                                     405   REQUEST_REFUSED, Allow: POST
//	DELETE, PUT, PATCH, an unknown method (Tendermint RPC)         405   REQUEST_REFUSED, Allow [2]
//	/ws or /websocket without a WebSocket upgrade (JSON-RPC; any
//	verb but GET and HEAD on Tendermint RPC)                       405   REQUEST_REFUSED, the Allow above
//	GET or HEAD to /ws or /websocket without a WebSocket upgrade
//	(Tendermint RPC, which serves GET)                             426   REQUEST_REFUSED, Upgrade: websocket
//	A body or a header block over the size limit                   400   REQUEST_REFUSED
//	The pinned provider cannot be asked or has already failed, a
//	router-providers-block that excludes every provider            [3]   PROVIDER_UNAVAILABLE [5]
//	No provider can serve the request, cross-validation the
//	providers cannot staff                                         503   NO_PROVIDERS
//	No provider answered: refused, dropped, nothing to forward     502   NO_PROVIDER_ANSWER
//	No provider answered: timed out                                504   NO_PROVIDER_ANSWER
//	Cross-validation: the providers disagreed, too few answered    [3]   NO_PROVIDER_ANSWER
//	A write whose outcome is unknown                               200   OUTCOME_UNKNOWN [4]
//	Anything else, which the router did not expect                 500   ROUTER_FAULT
//
// [1] A refusal of the request as a whole: one error object under the caller's id, null for a
// batch and for a body with no id. -32700 is JSON-RPC's own parse error, the one code Part I R-C
// keeps; error.data.router_error says REQUEST_REFUSED beside it. A method the spec does not list is
// no refusal: it is relayed as a read on any path a collection serves (Part I section 1, "Unknown
// methods"), and a node's refusal of it is forwarded. Nor is an element of a batch that names no
// method (null, or an object with no method) beside a request that names one: the batch is relayed,
// that element reaches the node as the caller wrote it (Part I R-A), and the node's -32600 for it
// is the caller's error (section 1). A batch with a member that is neither an object nor null (a
// number, a string, true or false, an array) is still no request, as the parser has always read it.
// A write refused so is still a 400 (Part I: REQUEST_REFUSED is 400 everywhere, write or not), and
// its error.data also carries write_outcome not_sent and its tx_hash (refusedWriteFields). A
// request refused while it was parsed states it too when the parser knows it holds a write (a batch
// across add-ons, a method the spec switches off, a batch over the size limit or one the chain does
// not take): write_outcome not_sent, and Router-Write-Outcome with one value per request
// (RequestWritesError).
// [2] The methods the listener serves: GET, HEAD, POST.
// [3] The status the relay chose when it chose one, as before; 500 otherwise.
// [4] A write's own reply is built where the write is judged (rpcsmartrouter's writeOutcomeReply)
// and forwarded as an answer; this row is the listener's fallback for one that reaches it bare.
// [5] A block of every provider the request could be sent to is no refused request: Part I R-C and
// R-Q read it as a provider that cannot be asked, PROVIDER_UNAVAILABLE, not_sent on a write. A write
// gets the router's 200 not-sent write reply, which the write path builds with this code; a read gets
// this row's reply, at the status the pin's PROVIDER_UNAVAILABLE gets, [3]: R-C names no status for
// it, and its list of statuses (400, 405, 429, 503, 504, 502, 500) has no row for it. REST answers the
// block with 400 REQUEST_REFUSED instead: that is #919's merged behaviour (ticket 5255), not
// one of the questions Avi decided on it, and it differs from R-C.
//
// Every other reply of the router's own, one that answers a request it relayed, answers each
// request of a batch that has an id, under that id, in the batch's order (jsonRPCReplyTo). A
// Tendermint GET has no body and no id: its replies carry "id": -1 (Part I R-C). A node's answer is
// forwarded as it came, as before. Masked mode (metrics.ReturnMaskedErrors) changes none of these:
// each sentence is the router's own text, with nothing in it to mask.
//
// A WebSocket frame gets the same error object (MAG-4478: a frame answers as a POST of the same
// request does), without the status and the headers a frame does not have: failedRelayReplyFor puts
// it under the caller's id with the guid in error.data, where this reply already has them. A node's
// answer that is not JSON-RPC (an HTML page, a bare 429) has no frame form: the frame is
// NO_PROVIDER_ANSWER instead (MAG-4478's known gap).

// The router's refusals of a JSON-RPC or Tendermint RPC body for its shape, before any provider is
// asked: the listener answers each with 400 and REQUEST_REFUSED.
var (
	// ErrJsonRPCNotARequest is a body that is JSON but not a request object or a batch of them: a
	// number, a string, or an array with a member the parser cannot read as a request (a number, a
	// string, true or false, an array, an object whose members it cannot read).
	ErrJsonRPCNotARequest = errors.New("the body is not a JSON-RPC request object or a batch of them")
	// ErrJsonRPCEmptyBatch is an empty batch, "[]".
	ErrJsonRPCEmptyBatch = errors.New("the batch is empty")
	// ErrJsonRPCRequestNamesNoMethod is a request with no method, or a batch none of whose elements
	// names one: there is nothing to send it as, so it is not relayed. An element of a batch that
	// names no method beside one that does is no refusal (parseJsonRPCRequests).
	ErrJsonRPCRequestNamesNoMethod = errors.New("the request names no method")
	// ErrBatchSpansAddOns is a batch whose requests need different add-ons: no one provider is
	// asked for all of them.
	ErrBatchSpansAddOns = errors.New("the batch holds requests that need different add-ons")
)

// JSONRPCPathNotServedError is a JSON-RPC request the parser could place on no collection: a method
// the spec does not list, sent on no path of a spec whose collections all sit on internal paths, more
// than one of them (Avalanche's /C/avax, /C/rpc, /P, /X). It matches no single internal path, so Part
// I R-C refuses it with 400, the ambiguity named: the reply names the paths. A method the spec lists
// goes to the path that lists it, a spec with one internal path sends every request there (R-C: "a
// one-path spec forwards it to that path"), and on any path a collection serves a method the spec
// does not list is relayed as a read (section 1, "Unknown methods"). A spec switched off serves no
// path, and every request to it lands here. It is common.APINotSupportedError.
type JSONRPCPathNotServedError struct {
	// Served is the paths the spec's base collections serve, sorted; empty when it serves none.
	Served []string
	err    error
}

func (e *JSONRPCPathNotServedError) Error() string {
	return "no collection serves the request's path (served: " + strings.Join(e.Served, ", ") + "): " + e.err.Error()
}

func (e *JSONRPCPathNotServedError) Unwrap() error {
	return e.err
}

// sentence is the reply's sentence: it names the paths the caller can send the request to.
func (e *JSONRPCPathNotServedError) sentence() string {
	if len(e.Served) == 0 {
		return "This router serves no JSON-RPC request for this chain."
	}
	return "This path is not served: send the request to one of " + strings.Join(e.Served, ", ") + "."
}

// parseJsonRPCRequests is the requests a JSON-RPC or Tendermint RPC body holds, the way both parsers
// read one (rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag), and whether it is a batch. A body that
// is not JSON keeps the parser's own error, which is JSON-RPC's parse error; any other body the
// router does not relay is one of the refusals above.
//
// On a refusal of a body that is JSON, msgs is still each request the router can read, one per
// element in the client's order, an element that is no request object read as one with no method:
// the caller looks up which of them are writes, so the refusal states their outcome (Part I R-C, "A
// refused batch gets one JSON-RPC error object ... with data.write_outcome: not_sent when it holds a
// write"; withRequestWrites). That holds for a body that is no array too, and for a request whose other
// members the parser cannot read: only an element that names no method cannot be told to be a write.
func parseJsonRPCRequests(data []byte) (msgs []rpcInterfaceMessages.JsonrpcMessage, isBatch bool, err error) {
	msgs, isBatch, err = rpcInterfaceMessages.ParseJsonRPCMsgWithBatchFlag(data)
	if err != nil {
		var syntaxErr *gojson.SyntaxError
		if errors.As(err, &syntaxErr) {
			return nil, isBatch, err
		}
		return readableRequests(data), isBatch, fmt.Errorf("%w: %w", ErrJsonRPCNotARequest, err)
	}
	if len(msgs) == 0 {
		return nil, isBatch, ErrJsonRPCEmptyBatch
	}
	// An element of a batch that names no method (null, or an object with no method) beside one
	// that does is an element the router can see is not a valid Request object: the batch is
	// relayed, that element goes to the node as the caller wrote it, and the node's -32600 for it
	// is the caller's error (rulebook Part I R-A and section 1). Only a request with no method, or
	// a batch none of whose elements names one, is refused: nothing in it names what to send. A
	// batch with a member that is neither an object nor null (a number, a string, true or false, an
	// array) does not get here: the parser refuses it whole, as it always has
	// (ErrJsonRPCNotARequest).
	for idx := range msgs {
		if msgs[idx].Method != "" {
			return msgs, isBatch, nil
		}
	}
	return msgs, isBatch, ErrJsonRPCRequestNamesNoMethod
}

// readableRequests is each request of a body the parser refused as a whole, read on its own: each
// element of a batch, or the one body that is no array. An element whose other members the parser
// cannot read ("jsonrpc": 2.0, a string "error") still names its method; an element that is no request
// object (a number, a string, null), or whose method is no string, is one with no method.
func readableRequests(data []byte) []rpcInterfaceMessages.JsonrpcMessage {
	body := rpcInterfaceMessages.TrimUTF8BOM(data)
	var elements []json.RawMessage
	if json.Unmarshal(body, &elements) != nil {
		elements = []json.RawMessage{body}
	}
	msgs := make([]rpcInterfaceMessages.JsonrpcMessage, len(elements))
	for idx, element := range elements {
		msgs[idx] = readableRequest(element)
	}
	return msgs
}

// readableRequest is element read as the parser reads a request when it can; otherwise only its method,
// which is all the refusal needs to tell a write (withRequestWrites).
func readableRequest(element json.RawMessage) rpcInterfaceMessages.JsonrpcMessage {
	var msg rpcInterfaceMessages.JsonrpcMessage
	if json.Unmarshal(element, &msg) == nil {
		return msg
	}
	var named struct {
		Method string `json:"method"`
	}
	if json.Unmarshal(element, &named) == nil {
		return rpcInterfaceMessages.JsonrpcMessage{Method: named.Method}
	}
	return rpcInterfaceMessages.JsonrpcMessage{}
}

// jsonRPCRouterReply is one reply the JSON-RPC or Tendermint RPC listener writes itself.
type jsonRPCRouterReply struct {
	status int
	// code is the router error error.data.router_error names; jsonRPCCode, when set, is the error's
	// code in its place (JSON-RPC's own -32700, the parse error).
	code        RouterReplyCode
	jsonRPCCode int
	message     string
	// wholeRequest is a refusal of the request as a whole: one error object under the caller's id,
	// null for a batch. Otherwise each request of a batch that has an id gets the error.
	wholeRequest bool
	// listenerAnswer is a refusal the listener answered before MAG-5247 too, with no failure line
	// (failedRelayReply.listenerAnswer).
	listenerAnswer bool
	// fields are put in error.data beside router_error and the guid: a refused write's outcome and
	// hash (refusedWriteFields).
	fields map[string]string
	// headers are the reply's own headers: a refused request's Router-Write-Outcome when no relay
	// result carries one (parsedRequestWriteOutcome).
	headers []pairingtypes.Metadata
}

// errorCode is the code r's error object carries.
func (r jsonRPCRouterReply) errorCode() int {
	if r.jsonRPCCode != 0 {
		return r.jsonRPCCode
	}
	return r.code.Code
}

// body is r's body for requestBody, the caller's request: uri is a Tendermint GET, which has no id.
func (r jsonRPCRouterReply) body(requestBody []byte, guid string, uri bool) []byte {
	fields := make(map[string]string, len(r.fields)+1)
	for name, value := range r.fields {
		fields[name] = value
	}
	fields["guid"] = guid
	element := RouterReplyElement{Code: r.code, Message: r.message, Fields: fields}
	errorObject := fiber.Map{"code": r.errorCode(), "message": r.message, "data": element.data()}
	if uri {
		return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": json.RawMessage("-1"), "error": errorObject}, routerReplyMarshalFailed)
	}
	if r.wholeRequest {
		return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": wholeRequestID(requestBody), "error": errorObject}, routerReplyMarshalFailed)
	}
	if body := jsonRPCReplyTo(requestBody, func([]byte) any { return errorObject }, routerReplyMarshalFailed); body != nil {
		return body
	}
	// A batch of notifications gets no reply object; an empty body says nothing, so the error goes
	// once, under id null.
	return marshalOr(fiber.Map{"jsonrpc": "2.0", "id": json.RawMessage("null"), "error": errorObject}, routerReplyMarshalFailed)
}

// failedRelayReply is r for the request whose guid is guid, with Router-Guid set to the guid the body
// carries.
func (r jsonRPCRouterReply) failedRelayReply(requestBody []byte, guid string, uri bool) failedRelayReply {
	return failedRelayReply{
		status:         r.status,
		body:           r.body(requestBody, guid, uri),
		contentType:    fiber.MIMEApplicationJSONCharsetUTF8,
		guid:           guid,
		listenerAnswer: r.listenerAnswer,
		headers:        r.headers,
	}
}

// wholeRequestID is the id of a refusal of requestBody as a whole: null for a batch, a body that is
// not JSON and a body with no id, and the caller's own id otherwise.
func wholeRequestID(requestBody []byte) json.RawMessage {
	trimmed := bytes.TrimSpace(rpcInterfaceMessages.TrimUTF8BOM(requestBody))
	if len(trimmed) == 0 || trimmed[0] == '[' {
		return json.RawMessage("null")
	}
	return requestIDOrNull(trimmed)
}

// jsonRPCFailedRelayReply is the JSON-RPC and Tendermint RPC listeners' reply to a request that
// failed with err, over POST and in a WebSocket frame (failedRelayShape.routerReply): a refusal of the
// request (jsonRPCRefusal), a node's answer forwarded as it came, or the router's own reply
// (jsonRPCRouterReplyFor).
func jsonRPCFailedRelayReply(relayResult *common.RelayResult, err error, guid string, requestBody []byte, frame bool, logger *metrics.RPCLogs) failedRelayReply {
	return jsonRPCFailedRelayReplyOf(relayResult, err, guid, requestBody, false, frame, logger)
}

// tendermintURIFailedRelayReply is jsonRPCFailedRelayReply for a Tendermint GET, which has no body
// and no id: each reply of the router's own carries "id": -1.
func tendermintURIFailedRelayReply(relayResult *common.RelayResult, err error, guid string, _ []byte, _ bool, logger *metrics.RPCLogs) failedRelayReply {
	return jsonRPCFailedRelayReplyOf(relayResult, err, guid, nil, true, false, logger)
}

func jsonRPCFailedRelayReplyOf(relayResult *common.RelayResult, err error, guid string, requestBody []byte, uri, frame bool, logger *metrics.RPCLogs) failedRelayReply {
	refusal, refused := jsonRPCRefusalFor(relayResult, err)
	if !refused && logger != nil {
		// The router's log line for the failure, under the request's guid: the reply names none of err.
		logger.GetUniqueGuidResponseForError(err, guid)
	}
	if refused {
		if !uri && errors.Is(err, ErrTendermintURINamesNoMethod) {
			// A Tendermint POST, or a WebSocket frame, with no body: the parser reads an empty body as
			// a URI request of the root, but an empty body is not JSON (J1), so the answer is the parse
			// error under id null, as for any other body that is not JSON. The status is the same 400.
			refusal = jsonRPCParseErrorReply
		}
		if errors.Is(err, ErrSubscriptionOverHTTP) && !errors.Is(err, ErrSubscriptionInBatchOverHTTP) && isBatchBody(requestBody) {
			// A batch body gets the batch's refusal whatever the error says (MAG-5279): the error names a
			// single subscription method, but the caller sent a batch, so the sentence is the batch's.
			refusal.message = subscriptionInBatchSentence
		}
		return refusal.failedRelayReply(requestBody, guid, uri)
	}
	if cf := relayResult.GetClientFacing(); cf != nil && cf.UpstreamStatus != 0 {
		if !frame {
			return upstreamFailedRelayReply(cf)
		}
		if !rpcInterfaceMessages.IsJsonrpcReply(cf.UpstreamBody) {
			// No frame form for it (MAG-4478's known gap): no provider gave an answer the router can
			// forward here.
			return jsonRPCRouterReply{status: http.StatusBadGateway, code: RouterReplyNoProviderAnswer, message: restNoAnswerMessage}.failedRelayReply(requestBody, guid, uri)
		}
		// A frame has no header to name a content coding, so it carries the body decoded (MAG-6466).
		return failedRelayReply{
			status:       cf.UpstreamStatus,
			body:         cf.UpstreamBody,
			contentType:  cf.UpstreamContentType,
			fromUpstream: true,
		}
	}
	return jsonRPCRouterReplyFor(relayResult, err).failedRelayReply(requestBody, guid, uri)
}

// refusedWriteFields is what a refused write's reply carries in error.data beside router_error and
// the guid: write_outcome not_sent and, when the router computed it, tx_hash, the values its
// Router-Write-Outcome and Router-Tx-Hash headers carry. A write the router refuses after the write
// path judged it (a router-select-provider name it does not have) is still a refusal, 400
// REQUEST_REFUSED, as on every interface, write or not (Part I, the client contract's "A write
// not_sent" row), and its body states the outcome as every reply the router writes to a write does
// (Part IV section 4, "error.data"), for a client that reads the body alone. A read, and a write
// whose headers say anything but not_sent, get none: a refused request reached no node, so not_sent
// is the only outcome it can carry. A batch's headers hold one value per request (Part I section 2,
// R-O), so a refused batch is read from the outcome its writes share (RelayResult.BatchWriteOutcome):
// its one error object carries write_outcome not_sent, as R-C gives a refused batch
// ("data.write_outcome: not_sent when it holds a write"), and no tx_hash, which names one write.
func refusedWriteFields(relayResult *common.RelayResult) map[string]string {
	if relayResult != nil && relayResult.BatchWriteOutcome != "" {
		if relayResult.BatchWriteOutcome != jsonRPCWriteOutcomeNotSent {
			return nil
		}
		return map[string]string{"write_outcome": jsonRPCWriteOutcomeNotSent}
	}
	var outcome, txHash string
	for _, md := range relayResult.GetReply().GetMetadata() {
		switch {
		case strings.EqualFold(md.Name, common.WRITE_OUTCOME_HEADER_NAME):
			outcome = md.Value
		case strings.EqualFold(md.Name, common.TX_HASH_HEADER_NAME):
			txHash = md.Value
		}
	}
	if outcome != jsonRPCWriteOutcomeNotSent {
		return nil
	}
	return map[string]string{"write_outcome": outcome, "tx_hash": txHash}
}

// jsonRPCWriteOutcomeNotSent is the Router-Write-Outcome of a write no byte of which left the router.
const jsonRPCWriteOutcomeNotSent = "not_sent"

// JSONRPCFailedRelayStatus is the HTTP status the JSON-RPC and Tendermint RPC listeners answer a
// request with that failed with err, relayResult being the result it received: the status of
// jsonRPCFailedRelayReply's reply. relay_end records it, so the event's status is the status the
// client got, the router's own refusals included.
func JSONRPCFailedRelayStatus(relayResult *common.RelayResult, err error) int {
	if refusal, ok := jsonRPCRefusalFor(relayResult, err); ok {
		return refusal.status
	}
	if cf := relayResult.GetClientFacing(); cf != nil && cf.UpstreamStatus != 0 {
		return cf.UpstreamStatus
	}
	return jsonRPCRouterReplyFor(relayResult, err).status
}

// jsonRPCRefusalFor is jsonRPCRefusal for a request that failed with err, relayResult being the
// result it received. A write refused for what the request says (a router-select-provider name the
// router does not have) stays a 400 REQUEST_REFUSED, the one router reply to a write that is not a
// 200 (Part IV section 4), and its error.data states the outcome too (refusedWriteFields).
func jsonRPCRefusalFor(relayResult *common.RelayResult, err error) (reply jsonRPCRouterReply, ok bool) {
	reply, ok = jsonRPCRefusal(err)
	if !ok {
		return reply, false
	}
	reply.fields = refusedWriteFields(relayResult)
	if reply.fields == nil {
		// Refused while it was parsed, so no relay result carries the outcome: the parser says which
		// requests are writes (RequestWritesError).
		if outcome, writes := parsedRequestWriteOutcome(err); writes {
			reply.fields = map[string]string{"write_outcome": jsonRPCWriteOutcomeNotSent}
			reply.headers = []pairingtypes.Metadata{{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: outcome}}
		}
	}
	return reply, true
}

// parsedRequestWriteOutcome is the Router-Write-Outcome of a request the router refused before any
// provider was asked, and whether it holds a write: not_sent for each write and "-" for each read, in
// the client's order (WriteOutcomeList, Part I R-O), a single request's one value alone.
func parsedRequestWriteOutcome(err error) (outcome string, holdsWrite bool) {
	var writesErr *RequestWritesError
	if !errors.As(err, &writesErr) {
		return "", false
	}
	return WriteOutcomeList(writesErr.Writes, jsonRPCWriteOutcomeNotSent), true
}

// jsonRPCRefusal is the router's reply to a request it refused, before asking any provider, for what
// the request itself says. ok is false for any other error.
func jsonRPCRefusal(err error) (reply jsonRPCRouterReply, ok bool) {
	if err == nil {
		return jsonRPCRouterReply{}, false
	}
	refused := func(message string) (jsonRPCRouterReply, bool) {
		return jsonRPCRouterReply{status: http.StatusBadRequest, code: RouterReplyRequestRefused, message: message, wholeRequest: true}, true
	}
	var syntaxErr *gojson.SyntaxError
	var pathNotServed *JSONRPCPathNotServedError
	switch {
	case errors.As(err, &syntaxErr):
		return jsonRPCParseErrorReply, true
	case errors.As(err, &pathNotServed):
		reply, ok = refused(pathNotServed.sentence())
		reply.listenerAnswer = true
		return reply, ok
	case errors.Is(err, ErrTendermintURINamesNoMethod):
		// A Tendermint GET of the root names no method (J2, "method missing"). A POST with no body
		// reaches the parser the same way and is the parse error instead (jsonRPCFailedRelayReplyOf).
		reply, ok = refused(requestNamesNoMethodMessage)
		reply.listenerAnswer = true
		return reply, ok
	case errors.Is(err, common.APINotSupportedError):
		// Any other request the parser could not place on a collection of the spec.
		reply, ok = refused("This path is not served.")
		reply.listenerAnswer = true
		return reply, ok
	case errors.Is(err, ErrBatchRequestSizeExceeded):
		reply, ok = refused(batchTooLargeMessage())
		reply.listenerAnswer = true
		return reply, ok
	case errors.Is(err, rpcInterfaceMessages.ErrJsonrpcBatchRefused):
		reply, ok = refused("This chain does not accept that request inside a batch: send it as a single request.")
		reply.listenerAnswer = true
		return reply, ok
	case errors.Is(err, ErrJsonRPCNotARequest):
		return refused("The request body is not a JSON-RPC request object or a batch of them.")
	case errors.Is(err, ErrJsonRPCEmptyBatch):
		return refused("The batch is empty.")
	case errors.Is(err, ErrJsonRPCRequestNamesNoMethod):
		return refused(requestNamesNoMethodMessage)
	case errors.Is(err, ErrBatchSpansAddOns):
		return refused("The batch holds requests that need different add-ons: send them in separate requests.")
	case errors.Is(err, ErrSubscriptionOverHTTP):
		// A subscription method sent over HTTP, or a batch that holds one, refused whole (MAG-5279; Part
		// I R-C). A batch that also holds a write states not_sent for each write (RequestWritesError).
		return refused(subscriptionRefusalSentence(err))
	}
	if errors.Is(err, routersession.ProvidersBlockedByCallerError) {
		// A router-providers-block that excludes every provider is no refused request here:
		// PROVIDER_UNAVAILABLE (jsonRPCRouterReplyFor; table note [5]). REST refuses it: #919's merged
		// behaviour (table note [5]).
		return jsonRPCRouterReply{}, false
	}
	// The refusals every HTTP interface shares: an api the spec switches off, a named provider not
	// configured, unusable cross-validation headers (restRefusal; its path rule is REST's own and
	// APINotSupportedError is answered above).
	if rest, ok := restRefusal(err); ok {
		return refused(rest.message)
	}
	return jsonRPCRouterReply{}, false
}

// jsonRPCParseErrorReply is the router's reply to a body that is not JSON (J1): JSON-RPC's parse error,
// the one router reply that keeps JSON-RPC's own code (Part I R-C: "The parse error stays -32700"),
// with REQUEST_REFUSED in error.data, under id null.
var jsonRPCParseErrorReply = jsonRPCRouterReply{
	status: http.StatusBadRequest, code: RouterReplyRequestRefused, jsonRPCCode: -32700,
	message: "Parse error: the request body is not valid JSON.", wholeRequest: true, listenerAnswer: true,
}

// requestNamesNoMethodMessage is the sentence of the refusal of a request that names no method.
const requestNamesNoMethodMessage = "Every request must name a method."

// batchTooLargeMessage is the sentence of the 400 of a batch over the operator's size limit: it names
// the limit when one is set, as it is whenever a batch is refused for its size.
func batchTooLargeMessage() string {
	if MaxBatchRequestSize > 0 {
		return "The batch holds more requests than the " + strconv.Itoa(MaxBatchRequestSize) + " the router accepts in one batch: split it."
	}
	return "The batch holds more requests than the router accepts in one batch: split it."
}

// ProvidersBlockedMessage is the sentence of the router's PROVIDER_UNAVAILABLE to a request whose own
// router-providers-block excludes every provider it could be sent to: it says only that no provider
// can be asked, never why (Part I, "Its body says only that the provider cannot be asked").
const ProvidersBlockedMessage = "No provider this request could be sent to can be asked."

// everyProviderThrottledMessage is the sentence of the router's 429 when every provider it asked
// refused the request for rate and none sent back an answer the router can forward.
const everyProviderThrottledMessage = "Every provider asked is rate-limiting requests: try again later."

// jsonRPCRouterReplyFor is the router's own reply to a request no node's answer settled: the rules
// every HTTP interface shares (restRouterReplyFor), each sentence as REST's, except that
//
//   - a write whose outcome is unknown is an HTTP 200 on JSON-RPC and Tendermint RPC (MAG-5061 item
//     5), whose clients read the error object;
//   - the relay's verdict that every provider asked refused the request for rate, when none sent back
//     an answer to forward (RelayProcessor's buildFailureResult puts 429 on such a result: a 429 on a
//     WebSocket handshake), keeps its 429, as a forwarded 429 does (Part I client contract: a 429,
//     401, 402 or 403 with Router-Provider-Address), with NO_PROVIDER_ANSWER beside it: the router's
//     own 429 code, CLIENT_RATE_LIMITED, is for its own per-client limit alone (decided 22 Oct, Q30);
//   - a router-providers-block that excludes every provider the request could be sent to is
//     PROVIDER_UNAVAILABLE (table note [5]), where REST refuses it.
func jsonRPCRouterReplyFor(relayResult *common.RelayResult, err error) jsonRPCRouterReply {
	if errors.Is(err, routersession.ProvidersBlockedByCallerError) {
		// Part I R-C, R-Q: a block of every provider the request could be sent to is a provider that
		// cannot be asked, at the status the pin's PROVIDER_UNAVAILABLE takes (as on main, a default).
		return jsonRPCRouterReply{status: failedRelayStatus(relayResult), code: RouterReplyProviderUnavailable, message: ProvidersBlockedMessage}
	}
	shared := restRouterReplyFor(relayResult, err)
	status, message := shared.status, shared.message
	switch {
	case shared.code == RouterReplyOutcomeUnknown:
		status = http.StatusOK
	case shared.code == RouterReplyNoProviderAnswer && status == http.StatusBadGateway && everyProviderThrottled(relayResult):
		status, message = http.StatusTooManyRequests, everyProviderThrottledMessage
	}
	return jsonRPCRouterReply{status: status, code: shared.code, message: message}
}

// everyProviderThrottled reports whether a failed relay's result is the relay's verdict that every
// provider asked refused the request for rate, with no answer to forward: status 429 and no upstream
// answer.
func everyProviderThrottled(relayResult *common.RelayResult) bool {
	if relayResult.GetStatusCode() != http.StatusTooManyRequests {
		return false
	}
	cf := relayResult.GetClientFacing()
	return cf == nil || cf.UpstreamStatus == 0
}

// jsonRPCListenerOptions puts the router's own reply on what the web framework refuses before any
// JSON-RPC or Tendermint RPC route runs, and on an error a route returns (the 405 of a method the
// listener does not serve): jsonRPCFrameworkErrorHandler.
func jsonRPCListenerOptions(cmdFlags common.CmdFlags, chainID string) listenerAppOption {
	return listenerAppOption{
		configure: func(config *fiber.Config) {
			config.ErrorHandler = jsonRPCFrameworkErrorHandler(cmdFlags, chainID)
		},
		// Any method on /favicon.ico but GET and HEAD reaches refuseOtherFaviconMethodsJSONRPC, as on
		// REST, rather than the favicon route's bare 405.
		faviconGetOnly: true,
	}
}

// refuseOtherFaviconMethodsJSONRPC answers /favicon.ico in a method other than GET, HEAD and OPTIONS,
// which the favicon route leaves to the listener (listenerAppOption.faviconGetOnly): the router's 405
// with the favicon route's methods in Allow (GET, HEAD), REQUEST_REFUSED and Router-Guid, through
// jsonRPCFrameworkErrorHandler, as REST refuses it (refuseOtherFaviconMethods). The favicon route used
// to answer it with a bare 405 and an empty body. No provider is asked.
func refuseOtherFaviconMethodsJSONRPC(app *fiber.App) {
	app.Use(faviconPath, func(fiberCtx fiber.Ctx) error {
		method := fiberCtx.Method()
		if requestPath(fiberCtx) != faviconPath || method == fiber.MethodGet || method == fiber.MethodHead || method == fiber.MethodOptions {
			return fiberCtx.Next()
		}
		fiberCtx.Set(fiber.HeaderAllow, strings.Join(faviconMethods, ", "))
		return fiber.ErrMethodNotAllowed
	})
}

// jsonRPCFrameworkErrorHandler answers what the web framework refuses before any JSON-RPC or
// Tendermint RPC route runs, and an error a route returns, as the router's own reply: a JSON-RPC error
// object under id null (the body is not read), Router-Guid, and the CORS headers the listener's other
// replies carry, since the CORS middleware may not have run.
//
//   - A method the listener does not serve (fiber.ErrMethodNotAllowed), and a request to /ws or
//     /websocket that is not a WebSocket upgrade in such a method (errWebSocketUpgradeRequired): 405
//     and REQUEST_REFUSED. The route that refused it, or fiber's router, has set Allow.
//   - A GET or HEAD to /ws or /websocket that is not a WebSocket upgrade, on a listener that serves
//     GET (errWebSocketUpgradeMissing): 426 and REQUEST_REFUSED, with Upgrade: websocket.
//   - A body over the size limit, or a header block over the read buffer: 400 and REQUEST_REFUSED.
//     The framework answered 413 and 431 with plain text.
//   - A body in a content coding the router does not decode, or one that does not decode
//     (decodeRequestBody): 415 or 400 and REQUEST_REFUSED, with the refusal's own sentence.
//   - Any other 4xx the framework gives: its status, REQUEST_REFUSED; the sentence says the router
//     could not read the request only for a 400.
//   - Anything else: ROUTER_FAULT, at the framework's 5xx or 500.
func jsonRPCFrameworkErrorHandler(cmdFlags common.CmdFlags, chainID string) fiber.ErrorHandler {
	return func(fiberCtx fiber.Ctx, err error) error {
		guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
		reply := jsonRPCFrameworkErrorReply(fiberCtx, err)
		attrs := []utils.Attribute{
			utils.LogAttr("GUID", guid),
			utils.LogAttr("chain_id", chainID),
			utils.LogAttr("method", fiberCtx.Method()),
			utils.LogAttr("path", requestPath(fiberCtx)),
			utils.LogAttr("status", reply.status),
			utils.LogAttr("router_error", reply.code.Name),
			utils.LogAttr("error", err),
		}
		if reply.code == RouterReplyRequestRefused {
			utils.FormatDebug("request refused by the router before any route ran", attrs...)
		} else {
			utils.FormatInfo("request answered by the router: a route failed", attrs...)
		}
		setCORSResponseHeaders(fiberCtx, cmdFlags)
		return sendJSONRPCRouterReply(fiberCtx, guid, reply)
	}
}

// jsonRPCFrameworkErrorReply is jsonRPCFrameworkErrorHandler's reply to err.
func jsonRPCFrameworkErrorReply(fiberCtx fiber.Ctx, err error) jsonRPCRouterReply {
	refused := func(status int, message string) jsonRPCRouterReply {
		return jsonRPCRouterReply{status: status, code: RouterReplyRequestRefused, message: message, wholeRequest: true}
	}
	if refusal, ok := requestBodyRefusal(err); ok {
		return refused(refusal.Code, refusal.Message)
	}
	switch {
	case errors.Is(err, errWebSocketUpgradeRequired):
		return refused(http.StatusMethodNotAllowed, webSocketUpgradeOnlyMessage)
	case errors.Is(err, errWebSocketUpgradeMissing):
		return refused(http.StatusUpgradeRequired, webSocketUpgradeOnlyMessage)
	case errors.Is(err, fiber.ErrMethodNotAllowed):
		return refused(http.StatusMethodNotAllowed, jsonRPCMethodNotServedMessage(fiberCtx.Method()))
	case errors.Is(err, fiber.ErrRequestEntityTooLarge):
		return refused(http.StatusBadRequest, "The request body is larger than the "+strconv.Itoa(fiberCtx.App().Config().BodyLimit)+" bytes the router accepts.")
	case errors.Is(err, fiber.ErrRequestHeaderFieldsTooLarge):
		return refused(http.StatusBadRequest, "The request headers are larger than the router accepts.")
	}
	var fiberErr *fiber.Error
	if errors.As(err, &fiberErr) && fiberErr.Code >= 400 && fiberErr.Code < 500 {
		// Only a 400 is a request the framework could not read; any other 4xx it gives is a request
		// it read and refused.
		if fiberErr.Code == http.StatusBadRequest {
			return refused(fiberErr.Code, "The router could not read this request.")
		}
		return refused(fiberErr.Code, "The router refused this request.")
	}
	status := http.StatusInternalServerError
	if fiberErr != nil && fiberErr.Code >= 500 {
		status = fiberErr.Code
	}
	return jsonRPCRouterReply{status: status, code: RouterReplyRouterFault, message: "The router could not complete this request.", wholeRequest: true}
}

// webSocketUpgradeOnlyMessage is the sentence of the refusal of a request to the WebSocket path that is
// not a WebSocket upgrade.
const webSocketUpgradeOnlyMessage = "This path serves only WebSocket upgrades: an HTTP GET with Upgrade: websocket."

// jsonRPCMethodNotServedMessage is the sentence of the 405 of a request in HTTP method.
func jsonRPCMethodNotServedMessage(method string) string {
	if method == fiber.MethodGet || method == fiber.MethodHead {
		return "This endpoint does not serve HTTP " + method + " without a WebSocket upgrade: send JSON-RPC requests with HTTP POST."
	}
	return "This endpoint does not serve HTTP " + method + "."
}

// sendJSONRPCRouterReply writes reply, a refusal of the request as a whole, on fiberCtx with
// Router-Guid guid. The body is not read: the id is null.
func sendJSONRPCRouterReply(fiberCtx fiber.Ctx, guid string, reply jsonRPCRouterReply) error {
	fiberCtx.Set(fiber.HeaderContentType, fiber.MIMEApplicationJSONCharsetUTF8)
	fiberCtx.Set(common.GUID_HEADER_NAME, guid)
	fiberCtx.Status(reply.status)
	return fiberCtx.Send(reply.body(nil, guid, false))
}

// refuseUnknownMethodsJSONRPC puts the router's 405 on a request in a method the web framework does
// not know (PROPFIND, a misspelled verb), which newFiberApp answers with a plain-text 400 before any
// middleware or route runs: Allow names the methods the listener serves, with REQUEST_REFUSED,
// Router-Guid and the CORS headers. No provider is asked.
func refuseUnknownMethodsJSONRPC(app *fiber.App, cmdFlags common.CmdFlags, chainID string, allow []string) {
	known := make(map[string]struct{}, len(app.Config().RequestMethods))
	for _, method := range app.Config().RequestMethods {
		known[method] = struct{}{}
	}
	server := app.Server()
	frameworkHandler := server.Handler
	server.Handler = func(requestCtx *fasthttp.RequestCtx) {
		if _, ok := known[string(requestCtx.Method())]; ok {
			frameworkHandler(requestCtx)
			return
		}
		fiberCtx := app.AcquireCtx(requestCtx)
		defer app.ReleaseCtx(fiberCtx)
		guid := strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)
		method := string(requestCtx.Method())
		utils.FormatDebug("request refused by the router: the web framework does not know its method",
			utils.LogAttr("GUID", guid),
			utils.LogAttr("chain_id", chainID),
			utils.LogAttr("method", method),
		)
		setCORSResponseHeaders(fiberCtx, cmdFlags)
		fiberCtx.Set(fiber.HeaderAllow, strings.Join(allow, ", "))
		_ = sendJSONRPCRouterReply(fiberCtx, guid, jsonRPCRouterReply{
			status: http.StatusMethodNotAllowed, code: RouterReplyRequestRefused, message: jsonRPCMethodNotServedMessage(method), wholeRequest: true,
		})
	}
}

// errWebSocketUpgradeRequired is a request to a listener's WebSocket path (/ws, /websocket) that is
// not a WebSocket upgrade, in a method the listener does not serve: refused with 405, REQUEST_REFUSED
// and the listener's Allow, as the listener refuses any other method it does not serve. It is
// fiber.ErrMethodNotAllowed.
var errWebSocketUpgradeRequired = fmt.Errorf("%w: the WebSocket path serves only an upgrade", fiber.ErrMethodNotAllowed)

// errWebSocketUpgradeMissing is a GET or HEAD to a listener's WebSocket path, on a listener that
// serves GET (Tendermint RPC), that is not a WebSocket upgrade: only the upgrade is missing, so it is
// refused with 426 Upgrade Required, Upgrade: websocket and REQUEST_REFUSED. It is
// fiber.ErrUpgradeRequired.
var errWebSocketUpgradeMissing = fmt.Errorf("%w: the WebSocket path serves only an upgrade", fiber.ErrUpgradeRequired)

// The methods each listener serves outside a WebSocket upgrade, for the Allow of its 405.
var (
	jsonRPCServedMethods       = []string{fiber.MethodPost}
	tendermintRPCServedMethods = []string{fiber.MethodGet, fiber.MethodHead, fiber.MethodPost}
)
