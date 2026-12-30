package relaycore

import (
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"

	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	common "github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/parser"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// transportFromProtocolMessage derives the TransportType from the protocol message's API collection.
func transportFromProtocolMessage(pm chainlib.ProtocolMessage) common.TransportType {
	return common.ApiInterfaceToTransport(apiInterfaceOf(pm))
}

// apiInterfaceOf is the protocol message's api interface, "" when it has no collection.
func apiInterfaceOf(pm chainlib.ProtocolMessage) string {
	if collection := pm.GetApiCollection(); collection != nil {
		return collection.CollectionData.ApiInterface
	}
	return ""
}

// rowMethodOf is the message's api as a spec row's or shape's methods names it (common.ErrorRowMethod):
// verb and route on REST, the api's name elsewhere.
func rowMethodOf(pm chainlib.ProtocolMessage) string {
	if pm == nil || pm.GetApi() == nil {
		return ""
	}
	verb := ""
	if collection := pm.GetApiCollection(); collection != nil {
		verb = collection.CollectionData.Type
	}
	return common.ErrorRowMethod(apiInterfaceOf(pm), verb, pm.GetApi().Name)
}

// countsUpstreamBody reports whether the side by side reads the body of a status error on
// apiInterface: the JSON-RPC sender's 5xx, whose node error its spec rows act on. A REST or GraphQL
// 5xx the relay path took as a transport failure is not the node's answer, and is not compared.
func countsUpstreamBody(apiInterface string) bool {
	return apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC
}

// firstRecord is the record the prefix reads (common.ClassifyPrefix): the first of the reply's
// records, which share its status (a batch's elements, a GraphQL reply's errors), or a bare record of
// the status when the reader built none.
func firstRecord(result common.RelayResult, apiInterface string) common.ErrorRecord {
	if len(result.ErrorRecords) > 0 {
		return result.ErrorRecords[0]
	}
	return common.ErrorRecord{Interface: apiInterface, Status: result.StatusCode}
}

// isWrite reports whether protocolMessage is a stateful request: a write, relayed to every provider
// at once and never again.
func isWrite(protocolMessage chainlib.ProtocolMessage) bool {
	return protocolMessage != nil && chainlib.GetStateful(protocolMessage) == common.CONSISTENCY_SELECT_ALL_PROVIDERS
}

// slotAlreadyUsed reports whether a write copy's reply, with the code and text the reader found, says
// the write's slot is used (common.IsSlotAlreadyUsed, PRD §5.2, MAG-5593), read with the request it
// answers (SlotWriteOf): a blob send's "insufficient funds" is one only the request's type byte tells
// from a refusal (MAG-5268 decision 3). Both places the flag is set ask here.
func (rp *ResultsManagerInst) slotAlreadyUsed(protocolMessage chainlib.ProtocolMessage, code int, text string) bool {
	return common.IsSlotAlreadyUsed(common.GetChainFamilyOrDefault(rp.chainID), apiInterfaceOf(protocolMessage), SlotWriteOf(protocolMessage), code, text)
}

// SlotWriteOf is the write protocolMessage asks, as the slot reading needs it (common.SlotWrite): one
// request's method and its first parameter when that is a string. A batch is the zero SlotWrite: its
// reply answers several requests, so only the signature table reads it. A split batch's write part
// reads its copies' objects with the same request (MAG-5279), so both readers of a copy agree.
func SlotWriteOf(protocolMessage chainlib.ProtocolMessage) common.SlotWrite {
	if protocolMessage == nil || protocolMessage.IsBatch() || protocolMessage.GetApi() == nil {
		return common.SlotWrite{}
	}
	write := common.SlotWrite{Method: protocolMessage.GetApi().Name}
	if rpcMessage := protocolMessage.GetRPCMessage(); rpcMessage != nil {
		if params, ok := rpcMessage.GetParams().([]interface{}); ok && len(params) > 0 {
			write.FirstParam, _ = params[0].(string)
		}
	}
	return write
}

// upstreamAnswerBody is the body an upstream answered a failed attempt with: the one the attempt's
// error carries (routersession.HTTPStatusError, a 429 or 5xx the sender failed the attempt on), else
// the result's own reply; nil when the attempt got no answer.
func upstreamAnswerBody(response *RelayResponse) []byte {
	var httpErr *routersession.HTTPStatusError
	if errors.As(response.Err, &httpErr) && len(httpErr.Body) > 0 {
		return httpErr.Body
	}
	if reply := response.RelayResult.Reply; reply != nil {
		return reply.Data
	}
	return nil
}

// replyStatusClassifier is a request message whose interface answers its errors inside a 2xx and
// can say which HTTP status the error registry should classify a reply under
// (rpcInterfaceMessages.GraphQLMessage). It stands in for the reply's status the way the body's
// error code does for JSON-RPC.
type replyStatusClassifier interface {
	// ReplyVerdict reads the reply once: whether it is an error, its message, the status it stands
	// for, and the registry entry the interface's own rows file it under, or nil when the shared
	// rows decide (GraphQL: a write, MAG-5121). Each reading decodes the whole reply.
	ReplyVerdict(data []byte, httpStatusCode int) (hasError bool, errorMessage string, classificationStatus int, classified *common.RouterError)
}

// chainRowVerdictReader is a request whose chain's list files some node errors under a verdict of its
// own (rpcInterfaceMessages.GrpcMessage, a copy of the chain's write: MAG-5186). The sender applied
// the same verdict to the attempt, so the record and the endpoint's health agree.
// graphQLOccurrences is a GraphQL request's root fields with the aliases its reply answers under
// (rpcInterfaceMessages.GraphQLMessage): an error's path starts at an alias, and the record reads it
// at the field's name (common.ReadGraphQLPathsAsFields).
type graphQLOccurrences interface {
	Occurrences() []common.GraphQLOccurrence
}

type chainRowVerdictReader interface {
	ChainRowVerdict(data []byte) *common.RouterError
}

// restRead is a REST request (rpcInterfaceMessages.RestMessage): it says whether it is a read, whose
// reply is read in the chapter's order (common.RESTReadVerdict, MAG-5254), and which of its 2xx
// replies are not the node's answer.
type restRead interface {
	IsRead() bool
	IsNotTheNodesAnswer(data []byte, httpStatusCode int) bool
}

// isRESTRead reports whether protocolMessage is a REST read (restRead.IsRead): neither a write nor a
// broadcast, as its sender reads it.
func isRESTRead(protocolMessage chainlib.ProtocolMessage) bool {
	read, ok := protocolMessage.GetRPCMessage().(restRead)
	return ok && read.IsRead()
}

type ResultsManager interface {
	String() string
	NodeResults() []common.RelayResult
	RequiredResults(requiredSuccesses int, selection Selection) bool
	ProtocolErrors() uint64
	HasResults() bool
	GetResults() (success int, nodeErrors int, specialNodeErrors int, protocolErrors int)
	GetResultsData() (successResults []common.RelayResult, nodeErrors []common.RelayResult, protocolErrors []RelayError)
	GetResultsDetail() (successResults []common.RelayResult, nodeErrors []RelayError, protocolErrors []RelayError)
	SetResponse(response *RelayResponse, protocolMessage chainlib.ProtocolMessage) (nodeError error)
	GetBestNodeErrorMessageForUser() RelayError
	GetBestProtocolErrorMessageForUser() RelayError
	NodeErrors() (ret []common.RelayResult)
}

type ResultsManagerInst struct {
	nodeResponseErrors     RelayErrors
	protocolResponseErrors RelayErrors
	successResults         []common.RelayResult
	lock                   sync.RWMutex
	guid                   uint64
	chainID                string
	// source is who sent the relay these attempts serve, the error counter's source (MAG-5598).
	source common.ErrorSource
	// notFoundIsAnswer files a not-found answer (common.RelayResult.IsNotFoundAnswer, MAG-5121 P6)
	// as a success. A read with one provider at a time files it as a node error, so that another
	// provider is asked. A cross-validated read has already asked several, and they agree on the
	// null as on any other answer, so cross-validation sets it.
	notFoundIsAnswer bool
}

func NewResultsManager(guid uint64, chainID string) ResultsManager {
	return newResultsManager(guid, chainID, common.ErrorSourceClient, false)
}

// newResultsManager is NewResultsManager for a relay source sent: the relay processor passes the
// source its ctx was tagged with, and whether the relay is cross-validated.
func newResultsManager(guid uint64, chainID string, source common.ErrorSource, notFoundIsAnswer bool) *ResultsManagerInst {
	return &ResultsManagerInst{
		guid:                   guid,
		chainID:                chainID,
		source:                 source,
		nodeResponseErrors:     RelayErrors{RelayErrors: []RelayError{}},
		protocolResponseErrors: RelayErrors{RelayErrors: []RelayError{}, OnFailureMergeAll: true},
		notFoundIsAnswer:       notFoundIsAnswer,
	}
}

// origin is what the error counter records about an attempt of this relay: the interface of the
// message's collection and who sent the relay.
func (rp *ResultsManagerInst) origin(protocolMessage chainlib.ProtocolMessage) common.ErrorOrigin {
	origin := common.ErrorOrigin{Source: rp.source}
	if protocolMessage != nil {
		origin.APIInterface = apiInterfaceOf(protocolMessage)
	}
	return origin
}

func (rp *ResultsManagerInst) setErrorResponse(response *RelayResponse, protocolMessage chainlib.ProtocolMessage) {
	rp.lock.Lock()
	defer rp.lock.Unlock()
	// Protocol errors are plain Go errors (nothing in this fork carries an sdkerrors ABCI code any
	// more), so they are classified by connection shape and message text. TransportGRPC is the
	// historical choice for the message-based fallback and is kept so the verdicts do not move.
	//
	// One exception, for what that text cannot name: a REST attempt that failed on the upstream's
	// own status (relayInnerDirect's status branch: a 5xx not read as the node's reply). Its text is
	// "HTTP 507 Insufficient Storage", and the text rows name only the statuses httpStatusRows lists,
	// so a 505 to 599 was UNKNOWN_ERROR here while the sender and the health gate filed it as
	// NODE_UNLISTED_SERVER_ERROR. Such an error is read by its status on the REST table, which is
	// what the log line, the error metric and relay_end report (MAG-5490). Only an UNKNOWN_ERROR
	// verdict is re-read, so every status the text rows name keeps its name.
	//
	// An attempt the router gave up on before sending the request (routersession.RequestNeverSent) is
	// filed by the verdict its sender gave it (neverSentVerdict), before the text is read: its text
	// names the router's own lookup or the request, so the rows read it as UNKNOWN_ERROR, or a
	// lookup's timeout as the attempt's, and the endpoint was asked nothing (MAG-5134).
	//
	// An attempt that went out with an error its sender classified (common.SenderRouterError) is filed
	// by that verdict, before its text is read (MAG-6556): the verdict its retry, failover and client
	// reply read. The JSON-RPC sender reads an upstream's 5xx by the node's error in its body where
	// that decides, and its text names only the status. A sender's UNKNOWN_ERROR is read by the text.
	//
	// A REST request the node url answered with a redirect the router does not follow is filed by
	// its sender's verdict too, NODE_URL_REFUSED (routersession.ErrRedirectNotFollowed, MAG-5254):
	// the request got no answer to serve. A read's client, and a broadcast's that is not a write, gets
	// the router's own 502 (clientFacingFromProtocolError); a write, whose copy may have run, gets the
	// unclear-write reply instead (MAG-6236).
	//
	// So is a JSON-RPC write's copy whose 2xx reply does not pair with the request ids the router sent,
	// NODE_MALFORMED_REPLY (routersession.ErrReplyIDMismatch, MAG-5279), the verdict endpoint health
	// reads: read from its text, it was UNKNOWN_ERROR, a second opinion about the same reply (Part I
	// R-B).
	var classified *common.RouterError
	neverSent := response.Err != nil && routersession.RequestNeverSent(response.Err)
	if response.Err != nil {
		classified = ClassifyAttemptError(response.Err, rp.chainID, protocolMessage)
	}
	// A write's copy the sender failed on an upstream's status still carries the upstream's answer,
	// and that answer is read for the slot-already-used signatures (PRD §5.2, MAG-5593): a gateway's
	// 503 or a 429 can wrap the node's own "nonce too low", which says this very transaction may have
	// landed. The code is the body's JSON-RPC error code when it has one; the text rows read the body
	// wherever the words sit.
	// An upstream's answer the attempt failed on (a 429 or 5xx the sender kept on the error) as the
	// rows see it (PRD §3.1, MAG-5595): the status it failed on and the error the body carries, a
	// JSON-RPC 5xx body read as the node's error. A transport failure has no answer and no record.
	var httpErr *routersession.HTTPStatusError
	if errors.As(response.Err, &httpErr) && len(httpErr.Body) > 0 && protocolMessage != nil {
		response.RelayResult.ErrorRecords = chainlib.RecordsFromUpstreamBody(common.ChainErrorPolicyOf(rp.chainID).Section(), apiInterfaceOf(protocolMessage), rowMethodOf(protocolMessage), httpErr.StatusCode, httpErr.Body)
		// The JSON-RPC sender's spec rows act on the node error a 5xx carries (its retry verdict,
		// classifyDirectRPCErrorWithSpecRows), so the side by side counts it, as it counts the same
		// error under a 2xx: bitcoind answers a JSON-RPC 1.0 request's errors under a 500, and the read
		// and write windows must see the replies the switch will decide (MAG-5606, MAG-5609).
		if countsUpstreamBody(apiInterfaceOf(protocolMessage)) {
			common.ObserveSpecRows(rp.chainID, response.RelayResult.ErrorRecords, common.ReplyContext{
				Method:  rowMethodOf(protocolMessage),
				IsWrite: isWrite(protocolMessage),
				Body:    httpErr.Body,
			})
		}
	}
	if isWrite(protocolMessage) {
		if body := upstreamAnswerBody(response); len(body) > 0 {
			response.RelayResult.IsSlotAlreadyUsed = rp.slotAlreadyUsed(protocolMessage, common.ExtractJSONRPCErrorCode(body), string(body))
		}
	}
	// This is a protocol-layer error (session not found, consumer blocked, etc.),
	// not a node-side error. Pass "" as chainErrorMessage so the chain_error_message
	// structured field doesn't get polluted with sdkerrors strings. The full
	// error still surfaces via the err argument.
	//
	// The line only: the sender counts the attempt in smartrouter_errors_total, including one that
	// ends after the relay processor stopped reading and so never reaches here.
	attributes := []utils.Attribute{
		{Key: "GUID", Value: rp.guid},
		{Key: "provider", Value: response.RelayResult.ProviderInfo.ProviderAddress},
		{Key: "statusCode", Value: response.RelayResult.StatusCode},
		{Key: "providerTrailer", Value: response.RelayResult.ProviderTrailer},
	}
	if neverSent {
		// Nothing reached the provider: no fault of its own, and one line per request for a url held
		// for want of a definition, so debug, under the sender's verdict (MAG-5134).
		common.LogCodedNodeAnswerLine("relay not sent to provider", response.Err, classified, rp.chainID, 0, "", attributes...)
	} else {
		common.LogCodedErrorLine("could not send relay to provider", response.Err, classified, rp.chainID, 0, "", attributes...)
	}
	rp.protocolResponseErrors.AddError(RelayError{Err: response.Err, ProviderInfo: response.RelayResult.ProviderInfo, Response: response, RouterError: classified})
}

// neverSentVerdict is the verdict of an attempt the router never sent (routersession.RequestNeverSent):
// the one its sender attached to the error, NODE_UNIMPLEMENTED for want of a method or type definition
// and USER_INVALID_PARAMS for JSON the method's message does not read, or the same read from the
// sentinel when the error carries none.
func neverSentVerdict(err error) *common.RouterError {
	if verdict := common.AsRouterError(err); verdict != nil {
		return verdict
	}
	if errors.Is(err, routersession.ErrGRPCRequestNotValidJSON) {
		return common.RouterErrorUserInvalidParams
	}
	return common.RouterErrorNodeUnimplemented
}

// ClassifyAttemptError is a failed attempt's verdict: relay_end's attempts[].error_code, the
// error_name of "could not send relay to provider", and the name smartrouter_errors_total counts
// the attempt under (the sender counts it, read by a relay processor or not). setErrorResponse
// says how it reads the error.
func ClassifyAttemptError(err error, chainID string, protocolMessage chainlib.ProtocolMessage) *common.RouterError {
	if routersession.RequestNeverSent(err) {
		return neverSentVerdict(err)
	}
	if errors.Is(err, routersession.ErrRedirectNotFollowed) {
		return common.RouterErrorNodeURLRefused
	}
	// A JSON-RPC or Tendermint RPC 2xx that holds no reply to the request, or a batch reply that does
	// not answer the batch sent, is filed by its sender's verdict, NODE_MALFORMED_REPLY (MAG-5248): its
	// text names no row, so the rows read it as UNKNOWN_ERROR.
	if verdict := common.AsRouterError(err); verdict == common.RouterErrorNodeMalformedReply {
		return verdict
	}
	// A write's copy whose 2xx reply does not pair with the request ids the router sent (MAG-5279):
	// C5 (Part I §1), the same verdict.
	if errors.Is(err, routersession.ErrReplyIDMismatch) {
		return common.RouterErrorNodeMalformedReply
	}
	// An attempt that went out is filed by the verdict its sender gave it (common.SenderRouterError),
	// the one its retry, failover and client reply read, when that names a fault (MAG-6556). Its
	// text is the router's: an upstream's status error reads "HTTP 500 Internal Server Error", so
	// the text rows filed a 5xx whose body the sender read as the caller's mistake, or as the chain's
	// own row, under the status. The text rows read only an error no sender classified.
	if verdict := common.SenderRouterError(err); verdict != nil && verdict != common.RouterErrorUnknown {
		return verdict
	}
	classified := common.ClassifyError(common.DetectConnectionError(err), common.ChainFamilyUnknown, common.TransportGRPC, 0, err.Error())
	if status, ok := restUpstreamStatus(err, protocolMessage); ok && classified == common.RouterErrorUnknown {
		classified = common.ClassifyError(nil, common.GetChainFamilyOrDefault(chainID), common.TransportREST, status, "")
	}
	return classified
}

// restUpstreamStatus is the status a REST upstream answered with, when err is a REST attempt's
// failure on that status (routersession.HTTPStatusError). GraphQL, which classifies by the REST
// table too, is left out: a write's failure on its status has the same gap, outside MAG-5490.
func restUpstreamStatus(err error, protocolMessage chainlib.ProtocolMessage) (int, bool) {
	if protocolMessage == nil {
		return 0, false
	}
	if collection := protocolMessage.GetApiCollection(); collection == nil || collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest {
		return 0, false
	}
	var statusErr *routersession.HTTPStatusError
	if !errors.As(err, &statusErr) || statusErr == nil {
		return 0, false
	}
	return statusErr.StatusCode, true
}

// only when locked
func (rp *ResultsManagerInst) nodeResultsInner() []common.RelayResult {
	// start with results and add to them node results
	nodeResults := rp.successResults
	nodeResults = append(nodeResults, rp.NodeErrors()...)
	return nodeResults
}

// only when locked
func (rp *ResultsManagerInst) NodeErrors() (ret []common.RelayResult) {
	for _, relayError := range rp.nodeResponseErrors.RelayErrors {
		ret = append(ret, relayError.Response.RelayResult)
	}
	return ret
}

// classifiedNodeError is the node error setValidResponse returns: the reply's error, with the verdict
// the results manager filed it under (RelayError.RouterError), so the processor reads the reply's
// class without a second lookup (verdictOfNodeError).
type classifiedNodeError struct {
	error
	verdict *common.RouterError
}

func (e *classifiedNodeError) Unwrap() error { return e.error }

// readableReply is a node's reply as the results manager reads it: under any status but a 2xx
// (routersession.ReadDecodedUnder), decoded from the Content-Encoding its headers name
// (routersession.ReadableBody, rulebook Part I R-A, MAG-6466) and masked, as the reply's own bytes
// are when they are not in a coding (redactNodeReply in rpcsmartrouter). Under any other status its
// bytes as they came, as before, as its sender read them.
func readableReply(result common.RelayResult) []byte {
	data := result.Reply.GetData()
	if !routersession.ReadDecodedUnder(result.StatusCode) {
		return data
	}
	header := http.Header{}
	for _, md := range result.Reply.GetMetadata() {
		header.Add(md.Name, md.Value)
	}
	readable, decoded := routersession.ReadableBody(result.StatusCode, header, data)
	if !decoded {
		return data
	}
	return utils.RedactSecretsBytes(readable)
}

// verdictOfNodeError is the verdict a node error setValidResponse returned was filed under; nil for
// any other error.
func verdictOfNodeError(err error) *common.RouterError {
	var classified *classifiedNodeError
	if errors.As(err, &classified) {
		return classified.verdict
	}
	return nil
}

// returns an error if and only if it was a parsed node error
func (rp *ResultsManagerInst) setValidResponse(response *RelayResponse, protocolMessage chainlib.ProtocolMessage) (nodeError error) {
	rp.lock.Lock()
	defer rp.lock.Unlock()

	// future relay requests and data reliability requests need to ask for the same specific block height to get consensus on the reply
	// we do not modify the chain message data on the consumer, only it's requested block, so we let the provider know it can't put any block height it wants by setting a specific block height
	reqBlock, _ := protocolMessage.RequestedBlock()
	if reqBlock == spectypes.LATEST_BLOCK {
		// TODO: when we turn on dataReliability on latest call UpdateLatest, until then we turn it off always
		// modifiedOnLatestReq := rp.chainMessage.UpdateLatestBlockInMessage(response.RelayResult.Reply.LatestBlock, false)
		// if !modifiedOnLatestReq {
		response.RelayResult.Finalized = false // shut down data reliability
		// }
	}

	if response.RelayResult.Reply == nil {
		utils.FormatError("got to setValidResponse with nil Reply",
			response.Err,
			utils.LogAttr("ProviderInfo", response.RelayResult.ProviderInfo),
			utils.LogAttr("StatusCode", response.RelayResult.StatusCode),
			utils.LogAttr("Finalized", response.RelayResult.Finalized),
			utils.LogAttr("CrossValidation", response.RelayResult.CrossValidation),
		)
		return nil
	}

	// on subscribe results, we just append to successful results instead of parsing results because we already have a validation.
	if chainlib.IsFunctionTagOfType(protocolMessage, spectypes.FUNCTION_TAG_SUBSCRIBE) {
		rp.successResults = append(rp.successResults, response.RelayResult)
		return nil
	}

	// check response error. A reply its sender already read under this status code and found clean
	// is not read again: the check walks the whole reply, and both ask the request's own rule about
	// the same bytes (common.CleanReplyCheck).
	//
	// A reply under any status but a 2xx is read decoded from its Content-Encoding, as its sender read
	// it (readableReply, MAG-6466): every reading of the reply below takes readable. The reply keeps
	// its bytes.
	readable := readableReply(response.RelayResult)
	foundError, errorMessage := false, ""
	if !response.RelayResult.ReplyCheckedClean() {
		foundError, errorMessage = protocolMessage.CheckResponseError(readable, response.RelayResult.StatusCode)
	}
	// A JSON-RPC or Tendermint RPC reply under 401, 402 or 403 is the provider refusing the router,
	// whatever its body holds, as its sender read it (MAG-5248 item 1): a body that looks like an
	// answer is not served.
	// So is a reply under a 1xx or a 3xx: the node's reply, never an answer (rulebook R-A; MAG-5248
	// round 2).
	if apiInterface := apiInterfaceOf(protocolMessage); !foundError &&
		(common.RESTStatusRefusesRouter(response.RelayResult.StatusCode) || routersession.RedirectOrInformational(response.RelayResult.StatusCode)) &&
		(apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC) {
		foundError, errorMessage = true, http.StatusText(response.RelayResult.StatusCode)
	}
	// A not-found answer (common.RelayResult.IsNotFoundAnswer) is an answer under cross-validation and
	// a node error otherwise, so that one more provider is asked. A JSON-RPC null for a block named
	// by its number (MAG-5933) is clean bytes that only its sender knows to be a not-found, so the
	// flag decides there, and the verdict is the sender's: the provider does not hold the block.
	nullNotFound := false
	if response.RelayResult.IsNotFoundAnswer {
		switch {
		case rp.notFoundIsAnswer:
			foundError = false
			response.RelayResult.IsNodeError = false
		case !foundError:
			foundError, nullNotFound = true, true
			errorMessage = "the provider answered null for a block named by its number"
		}
	}
	// A JSON-RPC reply that does not pair with the request ids the router sent (MAG-5279), or a read
	// batch's 2xx that is not the batch's shape (its element count or ids are not the batch's;
	// MAG-5248), is the provider's fault whatever its elements say (Part I §1 and R-O, C5), and only its
	// sender holds the ids and the batch it sent: the verdict is the sender's
	// (common.RelayResult.UnpairedReply). A short array of results reads clean here, and it is no answer.
	unpaired := response.RelayResult.UnpairedReply
	if unpaired != nil {
		foundError, errorMessage = true, unpaired.Error()
	}
	if foundError {
		// The checker's own words, before the fallbacks below stand the body in for a missing message:
		// the record reads the body itself, so a body is never its text. A gRPC checker names no
		// message, and the body is then the router's JSON rendering of the node's status, not the node's.
		checkerMessage := errorMessage
		// this is a node error, meaning we still didn't get a good response.
		// we may choose to wait until there will be a response or timeout happens
		// if we decide to wait and timeout happens we will take the majority of response messages
		//
		// A CheckResponseError implementation may report hasError WITHOUT a message.
		// GrpcMessage decides from the status code alone and returns no message, except for a
		// failed CosmWasm smart query, whose message is the contract's text. Classifying on the
		// empty string reduces the transport's registry to its code matchers and leaves every
		// message-based row unreachable — a RESOURCE_EXHAUSTED whose body says "rate limit" would
		// be scored as an availability failure instead of exempted as healthy-but-busy — and it
		// also logs the node error below with an empty error string. Fall back to the node's own
		// reply body, which is where the evidence actually is, and only then to a synthetic
		// description so `err` is never blank.
		if errorMessage == "" {
			errorMessage = string(readable)
		}
		if errorMessage == "" {
			errorMessage = fmt.Sprintf("node error with no message (status %d)", response.RelayResult.StatusCode)
		}
		err := fmt.Errorf("%s", errorMessage)
		// Log node error payload and headers for troubleshooting
		// also log the original request payload and request headers if available
		reqPayload := ""
		var reqHeaders interface{}
		if response.RelayResult.Request != nil && response.RelayResult.Request.RelayData != nil {
			reqPayload = string(response.RelayResult.Request.RelayData.Data)
			reqHeaders = common.RedactMetadata(response.RelayResult.Request.RelayData.Metadata)
		}
		// Get request URL safely
		requestUrl := ""
		if protocolMessage.RelayPrivateData() != nil {
			requestUrl = protocolMessage.RelayPrivateData().ApiUrl
		}

		// Derive transport from the protocol message's API collection
		transport := transportFromProtocolMessage(protocolMessage)
		// Use the HTTP status code for classification; for JSON-RPC, the HTTP status is 200
		// even on errors, so extract the actual JSON-RPC error code from the response body.
		errorCode := response.RelayResult.StatusCode
		jsonRPCErrorCode := 0
		if transport == common.TransportJsonRPC && readable != nil {
			if code := common.ExtractJSONRPCErrorCode(readable); code != 0 {
				errorCode, jsonRPCErrorCode = code, code
			}
		}
		// A gRPC node error's status code is the status the node sent (handleGRPCError). Outside
		// 1..16 it is the router's own stand-in for a failure that carried no status.
		grpcStatus := 0
		if transport == common.TransportGRPC && errorCode >= int(codes.Canceled) && errorCode <= int(codes.Unauthenticated) {
			grpcStatus = errorCode
		}
		// GraphQL answers its node faults inside a 200 as well, so the status says nothing there
		// either. The message's own rule maps the error's code onto the status the registry's
		// rows know (RESOURCE_EXHAUSTED a 429, INTERNAL_SERVER_ERROR a 500, a caller's error on a
		// mutation a 400), which is how the sender already classified this reply for its retry
		// decision (sendGraphQLRelay). Classified by the 200 instead, every GraphQL node fault was
		// UNKNOWN_ERROR, logged at DEBUG and never blamed on the endpoint, while the same fault
		// behind a 503 was an ERROR line with its own name (MAG-4375).
		var ownClassification *common.RouterError
		if statusClassifier, ok := protocolMessage.GetRPCMessage().(replyStatusClassifier); ok {
			_, _, errorCode, ownClassification = statusClassifier.ReplyVerdict(readable, response.RelayResult.StatusCode)
		}
		// Resolve chain family so Tier-2 chain-specific matchers win over
		// Tier-1 generic ones. Without this, chain-native codes like Solana's
		// -32004 (block-not-yet-propagated, retryable) would get classified
		// through the JSON-RPC generic bucket as NODE_METHOD_NOT_SUPPORTED
		// (zero CU, no retry) — a silent retry-starvation bug.
		chainFamily := common.GetChainFamilyOrDefault(rp.chainID)
		// The reply as the rows see it (common.ErrorRecord, PRD §3.1; MAG-5595): one record per batch
		// element or GraphQL error, from the same body and status the verdict below is read from, through
		// the chain's shapes (its policy's, PRD §2.4). The spec rows (MAG-5606) match these.
		response.RelayResult.ErrorRecords = chainlib.RecordsFromReply(common.ChainErrorPolicyOf(rp.chainID).Section(), apiInterfaceOf(protocolMessage), rowMethodOf(protocolMessage), response.RelayResult.StatusCode, readable, checkerMessage)
		if request, ok := protocolMessage.GetRPCMessage().(graphQLOccurrences); ok {
			common.ReadGraphQLPathsAsFields(response.RelayResult.ErrorRecords, request.Occurrences())
		}
		// The order (PRD §3.2; MAG-5597). The interface's own rows (OwnClassification, MAG-5121) decide
		// first, as today. Then the prefix, steps 1 to 3, reads the record ahead of every row: a
		// connection fault in the reply's text is no reply, a 429 is a rate limit whatever the body (no
		// direct sender files a 429 as a node error, MAG-3030, so this is the verdict those replies get
		// already). Then the router's rows, with the inputs they read today: err is the node's reply
		// text, so the transport-only rows stay out of it (MAG-4242); giving them the record instead is
		// MAG-5248's (JSON-RPC), MAG-5254's (REST) and MAG-5132's (gRPC). The chain's spec rows take the
		// family rows' place in that order: counted beside them on every reply here (the side by side,
		// MAG-5606), acting where the switch lets them (MAG-5609).
		nodeClassified := ownClassification
		if nullNotFound {
			nodeClassified = common.RouterErrorNodeDataNotHeld
		}
		if unpaired != nil {
			// C5 (rulebook Part I §1 and R-O), as the sender filed it (markUnpairedReply).
			nodeClassified = common.RouterErrorNodeMalformedReply
		}
		if rowReader, ok := protocolMessage.GetRPCMessage().(chainRowVerdictReader); ok && nodeClassified == nil {
			nodeClassified = rowReader.ChainRowVerdict(readable)
		}
		if nodeClassified == nil {
			replyContext := common.ReplyContext{
				Method:          rowMethodOf(protocolMessage),
				IsWrite:         isWrite(protocolMessage),
				RESTRead:        isRESTRead(protocolMessage),
				Body:            readable,
				ConnectionError: common.DetectConnectionErrorInReplyText(errorMessage),
			}
			common.ObserveSpecRows(rp.chainID, response.RelayResult.ErrorRecords, replyContext)
			record := firstRecord(response.RelayResult, apiInterfaceOf(protocolMessage))
			if verdict, acts := common.ChainErrorPolicyOf(rp.chainID).ActingVerdict(common.ChainScopeOf(rp.chainID), record, replyContext); acts {
				// The switch lets the chain's spec rows decide this reply (MAG-5609): the prefix ran
				// first inside the order, and a spec row took the family rows' place.
				nodeClassified = verdict.Classified()
			} else {
				if verdict, ok := common.ClassifyPrefix(nil, chainFamily, record, replyContext); ok {
					nodeClassified = verdict.Classified()
				} else {
					nodeClassified = common.ClassifyErrorIn(nil, common.ChainScopeOf(rp.chainID), transport, errorCode, err.Error())
				}
				// A JSON-RPC or Tendermint RPC reply is read in the chapter's order on top of the
				// router's rows, as its sender read it (common.JSONRPCReplyVerdict, MAG-5248): 401, 402
				// and 403 refuse the router whatever the body, and a reply no row reads is decided by
				// its status, or under a 2xx is unknown and not counted against the provider.
				if apiInterface := apiInterfaceOf(protocolMessage); apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC {
					nodeClassified = common.JSONRPCReplyVerdict(nodeClassified, response.RelayResult.StatusCode)
					// A trace whose replay of the block's own transactions failed on a nonce is the
					// node's state, not the caller's request, as its sender read it
					// (common.BlockTraceReplayVerdict, MAG-6020). Filed under the transaction words'
					// verdict instead, the retried attempt counted as the caller's mistake (C2).
					if replay := common.BlockTraceReplayVerdict(common.ChainScopeOf(rp.chainID), replyContext.Method, response.RelayResult.StatusCode, jsonRPCErrorCode, checkerMessage); replay != nil {
						nodeClassified = replay
					}
				}
				// A REST read's reply is read in the chapter's order on top of the router's rows, as
				// its sender read it (common.RESTReadVerdict, MAG-5254).
				if replyContext.RESTRead {
					read, _ := protocolMessage.GetRPCMessage().(restRead)
					nodeClassified = common.RESTReadVerdict(nodeClassified, response.RelayResult.StatusCode,
						read.IsNotTheNodesAnswer(readable, response.RelayResult.StatusCode))
				}
			}
		}
		// A batch whose every element is a rate limit by its own code and message is one, as the
		// sender read it (common.JSONRPCBatchRateLimit, MAG-5487): its joined text keeps no code.
		if transport == common.TransportJsonRPC && unpaired == nil && !nodeClassified.IsRateLimited() {
			if verdict := common.JSONRPCBatchRateLimit(chainFamily, apiInterfaceOf(protocolMessage), response.RelayResult.StatusCode, readable); verdict != nil {
				nodeClassified = verdict
			}
		}
		// A read batch's reply its sender read element by element is filed under its worst element's
		// verdict, the attempt's kind (common.RelayResult.BatchReading; rulebook Part I R-O, MAG-5248
		// item 8): the steps above read only the elements' joined text. An unpaired reply keeps the
		// sender's verdict (MAG-5279): its elements do not answer the batch the router sent.
		if batch := response.RelayResult.BatchReading; unpaired == nil && batch != nil && batch.Worst != nil {
			nodeClassified = batch.Worst
		}
		// A write's copy whose reply says the slot is already used may be this very transaction landed
		// (PRD §5.2, MAG-5593). Read beside the row, not from it: whatever the row says, the copy is
		// never refused and the write is not sent again (relaypolicy.Decide). The client still gets the
		// node's reply as it came: a match never by itself makes the router speak (PRD §5.2). A blob
		// send's "insufficient funds" is read the same way, from the request's type byte (MAG-5268).
		if isWrite(protocolMessage) {
			response.RelayResult.IsSlotAlreadyUsed = rp.slotAlreadyUsed(protocolMessage, errorCode, err.Error())
		}
		// A debug line, whoever is to blame: the request's relay_end records the attempt (outcome
		// node_error, its error_code and node_code), the fleet Loki counts it from there
		// (smartrouter_relay_errors, smartrouter_relay_first_failed_attempt), and
		// smartrouter_errors_total counts every attempt. See LogCodedNodeAnswer.
		// A write's signed bytes never reach a log line (MAG-5122), whether the request carries them
		// or the node's reply echoes them. They are taken out before any cut: CapStringLen keeps
		// the request's tail, where a GraphQL write's variables are.
		loggedErr, loggedMessage := err, chainlib.RedactSignedBytesForLog(protocolMessage, errorMessage)
		if loggedMessage != errorMessage {
			loggedErr = fmt.Errorf("%s", loggedMessage)
		}
		// The payloads are built only for a line that is written.
		var payload, requestPayload string
		if utils.IsDebugEnabled() {
			payload = parser.CapStringLen(chainlib.RedactSignedBytesForLog(protocolMessage, string(readable)))
			requestPayload = parser.CapStringLen(chainlib.RedactSignedBytesForLog(protocolMessage, reqPayload))
		}
		common.LogCodedNodeAnswer("received node error reply from provider", loggedErr, nodeClassified, rp.chainID, rp.origin(protocolMessage), errorCode, loggedMessage,
			utils.LogAttr("GUID", rp.guid),
			utils.LogAttr("provider", response.RelayResult.ProviderInfo),
			utils.LogAttr("statusCode", response.RelayResult.StatusCode),
			utils.LogAttr("api", protocolMessage.GetApi().Name),
			utils.LogAttr("requestUrl", requestUrl),
			utils.LogAttr("payload", payload),
			utils.LogAttr("headers", common.RedactMetadata(response.RelayResult.Reply.Metadata)),
			utils.LogAttr("requestPayload", requestPayload),
			utils.LogAttr("requestHeaders", reqHeaders),
		)
		rp.nodeResponseErrors.AddError(RelayError{Err: err, ProviderInfo: response.RelayResult.ProviderInfo, Response: response, RouterError: nodeClassified, JSONRPCErrorCode: jsonRPCErrorCode, GRPCStatus: grpcStatus})
		return &classifiedNodeError{error: err, verdict: nodeClassified}
	}
	rp.successResults = append(rp.successResults, response.RelayResult)
	return nil
}

func (rm *ResultsManagerInst) GetResults() (success int, nodeErrors int, specialNodeErrors int, protocolErrors int) {
	rm.lock.RLock()
	defer rm.lock.RUnlock()

	specialErrorPatterns := []string{"The node does not track the shard ID"}
	for _, err := range rm.nodeResponseErrors.RelayErrors {
		if err.Response != nil && err.Response.RelayResult.Reply != nil && err.Response.RelayResult.Reply.Data != nil {
			for _, specialErrorPattern := range specialErrorPatterns {
				if strings.Contains(string(err.Response.RelayResult.Reply.Data), specialErrorPattern) {
					specialNodeErrors++
				}
			}
		}
	}
	nodeErrors = len(rm.nodeResponseErrors.RelayErrors) - specialNodeErrors
	protocolErrors = len(rm.protocolResponseErrors.RelayErrors)
	success = len(rm.successResults)
	return success, nodeErrors, specialNodeErrors, protocolErrors
}

func (rm *ResultsManagerInst) String() string {
	results, nodeErrors, specialNodeErrors, protocolErrors := rm.GetResults()
	return fmt.Sprintf("resultsManager {success %d, nodeErrors:%d, specialNodeErrors:%d, protocolErrors:%d}", results, nodeErrors, specialNodeErrors, protocolErrors)
}

// this function returns all results that came from a node, meaning success, and node errors
func (rp *ResultsManagerInst) NodeResults() []common.RelayResult {
	if rp == nil {
		return nil
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.nodeResultsInner()
}

func (rp *ResultsManagerInst) ProtocolErrors() uint64 {
	if rp == nil {
		return 0
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return uint64(len(rp.protocolResponseErrors.RelayErrors))
}

func (rp *ResultsManagerInst) RequiredResults(requiredSuccesses int, selection Selection) bool {
	if rp == nil {
		return false
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	resultsCount := len(rp.successResults)
	if resultsCount >= requiredSuccesses {
		// we have enough successes, we can return
		utils.FormatDebug("Reached RequiredResults", utils.LogAttr("resultsCount", resultsCount), utils.LogAttr("requiredSuccesses", requiredSuccesses), utils.LogAttr("GUID", rp.guid))
		return true
	}
	// Only count successful results for cross-validation
	return false
}

// this function defines if we should use the manager to return the result (meaning it has some insight and responses) or just return to the user
func (rp *ResultsManagerInst) HasResults() bool {
	if rp == nil {
		return false
	}
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	resultsCount := len(rp.successResults)
	nodeErrors := len(rp.nodeResponseErrors.RelayErrors)
	protocolErrors := len(rp.protocolResponseErrors.RelayErrors)
	return resultsCount+nodeErrors+protocolErrors > 0
}

func (rp *ResultsManagerInst) SetResponse(response *RelayResponse, protocolMessage chainlib.ProtocolMessage) (nodeError error) {
	if response == nil {
		return nil
	}
	if response.Err != nil {
		rp.setErrorResponse(response, protocolMessage)
	} else {
		return rp.setValidResponse(response, protocolMessage)
	}
	return nil //nolint:nilerr // a protocol error is recorded on the processor for the policy to weigh; it is not a failure of this call
}

func (rp *ResultsManagerInst) GetResultsData() (successResults []common.RelayResult, nodeErrors []common.RelayResult, protocolErrors []RelayError) {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.successResults, rp.NodeErrors(), rp.protocolResponseErrors.RelayErrors
}

// GetResultsDetail is GetResultsData with each node error kept as its RelayError, so the error and
// its classification come along with the result.
func (rp *ResultsManagerInst) GetResultsDetail() (successResults []common.RelayResult, nodeErrors []RelayError, protocolErrors []RelayError) {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.successResults, rp.nodeResponseErrors.RelayErrors, rp.protocolResponseErrors.RelayErrors
}

func (rp *ResultsManagerInst) GetBestNodeErrorMessageForUser() RelayError {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.nodeResponseErrors.GetBestErrorMessageForUser()
}

func (rp *ResultsManagerInst) GetBestProtocolErrorMessageForUser() RelayError {
	rp.lock.RLock()
	defer rp.lock.RUnlock()
	return rp.protocolResponseErrors.GetBestErrorMessageForUser()
}
