package rpcInterfaceMessages

import (
	"bytes"
	"fmt"
	"net/http"
	"net/url"
	"regexp"
	"strconv"
	"strings"

	"github.com/goccy/go-json"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcclient"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
)

const (
	cosmosSDKSuccessCode = 0 // Cosmos SDK uses 0 for success, non-zero for errors
)

// cosmosTxResponse represents Cosmos SDK transaction broadcast response structure
type cosmosTxResponse struct {
	TxResponse struct {
		Height    json.RawMessage `json:"height"`
		Code      int             `json:"code"`
		Codespace string          `json:"codespace"`
		RawLog    string          `json:"raw_log"`
	} `json:"tx_response"`
}

// refused reports whether a broadcast's reply is the node refusing the transaction: a non-zero code
// at height 0. BROADCAST_MODE_BLOCK, served before Cosmos SDK v0.47, answers once the transaction is
// in a block, with the block's height and the execution's code: the transaction ran, and a failure
// there is its outcome, the same from every node, not a refusal. A refusal at CheckTx has height 0
// in every mode, and a SYNC or ASYNC reply never has one. The gateway writes the int64 height as a
// string; a number is read too.
func (tx cosmosTxResponse) refused() bool {
	if tx.TxResponse.Code == cosmosSDKSuccessCode {
		return false
	}
	height, err := strconv.ParseInt(strings.Trim(string(tx.TxResponse.Height), `"`), 10, 64)
	inBlock := err == nil && height > 0
	return !inBlock
}

// cosmosBroadcastPath is Cosmos SDK's REST transaction broadcast.
const cosmosBroadcastPath = "/cosmos/tx/v1beta1/txs"

type RestMessage struct {
	Msg      []byte
	Path     string
	SpecPath string
	// Broadcast is set when the request matched an api the spec marks stateful
	// (CONSISTENCY_SELECT_ALL_PROVIDERS), a write sent to every provider, or is a POST to Cosmos SDK's
	// broadcast path, which a spec may not list (chainlib.isRESTBroadcast). Only its reply's
	// tx_response.code is the node's verdict on the request. A read of a transaction that was
	// included and failed carries the same non-zero code in its correct answer (MAG-5326).
	Broadcast bool
	// IsWrite is set by the parser when the spec marks the api as a write (stateful: sent to every
	// provider). A write's 2xx is read more strictly than a read's: see CheckResponseError.
	IsWrite bool
	// JSONAnswersOnly is set by the parser on a read or a write whose chain reads its 2xx answers as
	// JSON only (rulebook Part V R-D6; MAG-5254 for a read, MAG-6260 for a write): the chain's spec
	// declares plain_text, and the list does not name this method (common.ReadsJSONAnswersOnly). A
	// 2xx body that is not valid JSON is then not the node's answer (IsNotTheNodesAnswer on a read,
	// IsNotTheNodesWriteAnswer on a write).
	JSONAnswersOnly bool
	// SegmentsKeepEncodedSlashes is set by the parser when it matched SpecPath on the path as a node
	// that keeps an encoded slash inside its segment reads it (MAG-5259): a write only that reading
	// reaches. The path's parameters are then read off those segments (GetParams).
	SegmentsKeepEncodedSlashes bool
	chainproxy.BaseMessage
}

// get msg hash byte array containing all the relevant information for a unique request. (headers / api / params)
func (rm *RestMessage) GetRawRequestHash() ([]byte, error) {
	return rawRequestHash("jsonRpc", rm.GetHeaders(), rm.Path, rm.Msg)
}

// CheckResponseError reports whether a REST reply is a node error and, if so, its message.
//
// Any status outside 2xx is a node error. REST has no error object, and no status-code rule
// separates a chain's refusal from a success across the chains the fleet serves: Horizon reports
// a rejected transaction as a 400 problem document and a missing account as a 404, Aptos a pruned
// version as a 410, Cosmos a missing transaction as a 404 and a bad address as a 500, the
// Substrate sidecar a missing block hash as a 500. Every one of those is the node answering
// "no", and the caller receives that answer unchanged. What "node error" adds is the same thing
// it adds on JSON-RPC: a write broadcast keeps waiting for a sibling's success instead of taking
// the first refusal as the result, and the error registry classifies the reply — its REST rows
// decide whether a read is retried elsewhere and whether the endpoint is scored. A 2xx is a
// success unless the request is a Broadcast and its body carries a Cosmos transaction error, or
// it is Tron refusing a broadcast transaction (checkTronBroadcast, MAG-5323), or, on java-tron's
// HTTP API paths, the single-member shape its servlets answer every exception with
// (checkTronServletError, MAG-5449), or the request is a write and the body is an HTML page
// (RestWriteReplyIsHTMLPage, MAG-3971), or the request is a read or a write of a chain that reads its
// answers as JSON only and the body is not valid JSON, an HTML page, plain text and an empty body
// included (IsNotTheNodesAnswer, MAG-5254; IsNotTheNodesWriteAnswer, MAG-6260). A read or a write of
// any other chain keeps every other 2xx body as its answer. On any other request a tx_response is the answer: a GET of a
// transaction that ran out of gas is that transaction's final record, and every provider answers
// it the same way. Whether such an error is the node refusing the transaction, which the sender
// also counts differently, is the narrower question RefusesTransaction answers.
//
// A status of 0 is "not set" — a cache entry written before statuses were stored, a test
// fixture, gRPC's codes.OK on the shared RelayResult — and reads as a success, the way the
// health gate reads it. A REST upstream always answers with a real status.
func (jm RestMessage) CheckResponseError(data []byte, httpStatusCode int) (hasError bool, errorMessage string) {
	if httpStatusCode == 0 || (httpStatusCode >= 200 && httpStatusCode < 300) {
		if jm.IsWrite && httpStatusCode != 0 {
			if isHTML, message := RestWriteReplyIsHTMLPage(data); isHTML {
				return true, message
			}
			if jm.isNotAJSONAnswer(data, httpStatusCode) {
				return true, notTheNodesWriteAnswerMessage(data)
			}
		}
		if jm.IsNotTheNodesAnswer(data, httpStatusCode) {
			return true, notTheNodesAnswerMessage(data)
		}
		if jm.Broadcast {
			if cosmosTxErr, errMsg := checkCosmosTxError(data, jm.apiPath() == cosmosBroadcastPath); cosmosTxErr {
				return cosmosTxErr, errMsg
			}
		}
		if jm.onTronHTTPAPI() {
			if tronErr, errMsg := checkTronServletError(data); tronErr {
				return tronErr, errMsg
			}
		}
		return checkTronBroadcast(jm.apiPath(), data)
	}
	if message, isAptosError := aptosServerErrorMessage(jm.apiPath(), data, httpStatusCode); isAptosError {
		return true, message
	}
	if message, isContractQueryFailure := contractQueryFailureMessage(jm.apiPath(), data, httpStatusCode); isContractQueryFailure {
		return true, message
	}
	if message, isDecodeRefusal := jm.cosmosBroadcastDecodeRefusalMessage(data, httpStatusCode); isDecodeRefusal {
		return true, message
	}
	return true, extractErrorMessage(data, httpStatusCode)
}

// cosmosBroadcastDecodeRefusalMessage writes the gRPC-gateway's 500 for a broadcast write whose bytes
// do not decode as a transaction as the broadcast checker writes a refusal
// (common.CosmosGatewayTxDecodeRefusalMessage, MAG-6471): the registry's refusal rows then read it as
// they read cosmoshub's 200 for the same bytes, a tx_response with code 2: CHAIN_TX_REJECTED, the
// endpoint not at fault. celestia-app's broadcast answers so, with the body
// {"code": 2, "message": "codespace sdk code 2: tx parse error: ...", "details": []}.
//
// Only a write on the broadcast path is read so: one the spec lists as a write, sent to every provider
// (IsWrite). The gateway answers the same 500 to requests that are reads, and there it keeps
// extractErrorMessage's reading, NODE_INTERNAL_ERROR, so the read is asked of another node, which may
// run another binary: the decode api's bytes, a GET of a stored transaction the node's binary cannot
// decode (x/auth/tx's GetTx returns the decoder's error), and a broadcast the spec does not list, which
// goes to one provider as a read does.
func (jm RestMessage) cosmosBroadcastDecodeRefusalMessage(data []byte, httpStatusCode int) (string, bool) {
	if !jm.IsWrite || httpStatusCode != http.StatusInternalServerError || jm.apiPath() != cosmosBroadcastPath {
		return "", false
	}
	var body struct {
		Code    *int    `json:"code"`
		Message *string `json:"message"`
	}
	if json.Unmarshal(data, &body) != nil || body.Code == nil || *body.Code != grpcGatewayUnknownCode || body.Message == nil {
		return "", false
	}
	return common.CosmosGatewayTxDecodeRefusalMessage(*body.Message)
}

// cosmWasmSmartQueryPath is wasmd's REST smart query, the gRPC gateway's route to
// cosmwasm.wasm.v1.Query/SmartContractState, as a spec names the api.
const cosmWasmSmartQueryPath = "/cosmwasm/wasm/v1/contract/{address}/smart/{query_data}"

// cosmWasmSmartQueryRequestPath is cosmWasmSmartQueryPath as a client's path writes it, for a message
// built without the spec api.
var cosmWasmSmartQueryRequestPath = regexp.MustCompile(`^/cosmwasm/wasm/v1/contract/[^/]+/smart/.+$`)

// secretContractQueryPath is Secret Network's REST contract query, the gRPC gateway's route to
// secret.compute.v1beta1.Query/QuerySecretContract, as a spec names the api. The query itself is in
// the query string.
const secretContractQueryPath = "/compute/v1beta1/query/{contract_address}"

// secretContractQueryRequestPath is secretContractQueryPath as a client's path writes it, for a
// message built without the spec api.
var secretContractQueryRequestPath = regexp.MustCompile(`^/compute/v1beta1/query/[^/]+$`)

// grpcGatewayUnknownCode is codes.Unknown, the code in the gRPC gateway's error body for a status
// wasmd's and Secret Network's contract errors carry: they register no gRPC code of their own.
const grpcGatewayUnknownCode = 2

// contractQueryFailureMessage writes the gateway's 500 for a contract query whose contract run
// failed as common.ContractQueryFailureMessage, so the registry reads its text as the contract's and
// never as the node's. The gateway answers codes.Unknown with a 500 and the body
// {"code": 2, "message": <the status message>, "details": []}; the message is the chain's error for
// the failed run: wasmd's on its smart query (common.CosmWasmQueryFailure), Secret Network's on its
// contract query (common.SecretContractQueryFailure). Only that shape on those two queries is read
// so: any other path, status or body keeps extractErrorMessage's reading, and a 500 the node writes
// about itself stays its internal error.
func contractQueryFailureMessage(path string, data []byte, httpStatusCode int) (string, bool) {
	if httpStatusCode != http.StatusInternalServerError {
		return "", false
	}
	var runFailed func(string) bool
	switch {
	case path == cosmWasmSmartQueryPath || cosmWasmSmartQueryRequestPath.MatchString(path):
		runFailed = common.CosmWasmQueryFailure
	case path == secretContractQueryPath || secretContractQueryRequestPath.MatchString(path):
		runFailed = common.SecretContractQueryFailure
	default:
		return "", false
	}
	var body struct {
		Code    *int    `json:"code"`
		Message *string `json:"message"`
	}
	if json.Unmarshal(data, &body) != nil || body.Code == nil || *body.Code != grpcGatewayUnknownCode ||
		body.Message == nil || !runFailed(*body.Message) {
		return "", false
	}
	return common.ContractQueryFailureMessage(*body.Message), true
}

// htmlPagePrefixes are how an HTML page starts, matched without regard to case after any leading
// whitespace and byte order mark.
var htmlPagePrefixes = [][]byte{[]byte("<!doctype html"), []byte("<html"), []byte("<head"), []byte("<body"), []byte("<!--")}

// RestWriteReplyIsHTMLPage reports whether the body of a 2xx reply to a REST write is an HTML page,
// and if so the message the node error carries (MAG-3971). Such a page comes from a CDN or WAF in
// front of the node (a Cloudflare challenge, a maintenance page), not from the node: no chain
// answers a write with HTML. Only the start of an HTML document counts, not any body that begins
// with `<`: a binary reply (Aptos BCS) can begin with that byte.
//
// The rule is a write's only. A read can be answered with HTML: a chain that stores documents
// serves them as they were stored (Arweave's transaction data and its gateway paths), so a read's
// 2xx is read by its chain's own list instead (IsNotTheNodesAnswer).
//
// A write goes to every provider at once, and the first success ends the broadcast. Read as a node
// error, an HTML 200 does not end it: the broadcast keeps waiting for a sibling's answer, such as
// Horizon's 201 PENDING with the hash. When every provider answers the same, no copy served the
// write, and the client gets the router's OUTCOME_UNKNOWN reply (HTTP 500, Router-Write-Outcome:
// unknown; MAG-5256).
//
// An empty 2xx is not matched here, though a gateway can send one too: an empty 2xx is the normal
// success of Ethereum Beacon's writes (block publish, attestations) and of Algorand's
// /v2/transactions/async. Only the chain's spec can tell the two apart: a chain that declares
// plain_text reads its writes' 2xx as JSON only, except on the methods the list names
// (IsNotTheNodesWriteAnswer, MAG-6260).
//
// On any other chain every other body stays a success, because real chains answer a write with it:
// plain text (Esplora's txid, Arweave's `OK`), binary (Aptos BCS), and any JSON value, a bare string
// included (Stacks, Tezos, Cardano). The response headers (Content-Type, Cloudflare's cf-mitigated)
// are not read: CheckResponseError receives only the body and the status.
func RestWriteReplyIsHTMLPage(data []byte) (isHTML bool, message string) {
	trimmed := bytes.TrimSpace(bytes.TrimPrefix(bytes.TrimSpace(data), []byte("\xef\xbb\xbf")))
	for _, prefix := range htmlPagePrefixes {
		if len(trimmed) >= len(prefix) && bytes.EqualFold(trimmed[:len(prefix)], prefix) {
			return true, "HTML page in place of the node's reply to a write"
		}
	}
	return false, ""
}

// IsNotTheNodesWriteAnswer reports whether a 2xx reply to this write is not the node's answer to
// it: an HTML page (RestWriteReplyIsHTMLPage, MAG-3971), on any chain; or, on a chain that reads its
// writes' answers as JSON only (JSONAnswersOnly: the chain declared plain_text and the list does not
// name this write, rulebook Part V R-D6, MAG-6260), a body that is not valid JSON, an empty or
// plain-text one included. Any valid JSON value is an answer, a bare string included. A status of 0
// ("not set") never is, and on the opted-in chain neither is a 204 or a 205, whose body is empty by
// protocol, as on a read (IsNotTheNodesAnswer).
//
// The sender marks such a reply a node error, as it does a refused transaction (RefusesTransaction):
// the broadcast keeps waiting for a sibling's answer, and when no copy served the write its outcome
// reads such a copy as one that may have run, so the client gets the router's OUTCOME_UNKNOWN reply.
func (jm RestMessage) IsNotTheNodesWriteAnswer(data []byte, httpStatusCode int) bool {
	if !jm.IsWrite || httpStatusCode < 200 || httpStatusCode >= 300 {
		return false
	}
	if isHTML, _ := RestWriteReplyIsHTMLPage(data); isHTML {
		return true
	}
	return jm.isNotAJSONAnswer(data, httpStatusCode)
}

// IsNotTheNodesAnswer reports whether a 2xx reply to this read is not the node's answer at all
// (rulebook Part V §3.1, R-D6; MAG-5254 item 2): the chain reads its answers as JSON only
// (JSONAnswersOnly) and the body is not valid JSON, such as a CDN's or WAF's HTML page, plain text
// or an empty body. Any valid JSON value is an answer, a bare string included. The sender and the
// results manager read such a reply as a provider fault, and another provider is asked. Only a read's
// reply is read so (IsRead): a write's is IsNotTheNodesWriteAnswer's. A status of 0 ("not set",
// a cache entry) never is, and neither is a 204 or a 205, whose body is empty by protocol. A reply to a
// HEAD has no body either: the parser leaves a HEAD read's JSONAnswersOnly unset.
//
// Without JSONAnswersOnly every 2xx body is the answer, an HTML page included: real chains answer
// reads with plain text, binary or stored HTML (an Esplora block hash, Aptos BCS, a Beacon SSZ state,
// an Arweave document), and only the chain's own list (plain_text) can tell those reads from the rest.
func (jm RestMessage) IsNotTheNodesAnswer(data []byte, httpStatusCode int) bool {
	return jm.IsRead() && jm.isNotAJSONAnswer(data, httpStatusCode)
}

// isNotAJSONAnswer reports whether a 2xx reply's body is not valid JSON on a request whose chain
// reads its answers as JSON only (JSONAnswersOnly), a byte order mark ahead of it allowed. A status of
// 0, any status outside 2xx, and a 204 or a 205, whose body is empty by protocol, never are.
func (jm RestMessage) isNotAJSONAnswer(data []byte, httpStatusCode int) bool {
	if !jm.JSONAnswersOnly || httpStatusCode < 200 || httpStatusCode >= 300 ||
		httpStatusCode == http.StatusNoContent || httpStatusCode == http.StatusResetContent {
		return false
	}
	return !json.Valid(bytes.TrimPrefix(data, []byte("\xef\xbb\xbf")))
}

// IsRead reports whether the request is a read, whose reply is read in the chapter's order
// (common.RESTReadVerdict, MAG-5254): neither a write nor a broadcast. A broadcast the spec does not
// list (Broadcast without IsWrite) keeps the rows' reading, as a write does: its reply says what
// became of a transaction.
func (jm RestMessage) IsRead() bool {
	return !jm.IsWrite && !jm.Broadcast
}

// notTheNodesAnswerMessage is the message of a 2xx that is not the node's answer to a read
// (IsNotTheNodesAnswer).
func notTheNodesAnswerMessage(data []byte) string {
	if isHTML, _ := RestWriteReplyIsHTMLPage(data); isHTML {
		return "HTML page in place of the node's answer"
	}
	if len(bytes.TrimSpace(data)) == 0 {
		return "empty body in place of the node's answer"
	}
	return "a body that is not JSON in place of the node's answer"
}

// notTheNodesWriteAnswerMessage is the message of a 2xx that is not the node's answer to a write on a
// chain that reads its writes' answers as JSON only (IsNotTheNodesWriteAnswer). An HTML page keeps
// RestWriteReplyIsHTMLPage's message.
func notTheNodesWriteAnswerMessage(data []byte) string {
	if len(bytes.TrimSpace(data)) == 0 {
		return "empty body in place of the node's reply to a write"
	}
	return "a body that is not JSON in place of the node's reply to a write"
}

// tronHTTPAPIPrefixes are the paths java-tron's HTTP API serves: the full node's /wallet, the solidity
// node's /walletsolidity and the PBFT interface's /walletpbft.
var tronHTTPAPIPrefixes = []string{"/wallet/", "/walletsolidity/", "/walletpbft/"}

// onTronHTTPAPI reports whether the request is to one of java-tron's HTTP API paths: the client's
// path without its query, or, on a message built without one, the spec api's. checkTronServletError
// is read there only. On any other path a 2xx object whose one member is "Error" is whatever that
// endpoint answers, such as a document a chain stores, and stays the answer (MAG-5449).
func (jm RestMessage) onTronHTTPAPI() bool {
	path := jm.Path
	if path == "" {
		path = jm.SpecPath
	}
	path, _, _ = strings.Cut(path, "?")
	path = "/" + strings.TrimLeft(path, "/")
	for _, prefix := range tronHTTPAPIPrefixes {
		if strings.HasPrefix(path, prefix) {
			return true
		}
	}
	return false
}

// checkTronServletError detects java-tron's answer to a request its servlet could not process: a
// 2xx whose body is a JSON object with the single string member "Error" (MAG-5449). 121 of
// java-tron's 131 HTTP servlets write it this way (services/http/Util.java processError), on
// anything from a malformed request to the rate limiter's own IllegalAccessException — never a
// status other than 200. A body with "Error" beside other members, or any other shape, is left to
// the caller: among java-tron's own replies, /wallet/broadcasttransaction's result:false (no
// "Error" member) is the broadcast-refusal shape, not this one. Callers read it on java-tron's
// paths only (onTronHTTPAPI).
func checkTronServletError(data []byte) (bool, string) {
	var members map[string]json.RawMessage
	if err := json.Unmarshal(data, &members); err != nil || len(members) != 1 {
		return false, ""
	}
	raw, ok := members["Error"]
	if !ok {
		return false, ""
	}
	var message string
	if err := json.Unmarshal(raw, &message); err != nil {
		return false, ""
	}
	return true, message
}

// IsTronServletError reports whether a 2xx reply to a request on java-tron's HTTP API is
// checkTronServletError's shape. The sender marks such a reply a node error at the transport level,
// as it does any reply outside 2xx; a Cosmos tx_response error on a 2xx keeps its old place, a node
// error to the relay processor and the registry only (MAG-5449).
func (jm RestMessage) IsTronServletError(data []byte) bool {
	if !jm.onTronHTTPAPI() {
		return false
	}
	is, _ := checkTronServletError(data)
	return is
}

// aptosErrorCode is an Aptos API error_code: a snake_case name (AptosErrorCode, aptos-core
// api/types/src/error.rs).
var aptosErrorCode = regexp.MustCompile(`^[a-z][a-z0-9_]*$`)

// aptosSubmitPaths are the Aptos API's transaction submits (aptos-core api/src/transactions.rs), the
// spec apis a 507 mempool_is_full answers.
var aptosSubmitPaths = map[string]struct{}{"/transactions": {}, "/transactions/batch": {}}

// aptosServerErrorMessage writes a 5xx on an Aptos transaction submit whose body is an Aptos API
// error, {"message", "error_code"}, as common.AptosErrorMessage, so the registry reads it by its
// error_code and not by its free text. Aptos refuses a transaction its mempool does not
// take with such a body under 507, and the Aptos rows claim that reply as the node's answer
// (common.ChainClaimsServerErrorReply). The reader does not know the chain, so it reads the shape on
// the submit paths only, as checkTronServletError reads java-tron's on java-tron's paths. Any other
// path or body keeps extractErrorMessage's reading.
func aptosServerErrorMessage(path string, data []byte, httpStatusCode int) (string, bool) {
	if httpStatusCode < 500 || httpStatusCode > 599 {
		return "", false
	}
	if _, submit := aptosSubmitPaths[path]; !submit {
		return "", false
	}
	var body struct {
		Message   *string `json:"message"`
		ErrorCode *string `json:"error_code"`
	}
	if json.Unmarshal(data, &body) != nil || body.Message == nil || body.ErrorCode == nil || !aptosErrorCode.MatchString(*body.ErrorCode) {
		return "", false
	}
	return common.AptosErrorMessage(*body.ErrorCode, *body.Message), true
}

// ServerErrorIsNodeReply reports whether a REST 5xx is the node's own answer rather than a failure
// in front of it: its body is JSON, and the status is not one the registry marks MayHaveReachedNode.
//
// CheckResponseError already calls every 5xx a node error. This answers the narrower question the
// relay path asks before turning a 5xx into a transport error: can the body be handed to the client?
// Horizon's 503 {"tx_status":"TRY_AGAIN_LATER"} can — it tells the client nothing was submitted and a
// retry is safe. A proxy's HTML 502 cannot. A 502 or 504 (and Cloudflare's 522/524) stays a transport
// failure even with a JSON body: a gateway that failed may already have forwarded the request, so a
// write's outcome is unknown, and "may have reached the node" is what keeps it "unclear".
func ServerErrorIsNodeReply(httpStatusCode int, data []byte) bool {
	if httpStatusCode < 500 || len(data) == 0 || !json.Valid(data) {
		return false
	}
	return !ServerStatusMayHaveReachedNode(httpStatusCode)
}

// ServerStatusMayHaveReachedNode reports whether the registry reads a 5xx, by its status alone, as a
// failure in front of the node that may have passed the request on (MayHaveReachedNode): a gateway's
// 502 and 504, Cloudflare's 522 and 524, and every 5xx no status row names.
func ServerStatusMayHaveReachedNode(httpStatusCode int) bool {
	return httpStatusCode >= 500 && common.ClassifyError(nil, common.ChainFamilyUnknown, common.TransportREST, httpStatusCode, "").MayHaveReachedNode
}

// checkCosmosTxError detects errors in Cosmos SDK transaction responses
// Cosmos returns HTTP 200 for both success and failed txs - must check tx_response.code
//
// On the broadcast, a failure at height 0 is the node refusing the transaction, and the message is
// CosmosTxRefusalMessage: the code and codespace the registry's refusal rows classify by, which
// the raw_log alone drops (MAG-5451). A BROADCAST_MODE_BLOCK failure with a height (the transaction
// ran), and a failure on another stateful api, keep the raw_log, as before. A read never gets here:
// its tx_response is the answer (CheckResponseError, MAG-5326).
func checkCosmosTxError(data []byte, broadcast bool) (bool, string) {
	var txResp cosmosTxResponse
	if err := json.Unmarshal(data, &txResp); err != nil {
		return false, "" // Not a Cosmos tx response, treat as success
	}

	// Non-zero code indicates error in Cosmos SDK
	if txResp.TxResponse.Code != cosmosSDKSuccessCode {
		if broadcast && txResp.refused() {
			return true, common.CosmosTxRefusalMessage(txResp.TxResponse.Codespace, uint32(txResp.TxResponse.Code), txResp.TxResponse.RawLog)
		}
		return true, txResp.TxResponse.RawLog
	}

	return false, ""
}

// RefusesTransaction reports whether a 2xx reply is the node refusing the transaction the request
// broadcast. Two readers: on the Cosmos broadcast path, a tx_response.code != 0 at height 0
// (MAG-5451); on Tron's broadcast paths, checkTronBroadcast (MAG-5323). The sender marks such a
// reply a node error, as it does any reply outside 2xx, and never resets or adds to the refuser's
// failure count for it. A Cosmos BROADCAST_MODE_BLOCK reply with a height is the transaction's
// outcome, not a refusal (cosmosTxResponse.refused).
//
// The sender asks it only of a reply CheckResponseError called an error, and a tx_response is one
// only on a Broadcast (MAG-5326). The Cosmos reader is gated to the broadcast path as well, the way
// Tron's is gated to Tron's own broadcast paths.
func (jm RestMessage) RefusesTransaction(data []byte) bool {
	path := jm.apiPath()
	if path == cosmosBroadcastPath {
		var txResp cosmosTxResponse
		return json.Unmarshal(data, &txResp) == nil && txResp.refused()
	}
	refused, _ := checkTronBroadcast(path, data)
	return refused
}

// apiPath is the spec api the request was parsed as, or, on a message built without one, its path
// without the query.
func (jm RestMessage) apiPath() string {
	if jm.SpecPath != "" {
		return jm.SpecPath
	}
	path, _, _ := strings.Cut(jm.Path, "?")
	return path
}

// extractErrorMessage attempts to extract error message from response body
// Tries common fields in order: "message", "error", raw body (truncated), or fallback to status
func extractErrorMessage(data []byte, httpStatusCode int) string {
	// Try to parse as JSON and extract error message
	var result map[string]interface{}
	if err := json.Unmarshal(data, &result); err == nil {
		// Try common error field names
		if msg, ok := result["message"].(string); ok && msg != "" {
			return msg
		}
		if msg, ok := result["error"].(string); ok && msg != "" {
			return msg
		}
		// Try nested error.message
		if errorObj, ok := result["error"].(map[string]interface{}); ok {
			if msg, ok := errorObj["message"].(string); ok && msg != "" {
				return msg
			}
		}
	}

	// Fallback: use raw body. A body over 1 KB is cut to its first 1 KB, redacted before the cut so no
	// part of a secret survives it (utils.CutHeadRedacted); a shorter one is left to its reader to redact.
	bodyStr := utils.CutHeadRedacted(string(data), 1024, "...")
	if bodyStr != "" {
		return bodyStr
	}

	// Final fallback: use HTTP status code
	return fmt.Sprintf("HTTP %d", httpStatusCode)
}

// GetParams is the request's parameters as the block parser (parser.RPCInput) reads them: the
// spec path's {placeholders} by name, the URL query, and the fields of a JSON body. A path or
// query value wins over a body field of the same name. A body that is not a JSON object (an
// array, a scalar) is the parameters only when the path and query name none.
func (rm RestMessage) GetParams() interface{} {
	urlObj, err := url.Parse(rm.Path)
	if err != nil {
		return nil
	}
	parsedMethod := urlObj.Path
	objectSpec := strings.Split(rm.SpecPath, "/")
	objectPath := strings.Split(parsedMethod, "/")
	if rm.SegmentsKeepEncodedSlashes {
		// The segments the spec path was matched on: the path split on its literal slashes, an
		// encoded slash kept inside its segment, each segment then decoded.
		objectPath = strings.Split(urlObj.EscapedPath(), "/")
		for i, segment := range objectPath {
			if decoded, err := url.PathUnescape(segment); err == nil {
				objectPath[i] = decoded
			}
		}
	}

	parameters := map[string]interface{}{}

	for index, element := range objectSpec {
		if strings.Contains(element, "{") {
			element = strings.Trim(element, "{}")
			parameters[element] = objectPath[index]
		}
	}
	for key, values := range urlObj.Query() {
		parameters[key] = strings.Join(values, ",")
	}
	body := rm.bodyParams()
	if fields, ok := body.(map[string]interface{}); ok {
		for key, value := range fields {
			if _, named := parameters[key]; !named {
				parameters[key] = value
			}
		}
	} else if body != nil && len(parameters) == 0 {
		return body
	}
	if len(parameters) == 0 {
		return nil
	}
	return parameters
}

// bodyParams is the request body decoded as JSON, or nil when there is none or it is not JSON.
//
// A method that carries a body names its block there: TRX asks for one as
// /wallet/getblockbynum {"num": N}, EOS as /v1/chain/get_block {"block_num_or_id": N}, the
// Rosetta API (ICP) as /block {"block_identifier": {"index": N}}, each spec reading it with
// PARSE_CANONICAL. Without the body those requests parse as NOT_APPLICABLE, and the spec's
// archive rule never sends an old block to an archive node (MAG-5307).
func (rm RestMessage) bodyParams() interface{} {
	if len(bytes.TrimSpace(rm.Msg)) == 0 {
		return nil
	}
	var body interface{}
	if err := json.Unmarshal(rm.Msg, &body); err != nil {
		return nil
	}
	return body
}

// GetResult will be deprecated after we remove old client
// Currently needed because of parser.RPCInput interface
func (rm RestMessage) GetResult() json.RawMessage {
	return nil
}

func (rm RestMessage) GetMethod() string {
	return rm.Path
}

func (rm RestMessage) GetID() json.RawMessage {
	return nil
}

func (rm RestMessage) GetError() *rpcclient.JsonError {
	return nil
}
