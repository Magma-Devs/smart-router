package rpcsmartrouter

import (
	"crypto/sha256"
	"encoding/base64"
	"encoding/hex"
	"errors"
	"strings"

	"github.com/goccy/go-json"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"google.golang.org/grpc/codes"
	"google.golang.org/protobuf/encoding/protowire"
)

// grpcWriteReplyOutcome reads the method's bundled wire schema, without reflection.
func grpcWriteReplyOutcome(gm *rpcInterfaceMessages.GrpcMessage, result *common.RelayResult) string {
	if result == nil || result.Reply == nil {
		return writeOutcomeUnknown
	}
	var node struct {
		ErrorCode    uint32 `json:"error_code"`
		ErrorMessage string `json:"error_message"`
	}
	if json.Unmarshal(result.Reply.Data, &node) == nil && node.ErrorCode != 0 {
		if reading, known := gm.WriteCopy(node.ErrorCode, node.ErrorMessage); known {
			return grpcCopyOutcome(reading.Outcome)
		}
		return grpcStatusOutcome(node.ErrorCode, node.ErrorMessage)
	}
	switch strings.TrimPrefix(gm.Path, "/") {
	case cosmosGRPCBroadcastMethod:
		tx, ok := rpcInterfaceMessages.ReadCosmosBroadcastTx(result.Reply.Data)
		if !ok {
			return writeOutcomeUnknown
		}
		if tx.Height > 0 || tx.Code == 0 || (tx.Code == 19 && tx.Codespace == "sdk") {
			return writeOutcomeAccepted
		}
		if tx.Code == 5 && tx.Codespace == "sdk" {
			return writeOutcomeRejected
		}
		return writeOutcomeUnknown
	case suiGRPCExecuteMethod:
		if !gm.IsChainListWrite() {
			return ""
		}
		if !rpcInterfaceMessages.ProtoWireFields(result.Reply.Data, func(protowire.Number, protowire.Type, uint64, []byte) {}) {
			return writeOutcomeUnknown
		}
		return writeOutcomeAccepted
	case concordiumGRPCSendMethod:
		if concordiumTransactionHash(result.Reply.Data) != "" {
			return writeOutcomeAccepted
		}
	}
	return writeOutcomeUnknown
}

// grpcStatusOutcome reads a copy's gRPC status on a chain with no write rows for it. A refusal of
// the call itself (PERMISSION_DENIED, UNAUTHENTICATED) and a request over the node's own receive
// limit are rejected: the handler never saw the transaction. A rate limit (RESOURCE_EXHAUSTED) may
// have run, as a 429 does on every interface: a gateway can throttle after it passed the write on,
// and a gateway can answer RESOURCE_EXHAUSTED itself (Envoy's rate_limited_as_resource_exhausted).
// The node's own INVALID_ARGUMENT goes back as it came (""). Any other status may have run.
func grpcStatusOutcome(code uint32, message string) string {
	switch codes.Code(code) {
	case codes.PermissionDenied, codes.Unauthenticated:
		return writeOutcomeRejected
	case codes.ResourceExhausted:
		if strings.HasPrefix(message, grpcRequestOverNodeLimit) {
			return writeOutcomeRejected
		}
		return writeOutcomeUnknown
	case codes.InvalidArgument:
		return "" // No chain refusal rows: preserve the node's answer.
	default:
		return writeOutcomeUnknown
	}
}

// grpcRequestOverNodeLimit opens the status a gRPC server answers a request larger than it accepts
// with, before any handler runs. The transaction client tells the node's status from its own
// receive limit on the reply, which may have run.
const grpcRequestOverNodeLimit = "grpc: received message larger than max"

func grpcCopyOutcome(outcome rpcInterfaceMessages.GRPCWriteOutcome) string {
	switch outcome {
	case rpcInterfaceMessages.GRPCWriteAccepted:
		return writeOutcomeAccepted
	case rpcInterfaceMessages.GRPCWriteRejected:
		return writeOutcomeRejected
	default:
		return writeOutcomeUnknown
	}
}

// grpcWriteMessage is msg's gRPC request when it is a transaction write the router reads the
// outcome of: a fan-out to every provider of one of the three bundled transaction methods (Sui's
// ExecuteTransaction only on a chain with Sui's list). nil for any other request.
func grpcWriteMessage(msg chainlib.ProtocolMessage) *rpcInterfaceMessages.GrpcMessage {
	if chainlib.GetStateful(msg) != common.CONSISTENCY_SELECT_ALL_PROVIDERS || msg.GetApiCollection() == nil || msg.GetApiCollection().CollectionData.ApiInterface != spectypes.APIInterfaceGrpc {
		return nil
	}
	gm, ok := msg.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return nil
	}
	switch strings.TrimPrefix(gm.Path, "/") {
	case cosmosGRPCBroadcastMethod, concordiumGRPCSendMethod:
		return gm
	case suiGRPCExecuteMethod:
		if gm.IsChainListWrite() {
			return gm
		}
	}
	return nil // No bundled transaction reply schema for this method.
}

// grpcAcceptedCopy is the reply to a gRPC write some copy shows the chain took, chosen before the
// request's headers are built so they describe the copy the client gets: the relay's own result
// when it is accepted, else the first accepted success, else the first accepted node copy. nil when
// no copy was accepted.
//
// A Cosmos BroadcastTx code 19 ("tx already in mempool") is a refusal to the fan-out, so the
// broadcast waits for a sibling that takes the transaction and the client gets that code 0 (#769).
// The write is accepted either way: with no code 0, the client gets a code-19 copy, as the node's
// answer and not as a node error.
func grpcAcceptedCopy(gm *rpcInterfaceMessages.GrpcMessage, processor *relaycore.RelayProcessor, result *common.RelayResult) *common.RelayResult {
	answer := func(candidate common.RelayResult) *common.RelayResult {
		candidate.IsNodeError = false
		return &candidate
	}
	if result != nil && grpcWriteReplyOutcome(gm, result) == writeOutcomeAccepted {
		return answer(*result)
	}
	if processor == nil {
		return nil
	}
	successes, nodes, _ := processor.GetResultsDetail()
	for i := range successes {
		if grpcWriteReplyOutcome(gm, &successes[i]) == writeOutcomeAccepted {
			return answer(successes[i])
		}
	}
	for _, node := range nodes {
		if node.Response != nil && grpcWriteReplyOutcome(gm, &node.Response.RelayResult) == writeOutcomeAccepted {
			return answer(node.Response.RelayResult)
		}
	}
	return nil
}

// finishGRPCWrite aggregates evidence across the single fan-out. A node's error status alone
// cannot settle a write: an accepted copy wins, then uncertainty, then refusal, then not sent.
// It runs before relay_end so the log and the listener see the same verdict and hash.
func (rpcss *RPCSmartRouterServer) finishGRPCWrite(msg chainlib.ProtocolMessage, processor *relaycore.RelayProcessor, result *common.RelayResult, cause error) (*common.RelayResult, error) {
	gm := grpcWriteMessage(msg)
	if gm == nil {
		return result, cause
	}
	outcome := writeOutcomeNotSent
	answered := 0
	// The copy the client gets when the write was accepted: the relay's own result when it is one
	// (SendParsedRelay's grpcAcceptedCopy put it there, with this request's headers), else the
	// first accepted success, else the first accepted node copy.
	var accepted *common.RelayResult
	if result != nil && grpcWriteReplyOutcome(gm, result) == writeOutcomeAccepted {
		accepted = result
	}
	keep := func(candidate common.RelayResult) {
		if accepted == nil {
			accepted = &candidate
		}
	}
	legacy := false
	note := func(value string) {
		if value == "" {
			legacy = true
			return
		}
		if outcome == writeOutcomeAccepted {
			return
		}
		if value == writeOutcomeAccepted || value == writeOutcomeUnknown || outcome == writeOutcomeNotSent {
			outcome = value
		}
	}
	if processor != nil {
		successes, nodes, failures := processor.GetResultsDetail()
		for _, success := range successes {
			answered++
			value := grpcWriteReplyOutcome(gm, &success)
			if value == writeOutcomeAccepted {
				keep(success)
			}
			note(value)
		}
		for _, node := range nodes {
			answered++
			if node.Response == nil {
				note(writeOutcomeUnknown)
			} else {
				value := grpcWriteReplyOutcome(gm, &node.Response.RelayResult)
				if value == writeOutcomeAccepted {
					keep(node.Response.RelayResult)
				}
				note(value)
			}
		}
		for _, failure := range failures {
			answered++
			var undelivered *common.GRPCCallUndeliveredError
			if requestNeverSent(failure.Err) || errors.As(failure.Err, &undelivered) {
				continue
			}
			var node *routersession.GRPCStatusError
			if errors.As(failure.Err, &node) {
				if reading, known := gm.WriteCopy(node.Code, node.Message); known {
					note(grpcCopyOutcome(reading.Outcome))
					continue
				}
				note(grpcStatusOutcome(node.Code, node.Message))
				continue
			}
			note(writeOutcomeUnknown)
		}
		if answered < processor.GetUsedProviders().SessionsDispatched() {
			note(writeOutcomeUnknown)
		}
	}
	// The node's own INVALID_ARGUMENT goes back as it came only when no copy was accepted and none
	// may have run. A copy that may have run makes the write unknown beside it, as the node's own
	// answer beside such a copy does on JSON-RPC (writeVerdictFor).
	if legacy && outcome != writeOutcomeAccepted && outcome != writeOutcomeUnknown {
		return result, cause
	}
	if accepted != nil {
		result = accepted
		cause = nil
	}
	stamped := common.RelayResult{}
	if result != nil {
		stamped = *result
	}
	if accepted != nil {
		stamped.IsNodeError = false // A Cosmos code 19 is a refusal to the fan-out only.
	}
	reply := pairingtypes.RelayReply{}
	if stamped.Reply != nil {
		reply = *stamped.Reply
		reply.Metadata = append([]pairingtypes.Metadata(nil), reply.Metadata...)
	}
	stamped.Reply = &reply
	event := relayEnd{apiInterface: spectypes.APIInterfaceGrpc, stateful: true}
	event.readTransaction(msg, stamped.Reply.Data)
	hash := event.txHash
	if hash == "" {
		hash = grpcWriteRequestHash(gm)
	}

	metadata := stamped.Reply.Metadata[:0]
	for _, md := range stamped.Reply.Metadata {
		if !strings.EqualFold(md.Name, common.WRITE_OUTCOME_HEADER_NAME) && !strings.EqualFold(md.Name, common.TX_HASH_HEADER_NAME) {
			metadata = append(metadata, md)
		}
	}
	stamped.Reply.Metadata = metadata
	stampWriteOutcome(&stamped, outcome, hash)
	if outcome == writeOutcomeUnknown {
		stamped.ClientFacing = nil
		return &stamped, &common.GRPCWriteOutcomeUnknownError{Message: "OUTCOME_UNKNOWN: " + unknownWriteMessage(hash)}
	}
	return &stamped, cause
}

// grpcWriteRequestHash hashes the signed bytes, never the protobuf envelope. Concordium's
// raw_block_item already includes the block-item kind (SDK Transaction.serializeBlockItem);
// its transaction id is SHA-256 of those bytes. JSON byte fields use protobuf base64.
func grpcWriteRequestHash(gm *rpcInterfaceMessages.GrpcMessage) string {
	method := strings.TrimPrefix(gm.Path, "/")
	field := protowire.Number(1)
	key, camel := "tx_bytes", "txBytes"
	if method == concordiumGRPCSendMethod {
		field = 5
		key = "raw_block_item"
		camel = "rawBlockItem"
	} else if method != cosmosGRPCBroadcastMethod {
		return ""
	}
	var raw []byte
	if routersession.GRPCRequestNeedsDescriptor(gm.Msg) {
		var fields map[string]json.RawMessage
		if json.Unmarshal(gm.Msg, &fields) != nil {
			return ""
		}
		encoded := fields[key]
		if encoded == nil {
			encoded = fields[camel]
		}
		var value string
		if json.Unmarshal(encoded, &value) != nil {
			return ""
		}
		var err error
		raw, err = base64.StdEncoding.DecodeString(value)
		if err != nil {
			raw, err = base64.RawStdEncoding.DecodeString(value)
		}
		if err != nil {
			raw, err = base64.URLEncoding.DecodeString(value)
		}
		if err != nil {
			raw, err = base64.RawURLEncoding.DecodeString(value)
		}
		if err != nil {
			return ""
		}
	} else {
		if method == concordiumGRPCSendMethod {
			if !rpcInterfaceMessages.ProtoWireFields(gm.Msg, func(num protowire.Number, typ protowire.Type, _ uint64, value []byte) {
				if num >= 1 && num <= 5 {
					raw = nil
					if num == 5 && typ == protowire.BytesType {
						raw = value
					}
				}
			}) {
				return ""
			}
		} else {
			raw, _ = protoWireBytesField(gm.Msg, field)
		}
	}
	if len(raw) == 0 {
		return ""
	}
	sum := sha256.Sum256(raw)
	hash := hex.EncodeToString(sum[:])
	if method == cosmosGRPCBroadcastMethod {
		hash = strings.ToUpper(hash)
	}
	return hash
}
