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
		switch codes.Code(node.ErrorCode) {
		case codes.ResourceExhausted, codes.PermissionDenied, codes.Unauthenticated:
			return writeOutcomeRejected
		case codes.InvalidArgument:
			return "" // No chain refusal rows: preserve the node's answer.
		default:
			return writeOutcomeUnknown
		}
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

// finishGRPCWrite aggregates evidence across the single fan-out. A node's error status alone
// cannot settle a write: an accepted copy wins, then uncertainty, then refusal, then not sent.
// It runs before relay_end so the log and the listener see the same verdict and hash.
func (rpcss *RPCSmartRouterServer) finishGRPCWrite(msg chainlib.ProtocolMessage, processor *relaycore.RelayProcessor, result *common.RelayResult, cause error) (*common.RelayResult, error) {
	if chainlib.GetStateful(msg) != common.CONSISTENCY_SELECT_ALL_PROVIDERS || msg.GetApiCollection() == nil || msg.GetApiCollection().CollectionData.ApiInterface != spectypes.APIInterfaceGrpc {
		return result, cause
	}
	gm, ok := msg.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	if !ok {
		return result, cause
	}
	switch strings.TrimPrefix(gm.Path, "/") {
	case suiGRPCExecuteMethod, cosmosGRPCBroadcastMethod, concordiumGRPCSendMethod:
	default:
		return result, cause // No bundled transaction reply schema for this method.
	}
	if strings.TrimPrefix(gm.Path, "/") == suiGRPCExecuteMethod && !gm.IsChainListWrite() {
		return result, cause
	}
	outcome := writeOutcomeNotSent
	answered := 0
	var accepted *common.RelayResult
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
				saved := success
				accepted = &saved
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
					saved := node.Response.RelayResult
					accepted = &saved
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
				switch codes.Code(node.Code) {
				case codes.ResourceExhausted, codes.PermissionDenied, codes.Unauthenticated:
					note(writeOutcomeRejected)
					continue
				case codes.InvalidArgument:
					note("")
					continue
				}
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
