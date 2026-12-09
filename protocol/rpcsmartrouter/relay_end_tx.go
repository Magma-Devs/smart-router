package rpcsmartrouter

import (
	"cmp"
	"encoding/base64"
	"encoding/hex"
	"encoding/json"
	"math/big"
	"strings"

	"github.com/ethereum/go-ethereum/common/hexutil"
	"google.golang.org/protobuf/encoding/protowire"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// relay_end's transaction fields: the id a submitted transaction has on its chain (tx_hash), and its
// execution result (tx_status, tx_error) when the submit's reply reports one. docs/RELAY-END-EVENT.md
// lists, per chain, which method each is read from.

// tx_status values.
const (
	relayEndTxSuccess = "success"
	relayEndTxFailure = "failure"
)

// relayEndTxReplyLimit bounds the reply relay_end reads for a transaction: a submit's answer is small.
const relayEndTxReplyLimit = 64 << 10

// The submit methods whose reply, or request, names the transaction.
const (
	solanaSendMethod           = "sendTransaction"
	suiJSONRPCExecuteMethod    = "sui_executeTransactionBlock"
	suiGraphQLExecuteRootField = "executeTransaction"
)

// The gRPC submits whose reply names the transaction. Their replies are protobuf, read from the wire
// by the field numbers in the chains' own proto files, so neither a descriptor nor a provider's
// reflection service is needed to read them.
const (
	cosmosGRPCBroadcastMethod = rpcInterfaceMessages.CosmosGRPCBroadcastMethod
	concordiumGRPCSendMethod  = "concordium.v2.Queries/SendBlockItem"
	suiGRPCExecuteMethod      = "sui.rpc.v2.TransactionExecutionService/ExecuteTransaction"
)

// cosmosTxSubmitMethods are the Cosmos submits whose reply carries the transaction's hash, by api
// name without the leading slash. The Tendermint RPC's other write, broadcast_evidence, answers with
// the evidence's hash, which names no transaction.
var cosmosTxSubmitMethods = map[string]struct{}{
	"broadcast_tx_sync":     {},
	"broadcast_tx_async":    {},
	"broadcast_tx_commit":   {},
	"cosmos/tx/v1beta1/txs": {},
}

// readFailedRESTWriteTxHash names a REST write no copy served by the hash one of its copies' answers
// names, ahead of the formula's (MAG-5257). Such a write ends in an error, so readTransaction had no
// reply to read; yet a node that answered with an error status may still name the transaction it
// holds: Horizon's timeout problem names it in extras.hash, a write the router reads as one that may
// have run. Only the fields each node software computes are read (restReplyNamedTxHash), never one it
// echoes from the request, such as Horizon's envelope_xdr or Sidecar's transaction. The copies are the
// same transaction, so the first answer that names one is taken; a copy the router never sent answered
// nothing. Nothing else changes: the event's reply fields still describe the reply the client got.
func (e *relayEnd) readFailedRESTWriteTxHash(protocolMessage chainlib.ProtocolMessage) {
	if e.apiInterface != spectypes.APIInterfaceRest || !e.stateful || e.isBatch || protocolMessage == nil {
		return
	}
	for _, attempt := range e.attempts {
		if attempt.outcome == attemptOutcomeNotSent {
			continue
		}
		body := attempt.statusBody
		if attempt.reply != nil {
			body = attempt.reply.Data
		}
		if hash := restReplyNamedTxHash(e.chain, protocolMessage, body); hash != "" {
			e.txHash = hash
			return
		}
	}
}

// readTransaction fills the transaction fields from the reply the client got, nil when it got none or
// one over relayEndTxReplyLimit, and for an EVM submit from the signed transaction it sends. A REST
// submit's hash is the one its reply names, and with none, the one its chain's formula computes from
// the request (restRequestTxHash). A batch is not read: its reply answers several requests.
func (e *relayEnd) readTransaction(protocolMessage chainlib.ProtocolMessage, reply []byte) {
	if e.isBatch || protocolMessage == nil {
		return
	}
	api := protocolMessage.GetApi()
	if api == nil {
		return
	}
	if len(reply) > relayEndTxReplyLimit {
		reply = nil
	}
	switch e.apiInterface {
	case spectypes.APIInterfaceJsonRPC:
		switch api.Name {
		case rywWriteMethod:
			e.txHash = evmTxHash(protocolMessage, reply)
		case solanaSendMethod:
			e.txHash = solanaTxSignature(reply)
		case suiJSONRPCExecuteMethod:
			e.txHash, e.txStatus, e.txError = suiJSONRPCExecution(reply)
		}
	case spectypes.APIInterfaceGraphQL:
		// One root field: a mutation that selects several has no single transaction to name.
		if api.Name == suiGraphQLExecuteRootField {
			e.txHash, e.txStatus, e.txError = suiGraphQLExecution(reply)
			// With no digest in the reply (the mutation did not select it, or the client got a node
			// error, the router's unknown reply or none), the digest is computed from the
			// transaction in the request (MAG-4909), the one the unknown reply hands the client.
			if e.txHash == "" {
				e.txHash = graphQLWriteDigest(protocolMessage)
			}
		}
	case spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceRest:
		// Read on a write only: REST names the transaction query by events with the submit's path.
		if !e.stateful {
			return
		}
		if len(reply) > 0 {
			// A Cosmos node answers a refused transaction with a normal reply, so the outcome stays ok
			// and the reply's code says whether the node took it.
			tx, hash, found := cosmosTxOutcome(reply)
			if found {
				e.txCode, e.txCodespace = tx.Code, tx.Codespace
				if *tx.Code != 0 {
					e.txLog = relayEndText(cmp.Or(tx.Log, tx.RawLog))
				}
			}
			if _, submit := cosmosTxSubmitMethods[strings.TrimPrefix(api.Name, "/")]; submit && isCosmosTxHash(hash) && e.apiInterface == spectypes.APIInterfaceTendermintRPC {
				e.txHash = hash
			}
		}
		// A REST submit's hash is the one its reply names (a Cosmos SDK tx_response's txhash included),
		// the node's own word on the transaction it took, and with none, the one the chain's formula
		// computes from the request (MAG-5257). A write no copy served has no reply here: its copies'
		// answers are read after (readFailedRESTWriteTxHash).
		if e.apiInterface == spectypes.APIInterfaceRest {
			e.txHash = restSubmitTxHash(e.chain, protocolMessage, reply)
		}
	case spectypes.APIInterfaceGrpc:
		// Each submit has a method of its own, so the name says it is one.
		switch strings.TrimPrefix(api.Name, "/") {
		case cosmosGRPCBroadcastMethod:
			tx, found := rpcInterfaceMessages.ReadCosmosBroadcastTx(reply)
			if !found {
				return
			}
			e.txCode, e.txCodespace = &tx.Code, tx.Codespace
			if tx.Code != 0 {
				e.txLog = relayEndText(tx.RawLog)
			}
			if isCosmosTxHash(tx.Hash) {
				e.txHash = tx.Hash
			}
		case concordiumGRPCSendMethod:
			e.txHash = concordiumTransactionHash(reply)
		case suiGRPCExecuteMethod:
			// The reply holds only what the caller's read mask asked for (MAG-5186, decision D9).
			// With no digest in it, the digest is computed from the transaction in the request, so a
			// refused send, a send that may have run and one nobody answered still name a hash.
			e.txHash, e.txStatus, e.txError = suiGRPCExecution(reply)
			if e.txHash == "" {
				e.txHash = suiGRPCRequestDigest(protocolMessage)
			}
		}
	}
}

// concordiumTransactionHash is a SendBlockItem reply's hash: TransactionHash's value, field 1, 32
// bytes, written in lowercase hex as Concordium writes it.
func concordiumTransactionHash(reply []byte) string {
	var hash []byte
	if !rpcInterfaceMessages.ProtoWireFields(reply, func(num protowire.Number, typ protowire.Type, _ uint64, value []byte) {
		if num == 1 && typ == protowire.BytesType {
			hash = value
		}
	}) || len(hash) != 32 {
		return ""
	}
	return hex.EncodeToString(hash)
}

// suiGRPCExecution reads an ExecuteTransactionResponse (sui/rpc/v2/transaction_execution_service.proto):
// its transaction, field 1, an ExecutedTransaction whose digest is field 1 and effects field 4. The
// effects' transaction_digest is field 7 and status field 4, an ExecutionStatus whose success is
// field 1 and error field 2, an ExecutionError whose description is field 1. The reply carries only
// the fields the caller's read mask selected; Sui's default is the effects alone.
func suiGRPCExecution(reply []byte) (hash, status, errorText string) {
	executed, found := protoWireBytesField(reply, 1)
	if !found {
		return "", "", ""
	}
	var digest, effectsDigest string
	var effects []byte
	if !rpcInterfaceMessages.ProtoWireFields(executed, func(num protowire.Number, typ protowire.Type, _ uint64, value []byte) {
		switch {
		case num == 1 && typ == protowire.BytesType:
			digest = string(value)
		case num == 4 && typ == protowire.BytesType:
			effects = value
		}
	}) {
		return "", "", ""
	}
	var executionStatus []byte
	rpcInterfaceMessages.ProtoWireFields(effects, func(num protowire.Number, typ protowire.Type, _ uint64, value []byte) {
		switch {
		case num == 4 && typ == protowire.BytesType:
			executionStatus = value
		case num == 7 && typ == protowire.BytesType:
			effectsDigest = string(value)
		}
	})
	if digest = cmp.Or(digest, effectsDigest); isBase58OfSize(digest, 32) {
		hash = digest
	}
	var success *bool
	var executionError []byte
	rpcInterfaceMessages.ProtoWireFields(executionStatus, func(num protowire.Number, typ protowire.Type, varint uint64, value []byte) {
		switch {
		case num == 1 && typ == protowire.VarintType:
			succeeded := varint != 0
			success = &succeeded
		case num == 2 && typ == protowire.BytesType:
			executionError = value
		}
	})
	switch {
	case success == nil:
	case *success:
		status = relayEndTxSuccess
	default:
		status = relayEndTxFailure
		if description, found := protoWireBytesField(executionError, 1); found {
			errorText = relayEndText(string(description))
		}
	}
	return hash, status, errorText
}

// suiGRPCRequestDigest is the digest of the transaction an ExecuteTransaction request carries, by
// Sui's formula (rpcInterfaceMessages.SuiTransactionDataDigest), or "" when the request holds no
// transaction bytes. The transaction is the request's field 1, a Transaction whose BCS is field 1,
// a Bcs whose value is field 2. A JSON request names the same fields, with the bytes in base64.
func suiGRPCRequestDigest(protocolMessage chainlib.ProtocolMessage) string {
	grpcMessage, ok := protocolMessage.GetRPCMessage().(*rpcInterfaceMessages.GrpcMessage)
	if !ok || grpcMessage == nil {
		return ""
	}
	var transactionData []byte
	if routersession.GRPCRequestNeedsDescriptor(grpcMessage.Msg) {
		var request struct {
			Transaction *struct {
				Bcs *struct {
					Value string `json:"value"`
				} `json:"bcs"`
			} `json:"transaction"`
		}
		if json.Unmarshal(grpcMessage.Msg, &request) != nil || request.Transaction == nil || request.Transaction.Bcs == nil {
			return ""
		}
		// protojson writes bytes in standard base64 and reads the URL-safe alphabet too.
		value := request.Transaction.Bcs.Value
		decoded, err := base64.StdEncoding.DecodeString(value)
		if err != nil {
			if decoded, err = base64.URLEncoding.DecodeString(value); err != nil {
				return ""
			}
		}
		transactionData = decoded
	} else {
		transaction, found := protoWireBytesField(grpcMessage.Msg, 1)
		if !found {
			return ""
		}
		bcs, found := protoWireBytesField(transaction, 1)
		if !found {
			return ""
		}
		if transactionData, found = protoWireBytesField(bcs, 2); !found {
			return ""
		}
	}
	if len(transactionData) == 0 {
		return ""
	}
	return rpcInterfaceMessages.SuiTransactionDataDigest(transactionData)
}

// protoWireBytesField is a message's last top-level length-delimited field num, which is what
// protobuf's own decoder keeps for a singular bytes or string field written more than once. A message
// field written more than once is merged instead, its occurrences read as one message: a reader that
// hashes one (tronBroadcastHexTxID) counts them itself. found is false when the message does not
// decode or has none.
func protoWireBytesField(message []byte, num protowire.Number) (value []byte, found bool) {
	if !rpcInterfaceMessages.ProtoWireFields(message, func(fieldNum protowire.Number, typ protowire.Type, _ uint64, fieldValue []byte) {
		if fieldNum == num && typ == protowire.BytesType {
			value, found = fieldValue, true
		}
	}) {
		return nil, false
	}
	return value, found
}

// evmTxHash is an eth_sendRawTransaction's hash: the one its reply returns, or, when the reply
// returns none (a node's refusal, or no reply at all), the one computed from the signed transaction
// in its params, so a refused write or one whose outcome is unknown can still be looked up.
func evmTxHash(protocolMessage chainlib.ProtocolMessage, reply []byte) string {
	if hash := rywReplyTxHash(reply); hash != "" {
		if _, err := hexutil.Decode(hash); err == nil {
			return hash
		}
	}
	rawHex, ok := firstStringParam(protocolMessage)
	if !ok {
		return ""
	}
	raw, err := hexutil.Decode(rawHex)
	if err != nil {
		return ""
	}
	_, hash, ok := evmTxSenderAndHash(raw)
	if !ok {
		return ""
	}
	return hash
}

// solanaTxSignature is a sendTransaction's signature, the transaction's id: its reply's result, a
// 64-byte value in base58. Stellar's sendTransaction, which answers with an object, names none.
func solanaTxSignature(reply []byte) string {
	var answer struct {
		Result string `json:"result"`
	}
	if json.Unmarshal(reply, &answer) != nil || !isBase58OfSize(answer.Result, 64) {
		return ""
	}
	return answer.Result
}

// suiJSONRPCExecution reads a sui_executeTransactionBlock reply: result.digest, and the execution
// status in result.effects, which the reply carries when the client asked for showEffects.
func suiJSONRPCExecution(reply []byte) (hash, status, errorText string) {
	var answer struct {
		Result *struct {
			Digest  string `json:"digest"`
			Effects *struct {
				Status *struct {
					Status string `json:"status"`
					Error  string `json:"error"`
				} `json:"status"`
			} `json:"effects"`
		} `json:"result"`
	}
	if json.Unmarshal(reply, &answer) != nil || answer.Result == nil {
		return "", "", ""
	}
	if isBase58OfSize(answer.Result.Digest, 32) {
		hash = answer.Result.Digest
	}
	if effects := answer.Result.Effects; effects != nil && effects.Status != nil {
		switch effects.Status.Status {
		case "success":
			status = relayEndTxSuccess
		case "failure":
			status, errorText = relayEndTxFailure, relayEndText(effects.Status.Error)
		}
	}
	return hash, status, errorText
}

// suiGraphQLExecution reads an executeTransaction mutation's reply: data's one entry, under the root
// field's name or the client's alias for it, and in it effects, of which the reply carries only what
// the client selected. effects.digest is the transaction's digest, as is effects.transaction.digest.
func suiGraphQLExecution(reply []byte) (hash, status, errorText string) {
	var answer struct {
		Data map[string]json.RawMessage `json:"data"`
	}
	if json.Unmarshal(reply, &answer) != nil || len(answer.Data) != 1 {
		return "", "", ""
	}
	var execution struct {
		Effects *struct {
			Status         string `json:"status"`
			Digest         string `json:"digest"`
			ExecutionError *struct {
				Message string `json:"message"`
			} `json:"executionError"`
			Transaction *struct {
				Digest string `json:"digest"`
			} `json:"transaction"`
		} `json:"effects"`
	}
	for _, field := range answer.Data {
		if json.Unmarshal(field, &execution) != nil {
			return "", "", ""
		}
	}
	effects := execution.Effects
	if effects == nil {
		return "", "", ""
	}
	digest := effects.Digest
	if effects.Transaction != nil {
		digest = cmp.Or(effects.Transaction.Digest, digest)
	}
	if isBase58OfSize(digest, 32) {
		hash = digest
	}
	switch effects.Status {
	case "SUCCESS":
		status = relayEndTxSuccess
	case "FAILURE":
		status = relayEndTxFailure
		if effects.ExecutionError != nil {
			errorText = relayEndText(effects.ExecutionError.Message)
		}
	}
	return hash, status, errorText
}

// isCosmosTxHash reports whether text is a CometBFT transaction hash: a SHA-256, 32 bytes in hex, in
// either case.
func isCosmosTxHash(text string) bool {
	if len(text) != 64 {
		return false
	}
	_, err := hex.DecodeString(text)
	return err == nil
}

const base58Alphabet = "123456789ABCDEFGHJKLMNPQRSTUVWXYZabcdefghijkmnopqrstuvwxyz"

// isBase58OfSize reports whether text is size bytes in base58, Bitcoin's alphabet, which Solana and
// Sui write ids in.
func isBase58OfSize(text string, size int) bool {
	// A base58 digit carries more than 5 bits, so size bytes never take more than 2*size of them.
	if text == "" || len(text) > 2*size {
		return false
	}
	leadingZeros := len(text) - len(strings.TrimLeft(text, "1"))
	value, radix, digit := new(big.Int), big.NewInt(58), new(big.Int)
	for i := 0; i < len(text); i++ {
		index := strings.IndexByte(base58Alphabet, text[i])
		if index < 0 {
			return false
		}
		value.Mul(value, radix).Add(value, digit.SetInt64(int64(index)))
	}
	return leadingZeros+len(value.Bytes()) == size
}
