package rpcInterfaceMessages

import (
	"regexp"

	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// The Cosmos SDK's gRPC list, writes (MAG-6471): the BroadcastTx status that carries the SDK's
// refusal of bytes that do not decode as a transaction.
//
// BroadcastTx answers a transaction CheckTx refused with gRPC OK and the refusal's code in its
// tx_response, which the coded readers read (checkGRPCBroadcast, and the write's outcome). An
// application whose CheckTx returns the refusal as an error instead hands it to BroadcastTx through
// CometBFT's mempool, which does not add the transaction: celestia-app's CheckTx returns the SDK
// decoder's error (x/auth/tx/decoder.go) for bytes that do not decode, before baseapp's CheckTx runs.
// The gRPC server answers with the status the SDK's error builds itself (cosmossdk.io/errors,
// Error.GRPCStatus): "codespace <codespace> code <code>: <description>", each wrap's text after it,
// under the gRPC code the error registered, UNKNOWN for the SDK's own errors:
//
//	UNKNOWN  codespace sdk code 2: tx parse error: invalid length; proto: invalid field number
//
// The list reads that status alone, ErrTxDecode (sdk 2, "tx parse error") under UNKNOWN, whatever
// it wraps: CHAIN_TX_REJECTED, the verdict a coded decode refusal gets, and rejected. The answering
// node refused the bytes before the SDK's CheckTx ran, so the copy did not run there. Whether bytes
// decode is the node binary's: the decoder also refuses, as ErrTxDecode, an unknown field and a
// message type the node's interface registry does not resolve (x/auth/tx/decoder.go). Nodes on the
// chain's binary decode alike; a node on another binary, during an upgrade for example, may decode
// bytes this one refused. A copy that took them makes the write accepted, and one that may have run
// makes it unknown: rpcsmartrouter's finishGRPCWrite takes an accepted copy first, then one that
// may have run, then a refusal. celestia-app v11.0.0 decodes a blob transaction's inner transaction
// with the same decoder (handleBlobCheckTx in app/check_tx.go, ValidateBlobTxSkipCommitment in
// x/blob/types), so one that does not decode answers this status too, and the list reads it the
// same; that is from the source, not a capture.
//
// Every other status is not the list's (known false): the status table reads it as it did before the
// list, and the spec rows' comparison sees it, which a status the list reads skips (ChainRowVerdict
// comes first). That includes another code in the same form. It is not always a refusal of the
// transaction: the SDK's gRPC server makes a query context before BroadcastTx runs, and a node with no
// block yet fails that with sdk 26, "invalid height: <app> is not ready; please wait for first block".
// And no node was seen to answer a write with a code the refusal rows name in this form. The blob
// module's own refusals (its codespace's codes) were not probed, and the list declines them.
var cosmosGRPCRows = grpcChainRows{
	writeMethod: CosmosGRPCBroadcastMethod,
	writeCopy:   cosmosGRPCWriteCopy,
}

// cosmosTxDecodeRefusal opens the status of ErrTxDecode (cosmos-sdk types/errors), whatever it wraps.
var cosmosTxDecodeRefusal = regexp.MustCompile(`^codespace sdk code 2: tx parse error(?::|$)`)

// cosmosGRPCWriteCopy reads one BroadcastTx copy's error status (cosmosGRPCRows).
func cosmosGRPCWriteCopy(code uint32, message string) (GRPCWriteCopy, bool) {
	if codes.Code(code) != codes.Unknown || !cosmosTxDecodeRefusal.MatchString(message) {
		return GRPCWriteCopy{}, false
	}
	return GRPCWriteCopy{Outcome: GRPCWriteRejected, Verdict: common.RouterErrorChainTxRejected}, true
}
