package rpcInterfaceMessages

import (
	"regexp"
	"strconv"

	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// The Cosmos SDK's gRPC list, writes (MAG-6471): the BroadcastTx statuses that carry the SDK's own
// error.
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
// The list reads that status alone: UNKNOWN, opening with the SDK's codespace and a code above 0. Its
// verdict is the refusal rows' for that codespace and code (common.CosmosTxRefusalVerdict), the verdict
// a coded refusal gets. Its outcome:
//   - ErrTxDecode (sdk 2, "tx parse error") is rejected: bytes that do not decode as a transaction
//     ran on no node.
//   - Any other code may have run, as an UNKNOWN status did before the list. celestia-app's other
//     answers of this kind (a blob transaction's checks, under other codespaces and codes) were not
//     probed.
//
// Every other status, and an UNKNOWN in any other words, is not the list's (known false): the status
// table reads it, as it did before.
var cosmosGRPCRows = grpcChainRows{
	writeMethod: CosmosGRPCBroadcastMethod,
	writeCopy:   cosmosGRPCWriteCopy,
}

// cosmosSDKStatusLead opens the status a Cosmos SDK error builds itself: its codespace and its code.
var cosmosSDKStatusLead = regexp.MustCompile(`^codespace (\S+) code (\d+): `)

// cosmosTxDecodeRefusal opens the status of ErrTxDecode (cosmos-sdk types/errors), whatever it wraps.
var cosmosTxDecodeRefusal = regexp.MustCompile(`^codespace sdk code 2: tx parse error(?::|$)`)

// cosmosGRPCWriteCopy reads one BroadcastTx copy's error status (cosmosGRPCRows).
func cosmosGRPCWriteCopy(code uint32, message string) (GRPCWriteCopy, bool) {
	if codes.Code(code) != codes.Unknown {
		return GRPCWriteCopy{}, false
	}
	lead := cosmosSDKStatusLead.FindStringSubmatch(message)
	if lead == nil {
		return GRPCWriteCopy{}, false
	}
	sdkCode, err := strconv.ParseUint(lead[2], 10, 32)
	if err != nil || sdkCode == 0 {
		return GRPCWriteCopy{}, false
	}
	reading := GRPCWriteCopy{
		Outcome: GRPCWriteMayHaveRun,
		Verdict: common.CosmosTxRefusalVerdict(lead[1], uint32(sdkCode), message[len(lead[0]):]),
	}
	if cosmosTxDecodeRefusal.MatchString(message) {
		reading.Outcome = GRPCWriteRejected
	}
	return reading, true
}
