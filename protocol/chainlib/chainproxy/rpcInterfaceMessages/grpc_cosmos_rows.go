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
// The list reads two kinds of that status, UNKNOWN and opening with the SDK's codespace and code:
//   - ErrTxDecode (sdk 2, "tx parse error"): CHAIN_TX_REJECTED, the verdict a coded decode refusal
//     gets, and rejected: bytes that do not decode as a transaction ran on no node.
//   - A code one of the refusal rows names (common.CosmosTxNamedRefusalVerdict: sdk 4, 5, 9, 11, 13,
//     19, 20, 21 and 32): that row's verdict, the one a coded refusal with the same code gets. It may
//     have run, as an UNKNOWN status did before the list.
//
// Any other code, of any codespace, is not the list's. The SDK builds the same status for an error
// that is no refusal of the transaction: its gRPC server makes a query context before BroadcastTx
// runs, and a node with no block yet fails that with sdk 26, "invalid height: <app> is not ready;
// please wait for first block". celestia-app's blob transaction checks, under other codespaces, were
// not probed.
//
// Every status the list does not read (known false), any status but UNKNOWN included, is the status
// table's, as it was before the list.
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
	if cosmosTxDecodeRefusal.MatchString(message) {
		return GRPCWriteCopy{Outcome: GRPCWriteRejected, Verdict: common.RouterErrorChainTxRejected}, true
	}
	lead := cosmosSDKStatusLead.FindStringSubmatch(message)
	if lead == nil {
		return GRPCWriteCopy{}, false
	}
	sdkCode, err := strconv.ParseUint(lead[2], 10, 32)
	if err != nil {
		return GRPCWriteCopy{}, false
	}
	verdict, named := common.CosmosTxNamedRefusalVerdict(lead[1], uint32(sdkCode), message[len(lead[0]):])
	if !named {
		return GRPCWriteCopy{}, false
	}
	return GRPCWriteCopy{Outcome: GRPCWriteMayHaveRun, Verdict: verdict}, true
}
