package rpcInterfaceMessages

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// celestiaDecodeRefusal is celestia-app's answer to BroadcastTx for bytes that do not decode as a
// transaction (tx_bytes "AAAA", BROADCAST_MODE_SYNC; MAG-6471): the status its gRPC server builds from
// the SDK's ErrTxDecode.
const celestiaDecodeRefusal = "codespace sdk code 2: tx parse error: invalid length; proto: invalid field number"

func cosmosGRPCMessage(path string) *GrpcMessage {
	message := &GrpcMessage{Path: path}
	message.SetChainFamily(common.ChainFamilyCosmosSDK)
	return message
}

// TestCosmosGRPCWriteRows (MAG-6471): the Cosmos SDK's list reads BroadcastTx's UNKNOWN status that
// opens with the SDK's codespace and code. Its verdict is the refusal rows' for them, as a coded
// refusal's; only ErrTxDecode is rejected, and every other code may have run, as before the list.
func TestCosmosGRPCWriteRows(t *testing.T) {
	rejected, mayHaveRun := GRPCWriteRejected, GRPCWriteMayHaveRun
	for _, tc := range []struct {
		name    string
		message string
		outcome GRPCWriteOutcome
		verdict *common.RouterError
	}{
		{"celestia-app: bytes that do not decode", celestiaDecodeRefusal, rejected, common.RouterErrorChainTxRejected},
		{"ErrTxDecode with nothing wrapped", "codespace sdk code 2: tx parse error", rejected, common.RouterErrorChainTxRejected},
		{"ErrTxDecode wrapped twice", "codespace sdk code 2: tx parse error: unexpected EOF: proto: bad wiretype", rejected, common.RouterErrorChainTxRejected},
		{"a sequence mismatch may have run", "codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence", mayHaveRun, common.RouterErrorChainInvalidSequence},
		{"insufficient funds may have run", "codespace sdk code 5: insufficient funds: 1utia is smaller than 2utia", mayHaveRun, common.RouterErrorChainInsufficientFunds},
		{"insufficient fee may have run", "codespace sdk code 13: insufficient fee", mayHaveRun, common.RouterErrorChainInsufficientFee},
		{"a bad signature may have run", "codespace sdk code 4: unauthorized: signature verification failed", mayHaveRun, common.RouterErrorChainInvalidSignature},
		{"already in the mempool may have run", "codespace sdk code 19: tx already in mempool", mayHaveRun, common.RouterErrorChainTxAlreadyKnown},
		{"a module's own code may have run", "codespace module code 7: the module's own refusal", mayHaveRun, common.RouterErrorChainTxRejected},
		{"the decode sentence under another code may have run", "codespace sdk code 18: tx parse error", mayHaveRun, common.RouterErrorChainTxRejected},
		{"the decode sentence in another codespace may have run", "codespace module code 2: tx parse error", mayHaveRun, common.RouterErrorChainTxRejected},
		{"sdk 2 in other words may have run", "codespace sdk code 2: tx parse errors", mayHaveRun, common.RouterErrorChainTxRejected},
		{"a description that is empty", "codespace sdk code 21: ", mayHaveRun, common.RouterErrorChainTxTooLarge},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reading, known := cosmosGRPCMessage(CosmosGRPCBroadcastMethod).WriteCopy(uint32(codes.Unknown), tc.message)
			require.True(t, known)
			require.Equal(t, tc.outcome.String(), reading.Outcome.String())
			require.Same(t, tc.verdict, reading.Verdict)
			require.False(t, reading.Verdict.EndpointAtFault(), "a refusal of the transaction is not the node failing")
		})
	}
}

// The list declines every status it does not read (known false), so the status table reads each as
// it did before the list: any status but UNKNOWN, and an UNKNOWN that does not open with the SDK's
// codespace and a code above 0. A list that said known for these would stand in for the table.
func TestCosmosGRPCWriteRowsDeclineWhatTheyDoNotRead(t *testing.T) {
	request := cosmosGRPCMessage(CosmosGRPCBroadcastMethod)
	for code := codes.OK; code <= codes.Unauthenticated; code++ {
		if code == codes.Unknown {
			continue
		}
		for _, message := range []string{celestiaDecodeRefusal, "", "rate limit", "grpc: received message larger than max (5 vs. 4)", "tx parse error"} {
			_, known := request.WriteCopy(uint32(code), message)
			require.False(t, known, "%s %q", code, message)
		}
	}
	for _, message := range []string{
		"",
		"tx parse error",
		"invalid length; proto: invalid field number: tx parse error",
		"rpc error: code = Unknown desc = " + celestiaDecodeRefusal,
		" " + celestiaDecodeRefusal,
		"codespace sdk code 0: ok",
		"codespace sdk code 4294967296: past a code's 32 bits",
		"codespace sdk code -2: tx parse error",
		"codespace  code 2: tx parse error",
		"codespace sdk code 2",
		"stream reset",
	} {
		_, known := request.WriteCopy(uint32(codes.Unknown), message)
		require.False(t, known, "UNKNOWN %q", message)
	}
}

// The list reads only BroadcastTx on a Cosmos SDK chain, and only a node error: BroadcastTx is not a
// write whose every copy the list reads (IsChainListWrite), so a success, a coded refusal (a reply
// that is not the router's JSON) and every other status keep the readers they had.
func TestCosmosGRPCWriteRowsReadOnlyTheWrite(t *testing.T) {
	refusal := []byte(fmt.Sprintf(`{"error_message":%q,"error_code":2}`, celestiaDecodeRefusal))
	for name, request := range map[string]*GrpcMessage{
		"a Cosmos read": cosmosGRPCMessage("cosmos.tx.v1beta1.Service/Simulate"),
		"the same method on a chain with no family": {Path: CosmosGRPCBroadcastMethod},
		"the same method on Sui":                    suiGRPCMessage(CosmosGRPCBroadcastMethod),
	} {
		require.False(t, request.IsChainListWrite(), name)
		require.Nil(t, request.ChainRowVerdict(refusal), name)
		_, known := request.WriteCopy(uint32(codes.Unknown), celestiaDecodeRefusal)
		require.False(t, known, name)
	}

	write := cosmosGRPCMessage("/" + CosmosGRPCBroadcastMethod)
	require.False(t, write.IsChainListWrite(), "the list does not read every copy: relay_end and the Sui budget leave it")
	require.Same(t, common.RouterErrorChainTxRejected, write.ChainRowVerdict(refusal), "a path with its leading slash is the same method")
	reading, known := write.WriteCopyOfReply(refusal, true)
	require.True(t, known)
	require.Equal(t, GRPCWriteRejected, reading.Outcome)
	require.Nil(t, write.ChainRowVerdict([]byte(`{"error_message":"node is shutting down","error_code":14}`)), "another status keeps the table's verdict")
	_, known = write.WriteCopyOfReply([]byte{0x0a, 0x00}, true)
	require.False(t, known, "a coded refusal, which is not the router's JSON, is the coded readers'")
	_, known = write.WriteCopyOfReply([]byte{0x0a, 0x00}, false)
	require.False(t, known, "a success is the coded readers', not the list's")
}

// The status table, which read the decode refusal before the list, gives it UNKNOWN_ERROR: retried, and
// scored against the endpoint by the availability gate. The list's verdict keeps the endpoint whole.
func TestCosmosGRPCWriteRowWinsOverTheStatusTable(t *testing.T) {
	table := common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportGRPC, int(codes.Unknown), celestiaDecodeRefusal)
	require.Same(t, common.RouterErrorUnknown, table)
	require.True(t, table.Retryable)

	reading, known := cosmosGRPCMessage(CosmosGRPCBroadcastMethod).WriteCopy(uint32(codes.Unknown), celestiaDecodeRefusal)
	require.True(t, known)
	require.Same(t, common.RouterErrorChainTxRejected, reading.Verdict)
	require.False(t, reading.Verdict.Retryable)
	require.False(t, reading.Verdict.EndpointAtFault())
}
