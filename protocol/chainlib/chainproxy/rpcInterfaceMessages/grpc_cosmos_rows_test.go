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

// notReady is the status the Cosmos SDK's gRPC server answers every call with, BroadcastTx included,
// before its node has a block: the query context it makes first fails (baseapp CreateQueryContext).
const notReady = "codespace sdk code 26: invalid height: simapp is not ready; please wait for first block"

// TestCosmosGRPCWriteRows (MAG-6471): the Cosmos SDK's list reads BroadcastTx's UNKNOWN status that is
// ErrTxDecode, whatever it wraps: CHAIN_TX_REJECTED, the verdict a coded decode refusal gets, and
// rejected.
func TestCosmosGRPCWriteRows(t *testing.T) {
	coded := common.CosmosTxRefusalMessage("sdk", 2, "tx parse error")
	for name, message := range map[string]string{
		"celestia-app: bytes that do not decode": celestiaDecodeRefusal,
		"ErrTxDecode with nothing wrapped":       "codespace sdk code 2: tx parse error",
		"ErrTxDecode wrapped twice":              "codespace sdk code 2: tx parse error: unexpected EOF: proto: bad wiretype",
	} {
		t.Run(name, func(t *testing.T) {
			reading, known := cosmosGRPCMessage(CosmosGRPCBroadcastMethod).WriteCopy(uint32(codes.Unknown), message)
			require.True(t, known)
			require.Equal(t, GRPCWriteRejected.String(), reading.Outcome.String())
			require.Same(t, common.RouterErrorChainTxRejected, reading.Verdict)
			require.False(t, reading.Verdict.EndpointAtFault(), "a refusal of the transaction is not the node failing")
			for _, transport := range []common.TransportType{common.TransportGRPC, common.TransportJsonRPC} {
				require.Same(t, common.ClassifyError(nil, common.ChainFamilyCosmosSDK, transport, 0, coded), reading.Verdict, "a coded decode refusal's verdict on %s", transport)
			}
		})
	}
}

// The list declines every status it does not read (known false), so the status table reads each as
// it did before the list: any status but UNKNOWN, and an UNKNOWN that is not ErrTxDecode, of any code
// and codespace, a code the refusal rows name included. A list that said known for these would stand
// in for the table, and keep the spec rows' comparison from seeing them.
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
		notReady,
		"codespace sdk code 18: invalid request: Baseapp.RegisterGRPCServer: invalid height header",
		"codespace sdk code 18: tx parse error",
		"codespace sdk code 2: tx parse errors",
		"codespace sdk code 2: invalid request",
		"codespace module code 2: tx parse error",
		"codespace module code 7: the module's own refusal",
		"codespace blob code 11: the blob module's code 11",
		"codespace blob code 11110: the blob module's own refusal",
		"codespace SDK code 5: insufficient funds",
		"codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence",
		"codespace sdk code 5: insufficient funds: 1utia is smaller than 2utia",
		"codespace sdk code 13: insufficient fee",
		"codespace sdk code 4: unauthorized: signature verification failed",
		"codespace sdk code 19: tx already in mempool",
		"codespace sdk code 11: out of gas: out of gas in location: txSize; gasWanted: 10, gasUsed: 2000",
		"codespace sdk code 21: ",
	} {
		_, known := request.WriteCopy(uint32(codes.Unknown), message)
		require.False(t, known, "UNKNOWN %q", message)
	}

	// The table gives a node with no block yet UNKNOWN_ERROR: retried, and the endpoint's fault, as before
	// the list.
	table := common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportGRPC, int(codes.Unknown), notReady)
	require.Same(t, common.RouterErrorUnknown, table)
	require.True(t, table.Retryable)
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
	for _, message := range []string{
		"codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence",
		"codespace sdk code 13: insufficient fee: got: 1utia required: 2utia",
		"codespace sdk code 9: unknown address: account celestia1abc not found",
		"codespace sdk code 5: insufficient funds: 1utia is smaller than 2utia",
		"codespace sdk code 19: tx already in mempool",
	} {
		reply := []byte(fmt.Sprintf(`{"error_message":%q,"error_code":2}`, message))
		require.Nil(t, write.ChainRowVerdict(reply), "%q keeps the table's verdict, and the spec rows' comparison sees it", message)
	}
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
