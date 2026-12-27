package rpcsmartrouter

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/metadata"
	"google.golang.org/grpc/status"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-6471: celestia-app's CheckTx returns the SDK decoder's error for bytes that do not decode, so
// its BroadcastTx answers them with a gRPC UNKNOWN status instead of a coded tx_response, and its
// Tendermint RPC with CometBFT's -32603 "Internal error". Before the fix the gRPC client was told its
// transaction may have been broadcast (OUTCOME_UNKNOWN), and both copies were read as the node failing.
// These are the replies a public testnet node gave to tx_bytes "AAAA" (BROADCAST_MODE_SYNC).
const (
	celestiaGRPCDecodeRefusal = "codespace sdk code 2: tx parse error: invalid length; proto: invalid field number"
	celestiaTendermintData    = "invalid length; proto: invalid field number: tx parse error [cosmos/cosmos-sdk@v0.50.13/x/auth/tx/decoder.go:23]"
)

// cosmosNotReady is the Cosmos SDK gRPC server's answer to every call before its node has a block,
// BroadcastTx included: the query context it makes first fails (baseapp CreateQueryContext). It is no
// refusal of the transaction, so the list leaves it to the status table.
const cosmosNotReady = "codespace sdk code 26: invalid height: simapp is not ready; please wait for first block"

// cosmosBroadcastRequest is a BroadcastTxRequest: tx_bytes 01 02 03, BROADCAST_MODE_SYNC.
var cosmosBroadcastRequest = []byte{10, 3, 1, 2, 3, 16, 2}

// cosmosBroadcastRequestHash is the Router-Tx-Hash of cosmosBroadcastRequest: SHA-256 of its tx_bytes.
func cosmosBroadcastRequestHash() string {
	sum := sha256.Sum256([]byte{1, 2, 3})
	return strings.ToUpper(hex.EncodeToString(sum[:]))
}

// registerCelestia gives CELESTIA its family as the router does in production, from the catalog it
// loaded: this repository's specs, with celestia.json's CELESTIA as lava-specs main declares it
// (importing COSMOSSDK50). Families resolve when a catalog registers, so before any parser is built.
func registerCelestia(t *testing.T) {
	t.Helper()
	catalog, err := specutils.GetAllSpecsFromLocalDir("../../specs/")
	require.NoError(t, err)
	catalog["CELESTIA"] = spectypes.Spec{Index: "CELESTIA", Name: "celestia", Enabled: true, Imports: []string{"COSMOSSDK50"}}
	common.RegisterChainFamilies(catalog)
	for _, chainID := range []string{"CELESTIA", "COSMOSHUB"} {
		require.Equal(t, common.ChainFamilyCosmosSDK, common.GetChainFamilyOrDefault(chainID), "setup: %s's family", chainID)
	}
}

func cosmosBroadcastMessage(family common.ChainFamily) *rpcInterfaceMessages.GrpcMessage {
	gm := &rpcInterfaceMessages.GrpcMessage{Path: cosmosGRPCBroadcastMethod, Msg: cosmosBroadcastRequest}
	gm.SetChainFamily(family)
	return gm
}

func grpcNodeErrorJSON(t *testing.T, code codes.Code, message string) []byte {
	t.Helper()
	body, err := json.Marshal(routersession.GRPCNodeErrorResponse{ErrorMessage: message, ErrorCode: uint32(code)})
	require.NoError(t, err)
	return body
}

// A BroadcastTx copy's reading on a Cosmos SDK chain: the decode refusal is rejected, and every other
// reply reads as it did before the list, which declines it. The same request with no family is main.
func TestGRPCWriteReplyOutcome_CosmosList(t *testing.T) {
	withList, withoutList := cosmosBroadcastMessage(common.ChainFamilyCosmosSDK), cosmosBroadcastMessage(common.ChainFamilyUnknown)
	read := func(gm *rpcInterfaceMessages.GrpcMessage, body []byte) string {
		return grpcWriteReplyOutcome(gm, &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: body}})
	}
	refusal := grpcNodeErrorJSON(t, codes.Unknown, celestiaGRPCDecodeRefusal)
	require.Equal(t, writeOutcomeRejected, read(withList, refusal))
	require.Equal(t, writeOutcomeUnknown, read(withoutList, refusal), "main: the client was told the transaction may have been broadcast")

	// Every other status reads as the status table reads it, with or without the list.
	for code := codes.Canceled; code <= codes.Unauthenticated; code++ {
		for _, message := range []string{
			"", celestiaGRPCDecodeRefusal, "tx parse error", "rate limit", "grpc: received message larger than max (5 vs. 4)",
			"codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence",
			cosmosNotReady, "codespace blob code 11110: the blob module's own refusal", "codespace sdk code 2: tx parse errors",
			"codespace sdk code 5: insufficient funds: 1utia is smaller than 2utia", "codespace sdk code 19: tx already in mempool",
			"codespace sdk code 4: unauthorized: signature verification failed",
		} {
			if code == codes.Unknown && strings.HasPrefix(message, "codespace sdk code 2: tx parse error:") {
				continue
			}
			body := grpcNodeErrorJSON(t, code, message)
			require.Equal(t, grpcStatusOutcome(uint32(code), message), read(withList, body), "%s %q", code, message)
			require.Equal(t, read(withoutList, body), read(withList, body), "%s %q", code, message)
		}
	}
	// A coded reply, cosmoshub's answer to the same bytes among them, is the coded readers', as before.
	for name, body := range map[string][]byte{
		"taken":                        {10, 0},
		"in a block":                   {10, 2, 8, 9},
		"already in the mempool":       {10, 7, 26, 3, 's', 'd', 'k', 32, 19},
		"insufficient funds":           {10, 7, 26, 3, 's', 'd', 'k', 32, 5},
		"cosmoshub's decode refusal":   {10, 7, 26, 3, 's', 'd', 'k', 32, 2},
		"a sequence mismatch":          {10, 7, 26, 3, 's', 'd', 'k', 32, 32},
		"a reply that does not decode": {255},
	} {
		require.Equal(t, read(withoutList, body), read(withList, body), name)
	}
	require.Equal(t, writeOutcomeUnknown, read(withList, []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 2}), "cosmoshub's coded decode refusal keeps today's answer")
}

// finishGRPCWrite across the fan-out (Part I R-L point 4): the decode refusal is a refusal beside the
// other copies, whether a copy's status reached the relay processor as a node error's reply or as the
// sender's status error.
func TestFinishGRPCWrite_CosmosDecodeRefusal(t *testing.T) {
	refusal := grpcNodeErrorJSON(t, codes.Unknown, celestiaGRPCDecodeRefusal)
	for _, tc := range []struct {
		name    string
		sent    int
		replies [][]byte
		failure error // a copy whose status came as the sender's error
		want    string
	}{
		{"every copy refuses", 2, [][]byte{refusal, refusal}, nil, writeOutcomeRejected},
		{"one copy, which refuses", 1, [][]byte{refusal}, nil, writeOutcomeRejected},
		{"every copy refuses, one as a status error", 2, [][]byte{refusal}, routersession.NewGRPCStatusError(uint32(codes.Unknown), celestiaGRPCDecodeRefusal, nil, nil), writeOutcomeRejected},
		{"beside a refusal of the router", 2, [][]byte{refusal, grpcNodeErrorJSON(t, codes.PermissionDenied, "access refused")}, nil, writeOutcomeRejected},
		{"beside a silent copy", 2, [][]byte{refusal}, nil, writeOutcomeUnknown},
		{"beside a node UNAVAILABLE", 2, [][]byte{refusal, grpcNodeErrorJSON(t, codes.Unavailable, "node is shutting down")}, nil, writeOutcomeUnknown},
		{"beside a sequence mismatch, which may have run", 2, [][]byte{refusal, grpcNodeErrorJSON(t, codes.Unknown, "codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence")}, nil, writeOutcomeUnknown},
		{"beside an accepted copy", 2, [][]byte{refusal, {10, 0}}, nil, writeOutcomeAccepted},
		// The node's own INVALID_ARGUMENT goes back as it came when no copy may have run: a refusal
		// beside it is one.
		{"beside the node's INVALID_ARGUMENT", 2, [][]byte{refusal, grpcNodeErrorJSON(t, codes.InvalidArgument, "invalid empty tx")}, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gm := cosmosBroadcastMessage(common.ChainFamilyCosmosSDK)
			msg := chainlib.NewProtocolMessage(&mockChainMessage{apiInterface: spectypes.APIInterfaceGrpc, api: &spectypes.Api{Name: cosmosGRPCBroadcastMethod, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}, rpcMessage: gm}, nil, nil, "test", "127.0.0.1")
			processor := newWriteOutcomeProcessor(t, msg, tc.sent)
			for i, body := range tc.replies {
				provider := "provider@" + string(rune('a'+i))
				processor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
				processor.SetResponse(&relaycore.RelayResponse{RelayResult: common.RelayResult{Reply: &pairingtypes.RelayReply{Data: body}, ProviderInfo: common.ProviderInfo{ProviderAddress: provider}, StatusCode: 200}})
				drain(t, processor)
			}
			if tc.failure != nil {
				provider := "provider@" + string(rune('a'+len(tc.replies)))
				processor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), tc.failure)
				processor.SetResponse(&relaycore.RelayResponse{Err: tc.failure, RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: provider}}})
				drain(t, processor)
			}
			base := &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: refusal}, IsNodeError: true}
			cause := errors.New("the node's status")
			result, err := (&RPCSmartRouterServer{}).finishGRPCWrite(msg, processor, base, cause)
			values := map[string]string{}
			for _, md := range result.GetReply().GetMetadata() {
				values[md.Name] = md.Value
			}
			require.Equal(t, tc.want, values[common.WRITE_OUTCOME_HEADER_NAME])
			switch tc.want {
			case "":
				require.Same(t, base, result, "the node's reply goes back as it came")
				require.Same(t, cause, err)
			case writeOutcomeRejected:
				require.Same(t, cause, err, "the client gets the node's status")
				require.Equal(t, refusal, result.Reply.Data)
				require.Equal(t, cosmosBroadcastRequestHash(), values[common.TX_HASH_HEADER_NAME])
			case writeOutcomeUnknown:
				var unknown *common.GRPCWriteOutcomeUnknownError
				require.ErrorAs(t, err, &unknown)
				require.Equal(t, cosmosBroadcastRequestHash(), values[common.TX_HASH_HEADER_NAME])
			case writeOutcomeAccepted:
				require.NoError(t, err)
				require.Equal(t, []byte{10, 0}, result.Reply.Data)
			}
		})
	}
}

// cosmosWriteRelay drives sendGRPCRelay for path on a chain of family against an endpoint that answers
// with the status under test, built the way handleGRPCError builds it.
func cosmosWriteRelay(t *testing.T, family common.ChainFamily, path string, code codes.Code, nodeMessage string) *common.RelayResult {
	t.Helper()
	body := grpcNodeErrorJSON(t, code, nodeMessage)
	sender := &DirectRPCRelaySender{
		directConnection: &fakeDirectConn{
			resp: &routersession.DirectRPCResponse{Data: body, StatusCode: int(code)},
			err:  routersession.NewGRPCStatusError(uint32(code), nodeMessage, nil, nil),
		},
		endpointName: "grpc-endpoint",
		chainFamily:  family,
	}
	grpcMessage := &rpcInterfaceMessages.GrpcMessage{Path: path}
	grpcMessage.SetChainFamily(family)
	result, relayErr := sender.sendGRPCRelay(context.Background(), &grpcStatusChainMessage{mockChainMessage: &mockChainMessage{apiInterface: "grpc", rpcMessage: grpcMessage}}, time.Second)
	require.NoError(t, relayErr)
	require.NotNil(t, result)
	return result
}

// The sender files the decode refusal by the list (MAG-6471): a refusal of the transaction, not
// retried and not the endpoint's fault, so the availability gate keeps the endpoint's health. Before,
// the status table read it as UNKNOWN_ERROR, which the gate scores against the endpoint: the controls.
func TestSendGRPCRelay_CosmosDecodeRefusal(t *testing.T) {
	t.Run("a Cosmos SDK chain's BroadcastTx", func(t *testing.T) {
		result := cosmosWriteRelay(t, common.ChainFamilyCosmosSDK, cosmosGRPCBroadcastMethod, codes.Unknown, celestiaGRPCDecodeRefusal)
		require.True(t, result.IsNodeError)
		require.True(t, result.IsNonRetryable)
		require.False(t, result.IsNodeAtFault)
		require.False(t, shouldFailSessionForResult(nil, result))
	})
	// Any other code in the same form, of any codespace, reads as it does on the same chain without the
	// list, on a Cosmos read the list does not read: the status table's, with the Cosmos SDK family's
	// rows, as on main. Where no such row reads it, that is UNKNOWN_ERROR, retried, with the session
	// failed, as on a chain with no family. The family reads a sequence mismatch in any form.
	for _, tc := range []struct {
		message         string
		readByTheFamily bool
	}{
		{cosmosNotReady, false},
		{"codespace sdk code 32: account sequence mismatch, expected 7, got 6: incorrect account sequence", true},
		{"codespace sdk code 5: insufficient funds: 1utia is smaller than 2utia", false},
		{"codespace sdk code 19: tx already in mempool", false},
		{"codespace sdk code 4: unauthorized: signature verification failed", false},
		{"codespace blob code 11110: the blob module's own refusal", false},
		{"codespace blob code 11: the blob module's code 11", false},
		{"codespace sdk code 2: tx parse errors", false},
	} {
		t.Run("the status table's: "+tc.message, func(t *testing.T) {
			withList := cosmosWriteRelay(t, common.ChainFamilyCosmosSDK, cosmosGRPCBroadcastMethod, codes.Unknown, tc.message)
			controls := map[string]*common.RelayResult{
				"the same chain's read": cosmosWriteRelay(t, common.ChainFamilyCosmosSDK, "cosmos.tx.v1beta1.Service/Simulate", codes.Unknown, tc.message),
			}
			if !tc.readByTheFamily {
				controls["no family"] = cosmosWriteRelay(t, common.ChainFamilyUnknown, cosmosGRPCBroadcastMethod, codes.Unknown, tc.message)
				require.False(t, withList.IsNonRetryable)
				require.True(t, shouldFailSessionForResult(nil, withList), "the status table's UNKNOWN_ERROR, as on main")
			}
			for name, control := range controls {
				require.Equal(t, control.IsNonRetryable, withList.IsNonRetryable, name)
				require.Equal(t, control.IsNodeAtFault, withList.IsNodeAtFault, name)
				require.Equal(t, control.IsRateLimited, withList.IsRateLimited, name)
				require.Equal(t, shouldFailSessionForResult(nil, control), shouldFailSessionForResult(nil, withList), name)
			}
		})
	}
	for name, relay := range map[string]func() *common.RelayResult{
		"control: a chain with no list": func() *common.RelayResult {
			return cosmosWriteRelay(t, common.ChainFamilyUnknown, cosmosGRPCBroadcastMethod, codes.Unknown, celestiaGRPCDecodeRefusal)
		},
		"control: a Cosmos read": func() *common.RelayResult {
			return cosmosWriteRelay(t, common.ChainFamilyCosmosSDK, "cosmos.tx.v1beta1.Service/Simulate", codes.Unknown, celestiaGRPCDecodeRefusal)
		},
	} {
		t.Run(name, func(t *testing.T) {
			result := relay()
			require.False(t, result.IsNonRetryable)
			require.True(t, shouldFailSessionForResult(nil, result), "the status table's UNKNOWN_ERROR, as on main")
		})
	}
	// Every other status is the status table's on a Cosmos SDK chain too.
	for code := codes.Canceled; code <= codes.Unauthenticated; code++ {
		for _, message := range []string{"node is shutting down", "rate limit exceeded", "tx parse error"} {
			withList := cosmosWriteRelay(t, common.ChainFamilyCosmosSDK, cosmosGRPCBroadcastMethod, code, message)
			without := cosmosWriteRelay(t, common.ChainFamilyUnknown, cosmosGRPCBroadcastMethod, code, message)
			require.Equal(t, shouldFailSessionForResult(nil, without), shouldFailSessionForResult(nil, withList), "%s %q", code, message)
			require.Equal(t, without.IsNonRetryable, withList.IsNonRetryable, "%s %q", code, message)
			require.Equal(t, without.IsRateLimited, withList.IsRateLimited, "%s %q", code, message)
		}
	}
}

// Through the gRPC listener (MAG-6471's done criteria): when every copy answers the decode refusal, the
// client gets the node's UNKNOWN status and message, Router-Write-Outcome: rejected and the hash,
// never the router's OUTCOME_UNKNOWN; each node gets the send once; relay_end files each copy as
// CHAIN_TX_REJECTED and records no write_outcome on an attempt (only a list that reads every copy
// does). A copy that may have run beside it still makes the write unknown, and on a chain with no list
// the refusal reads as it did on main.
func TestGRPCWriteCosmosDecodeRefusal(t *testing.T) {
	registerCelestia(t)
	refusal := status.Error(codes.Unknown, celestiaGRPCDecodeRefusal)
	for _, tc := range []struct {
		name      string
		chain     string
		answers   []error
		staggered bool
		want      string
	}{
		{name: "every copy refuses at once", chain: "CELESTIA", answers: []error{refusal, refusal}, want: writeOutcomeRejected},
		{name: "every copy refuses, one later", chain: "CELESTIA", answers: []error{refusal, refusal}, staggered: true, want: writeOutcomeRejected},
		{name: "one copy, which refuses", chain: "CELESTIA", answers: []error{refusal}, want: writeOutcomeRejected},
		{name: "beside a node that may have run it", chain: "CELESTIA", answers: []error{refusal, status.Error(codes.Unavailable, "node is shutting down")}, staggered: true, want: writeOutcomeUnknown},
		{name: "control: a chain with no list", chain: "MAG6471NOLIST", answers: []error{refusal, refusal}, want: writeOutcomeUnknown},
	} {
		t.Run(tc.name, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			read := captureRelayEnds(t)
			calls := make([]atomic.Int64, len(tc.answers))
			var mu sync.Mutex
			var received [][]byte
			nodes := make([]grpcReplyLostNode, len(tc.answers))
			for i := range nodes {
				index := i
				addr := startStalledReflectionNodeAnswering(t, func(_ string, body []byte) ([]byte, error) {
					calls[index].Add(1)
					mu.Lock()
					received = append(received, append([]byte(nil), body...))
					mu.Unlock()
					if tc.staggered && index == 1 {
						time.Sleep(300 * time.Millisecond)
					}
					return nil, tc.answers[index]
				})
				nodes[i] = grpcReplyLostNode{name: fmt.Sprintf("node-%d", i), addr: addr}
			}
			apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
			client := startGRPCRouterWithReceiveLimit(t, tc.chain, apis, nodes, nil, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			seen := len(read())
			var reply []byte
			var header, trailer metadata.MD
			err := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, cosmosBroadcastRequest, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))

			require.Equal(t, codes.Unknown, status.Code(err), "%v", err)
			md := metadata.Join(header, trailer)
			require.Equal(t, []string{tc.want}, md.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, []string{cosmosBroadcastRequestHash()}, md.Get(common.TX_HASH_HEADER_NAME))
			if tc.want == writeOutcomeRejected {
				require.Equal(t, celestiaGRPCDecodeRefusal, status.Convert(err).Message(), "the node's own status reached the client")
			} else {
				require.Contains(t, status.Convert(err).Message(), "OUTCOME_UNKNOWN")
			}
			time.Sleep(100 * time.Millisecond) // a resend, if any, has time to arrive
			for i := range calls {
				require.EqualValues(t, 1, calls[i].Load(), "node %d got the send once", i)
			}
			mu.Lock()
			for _, body := range received {
				require.Equal(t, cosmosBroadcastRequest, body, "byte for byte")
			}
			mu.Unlock()

			if tc.want != writeOutcomeRejected {
				return
			}
			var events []string
			require.Eventually(t, func() bool { events = newRelayEndsSince(read, seen); return len(events) > 0 }, 3*time.Second, 20*time.Millisecond)
			require.Len(t, events, 1, "one relay_end per gRPC call")
			var event struct {
				Outcome   string `json:"outcome"`
				ErrorCode string `json:"error_code"`
				Status    int    `json:"status"`
				TxHash    string `json:"tx_hash"`
				Attempts  []struct {
					ErrorCode    string `json:"error_code"`
					GRPCStatus   int    `json:"grpc_status"`
					Retryable    *bool  `json:"retryable"`
					WriteOutcome string `json:"write_outcome"`
				} `json:"attempts"`
			}
			require.NoError(t, json.Unmarshal([]byte(events[0]), &event), events[0])
			require.Equal(t, "node_error", event.Outcome, events[0])
			require.Equal(t, "CHAIN_TX_REJECTED", event.ErrorCode, events[0])
			require.Equal(t, int(codes.Unknown), event.Status)
			require.Equal(t, cosmosBroadcastRequestHash(), event.TxHash)
			require.Len(t, event.Attempts, len(tc.answers), events[0])
			for _, attempt := range event.Attempts {
				require.Equal(t, "CHAIN_TX_REJECTED", attempt.ErrorCode, events[0])
				require.Equal(t, int(codes.Unknown), attempt.GRPCStatus)
				require.NotNil(t, attempt.Retryable)
				require.False(t, *attempt.Retryable)
				require.Empty(t, attempt.WriteOutcome, "only a list that reads every copy records one")
			}
		})
	}
}

// The control the ticket asks for: cosmoshub answers the same bytes with a coded tx_response (code 2,
// codespace sdk) under gRPC OK, which keeps today's answer, OUTCOME_UNKNOWN, on a chain whose list is
// the Cosmos SDK's. The list reads node error statuses only.
func TestGRPCWriteCosmosCodedDecodeRefusalKeepsItsAnswer(t *testing.T) {
	registerCelestia(t)
	coded := []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 2}
	for _, chain := range []string{"COSMOSHUB", "CELESTIA"} {
		t.Run(chain, func(t *testing.T) {
			withFreshRelayHoldoff(t)
			var calls [2]atomic.Int64
			nodes := make([]grpcReplyLostNode, 2)
			for i := range nodes {
				index := i
				addr := startStalledReflectionNodeAnswering(t, func(string, []byte) ([]byte, error) {
					calls[index].Add(1)
					return coded, nil
				})
				nodes[i] = grpcReplyLostNode{name: fmt.Sprintf("node-%d", i), addr: addr}
			}
			apis := fmt.Sprintf(`{"name":%q,"enabled":true,"compute_units":10,"category":{"stateful":1}}`, cosmosGRPCBroadcastMethod)
			client := startGRPCRouterWithReceiveLimit(t, chain, apis, nodes, nil, 0)
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()
			var reply []byte
			var header, trailer metadata.MD
			err := client.Invoke(ctx, "/"+cosmosGRPCBroadcastMethod, cosmosBroadcastRequest, &reply, grpc.ForceCodec(stalledReflectionCodec{}), grpc.Header(&header), grpc.Trailer(&trailer))
			require.Equal(t, codes.Unknown, status.Code(err), "%v", err)
			require.Contains(t, status.Convert(err).Message(), "OUTCOME_UNKNOWN")
			md := metadata.Join(header, trailer)
			require.Equal(t, []string{writeOutcomeUnknown}, md.Get(common.WRITE_OUTCOME_HEADER_NAME))
			require.Equal(t, []string{cosmosBroadcastRequestHash()}, md.Get(common.TX_HASH_HEADER_NAME))
			require.EqualValues(t, 1, calls[0].Load())
			require.EqualValues(t, 1, calls[1].Load())
		})
	}
}

// Tendermint RPC (MAG-6471): CometBFT's -32603 whose data is the SDK's decode refusal is
// CHAIN_TX_REJECTED, not NODE_INTERNAL_ERROR, so it is no strike on the endpoint and no failure in the
// optimizer, and the client gets the node's body unchanged. The row is the SDK's sentence, read on
// every family as CometBFT's rows are: CELESTIA and COSMOSHUB are Cosmos SDK, SEI has no family here
// (this repository's specs/ has no SEI spec; in the published specs SEI and SEIT import COSMOSSDK50
// first, so they are Cosmos SDK), ETH1 stands in for CANTO (EVM, serving Cosmos interfaces). The
// control without data is TestCometBFTInternalErrorIsNotTheEndpointsFault's.
func TestCometBFTDecodeRefusalIsNotTheEndpointsFault(t *testing.T) {
	rand.InitRandomSeed()
	registerCelestia(t)
	for _, request := range []struct{ name, body, data string }{
		{"broadcast_tx_sync", `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_sync","params":{"tx":"AAAA"}}`, celestiaTendermintData},
		{"broadcast_tx_commit", `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_commit","params":{"tx":"AAAA"}}`, "error on broadcastTxCommit: " + celestiaTendermintData},
		// The decoder's error can quote the transaction (a message's type URL): words in it that name a
		// connection fault name none in relay_end either.
		{"broadcast_tx_sync, a type URL the decoder quotes", `{"jsonrpc":"2.0","id":1,"method":"broadcast_tx_sync","params":{"tx":"AAAA"}}`, "unable to resolve type URL /connection reset by peer: tx parse error"},
	} {
		for _, chainID := range []string{"CELESTIA", "COSMOSHUB", "SEI", "ETH1"} {
			t.Run(request.name+"/"+chainID, func(t *testing.T) {
				benchAfter(t, 1) // one strike would disable the endpoint
				spy := &scoringSpyOptimizer{
					ProviderOptimizer: provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, chainID),
				}
				reply := cometBFTInternalError(request.data)
				var hits atomic.Int64
				read := captureRelayEnds(t)
				result, endpoint := sendToCometBFTNode(t, chainID, cometBFTNode(t, http.StatusOK, reply, &hits), request.body, spy)
				require.NotNil(t, result)
				require.NotNil(t, result.Reply)
				// The node's body, as the router returns every node error reply: what looks like a secret
				// withheld (the source's "x/auth/tx/decoder.go:23" reads as a url's path), as on main.
				require.Equal(t, string(utils.RedactSecretsBytes([]byte(reply))), string(result.Reply.Data))
				require.True(t, result.IsNonRetryable)
				require.False(t, result.IsNodeAtFault)
				// The results manager reads that redacted body, and files it as the sender does.
				lines := read()
				require.NotEmpty(t, lines)
				var event struct {
					ErrorCode string `json:"error_code"`
					Attempts  []struct {
						ErrorCode string `json:"error_code"`
						Retryable bool   `json:"retryable"`
					} `json:"attempts"`
				}
				require.NoError(t, json.Unmarshal([]byte(lines[len(lines)-1]), &event))
				require.Equal(t, "CHAIN_TX_REJECTED", event.ErrorCode, lines[len(lines)-1])
				require.Len(t, event.Attempts, 1)
				require.Equal(t, "CHAIN_TX_REJECTED", event.Attempts[0].ErrorCode)
				require.False(t, event.Attempts[0].Retryable)
				require.Zero(t, endpoint.ConnectionRefusals, "the endpoint's refusal counter")
				require.True(t, endpoint.IsEnabled())
				require.EqualValues(t, 1, hits.Load())
				time.Sleep(100 * time.Millisecond) // failure samples reach the optimizer asynchronously
				require.Zero(t, spy.failures.Load(), "OnSessionFailure must not be called")
			})
		}
	}
	// Under CometBFT's 500 for a GET too, where the strike is read from the body.
	t.Run("under a 500", func(t *testing.T) {
		benchAfter(t, 1)
		optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "COSMOSHUB")
		var hits, answered atomic.Int64
		_, endpoints, _ := sendToCometBFTTiers(t, "COSMOSHUB", `{"jsonrpc":"2.0","id":1,"method":"check_tx","params":{"tx":"AAAA"}}`, optimizer,
			[]string{cometBFTNode(t, http.StatusInternalServerError, cometBFTInternalError(celestiaTendermintData), &hits)},
			[]string{cometBFTNode(t, http.StatusOK, cometBFTBlockAnswer, &answered)})
		require.Zero(t, endpoints[0].ConnectionRefusals)
		require.Zero(t, endpoints[1].ConnectionRefusals)
	})
}

// A Tendermint RPC write every copy answers with the decode refusal under CometBFT's HTTP 200 (a POST;
// MAG-6471): the client gets the node's answer as it came, as before; cosmoshub's coded refusal of the
// same bytes too. Under the 500 CometBFT answers a GET with, the write keeps main's answer
// (TestTendermintWrite_ADecodeRefusalUnderAStatusMayHaveRun).
func TestTendermintWrite_ADecodeRefusalIsTheNodesAnswer(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	postRefusal := `{"jsonrpc":"2.0","id":77,"error":{"code":-32603,"message":"Internal error","data":"` + celestiaTendermintData + `"}}`
	cosmoshubCoded := `{"jsonrpc":"2.0","id":77,"result":{"code":2,"data":"","log":"invalid length; proto: invalid field number: tx parse error","codespace":"sdk","hash":"5F6E1F9E1E1F0E3A0B1F5E1B5E5C1B2A3E4D5C6B7A8F9E0D1C2B3A4F5E6D7C8B"}}`
	for _, c := range []struct {
		name       string
		iface      failedReplyInterface
		status     int
		body       string
		wantStatus int
	}{
		{"celestia-app under a 200", tendermintPostWrite, http.StatusOK, postRefusal, http.StatusOK},
		{"cosmoshub's coded refusal under a 200", tendermintPostWrite, http.StatusOK, cosmoshubCoded, http.StatusOK},
	} {
		t.Run(c.name, func(t *testing.T) {
			read := startFailedReplyRouter(t, c.iface,
				answeringUpstream(t, c.status, c.body, "application/json"), answeringUpstream(t, c.status, c.body, "application/json"))()
			require.Equal(t, c.wantStatus, read.status, read.body)
			// The node's body, as the router forwards every node error reply: what looks like a secret
			// withheld (the source's "x/auth/tx/decoder.go:23" reads as a url's path), as on main.
			require.JSONEq(t, string(utils.RedactSecretsBytes([]byte(c.body))), read.body)
			require.Empty(t, read.header.Get(common.WRITE_OUTCOME_HEADER_NAME))
		})
	}
}

// The same refusal to a GET, under the HTTP 500 CometBFT answers a GET's failure with (MAG-6471): the
// write keeps main's answer, OUTCOME_UNKNOWN. Main read the 500 as NODE_INTERNAL_ERROR, a copy that may
// have run; the row now reads it as the chain's refusal, which a write does not take as the node's
// answer under a status (common.WriteAnswerHeldUnderAStatus). The endpoints read the row's verdict:
// asked twice, neither takes a strike, where one would disable it.
func TestTendermintWrite_ADecodeRefusalUnderAStatusMayHaveRun(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	shortWriteBudget(t)
	benchAfter(t, 1)
	getRefusal := `{"jsonrpc":"2.0","id":-1,"error":{"code":-32603,"message":"Internal error","data":"` + celestiaTendermintData + `"}}`
	var hits [2]atomic.Int64
	send, endpoints := startFailedReplyRouterWithEndpoints(t, tendermintGetWrite,
		cometBFTNode(t, http.StatusInternalServerError, getRefusal, &hits[0]), cometBFTNode(t, http.StatusInternalServerError, getRefusal, &hits[1]))
	read := send()
	requireUnknownWrite(t, read, `-1`, "")
	require.Positive(t, hits[0].Load()+hits[1].Load())
	for i, endpoint := range endpoints {
		require.Zero(t, endpoint.ConnectionRefusals, "endpoint %d's refusal counter", i)
		require.True(t, endpoint.IsEnabled(), "endpoint %d", i)
	}
}
