package rpcsmartrouter

import (
	"errors"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

func TestGRPCWriteReplyOutcome(t *testing.T) {
	for _, tc := range []struct {
		name, method string
		body         []byte
		want         string
	}{
		{"Sui accepted", suiGRPCExecuteMethod, relayEndHexBytes(t, suiGRPCExecutedSuccess), writeOutcomeAccepted},
		{"Sui on-chain failure accepted", suiGRPCExecuteMethod, relayEndHexBytes(t, suiGRPCExecutedFailure), writeOutcomeAccepted},
		{"Sui checkpoint mask accepted", suiGRPCExecuteMethod, relayEndHexBytes(t, suiGRPCExecutedCheckpointOnly), writeOutcomeAccepted},
		{"Sui malformed OK", suiGRPCExecuteMethod, []byte{255}, writeOutcomeUnknown},
		{"Sui timeout", suiGRPCExecuteMethod, []byte(`{"error_code":14,"error_message":"timed-out before finality could be reached"}`), writeOutcomeUnknown},
		{"Sui throttle", suiGRPCExecuteMethod, []byte(`{"error_code":8,"error_message":"Validators overloaded"}`), writeOutcomeUnknown},
		{"Cosmos accepted", cosmosGRPCBroadcastMethod, []byte{10, 0}, writeOutcomeAccepted},
		{"Cosmos insufficient funds", cosmosGRPCBroadcastMethod, []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 5}, writeOutcomeRejected},
		{"Cosmos already in mempool", cosmosGRPCBroadcastMethod, []byte{10, 7, 26, 3, 's', 'd', 'k', 32, 19}, writeOutcomeAccepted},
		{"Cosmos sequence mismatch", cosmosGRPCBroadcastMethod, []byte{10, 2, 32, 32}, writeOutcomeUnknown},
		{"Cosmos other code", cosmosGRPCBroadcastMethod, []byte{10, 2, 32, 99}, writeOutcomeUnknown},
		{"Cosmos malformed OK", cosmosGRPCBroadcastMethod, []byte{255}, writeOutcomeUnknown},
		{"Cosmos status 3 legacy", cosmosGRPCBroadcastMethod, []byte(`{"error_code":3}`), ""},
		{"Cosmos node rate refusal", cosmosGRPCBroadcastMethod, []byte(`{"error_code":8,"error_message":"grpc: received message larger than max"}`), writeOutcomeRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gm := &rpcInterfaceMessages.GrpcMessage{Path: tc.method}
			if tc.method == suiGRPCExecuteMethod {
				gm.SetChainFamily(common.ChainFamilySui)
			}
			require.Equal(t, tc.want, grpcWriteReplyOutcome(gm, &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: tc.body}}))
		})
	}
}

func TestFinishGRPCWriteTransportEvidence(t *testing.T) {
	for _, tc := range []struct {
		name    string
		sent    int
		failure error
		want    string
	}{
		{"no dispatch", 0, nil, writeOutcomeNotSent},
		{"silent dispatched copy", 1, nil, writeOutcomeUnknown},
		{"no stream opened", 1, common.NewGRPCCallUndeliveredError(errors.New("connection refused"), ""), writeOutcomeNotSent},
		{"stream lost", 1, errors.New("EOF"), writeOutcomeUnknown},
		{"node refused access", 1, routersession.NewGRPCStatusError(7, "access refused", nil, nil), writeOutcomeRejected},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gm := &rpcInterfaceMessages.GrpcMessage{Path: suiGRPCExecuteMethod, Msg: relayEndHexBytes(t, suiGRPCExecuteRequest)}
			gm.SetChainFamily(common.ChainFamilySui)
			msg := chainlib.NewProtocolMessage(&mockChainMessage{apiInterface: spectypes.APIInterfaceGrpc, api: &spectypes.Api{Name: suiGRPCExecuteMethod, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}, rpcMessage: gm}, nil, nil, "test", "127.0.0.1")
			processor := newWriteOutcomeProcessor(t, msg, tc.sent)
			if tc.failure != nil {
				processor.GetUsedProviders().RemoveUsed("provider@a", routersession.NewRouterKey(nil), tc.failure)
				processor.SetResponse(&relaycore.RelayResponse{Err: tc.failure, RelayResult: common.RelayResult{ProviderInfo: common.ProviderInfo{ProviderAddress: "provider@a"}}})
				drain(t, processor)
			}
			server := &RPCSmartRouterServer{}
			result, err := server.finishGRPCWrite(msg, processor, nil, tc.failure)
			require.NotNil(t, result)
			values := map[string]string{}
			for _, md := range result.Reply.Metadata {
				values[md.Name] = md.Value
			}
			require.Equal(t, tc.want, values[common.WRITE_OUTCOME_HEADER_NAME])
			require.Equal(t, suiGRPCSnapshotDigest, values[common.TX_HASH_HEADER_NAME])
			if tc.want == writeOutcomeUnknown {
				var unknown *common.GRPCWriteOutcomeUnknownError
				require.ErrorAs(t, err, &unknown)
			}
		})
	}
}

func TestFinishGRPCWriteAcceptedBeatsRefusal(t *testing.T) {
	gm := &rpcInterfaceMessages.GrpcMessage{Path: suiGRPCExecuteMethod, Msg: relayEndHexBytes(t, suiGRPCExecuteRequest)}
	gm.SetChainFamily(common.ChainFamilySui)
	msg := chainlib.NewProtocolMessage(&mockChainMessage{apiInterface: spectypes.APIInterfaceGrpc, api: &spectypes.Api{Name: suiGRPCExecuteMethod, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}, rpcMessage: gm}, nil, nil, "test", "127.0.0.1")
	processor := newWriteOutcomeProcessor(t, msg, 2)
	for i, body := range [][]byte{[]byte(`{"error_code":7,"error_message":"access refused"}`), relayEndHexBytes(t, suiGRPCExecutedSuccess)} {
		provider := "provider@" + string(rune('a'+i))
		processor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
		processor.SetResponse(&relaycore.RelayResponse{RelayResult: common.RelayResult{Reply: &pairingtypes.RelayReply{Data: body}, ProviderInfo: common.ProviderInfo{ProviderAddress: provider}, StatusCode: 200}})
	}
	drain(t, processor)
	drain(t, processor)
	result, err := (&RPCSmartRouterServer{}).finishGRPCWrite(msg, processor, nil, errors.New("prior failure"))
	require.NoError(t, err)
	require.Equal(t, relayEndHexBytes(t, suiGRPCExecutedSuccess), result.Reply.Data)
	require.Contains(t, result.Reply.Metadata, pairingtypes.Metadata{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: writeOutcomeAccepted})
}

func TestGRPCWriteRequestHash(t *testing.T) {
	// SHA-256("abc"), independent of the protobuf envelope and its field order.
	const lower = "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
	for _, tc := range []struct {
		name, method string
		body         []byte
		want         string
	}{
		{"Concordium wire", concordiumGRPCSendMethod, []byte{42, 3, 'a', 'b', 'c'}, lower},
		{"Concordium protojson", concordiumGRPCSendMethod, []byte(`{"rawBlockItem":"YWJj"}`), lower},
		{"Concordium snake case", concordiumGRPCSendMethod, []byte(`{"raw_block_item":"YWJj"}`), lower},
		{"Cosmos wire", cosmosGRPCBroadcastMethod, []byte{10, 3, 'a', 'b', 'c', 16, 2}, strings.ToUpper(lower)},
		{"Cosmos protojson", cosmosGRPCBroadcastMethod, []byte(`{"txBytes":"YWJj","mode":"BROADCAST_MODE_SYNC"}`), strings.ToUpper(lower)},
		{"later structured oneof replaces raw", concordiumGRPCSendMethod, []byte{42, 3, 'a', 'b', 'c', 10, 0}, ""},
		{"empty", concordiumGRPCSendMethod, []byte{42, 0}, ""},
		{"invalid base64", concordiumGRPCSendMethod, []byte(`{"rawBlockItem":"?"}`), ""},
		{"structured is not serialized bytes", concordiumGRPCSendMethod, []byte{10, 2, 8, 1}, ""},
		{"malformed wire", concordiumGRPCSendMethod, []byte{42, 10, 1}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.want, grpcWriteRequestHash(&rpcInterfaceMessages.GrpcMessage{Path: tc.method, Msg: tc.body}))
		})
	}
}

// The node's own INVALID_ARGUMENT goes back as it came only while no other copy may have run. Beside
// a copy that is silent or answered a status that does not settle it, the write is unknown.
func TestFinishGRPCWriteInvalidArgumentBesideAMayHaveRunCopy(t *testing.T) {
	invalid := []byte(`{"error_code":3,"error_message":"tx parse error"}`)
	for _, tc := range []struct {
		name    string
		sent    int
		replies [][]byte
		want    string
	}{
		{"beside a silent copy", 2, [][]byte{invalid}, writeOutcomeUnknown},
		{"beside a node UNAVAILABLE", 2, [][]byte{invalid, []byte(`{"error_code":14,"error_message":"node is shutting down"}`)}, writeOutcomeUnknown},
		{"alone", 1, [][]byte{invalid}, ""},
		{"beside a refusal", 2, [][]byte{invalid, []byte(`{"error_code":7,"error_message":"access refused"}`)}, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			gm := &rpcInterfaceMessages.GrpcMessage{Path: cosmosGRPCBroadcastMethod, Msg: []byte{10, 3, 'a', 'b', 'c', 16, 2}}
			msg := chainlib.NewProtocolMessage(&mockChainMessage{apiInterface: spectypes.APIInterfaceGrpc, api: &spectypes.Api{Name: cosmosGRPCBroadcastMethod, Category: spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS}}, rpcMessage: gm}, nil, nil, "test", "127.0.0.1")
			processor := newWriteOutcomeProcessor(t, msg, tc.sent)
			for i, body := range tc.replies {
				provider := "provider@" + string(rune('a'+i))
				processor.GetUsedProviders().RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
				processor.SetResponse(&relaycore.RelayResponse{RelayResult: common.RelayResult{Reply: &pairingtypes.RelayReply{Data: body}, ProviderInfo: common.ProviderInfo{ProviderAddress: provider}, StatusCode: 200}})
				drain(t, processor)
			}
			base := &common.RelayResult{Reply: &pairingtypes.RelayReply{Data: invalid}}
			result, err := (&RPCSmartRouterServer{}).finishGRPCWrite(msg, processor, base, nil)
			values := map[string]string{}
			for _, md := range result.GetReply().GetMetadata() {
				values[md.Name] = md.Value
			}
			require.Equal(t, tc.want, values[common.WRITE_OUTCOME_HEADER_NAME])
			var unknown *common.GRPCWriteOutcomeUnknownError
			if tc.want == writeOutcomeUnknown {
				require.ErrorAs(t, err, &unknown)
				require.Equal(t, strings.ToUpper("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"), values[common.TX_HASH_HEADER_NAME])
				return
			}
			require.Same(t, base, result, "the node's reply goes back as it came")
			require.NoError(t, err)
		})
	}
}
