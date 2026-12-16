package rpcInterfaceMessages

import (
	"fmt"
	"net/http"
	"testing"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
)

const (
	contractFailureText = "Generic error: the query is not supported: query wasm contract failed"
	vmStorageErrorText  = "Error calling the VM: Cache error: Error opening Wasm file for reading: wasmvm error"
	smartQueryAddress   = "cosmos14hj2tavq8fpesdwxxcu44rty3hh90vhujrvcmstl4zr3txmfvw9s4hmalr"
)

// gatewayErrorBody is the gRPC gateway's body for a status.
func gatewayErrorBody(code codes.Code, message string) []byte {
	return []byte(fmt.Sprintf(`{"code":%d,"message":%q,"details":[]}`, code, message))
}

// The gateway's 500 for a smart query whose contract run failed is read as the contract's text
// (common.ContractQueryFailureMessage), on the spec api and on a client's path alike.
func TestRestMessage_CheckResponseError_CosmWasmSmartQueryFailure(t *testing.T) {
	body := gatewayErrorBody(codes.Unknown, contractFailureText)
	for _, message := range []RestMessage{
		{SpecPath: cosmWasmSmartQueryPath},
		{Path: "/cosmwasm/wasm/v1/contract/" + smartQueryAddress + "/smart/eyJjb25maWciOnt9fQ=="},
		{Path: "/cosmwasm/wasm/v1/contract/" + smartQueryAddress + "/smart/eyJjb25maWciOnt9fQ==?height=100"},
	} {
		hasError, text := message.CheckResponseError(body, http.StatusInternalServerError)
		require.True(t, hasError)
		require.Equal(t, common.ContractQueryFailureMessage(contractFailureText), text, "%+v", message)
	}
}

// Any other path, status or body keeps extractErrorMessage's reading.
func TestRestMessage_CheckResponseError_CosmWasmSmartQueryFailureIsReadOnItsShapeOnly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message RestMessage
		status  int
		body    []byte
		want    string
	}{
		{"another path", RestMessage{SpecPath: "/cosmos/bank/v1beta1/balances/{address}"}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, contractFailureText), contractFailureText},
		{"the raw query", RestMessage{SpecPath: "/cosmwasm/wasm/v1/contract/{address}/raw/{query_data}"}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, contractFailureText), contractFailureText},
		{"another status", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusServiceUnavailable, gatewayErrorBody(codes.Unknown, contractFailureText), contractFailureText},
		{"another code", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Internal, contractFailureText), contractFailureText},
		{"no code", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusInternalServerError, []byte(fmt.Sprintf(`{"message":%q}`, contractFailureText)), contractFailureText},
		{"the node's own error", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, "the node failed to read its store"), "the node failed to read its store"},
		{"the VM's own storage error", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, vmStorageErrorText), vmStorageErrorText},
		{"a proxy's page", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusInternalServerError, []byte(`<html>500</html>`), `<html>500</html>`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasError, text := tc.message.CheckResponseError(tc.body, tc.status)
			require.True(t, hasError)
			require.Equal(t, tc.want, text)
		})
	}
}

// grpcErrorRendering is the router's rendering of a node's status (routersession.GRPCNodeErrorResponse).
func grpcErrorRendering(t *testing.T, code codes.Code, message string) []byte {
	t.Helper()
	rendered, err := json.Marshal(map[string]any{"error_message": message, "error_code": uint32(code)})
	require.NoError(t, err)
	return rendered
}

// A smart query's UNKNOWN status whose message is wasmd's error for a failed run is read as the
// contract's text. Any other method, status or message keeps the empty message, and the sender
// reads the node's status message itself.
func TestGrpcMessage_CheckResponseError_CosmWasmSmartQueryFailure(t *testing.T) {
	for _, path := range []string{cosmWasmSmartQueryMethod, "/" + cosmWasmSmartQueryMethod} {
		hasError, text := GrpcMessage{Path: path}.CheckResponseError(grpcErrorRendering(t, codes.Unknown, contractFailureText), int(codes.Unknown))
		require.True(t, hasError)
		require.Equal(t, common.ContractQueryFailureMessage(contractFailureText), text, path)
	}
	const noContract = "codespace wasm code 22: no such contract: address " + smartQueryAddress
	_, text := GrpcMessage{Path: cosmWasmSmartQueryMethod}.CheckResponseError(grpcErrorRendering(t, codes.Unknown, noContract), int(codes.Unknown))
	require.Equal(t, common.ContractQueryFailureMessage(noContract), text, "an address that holds no contract")
	for _, tc := range []struct {
		name    string
		path    string
		code    codes.Code
		message string
	}{
		{"another method", "cosmos.bank.v1beta1.Query/Balance", codes.Unknown, contractFailureText},
		{"another status", cosmWasmSmartQueryMethod, codes.Unavailable, contractFailureText},
		{"the node's own error", cosmWasmSmartQueryMethod, codes.Unknown, "the node failed to read its store"},
		{"the VM's own storage error", cosmWasmSmartQueryMethod, codes.Unknown, vmStorageErrorText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasError, text := GrpcMessage{Path: tc.path}.CheckResponseError(grpcErrorRendering(t, tc.code, tc.message), int(tc.code))
			require.True(t, hasError)
			require.Empty(t, text)
		})
	}
}
