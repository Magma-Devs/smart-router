package rpcInterfaceMessages

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"google.golang.org/grpc/codes"

	"github.com/magma-Devs/smart-router/protocol/common"
)

const (
	// secretContractFailureText is x/compute's error for a contract query whose contract returned an
	// error: the contract's encrypted error, wrapped in ErrQueryFailed.
	secretContractFailureText = "encrypted: q1R2tN0b5Jx8mA0cV1z3eW9yP7uQ+/kLm2c4ZXJyb3I=: query contract failed"
	// secretNoContractText is x/compute's status for an address that holds no contract.
	secretNoContractText = "codespace compute code 9: not found: contract"
	// secretEnclaveErrorText is the enclave's own error, which the keeper wraps the same way.
	secretEnclaveErrorText = "Enclave: failed to unseal data: query contract failed"
	// secretNoAnswerText is x/compute's status for a query with no answer.
	secretNoAnswerText    = "codespace compute code 9: not found"
	secretContractAddress = "secret1k0jntykt7e4g3y88ltc60czgjuqdy4c9e8fzek"
)

// The gateway's 500 for a Secret Network contract query whose contract returned an error, or that
// named an address holding no contract, is read as the contract's text
// (common.ContractQueryFailureMessage), on the spec api and on a client's path alike.
func TestRestMessage_CheckResponseError_SecretContractQueryFailure(t *testing.T) {
	for _, nodeText := range []string{secretContractFailureText, secretNoContractText, "contract: not found: unknown request"} {
		body := gatewayErrorBody(codes.Unknown, nodeText)
		for _, message := range []RestMessage{
			{SpecPath: secretContractQueryPath},
			{Path: "/compute/v1beta1/query/" + secretContractAddress},
			{Path: "/compute/v1beta1/query/" + secretContractAddress + "?query=eyJjb25maWciOnt9fQ%3D%3D"},
		} {
			hasError, text := message.CheckResponseError(body, http.StatusInternalServerError)
			require.True(t, hasError)
			require.Equal(t, common.ContractQueryFailureMessage(nodeText), text, "%+v", message)
			require.True(t, common.IsApplicationText(text), "%+v", message)
		}
	}
}

// Read so, the gateway's 500 for an address that holds no contract takes no verdict about the node,
// while the same 500 on another path, and the keeper's other not-found 500 on the query, keep the
// node's own verdict.
func TestRestMessage_SecretNoContractTakesNoVerdictAboutTheNode(t *testing.T) {
	classify := func(message RestMessage, nodeText string) *common.RouterError {
		_, text := message.CheckResponseError(gatewayErrorBody(codes.Unknown, nodeText), http.StatusInternalServerError)
		return common.ClassifyError(nil, common.ChainFamilyCosmosSDK, common.TransportREST, http.StatusInternalServerError, text)
	}
	got := classify(RestMessage{SpecPath: secretContractQueryPath}, secretNoContractText)
	require.False(t, got.EndpointAtFault(), "no strike: %s", got.Name)
	require.False(t, got.IsRateLimited(), "no hold-off: %s", got.Name)
	for name, tc := range map[string]struct {
		message  RestMessage
		nodeText string
	}{
		"the same text on another path":         {RestMessage{SpecPath: "/compute/v1beta1/info/{contract_address}"}, secretNoContractText},
		"a query with no answer":                {RestMessage{SpecPath: secretContractQueryPath}, secretNoAnswerText},
		"a contract's code info the node lacks": {RestMessage{SpecPath: secretContractQueryPath}, "codespace compute code 9: not found: contract info"},
	} {
		got := classify(tc.message, tc.nodeText)
		require.True(t, got.EndpointAtFault(), "%s: the node's own verdict: %s", name, got.Name)
	}
}

// Any other path, status or body on Secret Network's contract query keeps extractErrorMessage's
// reading, and each query reads its own chain's error only.
func TestRestMessage_CheckResponseError_SecretContractQueryFailureIsReadOnItsShapeOnly(t *testing.T) {
	for _, tc := range []struct {
		name    string
		message RestMessage
		status  int
		body    []byte
		want    string
	}{
		{"another path", RestMessage{SpecPath: "/compute/v1beta1/info/{contract_address}"}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, secretContractFailureText), secretContractFailureText},
		{"a client's path under it", RestMessage{Path: "/compute/v1beta1/query/" + secretContractAddress + "/more"}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, secretContractFailureText), secretContractFailureText},
		{"another status", RestMessage{SpecPath: secretContractQueryPath}, http.StatusServiceUnavailable, gatewayErrorBody(codes.Unknown, secretContractFailureText), secretContractFailureText},
		{"no contract, on another path", RestMessage{SpecPath: "/compute/v1beta1/info/{contract_address}"}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, secretNoContractText), secretNoContractText},
		{"a query with no answer", RestMessage{SpecPath: secretContractQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, secretNoAnswerText), secretNoAnswerText},
		{"another code", RestMessage{SpecPath: secretContractQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Internal, secretContractFailureText), secretContractFailureText},
		{"the enclave's own error", RestMessage{SpecPath: secretContractQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, secretEnclaveErrorText), secretEnclaveErrorText},
		{"wasmd's error on Secret Network's query", RestMessage{SpecPath: secretContractQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, contractFailureText), contractFailureText},
		{"Secret Network's error on wasmd's query", RestMessage{SpecPath: cosmWasmSmartQueryPath}, http.StatusInternalServerError, gatewayErrorBody(codes.Unknown, secretContractFailureText), secretContractFailureText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasError, text := tc.message.CheckResponseError(tc.body, tc.status)
			require.True(t, hasError)
			require.Equal(t, tc.want, text)
		})
	}
}

// Secret Network's contract query's UNKNOWN status whose message is the contract's error is read as
// the contract's text. Any other method, status or message keeps the empty message, and the sender
// reads the node's status message itself.
func TestGrpcMessage_CheckResponseError_SecretContractQueryFailure(t *testing.T) {
	statusText := "codespace compute code 4: query contract failed: encrypted: q1R2tN0b5Jx8mA0cV1z3eW9yP7uQ+/kLm2c4ZXJyb3I="
	for _, path := range []string{secretContractQueryMethod, "/" + secretContractQueryMethod} {
		for _, message := range []string{secretContractFailureText, statusText, secretNoContractText} {
			hasError, text := GrpcMessage{Path: path}.CheckResponseError(grpcErrorRendering(t, codes.Unknown, message), int(codes.Unknown))
			require.True(t, hasError)
			require.Equal(t, common.ContractQueryFailureMessage(message), text, path)
			require.True(t, common.IsApplicationText(text), path)
		}
	}
	for _, tc := range []struct {
		name    string
		path    string
		code    codes.Code
		message string
	}{
		{"another method", "secret.compute.v1beta1.Query/ContractInfo", codes.Unknown, secretContractFailureText},
		{"another status", secretContractQueryMethod, codes.Unavailable, secretContractFailureText},
		{"no contract, on another method", "secret.compute.v1beta1.Query/ContractInfo", codes.Unknown, secretNoContractText},
		{"a query with no answer", secretContractQueryMethod, codes.Unknown, secretNoAnswerText},
		{"the enclave's own error", secretContractQueryMethod, codes.Unknown, secretEnclaveErrorText},
		{"wasmd's error on Secret Network's query", secretContractQueryMethod, codes.Unknown, contractFailureText},
		{"Secret Network's error on wasmd's query", cosmWasmSmartQueryMethod, codes.Unknown, secretContractFailureText},
	} {
		t.Run(tc.name, func(t *testing.T) {
			hasError, text := GrpcMessage{Path: tc.path}.CheckResponseError(grpcErrorRendering(t, tc.code, tc.message), int(tc.code))
			require.True(t, hasError)
			require.Empty(t, text)
		})
	}
}
