package relaycore

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// TestRefusesTheRequest_OnlyTheNodeRefusingTheMethod_MAG5248 pins which node error ends a request for a
// method the spec does not list (relaypolicy's UnlistedMethodRefused). On JSON-RPC and Tendermint RPC
// a refusal of the router, an unknown reply and a refused request are capability verdicts only so that
// they are retried without blame (RelayResult.Unscored names them); none is the node refusing the
// method, so none ends the request. gRPC, GraphQL and a REST broadcast keep main's reading by the
// capability flag, and a REST read keeps #924's (a 404, 405 or 501 only).
func TestRefusesTheRequest_OnlyTheNodeRefusingTheMethod_MAG5248(t *testing.T) {
	capability := func(unscored common.UnscoredReply, status int) common.RelayResult {
		return common.RelayResult{IsNodeCapability: true, Unscored: unscored, StatusCode: status}
	}
	for _, tc := range []struct {
		name         string
		apiInterface string
		restRead     bool
		result       common.RelayResult
		refuses      bool
	}{
		{"jsonrpc: -32601 or a not-supported row", spectypes.APIInterfaceJsonRPC, false, capability(common.ScoredAsBefore, http.StatusOK), true},
		{"jsonrpc: a bare 501", spectypes.APIInterfaceJsonRPC, false, capability(common.ScoredAsBefore, http.StatusNotImplemented), true},
		{"jsonrpc: 401, 402 or 403", spectypes.APIInterfaceJsonRPC, false, capability(common.UnscoredRefusal, http.StatusForbidden), false},
		{"jsonrpc: an unknown reply", spectypes.APIInterfaceJsonRPC, false, capability(common.UnscoredUnknown, http.StatusMovedPermanently), false},
		{"jsonrpc: -32600, -32700 or a bare 413", spectypes.APIInterfaceJsonRPC, false, capability(common.UnscoredCannotServe, http.StatusRequestEntityTooLarge), false},
		{"jsonrpc: not a capability verdict", spectypes.APIInterfaceJsonRPC, false, common.RelayResult{StatusCode: http.StatusInternalServerError}, false},
		{"tendermintrpc: -32601", spectypes.APIInterfaceTendermintRPC, false, capability(common.ScoredAsBefore, http.StatusOK), true},
		{"tendermintrpc: 401, 402 or 403", spectypes.APIInterfaceTendermintRPC, false, capability(common.UnscoredRefusal, http.StatusUnauthorized), false},
		{"tendermintrpc: an unknown reply", spectypes.APIInterfaceTendermintRPC, false, capability(common.UnscoredUnknown, http.StatusOK), false},
		{"grpc: as on main, by the flag", spectypes.APIInterfaceGrpc, false, capability(common.UnscoredRefusal, 0), true},
		{"graphql: as on main, by the flag", spectypes.APIInterfaceGraphQL, false, capability(common.UnscoredUnknown, http.StatusOK), true},
		{"rest broadcast: as on main, by the flag", spectypes.APIInterfaceRest, false, capability(common.UnscoredRefusal, http.StatusForbidden), true},
		{"rest read: a 404", spectypes.APIInterfaceRest, true, capability(common.ScoredAsBefore, http.StatusNotFound), true},
		{"rest read: a 403", spectypes.APIInterfaceRest, true, capability(common.UnscoredRefusal, http.StatusForbidden), false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			require.Equal(t, tc.refuses, refusesTheRequest(tc.result, tc.apiInterface, tc.restRead))
		})
	}
}
