package chainlib

import (
	"context"
	"fmt"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5279: a subscription method over HTTP gets the router's own refusal on every HTTP listener of
// JSON-RPC and Tendermint RPC: 400, REQUEST_REFUSED (-32090) in error.data.router_error, the caller's
// id (-1 for a Tendermint GET, which has none), one sentence, and the guid in error.data and in
// Router-Guid.
func TestSubscriptionOverHTTP_TheRoutersRefusal(t *testing.T) {
	tendermintGet := failedRelayShape{noAnswer: noAnswerJsonError, errorBody: jsonErrorBody}
	for _, tc := range []struct {
		name   string
		shape  failedRelayShape
		body   string
		wantID string
	}{
		{"JSON-RPC POST, a number id", jsonRPCFailedRelay, `{"jsonrpc":"2.0","id":7,"method":"eth_subscribe","params":["newHeads"]}`, "7"},
		{"JSON-RPC POST, a string id", jsonRPCFailedRelay, `{"jsonrpc":"2.0","id":"sub-1","method":"eth_unsubscribe","params":["0x1"]}`, `"sub-1"`},
		{"Tendermint POST", tendermintRPCFailedRelay, `{"jsonrpc":"2.0","id":3,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}`, "3"},
		{"Tendermint GET", tendermintGet, "", "-1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := failedRelayReplyFor(nil, fmt.Errorf("refused: %w", ErrSubscriptionOverHTTP), "42", []byte(tc.body), tc.shape, nil)

			require.Equal(t, http.StatusBadRequest, reply.status)
			require.Equal(t, "42", reply.guid, "Router-Guid")
			require.False(t, reply.fromUpstream)
			require.Equal(t, tc.wantID, gjson.GetBytes(reply.body, "id").Raw, "%s", reply.body)
			require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(reply.body, "error.code").Int(), "%s", reply.body)
			require.Equal(t, RouterReplyRequestRefused.Name, gjson.GetBytes(reply.body, "error.data.router_error").String())
			require.Equal(t, "42", gjson.GetBytes(reply.body, "error.data.guid").String())
			require.Equal(t, subscriptionOverHTTPSentence, gjson.GetBytes(reply.body, "error.message").String())
		})
	}
}

// Only the subscription refusal takes that reply: any other error keeps its own.
func TestSubscriptionOverHTTP_OtherErrorsKeepTheirReply(t *testing.T) {
	_, ok := subscriptionOverHTTPReply(fmt.Errorf("all providers failed"), "42", []byte(`{"id":1}`))
	require.False(t, ok)
}

// The spec's SUBSCRIBE, UNSUBSCRIBE and UNSUBSCRIBE_ALL tags make a subscription method; nothing else
// does.
func TestIsSubscriptionMethod(t *testing.T) {
	for _, tc := range []struct {
		chainID, apiInterface, connectionType, body string
		want                                        bool
	}{
		{"ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`, true},
		{"ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"eth_unsubscribe","params":["0x1"]}`, true},
		{"ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`, false},
		{"COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}`, true},
		{"COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"unsubscribe_all","params":{}}`, true},
		{"COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`, false},
	} {
		t.Run(tc.chainID+" "+gjson.Get(tc.body, "method").String(), func(t *testing.T) {
			noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), tc.chainID, tc.apiInterface, noop, nil, "../../", nil)
			if closeServer != nil {
				t.Cleanup(closeServer)
			}
			require.NoError(t, err)
			chainMessage, err := chainParser.ParseMsg("", []byte(tc.body), tc.connectionType, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			require.Equal(t, tc.want, IsSubscriptionMethod(chainMessage))
		})
	}
	require.False(t, IsSubscriptionMethod(nil))
}
