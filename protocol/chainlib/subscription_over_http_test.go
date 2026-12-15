package chainlib

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// MAG-5279: a subscription method over HTTP gets the router's own refusal on every HTTP listener of
// JSON-RPC and Tendermint RPC: 400, REQUEST_REFUSED (-32090) in error.data.router_error, the caller's
// id (-1 for a Tendermint GET, which has none), one sentence, and the guid in error.data and in
// Router-Guid.
func TestSubscriptionOverHTTP_TheRoutersRefusal(t *testing.T) {
	tendermintGet := failedRelayShape{routerReply: tendermintURIFailedRelayReply}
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

// A batch holding a subscription method is refused whole: one JSON-RPC error object, not an array,
// under id null (rulebook Part I R-C, "A refused batch gets one JSON-RPC error object (not an
// array), id: null"), HTTP 400 REQUEST_REFUSED, with data.write_outcome: not_sent when the batch
// holds a write. Each request's id is left out, notifications and null members included.
func TestSubscriptionOverHTTP_ABatchGetsOneRefusal(t *testing.T) {
	const batch = `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","method":"eth_chainId"}]`
	for _, tc := range []struct {
		name         string
		err          error
		shape        failedRelayShape
		body         string
		writeOutcome string
		sentence     string
	}{
		{"JSON-RPC, a batch of reads", ErrSubscriptionInBatchOverHTTP, jsonRPCFailedRelay, batch, "", subscriptionInBatchSentence},
		{"JSON-RPC, a batch holding a write", &RequestWritesError{Writes: []bool{false, true, false}, err: ErrSubscriptionInWriteBatchOverHTTP}, jsonRPCFailedRelay, batch, "not_sent", subscriptionInWriteBatchSentence},
		{"Tendermint POST, a batch", ErrSubscriptionInBatchOverHTTP, tendermintRPCFailedRelay, `[{"jsonrpc":"2.0","id":1,"method":"status"},{"jsonrpc":"2.0","id":2,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}]`, "", subscriptionInBatchSentence},
	} {
		t.Run(tc.name, func(t *testing.T) {
			reply := failedRelayReplyFor(nil, fmt.Errorf("refused: %w", tc.err), "42", []byte(tc.body), tc.shape, nil)

			require.Equal(t, http.StatusBadRequest, reply.status)
			require.Equal(t, "42", reply.guid, "Router-Guid")
			require.True(t, gjson.ValidBytes(reply.body), "%s", reply.body)
			require.True(t, gjson.ParseBytes(reply.body).IsObject(), "one object, not an array: %s", reply.body)
			require.Equal(t, "null", gjson.GetBytes(reply.body, "id").Raw, "%s", reply.body)
			require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(reply.body, "error.code").Int(), "%s", reply.body)
			require.Equal(t, RouterReplyRequestRefused.Name, gjson.GetBytes(reply.body, "error.data.router_error").String())
			require.Equal(t, "42", gjson.GetBytes(reply.body, "error.data.guid").String())
			require.Equal(t, tc.sentence, gjson.GetBytes(reply.body, "error.message").String())
			require.Equal(t, tc.writeOutcome, gjson.GetBytes(reply.body, "error.data.write_outcome").String(), "%s", reply.body)
			if tc.writeOutcome == "" {
				require.Empty(t, reply.headers, "a refused read is no write reply")
				return
			}
			require.Equal(t, []pairingtypes.Metadata{{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: "-, not_sent, -"}}, reply.headers,
				"one value per request, not_sent for the write")
		})
	}
}

// A refused write batch's Router-Write-Outcome lists one value per request in the batch's order,
// not_sent for each write and - for any other, and stops at 100 values with see-log (rulebook
// Part I R-C and R-O). Any other error has none.
func TestSubscriptionBatchWriteOutcomes(t *testing.T) {
	writeBatch := func(writes ...bool) error {
		return &RequestWritesError{Writes: writes, err: ErrSubscriptionInWriteBatchOverHTTP}
	}
	outcome := func(err error) string {
		value, _ := parsedRequestWriteOutcome(err)
		return value
	}
	require.Equal(t, "not_sent, -, not_sent", outcome(writeBatch(true, false, true)))
	require.Equal(t, "not_sent", outcome(fmt.Errorf("refused: %w", writeBatch(true))))

	long := make([]bool, 101)
	long[0], long[100] = true, true
	values := strings.Split(outcome(writeBatch(long...)), ", ")
	require.Len(t, values, 101)
	require.Equal(t, "not_sent", values[0])
	require.Equal(t, "-", values[99])
	require.Equal(t, "see-log", values[100], "the 101st value is past the cap")

	for _, err := range []error{ErrSubscriptionInWriteBatchOverHTTP, ErrSubscriptionInBatchOverHTTP, ErrSubscriptionOverHTTP, nil} {
		_, holdsWrite := parsedRequestWriteOutcome(err)
		require.False(t, holdsWrite, "%v", err)
	}
	require.ErrorIs(t, writeBatch(true), ErrSubscriptionInWriteBatchOverHTTP)
}

// The subscription refusal is one of jsonRPCRefusal's, so relay_end's status is the 400 the client
// gets, alone, in a batch and in a batch that holds a write; a write batch states not_sent per write.
func TestSubscriptionOverHTTP_IsARefusal(t *testing.T) {
	writeBatch := &RequestWritesError{Writes: []bool{true, false}, err: ErrSubscriptionInWriteBatchOverHTTP}
	for _, err := range []error{ErrSubscriptionOverHTTP, ErrSubscriptionInBatchOverHTTP, writeBatch} {
		wrapped := fmt.Errorf("refused: %w", err)
		require.Equal(t, http.StatusBadRequest, JSONRPCFailedRelayStatus(nil, wrapped), "%v", err)
		reply, ok := jsonRPCRefusalFor(nil, wrapped)
		require.True(t, ok, "%v", err)
		require.Equal(t, RouterReplyRequestRefused, reply.code)
	}
	reply, ok := jsonRPCRefusalFor(nil, writeBatch)
	require.True(t, ok)
	require.Equal(t, map[string]string{"write_outcome": "not_sent"}, reply.fields)
	require.Equal(t, []pairingtypes.Metadata{{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: "not_sent, -"}}, reply.headers)
}

// Through the real HTTP listeners: the refusal of a batch holding a subscription method reaches the
// client as one object under id null with HTTP 400, its guid in Router-Guid and in error.data.
func TestSubscriptionOverHTTP_TheListenersAnswerABatch(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	for _, tc := range []struct {
		name, apiInterface, body string
		err                      error
		writeOutcome             string
		writeOutcomeHeader       string
	}{
		{"JSON-RPC, a batch of reads", spectypes.APIInterfaceJsonRPC, `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, ErrSubscriptionInBatchOverHTTP, "", ""},
		{"JSON-RPC, a batch holding a write", spectypes.APIInterfaceJsonRPC, `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, &RequestWritesError{Writes: []bool{true, false}, err: ErrSubscriptionInWriteBatchOverHTTP}, "not_sent", "not_sent, -"},
		{"Tendermint POST, a batch", spectypes.APIInterfaceTendermintRPC, `[{"jsonrpc":"2.0","id":1,"method":"status"},{"jsonrpc":"2.0","id":2,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}]`, ErrSubscriptionInBatchOverHTTP, "", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			relay := &recordingRelaySender{send: answeringWith(nil, tc.err)}
			addr := serveGoldenListener(t, ctx, tc.apiInterface, relay)

			req, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+addr+"/", strings.NewReader(tc.body))
			require.NoError(t, err)
			req.Header.Set("Content-Type", "application/json")
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
			require.True(t, gjson.ParseBytes(body).IsObject(), "one object, not an array: %s", body)
			require.Equal(t, "null", gjson.GetBytes(body, "id").Raw, "%s", body)
			require.Equal(t, RouterReplyRequestRefused.Name, gjson.GetBytes(body, "error.data.router_error").String(), "%s", body)
			require.Equal(t, tc.writeOutcome, gjson.GetBytes(body, "error.data.write_outcome").String(), "%s", body)
			guid := gjson.GetBytes(body, "error.data.guid").String()
			require.NotEmpty(t, guid)
			require.Equal(t, guid, resp.Header.Get(common.GUID_HEADER_NAME))
			require.Equal(t, tc.writeOutcomeHeader, resp.Header.Get(common.WRITE_OUTCOME_HEADER_NAME), "Router-Write-Outcome")
		})
	}
}

// Only the subscription refusal takes that reply: any other error keeps its own.
func TestSubscriptionOverHTTP_OtherErrorsKeepTheirReply(t *testing.T) {
	_, ok := jsonRPCRefusal(fmt.Errorf("all providers failed"))
	require.False(t, ok)
	require.Equal(t, subscriptionOverHTTPSentence, subscriptionRefusalSentence(ErrSubscriptionOverHTTP))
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

// A batch is a subscription request when any request in it is a subscription method, wherever it
// sits; the batch's own api (its methods' names joined) has no parse directive to tag it. The
// refusal names a batch, and a batch holding a write.
func TestSubscriptionOverHTTPRefusal_ABatch(t *testing.T) {
	for _, tc := range []struct {
		name, chainID, apiInterface, connectionType, body string
		want                                              error
		writeOutcomes                                     string
	}{
		{"eth_subscribe second", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `[{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, ErrSubscriptionInBatchOverHTTP, ""},
		{"eth_unsubscribe first", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `[{"jsonrpc":"2.0","id":1,"method":"eth_unsubscribe","params":["0x1"]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`, ErrSubscriptionInBatchOverHTTP, ""},
		{"a write and eth_subscribe", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]}]`, ErrSubscriptionInWriteBatchOverHTTP, "not_sent, -"},
		{"eth_subscribe between two writes", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x02f9"]}]`, ErrSubscriptionInWriteBatchOverHTTP, "not_sent, -, not_sent"},
		{"Tendermint subscribe in a batch", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", `[{"jsonrpc":"2.0","id":1,"method":"status","params":[]},{"jsonrpc":"2.0","id":2,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}}]`, ErrSubscriptionInBatchOverHTTP, ""},
		{"a single eth_subscribe", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]}`, ErrSubscriptionOverHTTP, ""},
		{"a batch of reads", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`, nil, ""},
		{"a batch holding a write", "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, `[{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x02f8"]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`, nil, ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
			chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), tc.chainID, tc.apiInterface, noop, nil, "../../", nil)
			if closeServer != nil {
				t.Cleanup(closeServer)
			}
			require.NoError(t, err)
			chainMessage, err := chainParser.ParseMsg("", []byte(tc.body), tc.connectionType, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			got := SubscriptionOverHTTPRefusal(chainMessage)
			if tc.want == nil {
				require.NoError(t, got)
				return
			}
			require.ErrorIs(t, got, tc.want)
			require.Equal(t, tc.want.Error(), got.Error())
			outcomes, _ := parsedRequestWriteOutcome(got)
			require.Equal(t, tc.writeOutcomes, outcomes)
		})
	}
	require.NoError(t, SubscriptionOverHTTPRefusal(nil))
}
