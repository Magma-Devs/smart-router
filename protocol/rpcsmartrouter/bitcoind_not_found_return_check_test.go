package rpcsmartrouter

import (
	"context"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaycoretest"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// btcChainGetter names BTC over JSON-RPC to a relay processor, so its results are read with the
// Bitcoin rows.
type btcChainGetter struct{}

func (btcChainGetter) GetChainIdAndApiInterface() (string, string) {
	return "BTC", spectypes.APIInterfaceJsonRPC
}

// MAG-4448: the not-found rule's stop while the one more provider is still out is the first stop
// that a later answer can turn into a retry: that provider fails without answering, and another is
// asked. The return check the stop armed must then not end the request while that retry is still
// being dispatched, or the client gets the first not-found and the provider asked next is cut off.
// The state machine and the policy are the real ones; the test plays the dispatcher, as
// TestFailoverCadence_NextEndpointDispatchedAfterOneWindow does.
func TestBitcoindNotFound_ARetryAfterTheOneMoreProviderFailsIsNotCutOff(t *testing.T) {
	const window = 300 * time.Millisecond
	ctx := context.Background()
	noop := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "BTC", spectypes.APIInterfaceJsonRPC, noop, nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("", []byte(bitcoindGetRawTransaction), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "dapp", "1.2.3.4")

	usedProviders := routersession.NewUsedProviders(nil)
	stateMachine, err := NewSmartRouterRelayStateMachine(ctx, usedProviders, &SmartRouterRelaySenderMock{tickerValue: window}, protocolMessage, nil, false)
	require.NoError(t, err)
	relayProcessor := relaycore.NewRelayProcessor(ctx, nil, relaycoretest.RelayProcessorMetrics, btcChainGetter{}, stateMachine)
	relayTaskChannel, err := relayProcessor.GetRelayTaskChannel()
	require.NoError(t, err)

	next := func(what string) relaycore.RelayStateSendInstructions {
		t.Helper()
		select {
		case task := <-relayTaskChannel:
			return task
		case <-time.After(5 * time.Second):
			t.Fatalf("no instruction for %s", what)
			return relaycore.RelayStateSendInstructions{}
		}
	}
	dispatch := func(provider string) {
		usedProviders.AddUsed(routersession.ConsumerSessionsMap{provider: &routersession.SessionInfo{}}, nil)
		relayProcessor.UpdateBatch(nil)
	}
	// answer releases the attempt and then hands its result to the processor, in the dispatcher's order.
	answer := func(provider string, status int, body string, err error) {
		usedProviders.RemoveUsed(provider, routersession.NewRouterKey(nil), nil)
		response := &relaycore.RelayResponse{RelayResult: common.RelayResult{
			Request:      &pairingtypes.RelayRequest{RelaySession: &pairingtypes.RelaySession{}, RelayData: &pairingtypes.RelayPrivateData{}},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   status,
			Finalized:    true,
		}, Err: err}
		if err == nil {
			response.RelayResult.Reply = &pairingtypes.RelayReply{Data: []byte(body)}
			response.RelayResult.IsNodeError = status >= http.StatusInternalServerError
		}
		relayProcessor.SetResponse(response)
	}

	// The first provider is slow, so the window hedges to a second.
	first := next("the first attempt")
	require.False(t, first.IsDone())
	dispatch("node-a")
	hedge := next("the hedge")
	require.False(t, hedge.IsDone())
	dispatch("node-b")

	// The first answers not found while the hedge is out: the hedge is the one more provider, so
	// nothing else is sent.
	answer("node-a", http.StatusInternalServerError, bitcoindTxNotFound, nil)
	require.Eventually(t, func() bool { return relayProcessor.GetResultsSummary().NotFoundAnswers == 1 }, time.Second, 100*time.Microsecond)
	select {
	case task := <-relayTaskChannel:
		t.Fatalf("the first not-found sent another attempt while the hedge was out: done %v, stop reason %q", task.IsDone(), task.StopReason)
	case <-time.After(3 * time.Millisecond):
	}
	// Then the hedge fails without answering, quickly: a 503 with no body.
	noAnswer := classifyAndWrap(&routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable, Status: "503 Service Unavailable"}, common.ChainFamilyBitcoin, common.TransportJsonRPC)
	answer("node-b", 0, "", noAnswer)

	retry := next("the retry after the hedge failed")
	require.False(t, retry.IsDone(), "a provider that fails without answering is not the one more provider: another is asked (stop reason %q)", retry.StopReason)

	// Selecting the next provider takes a while (a cache lookup, a busy session manager). The
	// request must not end meanwhile.
	time.Sleep(40 * time.Millisecond)
	dispatch("node-c")
	select {
	case task := <-relayTaskChannel:
		t.Fatalf("the request ended while the provider asked next was still out: done %v, stop reason %q", task.IsDone(), task.StopReason)
	case <-time.After(100 * time.Millisecond):
	}

	// That provider has the transaction, and its answer ends the request.
	answer("node-c", http.StatusOK, bitcoindRawTx, nil)
	done := next("the end of the request")
	require.True(t, done.IsDone())
	require.Equal(t, "Success", done.StopReason)
	result, err := relayProcessor.ProcessingResult()
	require.NoError(t, err)
	require.JSONEq(t, bitcoindRawTx, string(result.GetReply().GetData()))
}
