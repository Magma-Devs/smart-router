package relaycore

import (
	"context"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

const (
	// Only the type byte of these is read: a blob transaction in its network form, and a dynamic-fee one.
	evmBlobTx       = "0x03fa020a1ef8bf"
	evmDynamicFeeTx = "0x02f8b20181"
	// geth's answer to a copy its blob pool already holds when the funds fall short of what the pool
	// counts against the sender, that copy included (core/txpool/validation.go L286, a bump of 0;
	// v1.17.11).
	gethInsufficientFunds = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"insufficient funds for gas * price + value: balance 1000, queued cost 1200, tx bumped 0, overshot 200"}}`
	gethUnderpriced       = `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"transaction underpriced"}}`
)

// newStatefulEVMSendProcessor builds a relay processor for an eth_sendRawTransaction of rawTx broadcast
// to first@test and second@test, parsed by an EVM chain's parser so each reply goes through the
// router's EVM rows.
func newStatefulEVMSendProcessor(t *testing.T, method, rawTx string) *RelayProcessor {
	t.Helper()
	ctx := context.Background()
	chainParser, err := chainlib.NewChainParser("jsonrpc")
	require.NoError(t, err)
	chainParser.SetSpec(fixture.CreateMockEVMSendSpec("EVMSENDT"))
	request := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":%q,"params":[%q]}`, method, rawTx)
	chainMsg, err := chainParser.ParseMsg("", []byte(request), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "dapp", "127.0.0.1")
	usedProviders := routersession.NewUsedProviders(nil)
	relayProcessor := NewRelayProcessor(ctx, nil, RelayProcessorMetrics, RelayProcessorMetrics, newMockRelayStateMachineWithSelection(protocolMessage, usedProviders, Stateful))
	require.NoError(t, usedProviders.TryLockSelection(ctx))
	usedProviders.AddUsed(routersession.ConsumerSessionsMap{"first@test": &routersession.SessionInfo{}, "second@test": &routersession.SessionInfo{}}, nil)
	return relayProcessor
}

// readAnswers waits until the processor has read wantNodeErrors node errors and wantProtocolErrors
// protocol errors. The other copy stays silent, so each wait runs out its short deadline.
func readAnswers(t *testing.T, relayProcessor *RelayProcessor, wantNodeErrors, wantProtocolErrors int) {
	t.Helper()
	deadline := time.Now().Add(5 * time.Second)
	for {
		waitCtx, cancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
		_ = relayProcessor.WaitForResults(waitCtx)
		cancel()
		_, nodeErrors, protocolErrors := relayProcessor.GetResultsData()
		if len(nodeErrors) >= wantNodeErrors && len(protocolErrors) >= wantProtocolErrors {
			return
		}
		require.True(t, time.Now().Before(deadline), "the answers were never read")
	}
}

// A blob send's "insufficient funds" is read as a slot-already-used signature is (MAG-5268 decision
// 3): geth's blob pool reads the funds before it asks whether it already holds this very transaction,
// so the reply may come from it. It is flagged where the reply is read, whether the node answered
// under its 2xx (a node error) or an upstream's status carried the node's answer (a protocol error).
// The same answer to any other transaction is the node's refusal for its funds and is not flagged,
// nor is a blob send's other refusal.
func TestResultsSummary_BlobSendInsufficientFunds(t *testing.T) {
	t.Run("a node's answer under its 2xx", func(t *testing.T) {
		relayProcessor := newStatefulEVMSendProcessor(t, "eth_sendRawTransaction", evmBlobTx)
		deliverJsonrpcReply(relayProcessor, "first@test", gethInsufficientFunds)
		readAnswers(t, relayProcessor, 1, 0)

		_, nodeErrors, _ := relayProcessor.GetResultsData()
		require.True(t, nodeErrors[0].IsSlotAlreadyUsed)
		require.True(t, relayProcessor.GetResultsSummary().SlotAlreadyUsed)
	})

	t.Run("an upstream's 503 carrying the node's answer", func(t *testing.T) {
		relayProcessor := newStatefulEVMSendProcessor(t, "eth_sendRawTransaction", evmBlobTx)
		SendProtocolError(relayProcessor, "first@test", 0, &routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable, Body: []byte(gethInsufficientFunds)})
		readAnswers(t, relayProcessor, 0, 1)

		_, _, protocolErrors := relayProcessor.GetResultsData()
		require.True(t, protocolErrors[0].Response.RelayResult.IsSlotAlreadyUsed)
		require.True(t, relayProcessor.GetResultsSummary().SlotAlreadyUsed)
	})

	t.Run("the same answer to a dynamic-fee send is the node's refusal", func(t *testing.T) {
		relayProcessor := newStatefulEVMSendProcessor(t, "eth_sendRawTransaction", evmDynamicFeeTx)
		deliverJsonrpcReply(relayProcessor, "first@test", gethInsufficientFunds)
		SendProtocolError(relayProcessor, "second@test", 0, &routersession.HTTPStatusError{StatusCode: http.StatusServiceUnavailable, Body: []byte(gethInsufficientFunds)})
		readAnswers(t, relayProcessor, 1, 1)

		_, nodeErrors, protocolErrors := relayProcessor.GetResultsData()
		require.False(t, nodeErrors[0].IsSlotAlreadyUsed)
		require.False(t, protocolErrors[0].Response.RelayResult.IsSlotAlreadyUsed)
		require.False(t, relayProcessor.GetResultsSummary().SlotAlreadyUsed)
	})

	t.Run("a blob send's other refusal", func(t *testing.T) {
		relayProcessor := newStatefulEVMSendProcessor(t, "eth_sendRawTransaction", evmBlobTx)
		deliverJsonrpcReply(relayProcessor, "first@test", gethUnderpriced)
		readAnswers(t, relayProcessor, 1, 0)
		require.False(t, relayProcessor.GetResultsSummary().SlotAlreadyUsed)
	})
}
