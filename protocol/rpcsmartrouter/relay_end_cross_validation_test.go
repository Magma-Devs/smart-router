package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"net/http"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaycoretest"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// crossValidationRound is a relay processor for a request with headers, holding the answers pushed
// on it. The processor carries processorParams, which is the state machine's resolved rule unless a
// test hands it another, as ProcessRelaySend does for a request its capacity check refused.
func crossValidationRound(t *testing.T, headers map[string]string, processorParams *common.CrossValidationParams) *relaycore.RelayProcessor {
	t.Helper()
	ctx := context.Background()
	chainMessage, err := ethJsonRPCParser(t).ParseMsg("", []byte(relayEndRead), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, headers, nil, "dapp", "")
	stateMachine, err := NewSmartRouterRelayStateMachineWithPolicy(ctx, routersession.NewUsedProviders(nil), &SmartRouterRelaySenderMock{retValue: nil}, protocolMessage, nil, false, nil, "ETH1", "jsonrpc")
	require.NoError(t, err)
	if processorParams == nil {
		processorParams = stateMachine.GetCrossValidationParams()
	}
	return relaycore.NewRelayProcessor(ctx, processorParams, relaycoretest.RelayProcessorMetrics, relaycoretest.RelayProcessorMetrics, stateMachine)
}

func crossValidationHeaders(maxParticipants, agreementThreshold string) map[string]string {
	return map[string]string{
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    maxParticipants,
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: agreementThreshold,
	}
}

func answerOf(provider, body string) common.RelayResult {
	return common.RelayResult{
		Reply:        &pairingtypes.RelayReply{Data: []byte(body)},
		ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
		StatusCode:   http.StatusOK,
	}
}

// A request that is not cross-validated has no cross_validation object.
func TestRelayEndCrossValidation_OnlyOnACrossValidatedRelay(t *testing.T) {
	processor := crossValidationRound(t, nil, nil)
	require.NotEqual(t, relaycore.CrossValidation, processor.GetSelection())
	require.Nil(t, relayEndCrossValidationOf(processor, nil, nil, nil, false))

	var line bytes.Buffer
	logger := zerolog.New(&line)
	logger.Log().EmbedObject(&relayEnd{replyBytes: -1, requestedBlock: -1}).Send()
	require.NotContains(t, line.String(), "cross_validation")
}

// The failure reason is the round's only when the client got no agreed answer: a served relay
// whose result still carries one writes none.
func TestRelayEndCrossValidation_AServedRelayHasNoReason(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("3", "2"), nil)
	processor.SetCrossValidationQueriedProviders([]string{"p1", "p2", "p3"})
	answers := []common.RelayResult{answerOf("p1", `{"result":"0xa"}`), answerOf("p2", `{"result":"0xa"}`)}
	stale := &common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement}

	served := relayEndCrossValidationOf(processor, stale, answers, nil, false)
	require.Equal(t, &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, asked: 3, answers: 2, mostAgreeing: 2}, served)

	failed := relayEndCrossValidationOf(processor, stale, answers, nil, true)
	require.Equal(t, common.CrossValidationReasonNoAgreement, failed.reason)
}

// A relay that ends without its round failing, as when the client leaves while the providers are
// still out, has no reason: neither its result nor its processor carries one.
func TestRelayEndCrossValidation_ARoundThatDidNotFailHasNoReason(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("3", "2"), nil)
	processor.SetCrossValidationQueriedProviders([]string{"p1", "p2", "p3"})

	left := relayEndCrossValidationOf(processor, nil, nil, nil, true)
	require.Equal(t, &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, asked: 3}, left)
}

// A request the capacity check refuses has a processor with the single-relay defaults and the reason
// on the processor, not on a result. The event still names the rule the request asked for.
func TestRelayEndCrossValidation_RefusedBeforeDispatch(t *testing.T) {
	defaults := common.DefaultCrossValidationParams
	processor := crossValidationRound(t, crossValidationHeaders("3", "2"), &defaults)
	processor.SetCrossValidationFailFastReason(common.CrossValidationReasonInsufficientGroups)

	refused := relayEndCrossValidationOf(processor, nil, nil, nil, true)
	require.Equal(t, &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, reason: common.CrossValidationReasonInsufficientGroups}, refused)
}

// most_agreeing is the largest set of answers that agree, whether or not it names a plurality, and
// node errors count beside the answers, not among them.
func TestRelayEndCrossValidation_CountsTheRound(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("5", "3"), nil)
	processor.SetCrossValidationQueriedProviders([]string{"p1", "p2", "p3", "p4", "p5"})
	answers := []common.RelayResult{
		answerOf("p1", `{"result":"0xa"}`), answerOf("p2", `{"result":"0xa"}`),
		answerOf("p3", `{"result":"0xb"}`), answerOf("p4", `{"result":"0xb"}`),
	}
	nodeErrors := []relaycore.RelayError{{}}
	result := &common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement}

	round := relayEndCrossValidationOf(processor, result, answers, nodeErrors, true)
	require.Equal(t, &relayEndCrossValidation{
		agreementThreshold: 3, maxParticipants: 5, minGroups: 1,
		asked: 5, answers: 4, nodeErrors: 1, mostAgreeing: 2, reason: common.CrossValidationReasonNoAgreement,
	}, round)

	var line bytes.Buffer
	logger := zerolog.New(&line)
	logger.Log().EmbedObject(&relayEnd{replyBytes: -1, requestedBlock: -1, crossValidation: round}).Send()
	var event struct {
		CrossValidation map[string]any `json:"cross_validation"`
	}
	require.NoError(t, json.Unmarshal(line.Bytes(), &event))
	require.Equal(t, map[string]any{
		"agreement_threshold": float64(3), "max_participants": float64(5), "min_groups": float64(1), "per_group_quorum": false,
		"asked": float64(5), "answers": float64(4), "node_errors": float64(1), "most_agreeing": float64(2), "reason": "no-agreement",
	}, event.CrossValidation, "the object's fields, as docs/RELAY-END-EVENT.md lists them")
}
