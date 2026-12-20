package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"sync"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaycoretest"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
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
	require.Nil(t, relayEndCrossValidationOf(processor, nil, nil, nil, 1, false))

	var line bytes.Buffer
	logger := zerolog.New(&line)
	logger.Log().EmbedObject(&relayEnd{replyBytes: -1, requestedBlock: -1}).Send()
	require.NotContains(t, line.String(), "cross_validation")
}

// The failure reason is the round's only when the client got no agreed answer: a served relay
// whose result still carries one writes none.
func TestRelayEndCrossValidation_AServedRelayHasNoReason(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("3", "2"), nil)
	answers := []common.RelayResult{answerOf("p1", `{"result":"0xa"}`), answerOf("p2", `{"result":"0xa"}`)}
	stale := &common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement}

	served := relayEndCrossValidationOf(processor, stale, answers, nil, 3, false)
	require.Equal(t, &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, asked: 3, answers: 2, mostAgreeing: 2}, served)

	failed := relayEndCrossValidationOf(processor, stale, answers, nil, 3, true)
	require.Equal(t, common.CrossValidationReasonNoAgreement, failed.reason)
}

// contained is the served result's: a round agreed by containment says so, and a failed round
// never does, whatever its result carries.
func TestRelayEndCrossValidation_ContainedIsTheServedResults(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("2", "2"), nil)
	answers := []common.RelayResult{answerOf("p1", `{"result":{"a":"0x1"}}`), answerOf("p2", `{"result":{"a":"0x1","b":"0x2"}}`)}
	consensus := &common.RelayResult{CrossValidation: 2, CrossValidationContained: true}

	served := relayEndCrossValidationOf(processor, consensus, answers, nil, 2, false)
	require.True(t, served.contained)
	require.Equal(t, 1, served.mostAgreeing, "most_agreeing counts one response hash")

	require.False(t, relayEndCrossValidationOf(processor, consensus, answers, nil, 2, true).contained)
	require.False(t, relayEndCrossValidationOf(processor, &common.RelayResult{CrossValidation: 2}, answers, nil, 2, false).contained)
}

// A relay that ends without its round failing, as when the client leaves while the providers are
// still out, has no reason: neither its result nor its processor carries one.
func TestRelayEndCrossValidation_ARoundThatDidNotFailHasNoReason(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("3", "2"), nil)

	left := relayEndCrossValidationOf(processor, nil, nil, nil, 3, true)
	require.Equal(t, &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, asked: 3}, left)
}

// A request the capacity check refuses has a processor with the single-relay defaults and the reason
// on the processor, not on a result. The event still names the rule the request asked for.
func TestRelayEndCrossValidation_RefusedBeforeDispatch(t *testing.T) {
	defaults := common.DefaultCrossValidationParams
	processor := crossValidationRound(t, crossValidationHeaders("3", "2"), &defaults)
	processor.SetCrossValidationFailFastReason(common.CrossValidationReasonInsufficientGroups)

	refused := relayEndCrossValidationOf(processor, nil, nil, nil, 0, true)
	require.Equal(t, &relayEndCrossValidation{agreementThreshold: 2, maxParticipants: 3, minGroups: 1, reason: common.CrossValidationReasonInsufficientGroups}, refused)
}

// most_agreeing is the largest set of answers that agree, whether or not it names a plurality, and
// node errors count beside the answers, not among them.
func TestRelayEndCrossValidation_CountsTheRound(t *testing.T) {
	processor := crossValidationRound(t, crossValidationHeaders("5", "3"), nil)
	answers := []common.RelayResult{
		answerOf("p1", `{"result":"0xa"}`), answerOf("p2", `{"result":"0xa"}`),
		answerOf("p3", `{"result":"0xb"}`), answerOf("p4", `{"result":"0xb"}`),
	}
	nodeErrors := []relaycore.RelayError{{}}
	result := &common.RelayResult{CrossValidationFailureReason: common.CrossValidationReasonNoAgreement}

	round := relayEndCrossValidationOf(processor, result, answers, nodeErrors, 5, true)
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

// relayEndRound reads the outcome and the cross_validation object off a relay_end line.
func relayEndRound(t *testing.T, line string) (outcome string, round map[string]any) {
	t.Helper()
	outcome, _ = relayEndField(t, line, "outcome").(string)
	round, isObject := relayEndField(t, line, "cross_validation").(map[string]any)
	require.True(t, isObject, "the event carries the round: %s", line)
	return outcome, round
}

// The consistency check passes over the only provider of the second group. The two left meet the
// agreement threshold and span one group of the two the rule asks for, so the round is refused
// with every session released: nothing was sent, and asked says so.
func TestRelayEndCrossValidation_AskedIsZeroWhenTheGroupGuardRefuses(t *testing.T) {
	rand.InitRandomSeed()
	read := captureRelayEnds(t)
	rpcEndpoint := &routersession.RPCEndpoint{ChainID: "ETH1", ApiInterface: spectypes.APIInterfaceJsonRPC}
	optimizer := provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyBalanced, time.Second, uint(1), nil, "ETH1")
	csm := routersession.NewConsumerSessionManager(rpcEndpoint, optimizer, nil, "test-router", routersession.NewActiveSubscriptionProvidersStorage())
	providers := map[uint64]*routersession.ConsumerSessionsWithProvider{}
	for i, upstream := range []struct {
		name, group string
		tip         int64
	}{{"node-a", "group-1", 100}, {"node-b", "group-1", 100}, {"node-c", "group-2", 50}} {
		provider, url := relayEndProvider(t, relayEndNode{upstream.name, relayEndReply(200, relayEndBalance, 0)})
		provider.GroupLabel = upstream.group
		providers[uint64(i)] = provider
		seedEndpointTip("ETH1", spectypes.APIInterfaceJsonRPC, url, upstream.tip)
		key := endpointtip.Key("ETH1", spectypes.APIInterfaceJsonRPC, url)
		t.Cleanup(func() { endpointtip.Default().Remove(key) })
	}
	require.NoError(t, csm.UpdateAllProviders(1, providers, nil))
	resolver, err := NewCrossValidationPolicyResolver(CrossValidationConfig{Policies: []CrossValidationPolicyEntry{{
		ChainID:      "ETH1",
		ApiInterface: spectypes.APIInterfaceJsonRPC,
		Method:       "eth_getBalance",
		CrossValidationPolicy: CrossValidationPolicy{
			Enabled: true, MaxParticipants: Bound{Floor: new(3)}, AgreementThreshold: Bound{Floor: new(2)}, MinGroups: Bound{Floor: new(2)},
		},
	}}})
	require.NoError(t, err)
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	server := &RPCSmartRouterServer{
		listenEndpoint:          rpcEndpoint,
		chainParser:             ethJsonRPCParser(t),
		consistencyConfig:       relaycore.DefaultConsistencyValidationConfig(),
		sessionManager:          csm,
		rpcSmartRouterLogs:      logs,
		crossValidationResolver: resolver,
		chainState:              seedChainTip(100),
	}

	const guid = 8_036_001
	result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead)
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, common.CrossValidationReasonInsufficientGroups, result.CrossValidationFailureReason)

	line := onlyRelayEnd(t, read(), guid)
	outcome, round := relayEndRound(t, line)
	require.Equal(t, relayOutcomeRejectedBeforeDispatch, outcome)
	require.Equal(t, []any{}, relayEndField(t, line, "attempts"), "no session went out")
	require.Equal(t, float64(2), round["min_groups"], "setup: the rule asks for two groups")
	require.Equal(t, common.CrossValidationReasonInsufficientGroups, round["reason"])
	require.Equal(t, float64(0), round["asked"], "no provider was sent the request")
}

// A cross-validated gRPC request for a method no provider describes is built for no one: each of
// the three attempts is not_sent, the relay reads rejected before dispatch, and asked counts none
// of them, although a session was taken and an attempt started for each.
func TestRelayEndCrossValidation_AskedLeavesOutAttemptsNeverSent(t *testing.T) {
	read := captureRelayEnds(t)
	var addrs []string
	for range 3 {
		addr, _ := startReflectingNode(t)
		addrs = append(addrs, addr)
	}
	client, _, _ := startProtobufCheckRouterConfigured(t, nil, undescribedReadMethod, undescribedWriteMethod, addrs...)

	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	ctx = metadata.AppendToOutgoingContext(ctx,
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, "3",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, "2")
	seen := len(read())
	body, reply := []byte(`{"id":"7"}`), []byte{}
	require.Error(t, client.Invoke(ctx, "/"+undescribedReadMethod, &body, &reply, grpc.Trailer(&metadata.MD{})))

	events := newRelayEndsSince(read, seen)
	require.Len(t, events, 1, "one relay_end")
	outcome, round := relayEndRound(t, events[0])
	require.Equal(t, relayOutcomeRejectedBeforeDispatch, outcome)
	attempts, isList := relayEndField(t, events[0], "attempts").([]any)
	require.True(t, isList)
	require.Len(t, attempts, 3, "setup: an attempt started for each participant")
	for _, raw := range attempts {
		attempt, isObject := raw.(map[string]any)
		require.True(t, isObject)
		require.Equal(t, attemptOutcomeNotSent, attempt["outcome"])
	}
	require.Equal(t, float64(0), round["asked"], "no provider was sent the request")
}

// Each answer of a cross-validated round carries the hash the round compared it by, so relay_end
// alone tells which providers agreed and which differed (MAG-5347). It is the digest the
// cross-validation record gives the same provider, so the two lines join on it. A node error is no
// answer and carries none.
//
// Three of four have to agree: node-a and node-b do, node-c differs and node-d's node error does not
// count. The round cannot reach its threshold, and it ends only once every provider is in.
func TestRelayEndCrossValidation_EachAnswerCarriesTheHashItWasComparedBy(t *testing.T) {
	rand.InitRandomSeed()
	read := captureRelayEnds(t)
	const guid = 5_347_001
	var recordMu sync.Mutex
	var record *crossValidationRecord
	crossValidationRecordObserveForTest = func(rec *crossValidationRecord) {
		if rec.RequestID == "5347001" {
			recordMu.Lock()
			record = rec
			recordMu.Unlock()
		}
	}
	t.Cleanup(func() { crossValidationRecordObserveForTest = nil })
	server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
		relayEndNode{"node-a", relayEndReply(200, `{"jsonrpc":"2.0","id":1,"result":"0x10"}`, 0)},
		// The same answer with its keys in another order: the round counts it as node-a's.
		relayEndNode{"node-b", relayEndReply(200, `{"result":"0x10","id":1,"jsonrpc":"2.0"}`, 0)},
		relayEndNode{"node-c", relayEndReply(200, `{"jsonrpc":"2.0","id":1,"result":"0x11"}`, 0)},
		relayEndNode{"node-d", relayEndReply(200, relayEndReverted, 0)},
	)

	result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, relayEndCrossValidate(4, 3)...)
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, common.CrossValidationReasonNoAgreement, result.CrossValidationFailureReason)

	line := onlyRelayEnd(t, read(), guid)
	_, round := relayEndRound(t, line)
	require.Equal(t, float64(2), round["most_agreeing"], "setup: node-a and node-b agree")
	list, isList := relayEndField(t, line, "attempts").([]any)
	require.True(t, isList)
	attempts := map[string]map[string]any{}
	for _, raw := range list {
		attempt, isObject := raw.(map[string]any)
		require.True(t, isObject)
		attempts[fmt.Sprint(attempt["upstream"])] = attempt
	}
	require.Len(t, attempts, 4, "an attempt per provider")

	hashOf := func(upstream string) string {
		t.Helper()
		attempt := attempts[upstream]
		require.Equal(t, attemptOutcomeOK, attempt["outcome"], "setup: %s answered", upstream)
		hash, isString := attempt["response_hash"].(string)
		require.True(t, isString, "%s's answer carries its hash: %v", upstream, attempt)
		require.Regexp(t, `^[0-9a-f]{64}$`, hash, "a SHA-256 in hex")
		return hash
	}
	require.Equal(t, hashOf("node-a"), hashOf("node-b"), "the providers that agreed share a hash")
	require.NotEqual(t, hashOf("node-a"), hashOf("node-c"), "the provider that differed has its own")
	require.Equal(t, attemptOutcomeNodeError, attempts["node-d"]["outcome"])
	require.NotContains(t, attempts["node-d"], "response_hash", "a node error is no answer the round compared")

	require.Eventually(t, func() bool {
		recordMu.Lock()
		defer recordMu.Unlock()
		return record != nil
	}, 5*time.Second, 10*time.Millisecond, "the round's cross-validation record")
	recordMu.Lock()
	defer recordMu.Unlock()
	for _, endpoint := range record.Endpoints {
		if endpoint.Outcome == common.CrossValidationStragglerOutcomeNodeError {
			continue
		}
		require.Equal(t, endpoint.Digest, hashOf(endpoint.ProviderAddress), "relay_end and the record give %s one hash", endpoint.ProviderAddress)
	}
}

// A client that leaves after an attempt came back does not leave the reason empty: the round's
// results so far decide the reply, as they do when the budget runs out. One answer of the two the
// rule asks for is insufficient-responses, the reply header's reason, beside stop_reason CallerGone.
// Only a client that leaves before any attempt came back gets no reason.
func TestRelayEndCrossValidation_ACallerGoneAfterAnAnswerKeepsTheReason(t *testing.T) {
	rand.InitRandomSeed()
	read := captureRelayEnds(t)
	answered := make(chan struct{})
	var once sync.Once
	server, _ := newRelayEndServerWithBackups(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t), []relayEndNode{
		{"node-a", func(w http.ResponseWriter, r *http.Request) {
			relayEndReply(200, relayEndBalance, 0)(w, r)
			once.Do(func() { close(answered) })
		}},
		{"node-b", relayEndSilent},
		{"node-c", relayEndSilent},
	}, nil)

	const guid = 8_036_003
	ctx, leave := context.WithCancel(utils.WithUniqueIdentifier(context.Background(), guid))
	defer leave()
	go func() {
		select {
		case <-answered:
			time.Sleep(time.Second) // the router reads node-a's answer into the round
		case <-time.After(10 * time.Second):
		}
		leave()
	}()
	result, err := server.SendRelay(ctx, "", relayEndRead, http.MethodPost, relayEndNoCustomerID, "", nil, relayEndCrossValidate(3, 2))
	require.Error(t, err)
	require.NotNil(t, result)
	require.Equal(t, common.CrossValidationReasonInsufficientResponses, result.CrossValidationFailureReason, "the reply header's reason")

	line := onlyRelayEnd(t, read(), guid)
	outcome, round := relayEndRound(t, line)
	require.Equal(t, relaycore.StopReasonCallerGone, relayEndField(t, line, "stop_reason"))
	require.Equal(t, false, relayEndField(t, line, "has_reply"))
	require.Equal(t, relayOutcomeNoAnswer, outcome)
	require.Equal(t, float64(1), round["answers"], "setup: node-a's answer reached the round before the client left")
	require.Equal(t, float64(3), round["asked"])
	require.Equal(t, common.CrossValidationReasonInsufficientResponses, round["reason"])
}
