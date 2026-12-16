package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/relaycoretest"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// containedTestBlock is a full-transaction block reply: 6 block fields and 12 transactions of 8
// fields. extra names a field added to every transaction; value overrides transaction 0's value.
func containedTestBlock(t *testing.T, extra, value string) []byte {
	t.Helper()
	txs := make([]map[string]interface{}, 12)
	for i := range txs {
		tx := map[string]interface{}{
			"hash": fmt.Sprintf("0x9e%x", i), "blockHash": "0x7fd7", "blockNumber": "0xba73c8", "from": "0xf6d9",
			"to": "0x00b9", "value": "0x0", "input": "0x0101", "transactionIndex": fmt.Sprintf("0x%x", i),
		}
		if extra != "" {
			tx[extra] = "0x6b08b084"
		}
		txs[i] = tx
	}
	if value != "" {
		txs[0]["value"] = value
	}
	data, err := json.Marshal(map[string]interface{}{"jsonrpc": "2.0", "id": 1, "result": map[string]interface{}{
		"hash": "0x7fd7", "number": "0xba73c8", "timestamp": "0x6b08b084", "parentHash": "0xbeb5", "miner": "0x2594",
		"transactions": txs,
	}})
	require.NoError(t, err)
	return data
}

// TestCrossValidationContainedConsensus_HeadersMetricsAndRecords drives a real processor through the
// reply path: who is listed as agreeing and disagreeing, what reaches the mismatch surface, and which
// counter moves, when providers' replies differ only by a field some of them add.
func TestCrossValidationContainedConsensus_HeadersMetricsAndRecords(t *testing.T) {
	useCrossValidationEventRing(t, 64)
	srv, chainParser := newCrossValidationEventTestServer(t)
	baseCtx := context.Background()

	withField := containedTestBlock(t, "blockTimestamp", "")
	plain := containedTestBlock(t, "", "")
	conflicting := containedTestBlock(t, "", "0x1")

	newProcessor := func(t *testing.T, providers []string) *relaycore.RelayProcessor {
		t.Helper()
		cm, err := chainParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0xba73c8",true],"id":1}`), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, err)
		pm := chainlib.NewProtocolMessage(cm, map[string]string{
			common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "4",
			common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
		}, nil, "dapp", "1.2.3.4")
		sm, err := NewSmartRouterRelayStateMachineWithPolicy(baseCtx, routersession.NewUsedProviders(nil), &SmartRouterRelaySenderMock{retValue: nil}, pm, nil, false, nil, "ETH1", "jsonrpc")
		require.NoError(t, err)
		rp := relaycore.NewRelayProcessor(baseCtx, sm.GetCrossValidationParams(), relaycoretest.RelayProcessorMetrics, relaycoretest.RelayProcessorMetrics, sm)
		rp.SetCrossValidationQueriedProviders(providers)
		return rp
	}
	push := func(rp *relaycore.RelayProcessor, provider, group string, body []byte) {
		rp.SetResponse(&relaycore.RelayResponse{RelayResult: common.RelayResult{
			Request:      &pairingtypes.RelayRequest{RelaySession: &pairingtypes.RelaySession{}, RelayData: &pairingtypes.RelayPrivateData{}},
			Reply:        &pairingtypes.RelayReply{Data: body, LatestBlock: 1},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider, ProviderGroup: group},
			StatusCode:   200,
		}})
	}
	header := func(result *common.RelayResult, name string) string {
		for _, md := range result.Reply.Metadata {
			if md.Name == name {
				return md.Value
			}
		}
		return "<absent>"
	}
	deterministic := func(method string) *MockProtocolMessage {
		return &MockProtocolMessage{api: &spectypes.Api{Name: method, Category: spectypes.SpecCategory{Deterministic: true}}, requestedBlock: 100}
	}
	contained := func(method string) float64 {
		return gatherCounter(t, "smartrouter_cross_validation_contained_agreement_total", map[string]string{"method": method})
	}
	mismatch := func(method string) float64 {
		return gatherCounter(t, "smartrouter_cross_validation_mismatch_total", map[string]string{"method": method})
	}

	t.Run("two providers, one adds a field: both agree, nothing is an outlier", func(t *testing.T) {
		method := "cv_contained_two"
		ctx := utils.WithUniqueIdentifier(baseCtx, 582000001)
		rp := newProcessor(t, []string{"fuller", "plain"})
		push(rp, "fuller", "g1", withField)
		push(rp, "plain", "g2", plain)
		require.Len(t, rp.NodeResults(), 2)

		relayResult, err := rp.ProcessingResult()
		require.NoError(t, err)
		require.Equal(t, plain, relayResult.Reply.Data)
		require.True(t, relayResult.CrossValidationContained)

		containedBefore, mismatchBefore := contained(method), mismatch(method)
		getRecords := observeCrossValidationRecords(t)
		pending := srv.appendHeadersToRelayResult(ctx, relayResult, 0, rp, deterministic(method), method, nil, true)
		require.Empty(t, pending)

		// The compliance record marks the consensus as contained: both endpoints agreed, and the
		// fuller one keeps its own digest.
		records := getRecords()
		require.Len(t, records, 1)
		require.True(t, records[0].Contained)
		require.Equal(t, crossValidationHashHex(relayResult.ResponseHash), records[0].ServedDigest)
		digests := map[string]string{}
		for _, endpoint := range records[0].Endpoints {
			require.Equal(t, common.CrossValidationStragglerOutcomeAgreed, endpoint.Outcome, endpoint.ProviderAddress)
			digests[endpoint.ProviderAddress] = endpoint.Digest
		}
		require.Equal(t, records[0].ServedDigest, digests["plain"])
		require.NotEqual(t, records[0].ServedDigest, digests["fuller"])
		require.NotEmpty(t, digests["fuller"])
		require.Equal(t, "success", header(relayResult, common.CROSS_VALIDATION_STATUS_HEADER_NAME))
		require.Equal(t, "fuller,plain", header(relayResult, common.CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER))
		require.Equal(t, "", header(relayResult, common.CROSS_VALIDATION_DISAGREEING_PROVIDERS_HEADER))
		require.Equal(t, containedBefore+1, contained(method))
		require.Equal(t, mismatchBefore, mismatch(method))
		events, _, enabled := readCrossValidationEvents(crossValidationEventFilter{RequestID: "582000001"})
		require.True(t, enabled)
		require.Empty(t, events, "a provider that contains the delivered reply is not dissent")
	})

	t.Run("a hash consensus: the provider without the field agrees, the conflicting one is the outlier", func(t *testing.T) {
		method := "cv_contained_exact"
		ctx := utils.WithUniqueIdentifier(baseCtx, 582000002)
		rp := newProcessor(t, []string{"fuller", "fuller-2", "plain", "wrong"})
		push(rp, "fuller", "g1", withField)
		push(rp, "fuller-2", "g1", withField)
		push(rp, "plain", "g2", plain)
		push(rp, "wrong", "g3", conflicting)
		require.Len(t, rp.NodeResults(), 4)

		relayResult, err := rp.ProcessingResult()
		require.NoError(t, err)
		require.Equal(t, withField, relayResult.Reply.Data)
		require.False(t, relayResult.CrossValidationContained)
		require.Equal(t, 2, relayResult.CrossValidation)

		getRecords := observeCrossValidationRecords(t)
		containedBefore := contained(method)
		g2Before := gatherCounter(t, "smartrouter_cross_validation_mismatch_total", map[string]string{"method": method, "group": "g2"})
		g3Before := gatherCounter(t, "smartrouter_cross_validation_mismatch_total", map[string]string{"method": method, "group": "g3"})
		srv.appendHeadersToRelayResult(ctx, relayResult, 0, rp, deterministic(method), method, nil, true)
		require.Equal(t, "fuller,fuller-2,plain", header(relayResult, common.CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER))
		require.Equal(t, "wrong", header(relayResult, common.CROSS_VALIDATION_DISAGREEING_PROVIDERS_HEADER))
		require.Equal(t, containedBefore, contained(method), "a hash consensus is not a contained one")
		require.Equal(t, g2Before, gatherCounter(t, "smartrouter_cross_validation_mismatch_total", map[string]string{"method": method, "group": "g2"}))
		require.Equal(t, g3Before+1, gatherCounter(t, "smartrouter_cross_validation_mismatch_total", map[string]string{"method": method, "group": "g3"}))
		events, _, _ := readCrossValidationEvents(crossValidationEventFilter{RequestID: "582000002"})
		require.Len(t, events, 1)
		require.Equal(t, "wrong", events[0].ProviderAddress)
		records := getRecords()
		require.Len(t, records, 1)
		require.False(t, records[0].Contained, "a hash consensus is not marked")
	})

	t.Run("a late fuller reply agrees and stays off the mismatch surface", func(t *testing.T) {
		method := "cv_contained_straggler"
		ctx := utils.WithUniqueIdentifier(baseCtx, 582000003)
		rp := newProcessor(t, []string{"p1", "p2", "late"})
		push(rp, "p1", "g1", plain)
		push(rp, "p2", "g2", plain)
		require.Len(t, rp.NodeResults(), 2)
		relayResult, err := rp.ProcessingResult()
		require.NoError(t, err)

		mismatchBefore := mismatch(method)
		agreedBefore := gatherCounter(t, "smartrouter_cross_validation_straggler_total", map[string]string{"method": method, "outcome": common.CrossValidationStragglerOutcomeAgreed})
		pending := srv.appendHeadersToRelayResult(ctx, relayResult, 0, rp, deterministic(method), method, nil, true)
		require.Equal(t, []string{"late"}, pending)
		srv.watchCrossValidationStragglers(ctx, rp, relayResult, deterministic(method), method, pending, nil)
		push(rp, "late", "g3", withField)

		require.Eventually(t, func() bool {
			return gatherCounter(t, "smartrouter_cross_validation_straggler_total", map[string]string{"method": method, "outcome": common.CrossValidationStragglerOutcomeAgreed}) == agreedBefore+1
		}, 5*time.Second, 10*time.Millisecond)
		require.Equal(t, mismatchBefore, mismatch(method))
	})
}

// TestCrossValidationRecord_AgreesRule: the record's per-provider outcome follows the agreement rule
// it is given, and the response hash when it is given none.
func TestCrossValidationRecord_AgreesRule(t *testing.T) {
	hashA, hashB := [32]byte{1}, [32]byte{2}
	inputs := crossValidationRecordInputs{
		CVSuccess:     true,
		ConsensusHash: hashA,
		SuccessResults: []common.RelayResult{
			{ProviderInfo: common.ProviderInfo{ProviderAddress: "p1"}, ResponseHash: hashA},
			{ProviderInfo: common.ProviderInfo{ProviderAddress: "p2"}, ResponseHash: hashB},
		},
	}
	outcomes := func(rec *crossValidationRecord) map[string]string {
		got := map[string]string{}
		for _, e := range rec.Endpoints {
			got[e.ProviderAddress] = e.Outcome + ":" + e.Digest
		}
		return got
	}
	require.Equal(t, map[string]string{
		"p1": common.CrossValidationStragglerOutcomeAgreed + ":" + crossValidationHashHex(hashA),
		"p2": common.CrossValidationStragglerOutcomeDisagreed + ":" + crossValidationHashHex(hashB),
	}, outcomes(buildCrossValidationRecord(inputs)))

	inputs.Agrees = func(common.RelayResult) bool { return true }
	require.Equal(t, map[string]string{
		"p1": common.CrossValidationStragglerOutcomeAgreed + ":" + crossValidationHashHex(hashA),
		"p2": common.CrossValidationStragglerOutcomeAgreed + ":" + crossValidationHashHex(hashB),
	}, outcomes(buildCrossValidationRecord(inputs)), "a provider that agrees keeps its own digest")

	require.False(t, buildCrossValidationRecord(inputs).Contained)
	inputs.Contained = true
	require.True(t, buildCrossValidationRecord(inputs).Contained)
	inputs.CVSuccess = false
	require.False(t, buildCrossValidationRecord(inputs).Contained, "a failed request has no consensus to mark")
}

// TestCrossValidationContainedConsensus_ThroughTheRelayPath sends a cross-validated request through a
// real router over two real upstreams whose replies differ only by a field one of them adds: the
// client gets the reply both sent in full. The control differs in a value both carry, and fails.
func TestCrossValidationContainedConsensus_ThroughTheRelayPath(t *testing.T) {
	rand.InitRandomSeed()
	body := `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x10",true]}`
	crossValidate := []pairingtypes.Metadata{
		{Name: common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS, Value: "2"},
		{Name: common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD, Value: "2"},
	}
	send := func(t *testing.T, guid uint64, first, second []byte) (*common.RelayResult, error) {
		t.Helper()
		server := newRelayEndServer(t, "ETH1", spectypes.APIInterfaceJsonRPC, ethJsonRPCParser(t),
			relayEndNode{"node-1", relayEndReply(http.StatusOK, string(first), 0)},
			relayEndNode{"node-2", relayEndReply(http.StatusOK, string(second), 0)})
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
		defer cancel()
		return server.SendRelay(ctx, "", body, http.MethodPost, relayEndNoCustomerID, "", nil, crossValidate)
	}
	header := func(result *common.RelayResult, name string) string {
		value, _ := replyHeader(result.Reply.Metadata, name)
		return value
	}

	t.Run("one upstream adds a field to every transaction", func(t *testing.T) {
		relayEnds := captureRelayEnds(t)
		plain := containedTestBlock(t, "", "")
		result, err := send(t, 582_000_101, containedTestBlock(t, "blockTimestamp", ""), plain)
		require.NoError(t, err)
		require.NotNil(t, result.Reply)
		require.Equal(t, http.StatusOK, result.StatusCode)
		require.Equal(t, plain, result.Reply.Data, "the reply both upstreams sent in full, byte for byte")
		require.Equal(t, "success", header(result, common.CROSS_VALIDATION_STATUS_HEADER_NAME))
		require.Equal(t, "node-1,node-2", header(result, common.CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER))
		require.Equal(t, "", header(result, common.CROSS_VALIDATION_DISAGREEING_PROVIDERS_HEADER))

		// The request's relay_end line is a plain success. Its stop reason is the one a
		// cross-validated request has when no response hash ended the wait.
		event := normalizeRelayEnd(t, onlyRelayEnd(t, relayEnds(), 582_000_101), true)
		require.Equal(t, "ok", event["outcome"])
		require.EqualValues(t, http.StatusOK, event["status"])
		require.Equal(t, true, event["has_reply"])
		require.Equal(t, "", event["error_code"])
		require.Equal(t, "node-2", event["served_by"])
		require.Equal(t, "CrossValidation", event["stop_reason"])
		// The round says it was agreed by containment: the two answers hash differently, so the
		// largest set with one hash is below the threshold the request met.
		round, ok := event["cross_validation"].(map[string]interface{})
		require.True(t, ok, "a cross-validated relay has a cross_validation object")
		require.Equal(t, true, round["contained"])
		require.EqualValues(t, 1, round["most_agreeing"])
		require.EqualValues(t, 2, round["agreement_threshold"])
	})

	t.Run("control: a value both carry differs", func(t *testing.T) {
		relayEnds := captureRelayEnds(t)
		result, err := send(t, 582_000_102, containedTestBlock(t, "blockTimestamp", ""), containedTestBlock(t, "", "0x1"))
		require.Error(t, err)
		require.NotNil(t, result)
		require.Equal(t, "failed", header(result, common.CROSS_VALIDATION_STATUS_HEADER_NAME))
		require.Equal(t, common.CrossValidationReasonNoAgreement, header(result, common.CROSS_VALIDATION_FAILURE_REASON_HEADER))
		event := normalizeRelayEnd(t, onlyRelayEnd(t, relayEnds(), 582_000_102), true)
		round, ok := event["cross_validation"].(map[string]interface{})
		require.True(t, ok, "a cross-validated relay has a cross_validation object")
		require.NotContains(t, round, "contained", "a failed round was not agreed by containment")
	})

	t.Run("control: identical answers agree by hash, not by containment", func(t *testing.T) {
		relayEnds := captureRelayEnds(t)
		plain := containedTestBlock(t, "", "")
		result, err := send(t, 582_000_103, plain, plain)
		require.NoError(t, err)
		require.Equal(t, "success", header(result, common.CROSS_VALIDATION_STATUS_HEADER_NAME))
		event := normalizeRelayEnd(t, onlyRelayEnd(t, relayEnds(), 582_000_103), true)
		round, ok := event["cross_validation"].(map[string]interface{})
		require.True(t, ok, "a cross-validated relay has a cross_validation object")
		require.NotContains(t, round, "contained")
		require.EqualValues(t, 2, round["most_agreeing"])
	})
}
