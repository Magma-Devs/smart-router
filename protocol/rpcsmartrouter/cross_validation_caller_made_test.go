package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/require"
)

// MAG-6223: cross-validation that only the caller's own headers make impossible is refused as the
// caller's to fix (400 REQUEST_REFUSED, INVALID_ARGUMENT on gRPC), while cross-validation the
// providers cannot staff even for the operator's policy alone stays the fleet's (503 NO_PROVIDERS).

// capacityCallerMadeServer is a capacity-guard server with one primary per label, each its own
// provider.
func capacityCallerMadeServer(t *testing.T, labels ...string) *RPCSmartRouterServer {
	t.Helper()
	groupByAddr := make(map[string]string, len(labels))
	for i, label := range labels {
		groupByAddr["provider@p"+string(rune('0'+i))] = label
	}
	return newCapacityTestServer(t, groupByAddr)
}

// capacityCallerMadeServerWithBackups is capacityCallerMadeServer with backups backup providers beside
// the primaries.
func capacityCallerMadeServerWithBackups(t *testing.T, backups int, labels ...string) *RPCSmartRouterServer {
	t.Helper()
	srv := capacityCallerMadeServer(t, labels...)
	if backups == 0 {
		return srv
	}
	primaries := make(map[uint64]*routersession.ConsumerSessionsWithProvider, len(labels))
	for i, label := range labels {
		primaries[uint64(i)] = capacityCallerMadeProvider("provider@p"+string(rune('0'+i)), label)
	}
	backupList := make(map[uint64]*routersession.ConsumerSessionsWithProvider, backups)
	for i := 0; i < backups; i++ {
		backupList[uint64(i)] = capacityCallerMadeProvider("backup@b"+string(rune('0'+i)), "")
	}
	require.NoError(t, srv.sessionManager.UpdateAllProviders(2, primaries, backupList))
	return srv
}

// capacityCallerMadeProvider is one provider of the capacity-guard servers above.
func capacityCallerMadeProvider(address, group string) *routersession.ConsumerSessionsWithProvider {
	return &routersession.ConsumerSessionsWithProvider{
		PublicAddress:   address,
		Endpoints:       []*routersession.Endpoint{{NetworkAddress: "127.0.0.1:0", Enabled: true, Connections: []*routersession.EndpointConnection{}}},
		Sessions:        map[int64]*routersession.SingleConsumerSession{},
		MaxComputeUnits: 200,
		PairingEpoch:    2,
		GroupLabel:      group,
	}
}

// The guard's refusal of a request the caller's headers shaped is the caller's exactly when the same
// candidates could staff the request without them. Its reason and its sentence do not depend on whose
// it is, and it is a no-provider refusal either way.
func TestValidateCrossValidationCapacity_TellsTheCallersRefusalFromTheFleets(t *testing.T) {
	ctx := context.Background()
	const (
		maxSentence       = "requested cross-validation maxParticipants exceeds available candidate endpoints"
		groupsSentence    = "cross-validation minGroups exceeds available distinct candidate provider groups"
		perGroupShape     = "per-group cross-validation requires maxParticipants >= minGroups * agreementThreshold"
		perGroupProviders = "per-group cross-validation: too few candidate groups have enough providers to each reach the agreement threshold"
	)
	headers := func(params, without *common.CrossValidationParams) *common.CrossValidationParams {
		params.FromCallerHeaders = true
		params.WithoutCallerHeaders = without
		return params
	}
	for _, tc := range []struct {
		name     string
		labels   []string
		backups  int
		addon    string
		params   *common.CrossValidationParams
		reason   string
		sentence string
		callers  bool
	}{
		{
			name:   "case 1: the caller's max-participants, no policy",
			labels: []string{"a", "b", "b"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 1, MinGroups: 1}, nil),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence, callers: true,
		},
		{
			// No provider at all can take the request: without the caller's headers it would fail for
			// want of a provider just the same, so the refusal is the fleet's, not the headers'.
			name:   "case 1: the caller's max-participants, no policy, and no provider serves the request's add-on",
			labels: []string{"a", "b", "b"}, addon: "archive",
			params: headers(&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 1}, nil),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence,
		},
		{
			name:   "case 1: the caller's max-participants, no policy, and no provider at all",
			params: headers(&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 1}, nil),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence,
		},
		{
			// A request that is not cross-validated is served by a backup when no primary can take it, so
			// only the caller's headers stand in its way.
			name:    "case 1: the caller's max-participants, no policy, no primary but a backup",
			backups: 1,
			params:  headers(&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 1}, nil),
			reason:  common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence, callers: true,
		},
		{
			name:   "case 1: the caller's max-participants above a policy the providers can staff",
			labels: []string{"a", "b", "b"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 1, MinGroups: 1},
				&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 1}),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence, callers: true,
		},
		{
			name:   "case 1: the caller's max-participants above a policy the providers cannot staff either",
			labels: []string{"a", "b", "b"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 5, AgreementThreshold: 1, MinGroups: 1},
				&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 1, MinGroups: 1}),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence,
		},
		{
			name:   "case 1: the policy's max-participants",
			labels: []string{"a", "b", "b"},
			params: &common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 1, MinGroups: 1},
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: maxSentence,
		},
		{
			name:   "case 2: the caller's groups leave too few groups for the policy's min-groups",
			labels: []string{"a", "b", "b"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 2, Groups: []string{"b"}},
				&common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 1, MinGroups: 2}),
			reason: common.CrossValidationReasonInsufficientGroups, sentence: groupsSentence, callers: true,
		},
		{
			name:   "case 2: the policy's min-groups",
			labels: []string{"a", "b", "b"},
			params: &common.CrossValidationParams{MaxParticipants: 3, AgreementThreshold: 1, MinGroups: 3},
			reason: common.CrossValidationReasonInsufficientGroups, sentence: groupsSentence,
		},
		{
			name:   "case 3: the caller's agreement-threshold does not fit max-participants per group",
			labels: []string{"a", "a", "b", "b"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 3, MinGroups: 2, PerGroupQuorum: true},
				&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true}),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: perGroupShape, callers: true,
		},
		{
			name:   "case 3: the caller's agreement-threshold is more than enough groups have providers for",
			labels: []string{"a", "a", "a", "b", "b", "c"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 6, AgreementThreshold: 3, MinGroups: 2, PerGroupQuorum: true},
				&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true}),
			reason: common.CrossValidationReasonInsufficientGroups, sentence: perGroupProviders, callers: true,
		},
		{
			name:   "case 3: the policy's max-participants, resolved from the primaries, does not fit its quorum",
			labels: []string{"a", "a", "b"},
			params: &common.CrossValidationParams{MaxParticipants: 3, AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true},
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: perGroupShape,
		},
		{
			name:   "case 3: the caller's headers on a policy whose groups lack the providers anyway",
			labels: []string{"a", "a", "b", "c"},
			params: headers(&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 3, MinGroups: 2, PerGroupQuorum: true},
				&common.CrossValidationParams{MaxParticipants: 4, AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true}),
			reason: common.CrossValidationReasonInsufficientCapacity, sentence: perGroupShape,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv := capacityCallerMadeServerWithBackups(t, tc.backups, tc.labels...)
			reason, err := srv.validateCrossValidationCapacity(ctx, relaycore.CrossValidation, tc.params, tc.addon, nil, "")
			require.Error(t, err)
			require.Equal(t, tc.reason, reason, "the reason is the same whoever's refusal it is")
			requireRouterSentence(t, err, tc.sentence)
			require.ErrorIs(t, err, routersession.PairingListEmptyError, "a no-provider refusal either way")
			require.Equal(t, tc.callers, errors.Is(err, chainlib.ErrCrossValidationHeadersAskTooMuch), "the caller's to fix")
			require.True(t, strings.HasPrefix(err.Error(), tc.sentence), "the text is the guard's own: %s", err)
		})
	}

	t.Run("a shape the providers can staff is not refused, whoever shaped it", func(t *testing.T) {
		srv := capacityCallerMadeServer(t, "a", "b", "b")
		for _, params := range []*common.CrossValidationParams{
			headers(&common.CrossValidationParams{MaxParticipants: 3, AgreementThreshold: 2, MinGroups: 1}, nil),
			{MaxParticipants: 3, AgreementThreshold: 2, MinGroups: 2},
		} {
			reason, err := srv.validateCrossValidationCapacity(ctx, relaycore.CrossValidation, params, "", nil, "")
			require.NoError(t, err)
			require.Empty(t, reason)
		}
	})
}

// The router's state machine marks the cross-validation the caller's headers shaped, and keeps beside
// it what the operator's policy gives the request without them: nil when no enabled policy would
// cross-validate it then.
func TestSmartRouterStateMachine_MarksTheCrossValidationTheCallersHeadersShaped(t *testing.T) {
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	const specID, apiInterface = "ETH1", "jsonrpc"
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, specID, spectypes.APIInterfaceJsonRPC, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	const read = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x10", false],"id":1}`
	params := func(t *testing.T, headers map[string]string, resolver *CrossValidationPolicyResolver) *common.CrossValidationParams {
		t.Helper()
		chainMessage, parseErr := chainParser.ParseMsg("", []byte(read), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, parseErr)
		sm, smErr := NewSmartRouterRelayStateMachineWithPolicy(ctx, routersession.NewUsedProviders(nil), &SmartRouterRelaySenderMock{retValue: nil},
			chainlib.NewProtocolMessage(chainMessage, headers, nil, "dapp", "1.2.3.4"), nil, false, resolver, specID, apiInterface)
		require.NoError(t, smErr)
		return sm.GetCrossValidationParams()
	}
	two, three := 2, 3
	policyOn := func(method string, policy CrossValidationPolicy) *CrossValidationPolicyResolver {
		resolver, resolverErr := NewCrossValidationPolicyResolver(CrossValidationConfig{
			Policies: []CrossValidationPolicyEntry{{ChainID: specID, ApiInterface: apiInterface, Method: method, CrossValidationPolicy: policy}},
		})
		require.NoError(t, resolverErr)
		return resolver
	}
	enabled := CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &two}, AgreementThreshold: Bound{Floor: &two}}
	numbers := map[string]string{
		common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    "3",
		common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: "2",
	}

	t.Run("the caller's headers alone: no policy would cross-validate it without them", func(t *testing.T) {
		for name, resolver := range map[string]*CrossValidationPolicyResolver{
			"no policies":                  nil,
			"a policy of another method":   policyOn("eth_getBalance", enabled),
			"a policy that mandates no CV": policyOn("eth_getBlockByNumber", CrossValidationPolicy{MaxParticipants: Bound{Cap: &three}}),
		} {
			t.Run(name, func(t *testing.T) {
				got := params(t, numbers, resolver)
				require.NotNil(t, got)
				require.Equal(t, 3, got.MaxParticipants)
				require.True(t, got.FromCallerHeaders)
				require.Nil(t, got.WithoutCallerHeaders)
			})
		}
	})

	t.Run("the caller's headers on an enabled policy: without them the request is the policy's", func(t *testing.T) {
		got := params(t, numbers, policyOn("eth_getBlockByNumber", enabled))
		require.NotNil(t, got)
		require.Equal(t, 3, got.MaxParticipants, "the caller raised max-participants")
		require.True(t, got.FromCallerHeaders)
		require.NotNil(t, got.WithoutCallerHeaders)
		require.Equal(t, common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 2, MinGroups: 1}, *got.WithoutCallerHeaders)
	})

	t.Run("the policy alone is not the caller's", func(t *testing.T) {
		got := params(t, nil, policyOn("eth_getBlockByNumber", enabled))
		require.NotNil(t, got)
		require.False(t, got.FromCallerHeaders)
		require.Nil(t, got.WithoutCallerHeaders)
	})

	t.Run("the caller's groups on the policy: without them the request is the policy's", func(t *testing.T) {
		got := params(t, map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: "b"}, policyOn("eth_getBlockByNumber", enabled))
		require.NotNil(t, got)
		require.Equal(t, []string{"b"}, got.Groups)
		require.True(t, got.FromCallerHeaders)
		require.NotNil(t, got.WithoutCallerHeaders)
		require.Equal(t, common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 2, MinGroups: 1}, *got.WithoutCallerHeaders, "no groups without the header")
	})

	t.Run("the caller's numbers and groups on the policy", func(t *testing.T) {
		headers := map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: "b"}
		for name, value := range numbers {
			headers[name] = value
		}
		got := params(t, headers, policyOn("eth_getBlockByNumber", enabled))
		require.NotNil(t, got)
		require.Equal(t, []string{"b"}, got.Groups)
		require.Equal(t, 3, got.MaxParticipants)
		require.True(t, got.FromCallerHeaders)
		require.Equal(t, common.CrossValidationParams{MaxParticipants: 2, AgreementThreshold: 2, MinGroups: 1}, *got.WithoutCallerHeaders)
	})

	t.Run("a forbid-caller-cv policy leaves nothing to mark", func(t *testing.T) {
		require.Nil(t, params(t, numbers, policyOn("eth_getBlockByNumber", CrossValidationPolicy{ForbidCallerCV: true})))
	})
}

// callerMadeRefusal reads the router's refusal of a request as the caller's to fix, in the listener's
// shape, and returns its sentence.
func callerMadeRefusal(t *testing.T, iface failedReplyInterface, read failedReplyClientRead) string {
	t.Helper()
	require.Equal(t, http.StatusBadRequest, read.status, read.body)
	switch {
	case iface.restShape:
		routerError, message := restRouterError(t, read)
		require.Equal(t, chainlib.RouterReplyRequestRefused.Name, routerError, read.body)
		return message
	case iface.graphQLShape:
		var reply struct {
			Errors []struct {
				Message    string            `json:"message"`
				Extensions map[string]string `json:"extensions"`
			} `json:"errors"`
		}
		require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
		require.Len(t, reply.Errors, 1, read.body)
		require.Equal(t, "REQUEST_REFUSED", reply.Errors[0].Extensions["code"], read.body)
		require.Equal(t, read.guid, reply.Errors[0].Extensions["guid"], read.body)
		return reply.Errors[0].Message
	case iface.jsonRpcShape:
		// JSON-RPC and Tendermint RPC answer it with the router's own error object (MAG-5247):
		// REQUEST_REFUSED in error.data beside the guid, under the caller's id.
		message := routerErrorMessage(t, iface, read.body)
		require.Contains(t, read.body, `"router_error":"`+chainlib.RouterReplyRequestRefused.Name+`"`, read.body)
		require.Contains(t, read.body, `"guid":"`+read.guid+`"`, read.body)
		return message
	default:
		return routerErrorMessage(t, iface, read.body)
	}
}

// Each way cross-validation cannot be staffed, through each HTTP listener, the real router and httptest
// upstreams: the caller's headers make it impossible (a 400 refusal, USER_INVALID_REQUEST), or the
// operator's policy does (the no-provider reply as before, PROTOCOL_INSUFFICIENT_PROVIDERS). Either
// way no provider is asked, and the failure-reason header and relay_end keep the reason.
func TestCrossValidationTheCallersHeadersMakeImpossible_EndToEnd(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	originalTimeout := common.DefaultTimeout
	common.DefaultTimeout = 2 * time.Second
	t.Cleanup(func() { common.DefaultTimeout = originalTimeout })
	utils.EnableDebugLogBuffer(100000)
	t.Cleanup(utils.DisableDebugLogBuffer)

	one, two, three, four := 1, 2, 3, 4
	numbers := func(maxParticipants, agreementThreshold string) map[string]string {
		return map[string]string{
			common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS:    maxParticipants,
			common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD: agreementThreshold,
		}
	}
	for _, tc := range []struct {
		name    string
		labels  []string // one upstream per label
		policy  *CrossValidationPolicy
		headers map[string]string
		reason  string
		callers bool
	}{
		{
			name: "case 1, the caller's max-participants", labels: []string{"", "", ""},
			headers: numbers("4", "1"),
			reason:  common.CrossValidationReasonInsufficientCapacity, callers: true,
		},
		{
			name: "case 1, the caller's max-participants above a policy the providers can staff", labels: []string{"", "", ""},
			policy:  &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &two}, AgreementThreshold: Bound{Floor: &one}},
			headers: numbers("4", "1"),
			reason:  common.CrossValidationReasonInsufficientCapacity, callers: true,
		},
		{
			name: "case 1, the policy's max-participants", labels: []string{"", "", ""},
			policy: &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &four}, AgreementThreshold: Bound{Floor: &one}},
			reason: common.CrossValidationReasonInsufficientCapacity,
		},
		{
			name: "case 1, the caller's max-participants above a policy the providers cannot staff either", labels: []string{"", "", ""},
			policy:  &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &four}, AgreementThreshold: Bound{Floor: &one}},
			headers: numbers("5", "1"),
			reason:  common.CrossValidationReasonInsufficientCapacity,
		},
		{
			name: "case 2, the caller's groups", labels: []string{"a", "b", "b"},
			policy:  &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &two}, AgreementThreshold: Bound{Floor: &one}, MinGroups: Bound{Floor: &two}},
			headers: map[string]string{common.CROSS_VALIDATION_HEADER_GROUPS: "b"},
			reason:  common.CrossValidationReasonInsufficientGroups, callers: true,
		},
		{
			name: "case 2, the policy's min-groups", labels: []string{"a", "b", "b"},
			policy: &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &three}, AgreementThreshold: Bound{Floor: &one}, MinGroups: Bound{Floor: &three}},
			reason: common.CrossValidationReasonInsufficientGroups,
		},
		{
			name: "case 3, the caller's agreement-threshold", labels: []string{"a", "a", "b", "b"},
			policy:  &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: &four}, AgreementThreshold: Bound{Floor: &two}, MinGroups: Bound{Floor: &two}, PerGroupQuorum: true},
			headers: numbers("4", "3"),
			reason:  common.CrossValidationReasonInsufficientCapacity, callers: true,
		},
		{
			// Validate does not check a per-group quorum against max-participants: primary, which
			// resolves only once the router counts its primaries.
			name: "case 3, the policy's own quorum", labels: []string{"a", "a", "b"},
			policy: &CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsPrimary}, AgreementThreshold: Bound{Floor: &two}, MinGroups: Bound{Floor: &two}, PerGroupQuorum: true},
			reason: common.CrossValidationReasonInsufficientCapacity,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for _, iface := range failedReplyInterfaces() {
				t.Run(iface.name, func(t *testing.T) {
					iface.headers = tc.headers
					iface.groupLabels = tc.labels
					if tc.policy != nil {
						iface.crossValidationPolicies = []CrossValidationPolicyEntry{{
							ChainID: iface.chainID, ApiInterface: iface.apiInterface, Method: callerMadePolicyMethod(t, iface), CrossValidationPolicy: *tc.policy,
						}}
					}
					registry := prometheus.NewRegistry()
					iface.metricsManager = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{Registry: registry})
					upstreams := make([]*methodRecordingUpstream, len(tc.labels))
					urls := make([]string, len(tc.labels))
					for i := range tc.labels {
						upstreams[i] = newMethodRecordingUpstream(t, `{}`)
						urls[i] = upstreams[i].url
					}
					read := startFailedReplyRouter(t, iface, urls...)()

					for _, upstream := range upstreams {
						require.Empty(t, upstream.received(), "no provider is asked")
					}
					require.Equal(t, tc.reason, read.header.Get(common.CROSS_VALIDATION_FAILURE_REASON_HEADER), "the failure reason is kept")
					relayEnd := relayEndOf(read.guid)
					require.NotNil(t, relayEnd, "the request's relay_end")
					require.Equal(t, "rejected_before_dispatch", relayEnd["outcome"])
					crossValidation, ok := relayEnd["cross_validation"].(map[string]any)
					require.True(t, ok, "relay_end's cross_validation: %v", relayEnd)
					require.Equal(t, tc.reason, crossValidation["reason"], "relay_end keeps the reason")

					if tc.callers {
						// A caller's error is never a failure in any metric (Part I R-0.3): the
						// cross-validation counters do not move, so an alert on insufficient-capacity
						// does not fire on it. relay_end counts it.
						for _, counter := range crossValidationCounters {
							require.Zero(t, crossValidationCount(t, registry, counter), counter)
						}
						require.Equal(t, chainlib.CrossValidationHeadersAskTooMuchMessage, callerMadeRefusal(t, iface, read))
						require.Equal(t, common.RouterErrorUserInvalidRequest.Name, relayEnd["error_code"], "relay_end names the caller's error")
						require.EqualValues(t, http.StatusBadRequest, relayEnd["status"], "relay_end records the status the client got")
						return
					}
					require.NotContains(t, read.body, chainlib.CrossValidationHeadersAskTooMuchMessage)
					require.Equal(t, common.RouterErrorInsufficientProviders.Name, relayEnd["error_code"], "relay_end as before")
					// The fleet's shortfall counts as it always did: one failed cross-validated request,
					// under its reason.
					require.Equal(t, 1.0, crossValidationCount(t, registry, "smartrouter_cross_validation_requests_total"))
					require.Equal(t, 1.0, crossValidationCount(t, registry, "smartrouter_cross_validation_failed_total"))
					require.Zero(t, crossValidationCount(t, registry, "smartrouter_cross_validation_success_total"))
					require.Equal(t, map[string]float64{tc.reason: 1}, crossValidationFailuresByReason(t, registry))
					if iface.restShape || iface.jsonRpcShape {
						// REST, JSON-RPC and Tendermint RPC answer it with the router's NO_PROVIDERS at 503
						// (MAG-5255, MAG-5247).
						require.Equal(t, http.StatusServiceUnavailable, read.status, read.body)
						if iface.restShape {
							routerError, _ := restRouterError(t, read)
							require.Equal(t, chainlib.RouterReplyNoProviders.Name, routerError)
						} else {
							routerErrorMessage(t, iface, read.body)
							require.Contains(t, read.body, `"router_error":"`+chainlib.RouterReplyNoProviders.Name+`"`, read.body)
						}
						require.EqualValues(t, read.status, relayEnd["status"], "relay_end records the status the client got")
						return
					}
					// GraphQL answers it with the server error as before, and with the guard's sentence
					// alone, as gRPC does: none of the fields the guard logs beside it.
					require.Equal(t, http.StatusInternalServerError, read.status, read.body)
					var reply struct {
						Error string `json:"error"`
					}
					require.NoError(t, json.Unmarshal([]byte(read.body), &reply), read.body)
					var envelope map[string]string
					require.NoError(t, json.Unmarshal([]byte(reply.Error), &envelope), reply.Error)
					require.Equal(t, map[string]string{"Error_GUID": read.guid, "Error": envelope["Error"]}, envelope, "the guid and the sentence alone")
					require.Contains(t, []string{
						"requested cross-validation maxParticipants exceeds available candidate endpoints",
						"cross-validation minGroups exceeds available distinct candidate provider groups",
						"per-group cross-validation requires maxParticipants >= minGroups * agreementThreshold",
					}, envelope["Error"], "the guard's sentence alone")
				})
			}
		})
	}
}

// crossValidationCounters are the cross-validation counters a request-time refusal can move.
var crossValidationCounters = []string{
	"smartrouter_cross_validation_requests_total",
	"smartrouter_cross_validation_failed_total",
	"smartrouter_cross_validation_success_total",
	"smartrouter_cross_validation_failures_total",
}

// crossValidationCount sums every series of the counter name in registry.
func crossValidationCount(t *testing.T, registry *prometheus.Registry, name string) float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	total := 0.0
	for _, family := range families {
		if family.GetName() != name {
			continue
		}
		for _, metric := range family.GetMetric() {
			total += metric.GetCounter().GetValue()
		}
	}
	return total
}

// crossValidationFailuresByReason reads smartrouter_cross_validation_failures_total in registry by
// its reason label.
func crossValidationFailuresByReason(t *testing.T, registry *prometheus.Registry) map[string]float64 {
	t.Helper()
	families, err := registry.Gather()
	require.NoError(t, err)
	byReason := map[string]float64{}
	for _, family := range families {
		if family.GetName() != "smartrouter_cross_validation_failures_total" {
			continue
		}
		for _, metric := range family.GetMetric() {
			for _, label := range metric.GetLabel() {
				if label.GetName() == "reason" {
					byReason[label.GetValue()] += metric.GetCounter().GetValue()
				}
			}
		}
	}
	return byReason
}

// callerMadePolicyMethod is the policy method name of iface's request.
func callerMadePolicyMethod(t *testing.T, iface failedReplyInterface) string {
	t.Helper()
	switch iface.name {
	case "jsonrpc":
		return "eth_blockNumber"
	case "rest":
		return "/cosmos/base/tendermint/v1beta1/blocks/{height}"
	case "tendermintrpc":
		return "status"
	case "graphql":
		return "chainIdentifier"
	}
	require.FailNow(t, "no policy method for the interface", iface.name)
	return ""
}
