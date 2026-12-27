package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

// These tests cover the router-cross-validation-compare-field request header (MAG-6645): a caller names the
// one reply field a cross-validated request compares.

// TestCompareField_StateMachine covers where the header is read, where it is ignored and where it is refused.
func TestCompareField_StateMachine(t *testing.T) {
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusOK) })
	const specID, apiInterface, method = "ETH1", "jsonrpc", "eth_getBlockByNumber"
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, specID, spectypes.APIInterfaceJsonRPC, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)

	const read = `{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x10", false],"id":1}`
	const write = `{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x00"],"id":1}`
	machine := func(body string, headers map[string]string, resolver *CrossValidationPolicyResolver) (RelayStateMachine, error) {
		chainMessage, parseErr := chainParser.ParseMsg("", []byte(body), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
		require.NoError(t, parseErr)
		message := chainlib.NewProtocolMessage(chainMessage, headers, nil, "dapp", "1.2.3.4")
		return NewSmartRouterRelayStateMachineWithPolicy(ctx, routersession.NewUsedProviders(nil), &SmartRouterRelaySenderMock{retValue: nil}, message, nil, false, resolver, specID, apiInterface)
	}
	policy := func(policyMethod string, p CrossValidationPolicy) *CrossValidationPolicyResolver {
		resolver, resolverErr := NewCrossValidationPolicyResolver(CrossValidationConfig{
			Policies: []CrossValidationPolicyEntry{{ChainID: specID, ApiInterface: apiInterface, Method: policyMethod, CrossValidationPolicy: p}},
		})
		require.NoError(t, resolverErr)
		return resolver
	}
	alone := func(field string) map[string]string {
		return map[string]string{common.CROSS_VALIDATION_HEADER_COMPARE_FIELD: field}
	}
	numbers := func(field string) map[string]string {
		headers := alone(field)
		headers[common.CROSS_VALIDATION_HEADER_MAX_PARTICIPANTS] = "2"
		headers[common.CROSS_VALIDATION_HEADER_AGREEMENT_THRESHOLD] = "2"
		return headers
	}

	t.Run("with the two numbers, the named field is compared", func(t *testing.T) {
		for name, resolver := range map[string]*CrossValidationPolicyResolver{
			"no policy":                     nil,
			"a policy on another method":    policy("eth_getBalance", CrossValidationPolicy{Enabled: true}),
			"a policy that is not mandated": policy(method, CrossValidationPolicy{}),
		} {
			sm, smErr := machine(read, numbers(" result.hash "), resolver)
			require.NoError(t, smErr, name)
			require.Equal(t, relaycore.CrossValidation, sm.GetSelection(), name)
			require.Equal(t, "result.hash", sm.GetCrossValidationParams().CompareField, name)
		}
	})

	t.Run("beside named groups both apply", func(t *testing.T) {
		headers := numbers("result.hash")
		headers[common.CROSS_VALIDATION_HEADER_GROUPS] = "external"
		for _, resolver := range []*CrossValidationPolicyResolver{nil, policy("eth_getBalance", CrossValidationPolicy{Enabled: true})} {
			sm, smErr := machine(read, headers, resolver)
			require.NoError(t, smErr)
			require.Equal(t, "result.hash", sm.GetCrossValidationParams().CompareField)
			require.Equal(t, []string{"external"}, sm.GetCrossValidationParams().Groups)
		}
	})

	t.Run("an operator's mandated policy wins: the header is ignored and the whole reply compared", func(t *testing.T) {
		enabled := policy(method, CrossValidationPolicy{Enabled: true})
		withGroups := numbers("jsonrpc")
		withGroups[common.CROSS_VALIDATION_HEADER_GROUPS] = "external"
		for _, headers := range []map[string]string{numbers("jsonrpc"), alone("jsonrpc"), numbers(""), withGroups} {
			sm, smErr := machine(read, headers, enabled)
			require.NoError(t, smErr)
			require.Equal(t, relaycore.CrossValidation, sm.GetSelection())
			require.Empty(t, sm.GetCrossValidationParams().CompareField)
		}
	})

	t.Run("it is ignored with the other cross-validation headers", func(t *testing.T) {
		for _, headers := range []map[string]string{numbers("result.hash"), alone("result.hash"), numbers("")} {
			sm, smErr := machine(write, headers, nil)
			require.NoError(t, smErr)
			require.Equal(t, relaycore.Stateful, sm.GetSelection())
			sm, smErr = machine(read, headers, policy(method, CrossValidationPolicy{ForbidCallerCV: true}))
			require.NoError(t, smErr)
			require.Equal(t, relaycore.Stateless, sm.GetSelection())
		}
	})

	t.Run("on a request that is not cross-validated it is refused", func(t *testing.T) {
		_, smErr := machine(read, alone("result.hash"), nil)
		require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationCompareField)
		requireRouterSentence(t, smErr, "cross-validation compare-field header requires a cross-validated request: send max-participants and agreement-threshold with it")
	})

	t.Run("a value that is not a path is refused, whether or not another method has a policy", func(t *testing.T) {
		for _, bad := range []string{"", " ", ".", "result.", ".hash", "result..hash", "result hash", "result\thash", "résult", strings.Repeat("a", 129)} {
			for _, resolver := range []*CrossValidationPolicyResolver{nil, policy("eth_getBalance", CrossValidationPolicy{Enabled: true})} {
				_, smErr := machine(read, numbers(bad), resolver)
				require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationCompareField, "value %q", bad)
				require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationHeaders, "value %q", bad)
				require.NotErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationGroups, "value %q", bad)
			}
		}
	})

	t.Run("on JSON-RPC a path outside result is refused: it would compare what every reply holds", func(t *testing.T) {
		for _, bad := range []string{"jsonrpc", "id", "hash", "results.hash"} {
			_, smErr := machine(read, numbers(bad), nil)
			require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationCompareField, bad)
			requireRouterSentence(t, smErr, "invalid cross-validation compare-field: on JSON-RPC and Tendermint RPC the path starts with result, such as result.hash")
		}
		sm, smErr := machine(read, numbers("result"), nil)
		require.NoError(t, smErr)
		require.Equal(t, "result", sm.GetCrossValidationParams().CompareField)
	})

	t.Run("a batch is refused", func(t *testing.T) {
		_, smErr := machine("["+read+","+read+"]", numbers("result.hash"), nil)
		require.ErrorIs(t, smErr, chainlib.ErrInvalidCrossValidationCompareField)
		requireRouterSentence(t, smErr, "invalid cross-validation compare-field: a batch has no single reply field to compare")
	})
}

// grpcMessage is a protocol message of a gRPC collection.
type grpcMessage struct{ chainlib.ProtocolMessage }

func (grpcMessage) IsBatch() bool { return false }
func (grpcMessage) GetDirectiveHeaders() map[string]string {
	return map[string]string{common.CROSS_VALIDATION_HEADER_COMPARE_FIELD: "block_id.hash"}
}

func (grpcMessage) GetApiCollection() *spectypes.ApiCollection {
	return &spectypes.ApiCollection{CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceGrpc}}
}

func TestCompareField_GRPCIsRefused(t *testing.T) {
	_, present, err := chainlib.CrossValidationCompareField(grpcMessage{})
	require.True(t, present)
	require.ErrorIs(t, err, chainlib.ErrInvalidCrossValidationCompareField)
}

// TestCompareField_EndToEnd sends requests through a real router over real upstreams.
func TestCompareField_EndToEnd(t *testing.T) {
	const (
		// Two honest nodes: the same block, and one field that differs.
		blockA = `{"jsonrpc":"2.0","id":1,"result":{"hash":"0x150c","number":"0x10","size":"0xf6d7"}}`
		blockB = `{"jsonrpc":"2.0","id":1,"result":{"hash":"0x150c","number":"0x10","size":"0xf6d6"}}`
		forked = `{"jsonrpc":"2.0","id":1,"result":{"hash":"0xbad0","number":"0x10","size":"0xf6d7"}}`
		noHash = `{"jsonrpc":"2.0","id":1,"result":{"number":"0x10","size":"0xf6d7"}}`
	)
	header := func(result *common.RelayResult, name string) (string, bool) {
		for _, md := range result.GetReply().GetMetadata() {
			if md.Name == name {
				return md.Value, true
			}
		}
		return "", false
	}
	send := func(t *testing.T, guid uint64, outB, field string, resolver *CrossValidationPolicyResolver) (*common.RelayResult, map[string]any, error) {
		t.Helper()
		read := captureRelayEnds(t)
		server, _ := newGroupsServer(t, map[string]http.HandlerFunc{
			"out-1": relayEndReply(http.StatusOK, blockA, 0), "out-2": relayEndReply(http.StatusOK, outB, 0),
		})
		server.crossValidationResolver = resolver
		headers := groupsRequest(2, 2, "external")
		if field != "" {
			headers = append(headers, pairingtypes.Metadata{Name: common.CROSS_VALIDATION_HEADER_COMPARE_FIELD, Value: field})
		}
		result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, headers...)
		_, round := relayEndRound(t, onlyRelayEnd(t, read(), guid))
		return result, round, err
	}

	t.Run("the whole reply does not agree, and names no compared field", func(t *testing.T) {
		result, round, err := send(t, 6_645_001, blockB, "", nil)
		require.Error(t, err)
		require.Equal(t, common.CrossValidationReasonNoAgreement, round["reason"])
		require.NotContains(t, round, "compare_field")
		_, named := header(result, common.CROSS_VALIDATION_COMPARED_FIELD_HEADER)
		require.False(t, named)
	})

	t.Run("the named field agrees, and the reply is one node's own, unchanged", func(t *testing.T) {
		getRecords := observeCrossValidationRecords(t)
		result, round, err := send(t, 6_645_002, blockB, "result.hash", nil)
		require.NoError(t, err)
		require.Contains(t, []string{blockA, blockB}, string(result.Reply.Data))
		field, _ := header(result, common.CROSS_VALIDATION_COMPARED_FIELD_HEADER)
		require.Equal(t, "result.hash", field)
		agreeing, _ := header(result, common.CROSS_VALIDATION_AGREEING_PROVIDERS_HEADER)
		require.Equal(t, "out-1,out-2", agreeing)
		require.Equal(t, "result.hash", round["compare_field"])
		require.Equal(t, float64(2), round["most_agreeing"])
		records := getRecords()
		require.Len(t, records, 1)
		require.Equal(t, "result.hash", records[0].CompareField)
	})

	for name, reply := range map[string]string{"another hash": forked, "no hash": noHash} {
		t.Run(name+" does not agree", func(t *testing.T) {
			result, round, err := send(t, 6_645_003, reply, "result.hash", nil)
			require.Error(t, err)
			require.Equal(t, common.CrossValidationReasonNoAgreement, round["reason"])
			field, _ := header(result, common.CROSS_VALIDATION_COMPARED_FIELD_HEADER)
			require.Equal(t, "result.hash", field)
		})
	}

	t.Run("under an operator's policy a caller cannot make a forked reply pass", func(t *testing.T) {
		resolver, err := NewCrossValidationPolicyResolver(CrossValidationConfig{Policies: []CrossValidationPolicyEntry{{
			ChainID: "ETH1", ApiInterface: "jsonrpc", Method: "eth_getBalance",
			CrossValidationPolicy: CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: new(2)}},
		}}})
		require.NoError(t, err)
		result, round, err := send(t, 6_645_004, forked, "jsonrpc", resolver)
		require.Error(t, err)
		require.Equal(t, common.CrossValidationReasonNoAgreement, round["reason"])
		_, named := header(result, common.CROSS_VALIDATION_COMPARED_FIELD_HEADER)
		require.False(t, named)
	})
}

// TestCompareField_ThirdProviderEndToEnd sends a request to three real upstreams, two of which agree on the
// field, and reads how the third is reported: as an answer beside the others, and as one that lands after
// the reply. Only a reply that holds another value is a mismatch.
func TestCompareField_ThirdProviderEndToEnd(t *testing.T) {
	const block = `{"jsonrpc":"2.0","id":1,"result":{"hash":"0x150c","size":"0xf6d7"}}`
	guid := uint64(6_645_100)
	for name, tc := range map[string]struct {
		third    string
		outcome  string
		mismatch float64
	}{
		"the same field in a different reply": {`{"jsonrpc":"2.0","id":1,"result":{"hash":"0x150c","size":"0xf6d6"}}`, common.CrossValidationStragglerOutcomeAgreed, 0},
		"no field":                            {`{"jsonrpc":"2.0","id":1,"result":{"size":"0xf6d7"}}`, common.CrossValidationStragglerOutcomeDisagreed, 0},
		"another value":                       {`{"jsonrpc":"2.0","id":1,"result":{"hash":"0xbad0","size":"0xf6d7"}}`, common.CrossValidationStragglerOutcomeDisagreed, 1},
	} {
		for _, late := range []bool{false, true} {
			guid++
			t.Run(name+map[bool]string{false: ", beside the others", true: ", late"}[late], func(t *testing.T) {
				getRecords := observeCrossValidationRecords(t)
				// The third answers last when it is late. Otherwise the agreeing two wait for it.
				quorumDelay, thirdDelay := 300*time.Millisecond, time.Duration(0)
				if late {
					quorumDelay, thirdDelay = 0, 300*time.Millisecond
				}
				server, _ := newGroupsServer(t, map[string]http.HandlerFunc{
					"own-1": relayEndReply(http.StatusOK, block, quorumDelay), "own-2": relayEndReply(http.StatusOK, block, quorumDelay),
					"out-1": relayEndReply(http.StatusOK, tc.third, thirdDelay), "out-2": relayEndReply(http.StatusOK, block, quorumDelay),
					"plain": relayEndReply(http.StatusOK, block, quorumDelay),
				})
				server.smartRouterEndpointMetrics = metrics.NewSmartRouterMetricsManager(metrics.SmartRouterMetricsManagerOptions{})
				mismatches := func() float64 {
					return gatherCounter(t, "smartrouter_cross_validation_mismatch_total", map[string]string{"method": "eth_getBalance"})
				}
				stragglers := func() float64 {
					return gatherCounter(t, "smartrouter_cross_validation_straggler_total", map[string]string{"method": "eth_getBalance", "outcome": tc.outcome})
				}
				mismatchesBefore, stragglersBefore := mismatches(), stragglers()

				// All five primaries are asked, so out-1 always is. Late, any four agree; beside the
				// others, four are needed, so the reply waits for the slow ones and out-1 is in.
				headers := append(groupsRequest(5, 4, ""), pairingtypes.Metadata{Name: common.CROSS_VALIDATION_HEADER_COMPARE_FIELD, Value: "result.hash"})
				result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, headers...)
				require.NoError(t, err)
				pending, _ := replyHeader(result.Reply.Metadata, common.CROSS_VALIDATION_PENDING_PROVIDERS_HEADER)
				if late {
					require.Equal(t, "out-1", pending)
				} else {
					require.NotContains(t, pending, "out-1")
				}

				// The record is written once every provider is accounted for.
				require.Eventually(t, func() bool { return len(getRecords()) == 1 }, 5*time.Second, 10*time.Millisecond)
				var outcome string
				for _, endpoint := range getRecords()[0].Endpoints {
					if endpoint.ProviderAddress == "out-1" {
						outcome = endpoint.Outcome
					}
				}
				require.Equal(t, tc.outcome, outcome)
				require.Equal(t, mismatchesBefore+tc.mismatch, mismatches())
				if late {
					require.Equal(t, stragglersBefore+1, stragglers())
				}
			})
		}
	}
}

// TestCompareField_NoReplyHasTheField: the caller, the record and relay_end all say that the field was
// missing and that nothing agreed.
func TestCompareField_NoReplyHasTheField(t *testing.T) {
	const guid = 6_645_200
	read, getRecords := captureRelayEnds(t), observeCrossValidationRecords(t)
	reply := relayEndReply(http.StatusOK, `{"jsonrpc":"2.0","id":1,"result":{"hash":"0x150c"}}`, 0)
	server, _ := newGroupsServer(t, map[string]http.HandlerFunc{"out-1": reply, "out-2": reply})
	headers := append(groupsRequest(2, 2, "external"), pairingtypes.Metadata{Name: common.CROSS_VALIDATION_HEADER_COMPARE_FIELD, Value: "result.hsah"})
	result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", relayEndRead, headers...)
	require.Error(t, err)

	reason, _ := replyHeader(result.Reply.Metadata, common.CROSS_VALIDATION_FAILURE_REASON_HEADER)
	require.Equal(t, common.CrossValidationReasonCompareFieldMissing, reason)
	size, _ := replyHeader(result.Reply.Metadata, common.CROSS_VALIDATION_PLURALITY_SIZE_HEADER)
	require.Equal(t, "0", size)

	line := onlyRelayEnd(t, read(), guid)
	require.Equal(t, common.RouterErrorHashConsensusError.Name, relayEndField(t, line, "error_code"))
	_, round := relayEndRound(t, line)
	require.Equal(t, common.CrossValidationReasonCompareFieldMissing, round["reason"])
	require.Equal(t, float64(0), round["most_agreeing"])

	records := getRecords()
	require.Len(t, records, 1)
	require.Equal(t, common.CrossValidationReasonCompareFieldMissing, records[0].FailureReason)
	require.Zero(t, records[0].PluralitySize)
	require.Empty(t, records[0].PluralityProviders)
}

// TestCompareField_TheWinnerIsNotCached: the first node to answer holds the right hash in a block no other
// node has. A request that compares the hash alone is served that block, and the next caller, who sends no
// header, must not be: that request goes to a node. Compared whole, the block four nodes sent wins, and
// the next caller is served it from the cache.
func TestCompareField_TheWinnerIsNotCached(t *testing.T) {
	const (
		block = `{"jsonrpc":"2.0","id":1,"result":{"number":"0x64","hash":"0x150c","transactions":["0xaa","0xbb"]}}`
		odd   = `{"jsonrpc":"2.0","id":1,"result":{"number":"0x64","hash":"0x150c","transactions":["0xcc"]}}`
	)
	body := ethRequest("eth_getBlockByNumber", `["0x64",false]`)
	for i, tc := range []struct {
		name, field, served string
		write               map[string]any
		entries             int
	}{
		{"one field", "result.hash", odd, map[string]any{"write": "skipped", "write_skip": common.CacheWriteSkipCompareField}, 0},
		{"the whole reply", "", block, map[string]any{"write": "finalized"}, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			rand.InitRandomSeed()
			cache, valkey := valkeyCacheForTest(t)
			taken := &atomic.Int32{}
			node := func(reply string, delay time.Duration) http.HandlerFunc {
				return ethNode(map[string]string{"eth_getBlockByNumber": reply}, delay, taken)
			}
			nodes := []relayEndNode{{"odd", node(odd, 0)}}
			for _, name := range []string{"b", "c", "d", "e"} {
				nodes = append(nodes, relayEndNode{name, node(block, 200*time.Millisecond)})
			}
			server, _ := newCacheDecisionRouter(t, cache, nodes, nil)
			events := captureRelayEnds(t)

			headers := relayEndCrossValidate(5, 4)
			if tc.field != "" {
				headers = append(headers, pairingtypes.Metadata{Name: common.CROSS_VALIDATION_HEADER_COMPARE_FIELD, Value: tc.field})
			}
			guid := uint64(6_645_300 + 10*i)
			result, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body, headers...)
			require.NoError(t, err)
			require.JSONEq(t, tc.served, string(result.Reply.Data))
			decision := cacheObjectOf(t, events(), guid)
			for key, want := range tc.write {
				require.Equal(t, want, decision[key], key)
			}
			// A write lands after the reply, so its absence is watched for a while.
			if tc.entries == 0 {
				require.Never(t, func() bool { return storedEntries(valkey) > 0 }, 300*time.Millisecond, 20*time.Millisecond)
			} else {
				require.Eventually(t, func() bool { return storedEntries(valkey) == tc.entries }, 3*time.Second, 10*time.Millisecond)
			}
			require.Eventually(t, func() bool { return taken.Load() == 5 }, 3*time.Second, 10*time.Millisecond)

			result, err = sendRelayEnd(t, server, guid+1, relayEndShortWait, "", body)
			require.NoError(t, err)
			var event map[string]any
			require.NoError(t, json.Unmarshal([]byte(onlyRelayEnd(t, events(), guid+1)), &event))
			if tc.entries == 0 {
				require.NotEqual(t, relayEndCachedUpstream, event["served_by"])
				require.Greater(t, taken.Load(), int32(5), "a node was asked")
			} else {
				require.Equal(t, relayEndCachedUpstream, event["served_by"])
				require.Equal(t, int32(5), taken.Load(), "no node was asked")
				require.JSONEq(t, block, string(result.Reply.Data))
			}
		})
	}
}
