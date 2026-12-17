package relaycore

import (
	"context"
	"encoding/json"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// containmentBlock builds an eth_getBlockByNumber(n, true) reply shaped like Sepolia block 12219336:
// 28 block fields and 33 transactions of 20 fields. extra names fields added to every transaction,
// the way some providers add blockTimestamp. edit, when set, changes the decoded reply before it is
// encoded.
func containmentBlock(t testing.TB, extra []string, edit func(reply map[string]interface{})) []byte {
	t.Helper()
	block := map[string]interface{}{"hash": "0x7fd7", "timestamp": "0x6b08b084"}
	for i := 0; i < 25; i++ {
		block[fmt.Sprintf("header%d", i)] = fmt.Sprintf("0x%x", i)
	}
	txs := make([]interface{}, 33)
	for i := range txs {
		tx := map[string]interface{}{
			"type": "0x2", "chainId": "0xaa36a7", "nonce": "0xb8a6", "gas": "0x5780",
			"maxFeePerGas": "0x165a0bc00", "maxPriorityFeePerGas": "0x77359400", "to": "0x00b9",
			"value": "0x0", "accessList": []interface{}{}, "input": "0x0101", "r": "0x32", "s": "0x15",
			"yParity": "0x1", "v": "0x1", "hash": fmt.Sprintf("0x9e50%x", i), "blockHash": "0x7fd7",
			"blockNumber": "0xba73c8", "transactionIndex": fmt.Sprintf("0x%x", i), "from": "0xf6d9",
			"gasPrice": "0x7735940f",
		}
		for _, field := range extra {
			tx[field] = "0x6b08b084"
		}
		txs[i] = tx
	}
	block["transactions"] = txs
	reply := map[string]interface{}{"jsonrpc": "2.0", "id": 1, "result": block}
	if edit != nil {
		edit(reply)
	}
	data, err := json.Marshal(reply)
	require.NoError(t, err)
	return data
}

func containmentObject(t testing.TB, value interface{}) map[string]interface{} {
	t.Helper()
	object, ok := value.(map[string]interface{})
	require.True(t, ok, "not an object: %T", value)
	return object
}

func containmentArray(t testing.TB, value interface{}) []interface{} {
	t.Helper()
	array, ok := value.([]interface{})
	require.True(t, ok, "not an array: %T", value)
	return array
}

// containmentResultOf is the block inside a reply; containmentTx is its i-th transaction.
func containmentResultOf(t testing.TB, reply map[string]interface{}) map[string]interface{} {
	return containmentObject(t, reply["result"])
}

func containmentTx(t testing.TB, reply map[string]interface{}, i int) map[string]interface{} {
	return containmentObject(t, containmentArray(t, containmentResultOf(t, reply)["transactions"])[i])
}

func containmentResult(provider, group string, data []byte) common.RelayResult {
	return common.RelayResult{
		Reply:        &pairingtypes.RelayReply{Data: data},
		ProviderInfo: common.ProviderInfo{ProviderAddress: provider, ProviderGroup: group},
	}
}

func extraFields(n int) []string {
	fields := make([]string, n)
	for i := range fields {
		fields[i] = fmt.Sprintf("vendor%d", i)
	}
	return fields
}

// TestResponsesCrossValidation_Containment is the decision matrix: which replies form a consensus when
// their hashes differ, and whose bytes are delivered. Every "no agreement" row is a guard: with that
// guard removed, the row delivers a reply.
func TestResponsesCrossValidation_Containment(t *testing.T) {
	withTimestamp := containmentBlock(t, []string{"blockTimestamp"}, nil)
	plain := containmentBlock(t, nil, nil)

	cases := []struct {
		name          string
		threshold     int
		results       []common.RelayResult
		wantProvider  string // "" = no agreement
		wantCount     int
		wantContained bool
	}{
		{
			name: "one provider adds a field to every transaction: the reply both sent in full wins", threshold: 2,
			results:      []common.RelayResult{containmentResult("fuller", "", withTimestamp), containmentResult("plain", "", plain)},
			wantProvider: "plain", wantCount: 2, wantContained: true,
		},
		{
			name: "identical replies agree by hash", threshold: 2,
			results:      []common.RelayResult{containmentResult("fuller", "", withTimestamp), containmentResult("fuller-2", "", withTimestamp)},
			wantProvider: "fuller", wantCount: 2,
		},
		{
			name: "a hash quorum outranks a contained reply", threshold: 2,
			results: []common.RelayResult{
				containmentResult("plain", "", plain), containmentResult("fuller", "", withTimestamp), containmentResult("fuller-2", "", withTimestamp),
			},
			wantProvider: "fuller", wantCount: 2,
		},
		{
			name: "a value both carry differs", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", withTimestamp),
				containmentResult("b", "", containmentBlock(t, nil, func(r map[string]interface{}) { containmentTx(t, r, 5)["value"] = "0x1" })),
			},
		},
		{
			name: "both send the added field, one with another value", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", withTimestamp),
				containmentResult("b", "", containmentBlock(t, []string{"blockTimestamp"}, func(r map[string]interface{}) { containmentTx(t, r, 0)["blockTimestamp"] = "0x1" })),
			},
		},
		{
			name: "one transaction is missing", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", withTimestamp),
				containmentResult("b", "", containmentBlock(t, nil, func(r map[string]interface{}) {
					block := containmentResultOf(t, r)
					block["transactions"] = containmentArray(t, block["transactions"])[:32]
				})),
			},
		},
		{
			name: "transactions as hashes against transactions as objects", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", withTimestamp),
				containmentResult("b", "", containmentBlock(t, nil, func(r map[string]interface{}) {
					txs := containmentArray(t, containmentResultOf(t, r)["transactions"])
					for i := range txs {
						txs[i] = containmentObject(t, txs[i])["hash"]
					}
				})),
			},
		},
		{
			name: "a null result against a block", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", plain), containmentResult("b", "", []byte(`{"jsonrpc":"2.0","id":1,"result":null}`)),
			},
		},
		{
			name: "an empty result is contained by the block and is below the floor", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", plain), containmentResult("b", "", []byte(`{"jsonrpc":"2.0","id":1,"result":{}}`)),
			},
		},
		{
			name: "a result holding only the block hash is below the floor", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", plain), containmentResult("b", "", []byte(`{"jsonrpc":"2.0","id":1,"result":{"hash":"0x7fd7"}}`)),
			},
		},
		{
			name: "an error body against a result", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", plain), containmentResult("b", "", []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"x"}}`)),
			},
		},
		{
			name: "each provider adds its own field: neither reply is contained", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", withTimestamp), containmentResult("b", "", containmentBlock(t, []string{"vendorField"}, nil)),
			},
		},
		{
			name: "six added fields per transaction stay above the floor", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", containmentBlock(t, extraFields(6), nil)), containmentResult("b", "", plain),
			},
			wantProvider: "b", wantCount: 2, wantContained: true,
		},
		{
			name: "seven added fields per transaction fall below the floor", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", containmentBlock(t, extraFields(7), nil)), containmentResult("b", "", plain),
			},
		},
		{
			name: "two providers contradict each other on a field the third does not send: the third is confirmed by all", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", containmentBlock(t, nil, func(r map[string]interface{}) { containmentResultOf(t, r)["x"] = "1" })),
				containmentResult("b", "", plain),
				containmentResult("c", "", containmentBlock(t, nil, func(r map[string]interface{}) { containmentResultOf(t, r)["x"] = "2" })),
			},
			wantProvider: "b", wantCount: 3, wantContained: true,
		},
		{
			name: "the fullest reply that reaches the threshold wins over a smaller one more providers contain", threshold: 2,
			results: []common.RelayResult{
				containmentResult("small", "", plain),
				containmentResult("mid", "", withTimestamp),
				containmentResult("full", "", containmentBlock(t, []string{"blockTimestamp", "vendorField"}, nil)),
			},
			wantProvider: "mid", wantCount: 2, wantContained: true,
		},
		{
			name: "two contained replies of one size that contradict each other name no winner", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a1", "", containmentBlock(t, nil, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x1" })),
				containmentResult("a2", "", containmentBlock(t, []string{"vendorA"}, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x1" })),
				containmentResult("b1", "", containmentBlock(t, nil, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x2" })),
				containmentResult("b2", "", containmentBlock(t, []string{"vendorB"}, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x2" })),
			},
		},
		{
			name: "two contained replies that tie on content and support, without contradicting each other, name no winner", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a1", "", containmentBlock(t, []string{"vendorA"}, nil)),
				containmentResult("a2", "", containmentBlock(t, []string{"vendorA", "vendorC"}, nil)),
				containmentResult("b1", "", containmentBlock(t, []string{"vendorB"}, nil)),
				containmentResult("b2", "", containmentBlock(t, []string{"vendorB", "vendorD"}, nil)),
			},
		},
		{
			name: "two contained replies of different sizes that contradict each other name no winner", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a1", "", containmentBlock(t, nil, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x1" })),
				containmentResult("a2", "", containmentBlock(t, []string{"vendorA"}, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x1" })),
				containmentResult("b1", "", containmentBlock(t, []string{"blockTimestamp"}, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x2" })),
				containmentResult("b2", "", containmentBlock(t, []string{"blockTimestamp", "vendorB"}, func(r map[string]interface{}) { containmentTx(t, r, 0)["value"] = "0x2" })),
			},
		},
		{
			name: "replies that are not JSON compare by hash alone", threshold: 2,
			results: []common.RelayResult{containmentResult("a", "", []byte("AB")), containmentResult("b", "", []byte("A"))},
		},
		{
			name: "a number written another way is another value, as in the hash", threshold: 2,
			results: []common.RelayResult{
				containmentResult("a", "", []byte(`{"result":{"height":1,"a":"x","b":"y","c":"z","d":"w"}}`)),
				containmentResult("b", "", []byte(`{"result":{"height":1.0,"a":"x","b":"y","c":"z","d":"w","e":"v"}}`)),
			},
		},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			// Both arrival orders: the outcome is a property of the replies, not of who answered first.
			for _, reversed := range []bool{false, true} {
				results := append([]common.RelayResult{}, tc.results...)
				if reversed {
					for i, j := 0, len(results)-1; i < j; i, j = i+1, j-1 {
						results[i], results[j] = results[j], results[i]
					}
				}
				rp := &RelayProcessor{
					crossValidationParams: &common.CrossValidationParams{AgreementThreshold: tc.threshold, MaxParticipants: 5, MinGroups: 1},
					selection:             CrossValidation,
				}
				result, reason, err := rp.responsesCrossValidation(results, tc.threshold)
				if tc.wantProvider == "" {
					require.Error(t, err, "reversed=%v", reversed)
					require.Nil(t, result)
					require.Equal(t, common.CrossValidationReasonNoAgreement, reason)
					continue
				}
				require.NoError(t, err, "reversed=%v", reversed)
				require.Equal(t, tc.wantCount, result.CrossValidation)
				require.Equal(t, tc.wantContained, result.CrossValidationContained)
				if tc.wantContained {
					require.Equal(t, tc.wantProvider, result.ProviderInfo.ProviderAddress)
				}
				// The delivered bytes are one provider's own, and every provider counted contains them.
				var delivered []byte
				for _, r := range tc.results {
					if r.ProviderInfo.ProviderAddress == result.ProviderInfo.ProviderAddress {
						delivered = r.Reply.Data
					}
				}
				require.Equal(t, delivered, result.Reply.Data, "the delivered reply is that provider's bytes, unchanged")
				deliveredValue, ok := decodeSingleJSONValue(delivered)
				require.True(t, ok)
				supporters := 0
				for _, r := range tc.results {
					value, ok := decodeSingleJSONValue(r.Reply.Data)
					require.True(t, ok)
					if compareReplies(value, deliveredValue).aContainsB() {
						supporters++
					}
				}
				require.GreaterOrEqual(t, supporters, tc.threshold, "at least threshold providers sent every delivered value")
			}
		})
	}
}

// TestResponsesCrossValidation_ContainmentGroups holds a contained consensus to the same group rules
// as a hash consensus: the providers that contain the reply are the votes.
func TestResponsesCrossValidation_ContainmentGroups(t *testing.T) {
	withTimestamp := containmentBlock(t, []string{"blockTimestamp"}, nil)
	plain := containmentBlock(t, nil, nil)

	cases := []struct {
		name       string
		params     common.CrossValidationParams
		results    []common.RelayResult
		wantOK     bool
		wantReason string
	}{
		{
			name:    "min-groups 2, supporters in two groups",
			params:  common.CrossValidationParams{AgreementThreshold: 2, MinGroups: 2},
			results: []common.RelayResult{containmentResult("a", "g1", withTimestamp), containmentResult("b", "g2", plain)},
			wantOK:  true,
		},
		{
			name:       "min-groups 2, supporters in one group",
			params:     common.CrossValidationParams{AgreementThreshold: 2, MinGroups: 2},
			results:    []common.RelayResult{containmentResult("a", "g1", withTimestamp), containmentResult("b", "g1", plain)},
			wantReason: common.CrossValidationReasonNoAgreement,
		},
		{
			name:   "per-group quorum, each of two groups contains the reply twice",
			params: common.CrossValidationParams{AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true},
			results: []common.RelayResult{
				containmentResult("a1", "g1", withTimestamp), containmentResult("a2", "g1", plain),
				containmentResult("b1", "g2", withTimestamp), containmentResult("b2", "g2", plain),
			},
			wantOK: true,
		},
		{
			name:   "per-group quorum, one group contains the reply once",
			params: common.CrossValidationParams{AgreementThreshold: 2, MinGroups: 2, PerGroupQuorum: true},
			results: []common.RelayResult{
				containmentResult("a1", "g1", containmentBlock(t, []string{"blockTimestamp", "vendorField"}, nil)), containmentResult("a2", "g1", plain),
				containmentResult("b1", "g2", plain),
			},
			wantReason: common.CrossValidationReasonGroupQuorumUnmet,
		},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			params := tc.params
			params.MaxParticipants = 5
			rp := &RelayProcessor{crossValidationParams: &params, selection: CrossValidation}
			result, reason, err := rp.responsesCrossValidation(tc.results, params.AgreementThreshold)
			if !tc.wantOK {
				require.Error(t, err)
				require.Equal(t, tc.wantReason, reason)
				return
			}
			require.NoError(t, err)
			require.True(t, result.CrossValidationContained)
			require.Equal(t, plain, result.Reply.Data)
		})
	}
}

// TestResponsesCrossValidation_ContainedOutranksEmptyFallback: real replies that form a contained
// consensus win over a quorum of empty replies, as a hash consensus does.
func TestResponsesCrossValidation_ContainedOutranksEmptyFallback(t *testing.T) {
	plain := containmentBlock(t, nil, nil)
	results := []common.RelayResult{
		containmentResult("n1", "", nil), containmentResult("n2", "", nil),
		containmentResult("a", "", containmentBlock(t, []string{"blockTimestamp"}, nil)), containmentResult("b", "", plain),
	}
	rp := &RelayProcessor{
		crossValidationParams: &common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 5, MinGroups: 1},
		selection:             CrossValidation,
	}
	result, _, err := rp.responsesCrossValidation(results, 2)
	require.NoError(t, err)
	require.True(t, result.CrossValidationContained)
	require.Equal(t, plain, result.Reply.Data)
}

// TestResponsesCrossValidation_ContainmentSizeBound: a reply over containmentMaxReplyBytes is compared
// by hash alone.
func TestResponsesCrossValidation_ContainmentSizeBound(t *testing.T) {
	pad := strings.Repeat("a", containmentMaxReplyBytes)
	big := func(extra string) []byte {
		return []byte(`{"result":{"a":"1","b":"2","c":"3","d":"4","pad":"` + pad + `"` + extra + `}}`)
	}
	small := func(extra string) []byte {
		return []byte(`{"result":{"a":"1","b":"2","c":"3","d":"4","pad":"p"` + extra + `}}`)
	}
	rp := func() *RelayProcessor {
		return &RelayProcessor{
			crossValidationParams: &common.CrossValidationParams{AgreementThreshold: 2, MaxParticipants: 5, MinGroups: 1},
			selection:             CrossValidation,
		}
	}
	_, reason, err := rp().responsesCrossValidation([]common.RelayResult{containmentResult("a", "", big(`,"e":"5"`)), containmentResult("b", "", big(""))}, 2)
	require.Error(t, err)
	require.Equal(t, common.CrossValidationReasonNoAgreement, reason)

	// The same shape under the bound agrees, so the failure above is the bound and nothing else.
	result, _, err := rp().responsesCrossValidation([]common.RelayResult{containmentResult("a", "", small(`,"e":"5"`)), containmentResult("b", "", small(""))}, 2)
	require.NoError(t, err)
	require.True(t, result.CrossValidationContained)
}

// TestCompareReplies pins the leaf comparison the decision and the agreement rule share.
func TestCompareReplies(t *testing.T) {
	decode := func(s string) interface{} {
		value, ok := decodeSingleJSONValue([]byte(s))
		require.True(t, ok, s)
		return value
	}
	t.Run("one side carries more", func(t *testing.T) {
		rel := compareReplies(decode(`{"a":1,"txs":[{"h":"x","ts":"t"},{"h":"y","ts":"t"}]}`), decode(`{"a":1,"txs":[{"h":"x"},{"h":"y"}]}`))
		require.False(t, rel.conflict)
		require.True(t, rel.aContainsB())
		require.Equal(t, 3, rel.shared)
		require.Equal(t, 2, rel.onlyA)
		require.Zero(t, rel.onlyB)
		require.Equal(t, []string{"txs[*].ts"}, rel.onlyAPaths, "array indices collapse, so one path names the field")
		require.InDelta(t, 0.6, rel.share(), 1e-9)
	})
	t.Run("a conflict names its path", func(t *testing.T) {
		rel := compareReplies(decode(`{"result":{"txs":[{"v":"1"}]}}`), decode(`{"result":{"txs":[{"v":"2"}]}}`))
		require.True(t, rel.conflict)
		require.Equal(t, "result.txs[*].v", rel.conflictPath)
		require.False(t, rel.agrees())
	})
	t.Run("an object against anything else is a conflict, either way round", func(t *testing.T) {
		require.True(t, compareReplies(decode(`{"result":{"hash":"x"}}`), decode(`{"result":"x"}`)).conflict)
		require.True(t, compareReplies(decode(`{"result":"x"}`), decode(`{"result":{"hash":"x"}}`)).conflict)
		require.True(t, compareReplies(decode(`{"result":{"hash":"x"}}`), decode(`{"result":null}`)).conflict)
		require.True(t, compareReplies(decode(`{"result":[{"hash":"x"}]}`), decode(`{"result":{"hash":"x"}}`)).conflict)
	})
	t.Run("null is a value", func(t *testing.T) {
		require.True(t, compareReplies(decode(`{"to":null}`), decode(`{"to":"0x1"}`)).conflict)
		rel := compareReplies(decode(`{"a":1,"to":null}`), decode(`{"a":1}`))
		require.False(t, rel.conflict)
		require.Equal(t, 1, rel.onlyA)
	})
	t.Run("empty containers are leaves", func(t *testing.T) {
		rel := compareReplies(decode(`{"logs":[],"m":{}}`), decode(`{"logs":[],"m":{}}`))
		require.Equal(t, 2, rel.shared)
		require.True(t, compareReplies(decode(`{"logs":[]}`), decode(`{"logs":["x"]}`)).conflict)
		require.True(t, compareReplies(decode(`{"logs":[]}`), decode(`{"logs":{}}`)).conflict)
	})
	t.Run("reported paths are bounded", func(t *testing.T) {
		a := `{"k":1`
		for i := 0; i < 20; i++ {
			a += fmt.Sprintf(`,"x%d":1`, i)
		}
		rel := compareReplies(decode(a+"}"), decode(`{"k":1}`))
		require.Len(t, rel.onlyAPaths, containmentMaxPaths)
		require.Equal(t, 20, rel.onlyA)
	})
	// The diagnostics a log line prints do not depend on Go's map order: the same replies name the
	// same conflict and keep the same paths on every comparison.
	t.Run("the paths named are the same on every run", func(t *testing.T) {
		conflicting, other, fuller := `{"result":{`, `{"result":{`, `{"result":{"k":1`
		for i := 0; i < 20; i++ {
			conflicting += fmt.Sprintf(`"f%02d":"a",`, i)
			other += fmt.Sprintf(`"f%02d":"b",`, i)
			fuller += fmt.Sprintf(`,"x%02d":1`, i)
		}
		conflicting, other, fuller = conflicting+`"k":1}}`, other+`"k":1}}`, fuller+"}}"
		for run := 0; run < 50; run++ {
			rel := compareReplies(decode(conflicting), decode(other))
			require.Equal(t, "result.f00", rel.conflictPath)
			rel = compareReplies(decode(fuller), decode(`{"result":{"k":1}}`))
			require.Equal(t, []string{"result.x00", "result.x01", "result.x02", "result.x03", "result.x04"}, rel.onlyAPaths)
			rel = compareReplies(decode(`{"result":{"k":1}}`), decode(fuller))
			require.Equal(t, []string{"result.x00", "result.x01", "result.x02", "result.x03", "result.x04"}, rel.onlyBPaths)
		}
	})

	t.Run("a field one reply alone carries is named only if it sorts before the conflict", func(t *testing.T) {
		// The README's account of the "cross-validation replies differ" line: the walk stops at
		// result.hash, so blockTimestamp, under result.transactions, is never reached.
		rel := compareReplies(
			decode(`{"result":{"a":1,"hash":"0x1","transactions":[{"blockTimestamp":"0x5"}]}}`),
			decode(`{"result":{"hash":"0x2","transactions":[{}]}}`))
		require.Equal(t, "result.hash", rel.conflictPath)
		require.Equal(t, []string{"result.a"}, rel.onlyAPaths)
		require.Empty(t, rel.onlyBPaths)
	})
}

// TestRelayProcessor_ContainedConsensusRealPath drives a real processor: the reply both providers
// sent in full is delivered, the fuller provider agrees with it, and a late reply is classified by
// the same rule.
func TestRelayProcessor_ContainedConsensusRealPath(t *testing.T) {
	ctx := context.Background()
	serverHandler := http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) { w.WriteHeader(http.StatusOK) })
	chainParser, _, _, closeServer, _, err := chainlibtest.CreateChainLibMocks(ctx, "ETH1", spectypes.APIInterfaceJsonRPC, serverHandler, nil, "../../", nil)
	if closeServer != nil {
		defer closeServer()
	}
	require.NoError(t, err)
	chainMsg, err := chainParser.ParseMsg("", []byte(`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0xba73c8",true],"id":1}`), http.MethodPost, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	protocolMessage := chainlib.NewProtocolMessage(chainMsg, nil, nil, "dapp", "127.0.0.1")

	withTimestamp := containmentBlock(t, []string{"blockTimestamp"}, nil)
	plain := containmentBlock(t, nil, nil)
	conflicting := containmentBlock(t, nil, func(r map[string]interface{}) { containmentTx(t, r, 3)["value"] = "0x1" })
	hollow := []byte(`{"jsonrpc":"2.0","id":1,"result":{"hash":"0x7fd7"}}`)

	response := func(provider string, data []byte) *RelayResponse {
		return &RelayResponse{RelayResult: common.RelayResult{
			Request:      &pairingtypes.RelayRequest{RelaySession: &pairingtypes.RelaySession{}, RelayData: &pairingtypes.RelayPrivateData{}},
			Reply:        &pairingtypes.RelayReply{Data: data, LatestBlock: 1},
			ProviderInfo: common.ProviderInfo{ProviderAddress: provider},
			StatusCode:   200,
		}}
	}
	newProcessor := func() *RelayProcessor {
		sm := newMockRelayStateMachineWithSelection(protocolMessage, routersession.NewUsedProviders(nil), CrossValidation) // threshold 2
		return NewRelayProcessor(ctx, sm.crossValidationParams, RelayProcessorMetrics, RelayProcessorMetrics, sm)
	}
	agreement := func(rp *RelayProcessor, consensusHash [32]byte) map[string]bool {
		successResults, _, _ := rp.GetResultsData()
		verdicts := map[string]bool{}
		for _, r := range successResults {
			verdicts[r.ProviderInfo.ProviderAddress] = rp.CrossValidationAgrees(consensusHash, r)
		}
		return verdicts
	}

	t.Run("two providers, one adds a field", func(t *testing.T) {
		rp := newProcessor()
		rp.handleResponse(response("fuller", withTimestamp))
		rp.handleResponse(response("plain", plain))
		require.False(t, rp.crossValidationQuorumReached(), "no hash reached the quorum, so the request waits for every reply before deciding")

		result, err := rp.ProcessingResult()
		require.NoError(t, err)
		require.Equal(t, plain, result.Reply.Data)
		require.Equal(t, "plain", result.ProviderInfo.ProviderAddress)
		require.Equal(t, 2, result.CrossValidation)
		require.True(t, result.CrossValidationContained)
		require.Equal(t, canonicalResponseHash(plain), result.ResponseHash)
		require.Equal(t, map[string]bool{"fuller": true, "plain": true}, agreement(rp, result.ResponseHash))

		// The recorded reply answers for its own hash only: asked about another consensus, a reply
		// that contains the recorded one does not agree.
		require.Equal(t, map[string]bool{"fuller": false, "plain": false}, agreement(rp, canonicalResponseHash(conflicting)))
	})

	t.Run("a hash consensus: a provider without the added field agrees, a conflicting or hollow one does not", func(t *testing.T) {
		rp := newProcessor()
		rp.handleResponse(response("fuller", withTimestamp))
		rp.handleResponse(response("fuller-2", withTimestamp))
		rp.handleResponse(response("plain", plain))
		rp.handleResponse(response("wrong", conflicting))
		rp.handleResponse(response("hollow", hollow))

		result, err := rp.ProcessingResult()
		require.NoError(t, err)
		require.Equal(t, withTimestamp, result.Reply.Data)
		require.Equal(t, 2, result.CrossValidation, "only the providers that sent every delivered value are votes")
		require.False(t, result.CrossValidationContained)
		require.Equal(t, map[string]bool{"fuller": true, "fuller-2": true, "plain": true, "wrong": false, "hollow": false},
			agreement(rp, result.ResponseHash))
	})

	t.Run("against a consensus this processor did not record, only the same hash agrees", func(t *testing.T) {
		rp := newProcessor()
		other := containmentResult("fuller", "", withTimestamp)
		other.ResponseHash = canonicalResponseHash(withTimestamp)
		require.False(t, rp.CrossValidationAgrees(canonicalResponseHash(plain), other))
		same := containmentResult("plain", "", plain)
		same.ResponseHash = canonicalResponseHash(plain)
		require.True(t, rp.CrossValidationAgrees(canonicalResponseHash(plain), same))
	})

	t.Run("late replies are classified by the same rule", func(t *testing.T) {
		for _, tc := range []struct {
			name string
			data []byte
			want string
		}{
			{"a fuller reply agrees", containmentBlock(t, []string{"blockTimestamp", "vendorField"}, nil), common.CrossValidationStragglerOutcomeAgreed},
			{"a reply without the added field agrees", plain, common.CrossValidationStragglerOutcomeAgreed},
			{"a conflicting reply disagrees", conflicting, common.CrossValidationStragglerOutcomeDisagreed},
			{"a hollow reply disagrees", hollow, common.CrossValidationStragglerOutcomeDisagreed},
		} {
			for _, viaChannel := range []bool{true, false} {
				t.Run(fmt.Sprintf("%s (late on the channel=%v)", tc.name, viaChannel), func(t *testing.T) {
					rp := newProcessor()
					rp.handleResponse(response("fuller", withTimestamp))
					rp.handleResponse(response("fuller-2", withTimestamp))
					result, err := rp.ProcessingResult()
					require.NoError(t, err)
					if viaChannel {
						rp.SetResponse(response("late", tc.data))
					} else {
						// Already stored by another reader: the watcher classifies it from the results.
						rp.handleResponse(response("late", tc.data))
					}
					var outcomes []CrossValidationStragglerResult
					rp.WatchCrossValidationStragglers(ctx, []string{"late"}, result.ResponseHash, time.Second, func(r CrossValidationStragglerResult) {
						outcomes = append(outcomes, r)
					})
					require.Len(t, outcomes, 1)
					require.Equal(t, tc.want, outcomes[0].Outcome)
					require.Equal(t, canonicalResponseHash(tc.data), outcomes[0].ResponseHash, "the outcome keeps the late reply's own hash")
				})
			}
		}
	})
}
