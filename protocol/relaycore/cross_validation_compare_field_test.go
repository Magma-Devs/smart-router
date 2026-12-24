package relaycore

import (
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestComparedHash pins what one compared field is (MAG-6645): the value at the path, whatever the rest of
// the reply holds, and nothing (the zero hash, which is no vote) where the reply does not carry it.
func TestComparedHash(t *testing.T) {
	var none [32]byte
	of := func(reply, field string) [32]byte { return comparedHash([]byte(reply), field) }

	same := of(`{"jsonrpc":"2.0","id":1,"result":{"hash":"0xaa","size":"0xf6d7"}}`, "result.hash")
	require.NotEqual(t, none, same)
	require.Equal(t, same, of(`{"id":1,"result":{"size":"0xf6d6","hash":"0xaa"},"jsonrpc":"2.0"}`, "result.hash"))
	require.NotEqual(t, same, of(`{"jsonrpc":"2.0","id":1,"result":{"hash":"0xbb","size":"0xf6d7"}}`, "result.hash"))

	// A plain result, a REST reply, and a field that is an object, whose key order does not matter.
	require.NotEqual(t, none, of(`{"result":"000abc"}`, "result"))
	require.NotEqual(t, none, of(`{"block_id":{"hash":"q80="}}`, "block_id.hash"))
	require.Equal(t, of(`{"result":{"a":1,"b":2}}`, "result"), of(`{"result":{"b":2,"a":1}}`, "result"))
	// Large numbers are compared by their literal.
	require.NotEqual(t, of(`{"result":9007199254740993}`, "result"), of(`{"result":9007199254740992}`, "result"))

	for name, reply := range map[string]string{
		"the field is missing":        `{"result":{"size":"0x1"}}`,
		"the field is null":           `{"result":{"hash":null}}`,
		"the result is null":          `{"result":null}`,
		"the parent is not an object": `{"result":"0xaa"}`,
		"the parent is an array":      `{"result":[{"hash":"0xaa"}]}`,
		"the reply is not JSON":       `<html>`,
		"the reply is empty":          ``,
	} {
		require.Equal(t, none, of(reply, "result.hash"), name)
	}

	// Without a field the rule is the whole reply's, as before.
	whole := []byte(`{"result":{"hash":"0xaa"}}`)
	require.Equal(t, responseContentHash(whole), comparedHash(whole, ""))
}

// TestCompareField_NoVoteWithoutTheField: replies without the field never form an agreement, not with each
// other, not through the empty-reply fallback, and not at a threshold of one.
func TestCompareField_NoVoteWithoutTheField(t *testing.T) {
	result := func(provider, reply string) common.RelayResult {
		return containmentResult(provider, "", []byte(reply))
	}
	decide := func(threshold int, results ...common.RelayResult) (*common.RelayResult, string) {
		rp := &RelayProcessor{selection: CrossValidation, crossValidationParams: &common.CrossValidationParams{
			AgreementThreshold: threshold, MaxParticipants: 3, MinGroups: 1, CompareField: "result.hash",
		}}
		got, reason, err := rp.responsesCrossValidation(results, threshold)
		require.Equal(t, got == nil, err != nil)
		return got, reason
	}
	const without = `{"result":{"size":"0x1"}}`

	// No reply has the field: nothing was compared, and the reason says so.
	for name, results := range map[string][]common.RelayResult{
		"the same reply twice": {result("a", without), result("b", without)},
		"two null results":     {result("a", `{"result":null}`), result("b", `{"result":null}`)},
		"two empty replies":    {result("a", ``), result("b", ``)},
	} {
		got, reason := decide(2, results...)
		require.Nil(t, got, name)
		require.Equal(t, common.CrossValidationReasonCompareFieldMissing, reason, name)
	}
	got, reason := decide(2, result("a", `{"result":{"hash":"0xaa"}}`), result("b", without))
	require.Nil(t, got)
	require.Equal(t, common.CrossValidationReasonNoAgreement, reason, "one of two has it")
	perGroup := &RelayProcessor{selection: CrossValidation, crossValidationParams: &common.CrossValidationParams{
		AgreementThreshold: 1, MaxParticipants: 2, MinGroups: 2, PerGroupQuorum: true, CompareField: "result.hash",
	}}
	_, reason, err := perGroup.responsesCrossValidation([]common.RelayResult{result("a", without), result("b", without)}, 1)
	require.Error(t, err)
	require.Equal(t, common.CrossValidationReasonCompareFieldMissing, reason, "per-group mode")

	got, _ = decide(1, result("a", without))
	require.Nil(t, got, "a threshold of one still needs the field")

	// The two that carry it agree beside the one that does not, and it is not among the agreeing.
	a, b, c := result("a", `{"result":{"hash":"0xaa","size":"0x1"}}`), result("b", `{"result":{"hash":"0xaa","size":"0x2"}}`), result("c", without)
	got, _ = decide(2, c, a, b)
	require.NotNil(t, got)
	require.Equal(t, 2, got.CrossValidation)
	for _, received := range []*common.RelayResult{&a, &b, &c} { // as handleResponse stores them
		received.ResponseHash, received.ResponseHashComputed = comparedHash(received.Reply.Data, "result.hash"), true
	}
	size, providers := CrossValidationPlurality([]common.RelayResult{c, a, b})
	require.Equal(t, 2, size)
	require.Equal(t, []string{"a", "b"}, providers)
	size, providers = CrossValidationPlurality([]common.RelayResult{c, c})
	require.Zero(t, size)
	require.Empty(t, providers)
}

// TestCompareField_WithoutTheFieldIsNotCountedWhileWaiting: a reply without the field marks its provider as
// answered and adds nothing to the tally the early exit reads.
func TestCompareField_WithoutTheFieldIsNotCountedWhileWaiting(t *testing.T) {
	rp := &RelayProcessor{selection: CrossValidation, quorumMap: map[[32]byte]*quorumStat{}, crossValidationParams: &common.CrossValidationParams{
		AgreementThreshold: 1, MaxParticipants: 2, MinGroups: 1, CompareField: "result.hash",
	}}
	record := func(provider, reply string) {
		result := containmentResult(provider, "", []byte(reply))
		result.ResponseHash = comparedHash(result.Reply.Data, rp.compareField())
		rp.recordCrossValidationResponse(&RelayResponse{RelayResult: result}, true)
	}
	record("a", `{"result":null}`)
	require.Contains(t, rp.crossValidationAnswered, "a")
	require.Empty(t, rp.quorumMap)
	require.False(t, rp.crossValidationQuorumReached())
	record("b", `{"result":{"hash":"0xaa"}}`)
	require.True(t, rp.crossValidationQuorumReached())
}

// TestComparedHashOf: a zero hash marked as computed is the answer, so the reply is not decoded again.
func TestComparedHashOf(t *testing.T) {
	stored := containmentResult("a", "", []byte(`{"result":{"hash":"0xaa"}}`))
	stored.ResponseHash = [32]byte{}
	require.Equal(t, comparedHash(stored.Reply.Data, "result.hash"), comparedHashOf(stored, "result.hash"))
	stored.ResponseHashComputed = true
	require.Zero(t, comparedHashOf(stored, "result.hash"))
}

// TestCompareField_LateReply: a reply that arrives after the decision is held to the same field.
func TestCompareField_LateReply(t *testing.T) {
	rp := &RelayProcessor{selection: CrossValidation, crossValidationParams: &common.CrossValidationParams{
		AgreementThreshold: 2, MaxParticipants: 3, MinGroups: 1, CompareField: "result.hash",
	}}
	consensus := comparedHash([]byte(`{"result":{"hash":"0xaa","size":"0x1"}}`), "result.hash")
	for reply, want := range map[string]string{
		`{"result":{"hash":"0xaa","size":"0x2"}}`: common.CrossValidationStragglerOutcomeAgreed,
		`{"result":{"hash":"0xbb","size":"0x1"}}`: common.CrossValidationStragglerOutcomeDisagreed,
		`{"result":{"size":"0x1"}}`:               common.CrossValidationStragglerOutcomeDisagreed,
	} {
		late := containmentResult("late", "", []byte(reply))
		outcome, hash := classifyStragglerResponse(&RelayResponse{RelayResult: late}, consensus, nil, rp.compareField())
		require.Equal(t, want, outcome, reply)
		late.ResponseHash = hash
		require.Equal(t, want == common.CrossValidationStragglerOutcomeAgreed, rp.CrossValidationAgrees(consensus, late), reply)
	}
	// No field on either side is not an agreement.
	require.False(t, rp.CrossValidationAgrees([32]byte{}, common.RelayResult{}))
}
