package common

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The evidence is the router's (PRD §4.4; MAG-5848): each reply is what its kind says by the router's
// own rows, and the slot-already-used replies cover the signature table row by row. A reply that stops
// reading as its kind (a row changed, a signature dropped) fails here, not in a lava-specs PR.
func TestWriteSafetyEvidenceIsWhatTheRoutersRowsSay(t *testing.T) {
	evidence := WriteSafetyEvidence()
	kinds := map[string]int{}
	for _, entry := range evidence {
		kinds[entry.Kind]++
		record := entry.Record
		require.NotEmpty(t, record.Interface, entry.Name)
		switch entry.Kind {
		case WriteEvidenceStatusRefusal:
			require.Equal(t, []string{spectypes.ErrorWriteRefusedIt}, entry.Allowed, entry.Name)
			if record.Interface == spectypes.APIInterfaceGrpc {
				require.Contains(t, []int{7, 8, 16}, record.GRPCCode, entry.Name)
			} else {
				require.Contains(t, StatusDecidedHTTPStatuses, record.Status, entry.Name)
			}
		case WriteEvidenceAlreadyKnown:
			scope := ChainScope{Family: entry.Family, ServesEVMJSONRPC: entry.Family == ChainFamilyEVM}
			require.Same(t, RouterErrorChainTxAlreadyKnown, ClassifyInOrderIn(nil, scope, record, ReplyContext{IsWrite: true}).Classified(), entry.Name)
		case WriteEvidenceSlotAlreadyUsed:
			_, code, message := routerRowInputs(record)
			require.True(t, IsSlotAlreadyUsed(entry.Family, record.Interface, SlotWrite{}, code, message), entry.Name)
			require.Equal(t, []string{spectypes.ErrorWriteMayHaveRun}, entry.Allowed, entry.Name)
		case WriteEvidenceRateLimitInSuccess:
			require.True(t, IsSuccessStatus(record.Status), entry.Name)
			verdict := ClassifyInOrderIn(nil, FamilyScope(ChainFamilyUnknown), record, ReplyContext{IsWrite: true}).Classified()
			if record.Interface == spectypes.APIInterfaceGraphQL {
				// GraphQL's own rows decide its errors (OwnClassification, MAG-5121): RESOURCE_EXHAUSTED.
				require.Equal(t, "RESOURCE_EXHAUSTED", record.Code, entry.Name)
				continue
			}
			require.True(t, verdict.IsRateLimited(), "%s: %s", entry.Name, verdict.Name)
		default:
			t.Fatalf("%s: unknown kind %s", entry.Name, entry.Kind)
		}
	}
	require.Equal(t, 4, len(kinds), "every kind of PRD §4.4's table has evidence")
	signatureRows := 0
	for _, signature := range slotAlreadyUsedSignatures {
		if signature.apiInterface == "" {
			signatureRows += 2
		} else {
			signatureRows++
		}
	}
	require.Equal(t, signatureRows, kinds[WriteEvidenceSlotAlreadyUsed], "every signature row, on each interface it reads")
}

// The replay's order (PRD §3.2, §5.2): a success or duplicate row first, whatever the status; then a
// status that decides; then the first spec row; may have run when none reads the reply. A reply a
// router stage ahead of the spec rows decides is not the policy's.
func TestReplayWriteVerdict(t *testing.T) {
	var refusal, slot, xrpKnown WriteEvidence
	for _, entry := range WriteSafetyEvidence() {
		switch {
		case entry.Name == "jsonrpc HTTP 429":
			refusal = entry
		case entry.Kind == WriteEvidenceSlotAlreadyUsed && slot.Name == "":
			slot = entry
		case entry.Name == "rippled tefALREADY":
			xrpKnown = entry
		}
	}
	duplicate := &spectypes.ErrorRow{ID: "x.dup", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC}, Contains: "rate limit", Error: "CHAIN_TX_ALREADY_KNOWN", Write: spectypes.ErrorWriteTookIt}
	verdict, row, ok := ReplayWriteVerdict([]*spectypes.ErrorRow{duplicate}, ChainFamilyUnknown, refusal, "")
	require.True(t, ok)
	require.Equal(t, spectypes.ErrorWriteTookIt, verdict, "the duplicate row runs ahead of the status")
	require.Same(t, duplicate, row)

	verdict, row, ok = ReplayWriteVerdict(nil, ChainFamilyUnknown, refusal, "")
	require.True(t, ok)
	require.Equal(t, spectypes.ErrorWriteRefusedIt, verdict)
	require.Nil(t, row)

	refused := &spectypes.ErrorRow{ID: "x.refused", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC}, Contains: slot.Record.Text, Error: "CHAIN_SOLANA_X", Class: "C2", Write: spectypes.ErrorWriteRefusedIt}
	verdict, row, ok = ReplayWriteVerdict([]*spectypes.ErrorRow{refused}, slot.Family, slot, "")
	require.True(t, ok)
	require.Equal(t, spectypes.ErrorWriteRefusedIt, verdict)
	require.Same(t, refused, row)

	verdict, _, ok = ReplayWriteVerdict(nil, slot.Family, slot, "")
	require.True(t, ok)
	require.Equal(t, spectypes.ErrorWriteMayHaveRun, verdict)

	_, _, ok = ReplayWriteVerdict([]*spectypes.ErrorRow{refused}, ChainFamilyXRP, xrpKnown, "")
	require.False(t, ok, "tefALREADY is an XRP row that stays router code, ahead of the spec rows")
}
