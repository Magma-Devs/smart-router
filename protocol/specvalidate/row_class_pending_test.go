package specvalidate

import (
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The allowance for rows written before the router changed a verdict's class
// (common.RowClassesPendingInLavaSpecs) is exactly what the entry says lava-specs main's rows give,
// on an error row. NEAR's UNKNOWN_BLOCK is registered C3 pruned, and its entry accepts lava-specs
// main's C3 not_found error row. The same class with another reason, and an answer row with the
// entry's class and reason, are no such row: each still fails 4.1/reason against the registered
// verdict (MAG-5279).
func TestRowClassPendingAllowanceIsTheEntrysErrorRowOnly(t *testing.T) {
	entry, listed := common.RowClassesPendingInLavaSpecs[common.RouterErrorChainNEARUnknownBlock.Name]
	require.True(t, listed, "setup: NEAR's UNKNOWN_BLOCK has an entry")
	require.Equal(t, spectypes.ErrorClassC3, entry.Class, "setup")
	require.Equal(t, spectypes.ErrorReasonNotFound, entry.Reason, "setup")
	require.Equal(t, spectypes.ErrorReasonPruned, common.RouterErrorChainNEARUnknownBlock.Reason, "setup: the registered reason differs from the entry's")

	const source = `"source":"https://github.com/near/nearcore/blob/2.3.0/chain/jsonrpc-primitives/src/types/blocks.rs"`
	for _, tc := range []struct {
		name, row, rule string
	}{
		{"the entry's error row is accepted", `{"id":"near.a","interface":"jsonrpc","contains":"UNKNOWN_BLOCK","error":"CHAIN_NEAR_UNKNOWN_BLOCK","class":"C3","reason":"not_found",` + source + `}`, ""},
		{"the entry's class with another reason", `{"id":"near.a","interface":"jsonrpc","contains":"UNKNOWN_BLOCK","error":"CHAIN_NEAR_UNKNOWN_BLOCK","class":"C3","reason":"behind",` + source + `}`, "4.1/reason"},
		{"an answer row with the entry's class and reason", `{"id":"near.a","interface":"jsonrpc","methods":["block"],"answer":true,"at":"/result","present":false,"error":"CHAIN_NEAR_UNKNOWN_BLOCK","class":"C3","reason":"not_found",` + source + `}`, "4.1/reason"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			findings := section(t, "NEAR", []string{"jsonrpc"}, `{"schema_version":1,"rows":[`+tc.row+`]}`)
			if tc.rule == "" {
				require.Empty(t, findings)
				return
			}
			require.Contains(t, rules(findings), tc.rule, "%v", findings)
		})
	}
}
