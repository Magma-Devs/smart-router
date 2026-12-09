package spec

import (
	"encoding/json"
	"testing"

	"github.com/stretchr/testify/require"
)

// PRD §2.7's examples decode as written, and the values a row matches by JSON type survive as the
// file wrote them: a code of -32005, "sdk/32", 0 and null are four different things.
func TestErrorsSectionDecodesThePRDExamples(t *testing.T) {
	solana := `{"index": "SOLANA", "name": "solana", "enabled": true, "errors": {
	  "schema_version": 1,
	  "rows": [
	    { "id": "solana.block_cleaned_up", "interface": "jsonrpc", "code": -32001, "error": "CHAIN_STATE_PRUNED", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs" },
	    { "id": "solana.min_context_slot", "interface": "jsonrpc", "code": -32016, "error": "CHAIN_SOLANA_MIN_CONTEXT_SLOT_NOT_REACHED", "class": "C3", "reason": "behind", "source": "s" },
	    { "id": "solana.blockhash_not_found", "interface": "jsonrpc", "contains": "blockhash not found", "error": "CHAIN_SOLANA_BLOCKHASH_NOT_FOUND", "class": "C2", "source": "s" }
	  ]}}`
	var spec Spec
	require.NoError(t, json.Unmarshal([]byte(solana), &spec))
	require.NotNil(t, spec.Errors)
	require.Equal(t, 1, spec.Errors.SchemaVersion)
	require.True(t, spec.Errors.TakesFromParents(ErrorsPartRows), "inherit defaults to true")
	require.Len(t, spec.Errors.Rows, 3)
	pruned := spec.Errors.Rows[0]
	require.Equal(t, InterfaceList{"jsonrpc"}, pruned.Interface)
	require.True(t, pruned.HasCode())
	require.JSONEq(t, `-32001`, string(pruned.Code))
	require.Equal(t, "", pruned.Class, "a router-owned verdict carries no class")
	require.Equal(t, ErrorRowScopeBoth, pruned.EffectiveScope())
	require.Equal(t, ErrorRowFieldText, pruned.EffectiveField())
	require.Equal(t, ErrorWriteMayHaveRun, pruned.EffectiveWrite())
	behind := spec.Errors.Rows[1]
	require.Equal(t, ErrorClassC3, behind.Class)
	require.Equal(t, ErrorReasonBehind, behind.EffectiveReason())
	blockhash := spec.Errors.Rows[2]
	require.False(t, blockhash.HasCode())
	require.Equal(t, "blockhash not found", blockhash.Contains)
	require.Equal(t, ErrorReasonInvalid, blockhash.EffectiveReason(), "a C2 row's reason defaults to invalid")

	ton := `{"errors": { "schema_version": 1,
	  "shapes": [ { "id": "ton.error", "interface": "rest", "code": "/code", "message": "/error", "source": "s" } ],
	  "rows": [ { "id": "ton.block_not_found", "interface": "rest", "scope": "read", "status": 500, "contains": "block not found",
	    "error": "CHAIN_TON_BLOCK_NOT_FOUND", "class": "C3", "reason": "not_found", "source": "s" } ] }}`
	// A fresh Spec per example: json.Unmarshal into a reused pointer merges into the structs it
	// already points at, which is not how the loader decodes a file.
	spec = Spec{}
	require.NoError(t, json.Unmarshal([]byte(ton), &spec))
	require.Len(t, spec.Errors.Shapes, 1)
	require.Equal(t, "/code", spec.Errors.Shapes[0].Code)
	require.Equal(t, "/error", spec.Errors.Shapes[0].Message)
	require.Nil(t, spec.Errors.Shapes[0].When)
	row := spec.Errors.Rows[0]
	require.JSONEq(t, `500`, string(row.Status))
	require.Equal(t, ErrorRowScopeRead, row.EffectiveScope())
	require.Equal(t, "", row.EffectiveWrite(), "a read row has no write verdict")

	cosmos := `{"errors": { "schema_version": 1,
	  "shapes": [ { "id": "cosmos.broadcast", "interface": "rest", "methods": ["POST /cosmos/tx/v1beta1/txs"],
	    "when": { "at": "/tx_response/code", "not": 0 },
	    "code": "/tx_response/code", "space": "/tx_response/codespace", "message": "/tx_response/raw_log", "source": "s" } ],
	  "rows": [
	    { "id": "cosmos.broadcast_ok", "interface": "rest", "methods": ["POST /cosmos/tx/v1beta1/txs"], "answer": true, "at": "/tx_response/code", "code": 0, "write": "took_it", "source": "s" },
	    { "id": "cosmos.tx_in_mempool", "interface": ["rest", "grpc"], "code": "sdk/19", "error": "CHAIN_TX_ALREADY_KNOWN", "write": "took_it", "source": "s" },
	    { "id": "sui.tx_not_found", "interface": "graphql", "methods": ["transaction"], "answer": true, "at": "/data/transaction", "code": null, "error": "CHAIN_SUI_TX_NOT_FOUND", "class": "C3", "reason": "not_found", "source": "s" },
	    { "id": "cosmossdk.account_not_found", "disabled": true }
	  ], "write_rows": ["rest"], "inherit": false }}`
	spec = Spec{}
	require.NoError(t, json.Unmarshal([]byte(cosmos), &spec))
	shape := spec.Errors.Shapes[0]
	require.NotNil(t, shape.When)
	require.Equal(t, "/tx_response/code", shape.When.At)
	require.JSONEq(t, `0`, string(shape.When.Not))
	require.Empty(t, shape.When.Equals)
	require.True(t, shape.AppliesToMethod("POST /cosmos/tx/v1beta1/txs"))
	require.False(t, shape.AppliesToMethod("GET /cosmos/tx/v1beta1/txs"))
	rows := spec.Errors.Rows
	require.True(t, rows[0].Answer)
	require.JSONEq(t, `0`, string(rows[0].Code))
	require.Equal(t, ErrorWriteTookIt, rows[0].EffectiveWrite())
	require.Equal(t, InterfaceList{"rest", "grpc"}, rows[1].Interface, "a list of interfaces")
	require.True(t, rows[1].AppliesToInterface("grpc"))
	require.False(t, rows[1].AppliesToInterface("jsonrpc"))
	require.JSONEq(t, `"sdk/19"`, string(rows[1].Code), "a string code stays a string")
	require.True(t, rows[2].HasCode(), "an explicit null is a code to match")
	require.JSONEq(t, `null`, string(rows[2].Code))
	require.True(t, rows[2].AppliesToMethod("transaction"))
	require.False(t, rows[2].AppliesToMethod("object"))
	require.True(t, rows[3].Disabled)
	require.False(t, rows[3].AppliesToInterface("rest"), "a disabling entry names no interface")
	require.Equal(t, []string{"rest"}, spec.Errors.WriteRows)
	require.False(t, spec.Errors.TakesFromParents(ErrorsPartRows))
}

func TestErrorsSectionIsOptionalAndRoundTrips(t *testing.T) {
	var spec Spec
	require.NoError(t, json.Unmarshal([]byte(`{"index": "X"}`), &spec))
	require.Nil(t, spec.Errors)
	require.True(t, spec.Errors.TakesFromParents(ErrorsPartRows), "no section: the chain may still inherit")

	empty := `{"index": "X", "errors": {"schema_version": 1, "inherit": false}}`
	require.NoError(t, json.Unmarshal([]byte(empty), &spec))
	require.NotNil(t, spec.Errors)
	require.False(t, spec.Errors.TakesFromParents(ErrorsPartRows))
	require.Empty(t, spec.Errors.Rows, "a section without rows is valid: the chain has no spec rows")

	out, err := json.Marshal(spec.Errors)
	require.NoError(t, err)
	require.JSONEq(t, `{"schema_version": 1, "inherit": false}`, string(out))

	var list InterfaceList
	require.NoError(t, json.Unmarshal([]byte(`"rest"`), &list))
	one, err := json.Marshal(list)
	require.NoError(t, err)
	require.JSONEq(t, `"rest"`, string(one), "one interface writes bare")
	require.NoError(t, json.Unmarshal([]byte(`["rest","grpc"]`), &list))
	many, err := json.Marshal(list)
	require.NoError(t, err)
	require.JSONEq(t, `["rest","grpc"]`, string(many))
	require.Error(t, json.Unmarshal([]byte(`5`), &list), "neither a name nor a list")
}

// A section the router can't read never fails the spec that carries it (PRD §2.1, §5.6): the spec's
// api definitions load as on a router that predates the section, and the section is dropped whole,
// its bytes and the reason kept for the validator. Decoded with the rest of the spec, a section's
// type error failed the whole proposal file, so every chain in it lost its apis.
func TestErrorsSectionThatCannotBeReadNeverFailsTheSpec(t *testing.T) {
	proposal := func(errors string) string {
		return `{"proposal": {"specs": [
			{"index": "A", "name": "a", "enabled": true, "api_collections": [{"enabled": true, "collection_data": {"api_interface": "jsonrpc"}, "apis": [{"name": "eth_call", "enabled": true}]}], "errors": ` + errors + `},
			{"index": "B", "name": "b", "enabled": true}]}}`
	}
	decode := func(t *testing.T, errors string) (Spec, Spec) {
		t.Helper()
		var file SpecAddProposalJSON
		require.NoError(t, json.Unmarshal([]byte(proposal(errors)), &file), "the file loads whatever the section holds")
		require.Len(t, file.Proposal.Specs, 2)
		a := file.Proposal.Specs[0]
		require.Len(t, a.ApiCollections, 1, "the spec keeps its apis")
		require.Equal(t, "eth_call", a.ApiCollections[0].Apis[0].Name)
		require.NotNil(t, a.Errors)
		require.JSONEq(t, errors, string(a.Errors.Raw()), "the section's bytes are kept")
		return a, file.Proposal.Specs[1]
	}

	t.Run("a type error in a section of this version", func(t *testing.T) {
		a, b := decode(t, `{"schema_version": 1, "rows": [{"id": "x", "interface": 5, "contains": "x", "error": "UNKNOWN_ERROR"}]}`)
		require.False(t, a.Errors.Readable())
		require.Error(t, a.Errors.DecodeError())
		require.Equal(t, 1, a.Errors.SchemaVersion)
		require.Empty(t, a.Errors.Rows, "nothing half-decoded acts")
		require.Equal(t, "B", b.Index)
	})
	t.Run("a section of a later version, written for types this router doesn't have", func(t *testing.T) {
		a, _ := decode(t, `{"schema_version": 2, "shapes": [{"id": "s", "interface": ["rest", "grpc"], "code": "/code"}]}`)
		require.False(t, a.Errors.Readable())
		require.NoError(t, a.Errors.DecodeError(), "its version says why it isn't read")
		require.Equal(t, 2, a.Errors.SchemaVersion)
		require.Empty(t, a.Errors.Shapes)
	})
	t.Run("a section that is not an object", func(t *testing.T) {
		a, _ := decode(t, `"rows"`)
		require.False(t, a.Errors.Readable())
		require.Error(t, a.Errors.DecodeError())
	})
	t.Run("a section this router reads", func(t *testing.T) {
		a, _ := decode(t, `{"schema_version": 1, "rows": [{"id": "x", "interface": "jsonrpc", "code": -32005, "error": "NODE_SOLANA_UNHEALTHY", "class": "C5"}]}`)
		require.True(t, a.Errors.Readable())
		require.NoError(t, a.Errors.DecodeError())
		require.Len(t, a.Errors.Rows, 1)
		require.JSONEq(t, `-32005`, string(a.Errors.Rows[0].Code))
	})
	t.Run("no section, nothing to read", func(t *testing.T) {
		var none *ErrorsSection
		require.False(t, none.Readable())
		require.Nil(t, none.Raw())
		require.NoError(t, none.DecodeError())
	})
}

// The section the boot check leaves on a chain it refused (MAG-5847) is not "no section": it has no
// rows or shapes, takes none from the parents, and is not one the router reads.
func TestRefusedErrorsSectionInheritsNothing(t *testing.T) {
	refused := RefusedErrorsSection()
	require.True(t, refused.Refused())
	require.False(t, refused.TakesFromParents(ErrorsPartRows))
	require.False(t, refused.Readable())
	require.Empty(t, refused.Rows)
	require.Empty(t, refused.Shapes)

	var none *ErrorsSection
	require.False(t, none.Refused())
	require.True(t, none.TakesFromParents(ErrorsPartRows), "no section still inherits: that is what refused must not look like")
	require.False(t, (&ErrorsSection{SchemaVersion: ErrorsSchemaVersion}).Refused())
}

// TakesFromParents is the one answer to what a chain takes from its imports, for every part (PRD
// §2.1, §2.5; revision 15): "inherit": false drops the rows only, write_rows is never taken, and a
// section the router can't read, the refused one included, takes nothing. A reader that resolves a
// chain's policy asks it, rather than checking Inherit and Refused itself.
func TestErrorsSectionTakesFromParents(t *testing.T) {
	inheritFalse, inheritTrue := false, true
	var unknownVersion, undecodable ErrorsSection
	require.NoError(t, json.Unmarshal([]byte(`{"schema_version": 2, "rows": []}`), &unknownVersion))
	require.NoError(t, json.Unmarshal([]byte(`{"schema_version": 1, "rows": {}}`), &undecodable))
	require.Error(t, undecodable.DecodeError())

	parts := []ErrorsPart{ErrorsPartRows, ErrorsPartShapes, ErrorsPartPlainText, ErrorsPartWriteRows, ErrorsPart("colour")}
	for _, tc := range []struct {
		name    string
		section *ErrorsSection
		takes   []bool // in parts' order
	}{
		{"no section", nil, []bool{true, true, true, false, false}},
		{"a section with no inherit", &ErrorsSection{SchemaVersion: ErrorsSchemaVersion}, []bool{true, true, true, false, false}},
		{`"inherit": true`, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inheritTrue}, []bool{true, true, true, false, false}},
		{`"inherit": false`, &ErrorsSection{SchemaVersion: ErrorsSchemaVersion, Inherit: &inheritFalse}, []bool{false, true, true, false, false}},
		{"the refused section", RefusedErrorsSection(), []bool{false, false, false, false, false}},
		{"another schema_version", &unknownVersion, []bool{false, false, false, false, false}},
		{"a section that doesn't decode", &undecodable, []bool{false, false, false, false, false}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			for i, part := range parts {
				require.Equal(t, tc.takes[i], tc.section.TakesFromParents(part), "part %s", part)
			}
		})
	}
}
