package specvalidate

import (
	"encoding/json"
	"testing"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// catalog decodes each spec as the router's loader does (encoding/json into spectypes.Spec), so a
// section keeps the bytes its file wrote, as at boot.
func catalog(t *testing.T, specs ...string) map[string]spectypes.Spec {
	t.Helper()
	out := map[string]spectypes.Spec{}
	for _, raw := range specs {
		var spec spectypes.Spec
		require.NoError(t, json.Unmarshal([]byte(raw), &spec))
		out[spec.Index] = spec
	}
	return out
}

// chainSpec is a spec serving jsonrpc that imports imports, with errors as its section ("" for none).
func chainSpec(index, imports, errors string) string {
	raw := `{"index": "` + index + `", "enabled": true, "imports": [` + imports + `],
		"api_collections": [{"enabled": true, "collection_data": {"api_interface": "jsonrpc"}}]`
	if errors != "" {
		raw += `, "errors": ` + errors
	}
	return raw + `}`
}

const validSection = `{"schema_version": 1, "rows": [
	{"id": "solana.node_unhealthy", "interface": "jsonrpc", "code": -32005, "error": "NODE_SOLANA_UNHEALTHY", "class": "C5", "source": "s"}]}`

// The boot check's one choice per chain (PRD §5.6): the chain's own section first, then every
// section it imports, directly or not; a chain with no section anywhere is not reduced coverage.
func TestChainChoosesOneReasonPerChain(t *testing.T) {
	specs := catalog(t,
		chainSpec("ROOT", "", `{"schema_version": 1, "rows": [{"id": "root.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "s"}]}`),
		chainSpec("MIDDLE", `"ROOT"`, ""),
		chainSpec("LEAF", `"MIDDLE"`, validSection),
		chainSpec("FUTURE", "", `{"schema_version": 2, "rows": "whatever version 2 says"}`),
		chainSpec("FUTUREKID", `"FUTURE"`, ""),
		chainSpec("GOOD", "", validSection),
		chainSpec("GOODKID", `"GOOD"`, `{"schema_version": 1, "inherit": false}`),
		chainSpec("BARE", "", ""),
		chainSpec("BAREKID", `"BARE"`, ""),
	)
	for index, want := range map[string]string{
		"ROOT":      ReasonRuleViolation,
		"MIDDLE":    ReasonDependencyInvalid, // no section of its own: its parent's fails
		"LEAF":      ReasonDependencyInvalid, // a valid section of its own, a grandparent's that fails
		"FUTURE":    ReasonSchemaUnknown,
		"FUTUREKID": ReasonDependencyInvalid,
		"GOOD":      "",
		"GOODKID":   "", // empty on purpose: not reduced coverage
		"BARE":      "",
		"BAREKID":   "",
	} {
		result := Chain(specs, index)
		require.Equal(t, want, result.Reason, index)
		require.Equal(t, want != "", result.Fallback(), index)
		require.Equal(t, want != "", len(result.Findings) > 0, "%s: a fallback names what failed, and only a fallback does", index)
	}
	require.Equal(t, "ROOT", Chain(specs, "LEAF").Findings[0].Spec, "a dependant's findings are the failing parent's")
}

// A key this router doesn't know is a schema mismatch at boot as in CI: the loader's own decoding
// accepts it, so the check decodes the section's bytes strictly.
func TestChainReadsTheSectionStrictly(t *testing.T) {
	specs := catalog(t, chainSpec("ODD", "", `{"schema_version": 1, "colour": "red"}`), chainSpec("ODDKID", `"ODD"`, ""))
	require.Equal(t, ReasonSchemaUnknown, Chain(specs, "ODD").Reason)
	require.Equal(t, "4.1/schema", Chain(specs, "ODD").Findings[0].Rule)
	require.Equal(t, ReasonDependencyInvalid, Chain(specs, "ODDKID").Reason)
}

// The check reads the interfaces the chain serves through its imports: a row for an interface only
// a parent serves is valid, one for an interface no spec in the chain serves is not.
func TestChainChecksInterfacesThroughImports(t *testing.T) {
	restParent := `{"index": "RESTPARENT", "enabled": true,
		"api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest"}}]}`
	restRow := `{"schema_version": 1, "rows": [{"id": "x.a", "interface": "rest", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C2", "source": "s"}]}`
	specs := catalog(t, restParent, chainSpec("KID", `"RESTPARENT"`, restRow), chainSpec("ALONE", "", restRow))
	require.Empty(t, Chain(specs, "KID").Reason)
	require.Equal(t, ReasonRuleViolation, Chain(specs, "ALONE").Reason)
}

// Validate keeps its output after sharing its per-spec check with Chain: the strict finding alone
// when it is set, then the missing-import finding and the rules.
func TestValidateAndChainAgreeOnASpec(t *testing.T) {
	specs := catalog(t,
		chainSpec("ROOT", "", `{"schema_version": 1, "rows": [{"id": "root.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "s"}]}`),
		chainSpec("ORPHAN", `"NOWHERE"`, validSection),
	)
	loaded := map[string]Loaded{}
	for index, spec := range specs {
		loaded[index] = Loaded{Spec: spec, Strict: strictFinding(spec)}
	}
	findings := Validate(loaded)
	require.Equal(t, []string{"4.1/imports", "4.1/class"}, rules(findings))
	require.Equal(t, ReasonDependencyInvalid, Chain(specs, "ORPHAN").Reason, "an import the router did not load leaves the interfaces unknown")
	require.Equal(t, ReasonRuleViolation, Chain(specs, "ROOT").Reason)
}

// A chain whose own section fails and that imports one that fails too gets its own section's reason,
// with its own findings: the description's "own section over imports", which no chain above has.
func TestChainPutsItsOwnSectionBeforeItsImports(t *testing.T) {
	failing := `{"schema_version": 1, "rows": [{"id": "x.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "s"}]}`
	specs := catalog(t,
		chainSpec("ROOT", "", failing),
		chainSpec("BOTH", `"ROOT"`, failing),
		chainSpec("ODDBOTH", `"ROOT"`, `{"schema_version": 1, "colour": "red"}`),
	)
	result := Chain(specs, "BOTH")
	require.Equal(t, ReasonRuleViolation, result.Reason)
	require.Equal(t, "BOTH", result.Findings[0].Spec, "the chain's own findings, not its import's")
	require.Equal(t, ReasonSchemaUnknown, Chain(specs, "ODDBOTH").Reason)
}

// The boot writes these reasons at 0 for every endpoint (PRD §5.6), and the alert and dashboards read
// them by name: a reason left out of the list is never written, and the boot test, which ranges over
// the list, would not notice.
func TestReasonsAreTheBootReasons(t *testing.T) {
	require.Equal(t, []string{"schema_unknown", "rule_violation", "dependency_invalid", "interface_not_bundled"}, Reasons)
}
