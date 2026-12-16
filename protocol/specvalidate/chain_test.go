package specvalidate

import (
	"encoding/json"
	"strings"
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
	{"id": "solana.node_unhealthy", "interface": "jsonrpc", "code": -32005, "error": "NODE_SOLANA_UNHEALTHY", "class": "C5", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`

// The boot check's one choice per chain (PRD §5.6): the chain's own section first, then every
// section it imports, directly or not; a chain with no section anywhere is not reduced coverage.
func TestChainChoosesOneReasonPerChain(t *testing.T) {
	specs := catalog(t,
		chainSpec("ROOT", "", `{"schema_version": 1, "rows": [{"id": "root.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`),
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
	restRow := `{"schema_version": 1, "rows": [{"id": "x.a", "interface": "rest", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C2", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`
	specs := catalog(t, restParent, chainSpec("KID", `"RESTPARENT"`, restRow), chainSpec("ALONE", "", restRow))
	require.Empty(t, Chain(specs, "KID").Reason)
	require.Equal(t, ReasonRuleViolation, Chain(specs, "ALONE").Reason)
}

// Validate keeps its output after sharing its per-spec check with Chain: the strict finding alone
// when it is set, then the missing-import finding and the rules.
func TestValidateAndChainAgreeOnASpec(t *testing.T) {
	specs := catalog(t,
		chainSpec("ROOT", "", `{"schema_version": 1, "rows": [{"id": "root.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`),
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
	failing := `{"schema_version": 1, "rows": [{"id": "x.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`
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

// PRD §8.3: an invalid parent puts its dependants on the router's own rules and leaves unrelated
// chains untouched; the graph errors of §2.5 (two imports defining one id differently, a disabling
// entry naming nothing, one name with two classes) are the declaring spec's rule violations, found
// over the inherited rows, which no single section shows.
func TestChainRefusesTheGraphErrorsOfInheritance(t *testing.T) {
	row := func(id, name, class string) string {
		return `{"id": "` + id + `", "interface": "jsonrpc", "code": 1, "error": "` + name + `", "class": "` + class + `", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}`
	}
	section := func(rows ...string) string {
		return `{"schema_version": 1, "rows": [` + strings.Join(rows, ", ") + `]}`
	}
	specs := catalog(t,
		chainSpec("LEFT", "", section(row("solana.shared", "CHAIN_SOLANA_ONE", "C2"))),
		chainSpec("RIGHT", "", section(row("solana.shared", "CHAIN_SOLANA_TWO", "C2"))),
		chainSpec("CONFLICT", `"LEFT", "RIGHT"`, ""),
		chainSpec("CONFLICTKID", `"CONFLICT"`, section(row("solana.kid", "CHAIN_SOLANA_KID", "C2"))),
		chainSpec("NOTHING", `"LEFT"`, `{"schema_version": 1, "rows": [{"id": "solana.nothing", "disabled": true}]}`),
		chainSpec("CLASSES", `"LEFT"`, section(row("solana.mine", "CHAIN_SOLANA_ONE", "C5"))),
		chainSpec("UNRELATED", "", validSection),
	)
	for index, want := range map[string]struct{ reason, rule string }{
		"CONFLICT":    {ReasonRuleViolation, "2.5/conflict"},
		"CONFLICTKID": {ReasonDependencyInvalid, "2.5/conflict"},
		"NOTHING":     {ReasonRuleViolation, "2.5/disables_nothing"},
		"CLASSES":     {ReasonRuleViolation, "4.1/two_classes"},
		"LEFT":        {"", ""},
		"UNRELATED":   {"", ""},
	} {
		result := Chain(specs, index)
		require.Equal(t, want.reason, result.Reason, index)
		if want.rule != "" {
			require.Equal(t, []string{want.rule}, rules(result.Findings), index)
		}
	}
	require.Equal(t, "CONFLICT", Chain(specs, "CONFLICTKID").Findings[0].Spec, "a dependant's findings are the import's")
}

// "inherit": false opts out of the parents' rows only (PRD §2.1, §5.6, revision 15): the chain keeps
// their shapes and plain_text, so a parent whose section fails takes it down as dependency_invalid,
// its own dependants with it. While its parents pass, it is no reduced coverage.
func TestChainAnOptedOutChainFallsBackWithAFailingParent(t *testing.T) {
	optOut := `{"schema_version": 1, "inherit": false}`
	specs := catalog(t,
		chainSpec("BADROOT", "", `{"schema_version": 1, "rows": [{"id": "root.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "`+pinnedSource+`"}]}`),
		chainSpec("OPTOUTKID", `"BADROOT"`, optOut),
		chainSpec("OPTOUTGRANDKID", `"OPTOUTKID"`, ""),
		chainSpec("GOODROOT", "", validSection),
		chainSpec("OPTOUTGOOD", `"GOODROOT"`, optOut),
	)
	kid := Chain(specs, "OPTOUTKID")
	require.Equal(t, ReasonDependencyInvalid, kid.Reason)
	require.NotEmpty(t, kid.Findings)
	require.Equal(t, "BADROOT", kid.Findings[0].Spec)
	require.Equal(t, ReasonDependencyInvalid, Chain(specs, "OPTOUTGRANDKID").Reason)
	good := Chain(specs, "OPTOUTGOOD")
	require.False(t, good.Fallback(), "%v", good.Findings)
}

// A chain's plain_text names REST reads it declares, or an import does (PRD §2.1, MAG-5254): the list
// matches a read's method exactly, so an entry that names no api would leave the read it meant
// JSON-only. A child can name its parent's apis, and only add to a parent's list: declaring the list
// is the chain's opt-in, which every child of an opted-in chain inherits, "inherit": false or not
// (revision 15), and cannot undo.
func TestChainChecksPlainTextNamesADeclaredRESTApi(t *testing.T) {
	restSpec := func(index, imports, errors string) string {
		raw := `{"index": "` + index + `", "enabled": true, "imports": [` + imports + `],
			"api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"},
				"apis": [{"name": "/` + strings.ToLower(index) + `/{id}", "enabled": true}]}]`
		if errors != "" {
			raw += `, "errors": ` + errors
		}
		return raw + `}`
	}
	specs := catalog(t,
		restSpec("GATEWAY", "", `{"schema_version": 1, "plain_text": ["GET /gateway/{id}"]}`),
		restSpec("CHILD", `"GATEWAY"`, `{"schema_version": 1, "plain_text": ["GET /gateway/{id}", "GET /child/{id}"]}`),
		restSpec("TYPO", "", `{"schema_version": 1, "plain_text": ["GET /typo/{ID}"]}`),
		restSpec("OTHERVERB", "", `{"schema_version": 1, "plain_text": ["POST /otherverb/{id}"]}`),
		restSpec("EMPTY", "", `{"schema_version": 1, "plain_text": []}`),
		restSpec("ORPHAN", `"NOWHERE"`, `{"schema_version": 1, "plain_text": ["GET /nowhere/{id}"]}`),
	)
	require.Empty(t, Chain(specs, "GATEWAY").Findings, "its own api")
	require.Empty(t, Chain(specs, "CHILD").Findings, "its own api and its parent's")
	require.Empty(t, Chain(specs, "EMPTY").Findings, "an empty list names nothing to check")

	for _, chain := range []string{"TYPO", "OTHERVERB"} {
		result := Chain(specs, chain)
		require.Equal(t, ReasonRuleViolation, result.Reason, chain)
		require.Equal(t, []string{"2.1/plain_text"}, rules(result.Findings), "%s: %v", chain, result.Findings)
	}
	require.NotContains(t, rules(Chain(specs, "ORPHAN").Findings), "2.1/plain_text", "with an import unread, its apis are unknown")

	// An entry names an api as the spec writes it: with spaces (CONCORDIUM) or without a leading
	// slash (ARWEAVE's POST collection).
	named := catalog(t,
		`{"index": "SPACED", "enabled": true, "api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest", "type": "GET"},
			"apis": [{"name": "/v0/accBalance/{account address}", "enabled": true}]}],
			"errors": {"schema_version": 1, "plain_text": ["GET /v0/accBalance/{account address}"]}}`,
		`{"index": "SLASHLESS", "enabled": true, "api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
			"apis": [{"name": "transaction", "enabled": true}]}],
			"errors": {"schema_version": 1, "plain_text": ["POST transaction"]}}`,
		`{"index": "SLASHLESSTYPO", "enabled": true, "api_collections": [{"enabled": true, "collection_data": {"api_interface": "rest", "type": "POST"},
			"apis": [{"name": "transaction", "enabled": true}]}],
			"errors": {"schema_version": 1, "plain_text": ["POST transactions"]}}`,
	)
	require.Empty(t, Chain(named, "SPACED").Findings, "a CONCORDIUM-style name with a space")
	require.Empty(t, Chain(named, "SLASHLESS").Findings, "an ARWEAVE-style name without a slash")
	require.Equal(t, []string{"2.1/plain_text"}, rules(Chain(named, "SLASHLESSTYPO").Findings), "a slash-less name the chain does not declare")

	resolved := spectypes.ResolveErrors(specs, "CHILD")
	require.True(t, resolved.DeclaresPlainText())
	require.Equal(t, []string{"GET /gateway/{id}", "GET /child/{id}"}, resolved.PlainText)
}
