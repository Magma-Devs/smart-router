package staticspec

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/protocol/specvalidate"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// recordingParser is a real parser that keeps the spec the boot path hands it.
type recordingParser struct {
	chainlib.ChainParser
	set []spectypes.Spec
}

func (p *recordingParser) SetSpec(spec spectypes.Spec) {
	p.set = append(p.set, spec)
	p.ChainParser.SetSpec(spec)
}

// policySpec is a jsonrpc spec importing imports (a JSON list body, "" for none) with errors as its
// section ("" for none).
func policySpec(index, imports, errors string) string {
	raw := `{"index": "` + index + `", "name": "` + strings.ToLower(index) + `", "enabled": true, "imports": [` + imports + `],
		"average_block_time": 2000, "block_distance_for_finalized_data": 1, "blocks_in_finalization_proof": 1, "allowed_block_lag_for_qos_sync": 5,
		"api_collections": [{"enabled": true, "collection_data": {"api_interface": "jsonrpc", "internal_path": "", "type": "POST", "add_on": ""},
		"apis": [` + api("eth_blockNumber", 0, false) + `]}]`
	if errors != "" {
		raw += `, "errors": ` + errors
	}
	return raw + `}`
}

// loadPolicy writes specs as one proposal file, loads chainID's jsonrpc endpoint through the boot path
// and returns the load report and the spec the parser was given.
func loadPolicy(t *testing.T, chainID string, specs ...string) (LoadReport, spectypes.Spec) {
	t.Helper()
	dir := t.TempDir()
	proposal := `{"proposal": {"specs": [` + strings.Join(specs, ",") + `]}}`
	require.NoError(t, os.WriteFile(filepath.Join(dir, "policy.json"), []byte(proposal), 0o600))
	inner, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	parser := &recordingParser{ChainParser: inner}
	report, err := Load(context.Background(), parser, []string{dir},
		routersession.RPCEndpoint{ChainID: chainID, ApiInterface: spectypes.APIInterfaceJsonRPC}, "", "")
	require.NoError(t, err, "a section that fails never fails the boot: the chain loads on the router's own rules")
	require.Len(t, parser.set, 1)
	return report, parser.set[0]
}

const validPolicy = `{"schema_version": 1, "rows": [
	{"id": "solana.node_unhealthy", "interface": "jsonrpc", "code": -32005, "error": "NODE_SOLANA_UNHEALTHY", "class": "C5", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`

// Each §4 rule and an unknown schema, in a section the boot loads, puts the chain on the router's
// own rules (PRD §5.6, §8.3; MAG-5847): the boot goes on, the parser gets the spec without its
// section, and the report names the reason the gauge and the counter publish.
func TestStaticSpecLoadDropsASectionThatFailsValidation(t *testing.T) {
	for _, tc := range []struct {
		name, section, reason, rule string
	}{
		{"an unknown class", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/class"},
		{"a reason its class doesn't take", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C2", "reason": "pruned", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/reason"},
		{"a chain's own verdict without a class", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/class"},
		{"a C3 without a reason", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C3", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/reason"},
		{"a router-owned verdict with a class", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_STATE_PRUNED", "class": "C3", "reason": "pruned", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/class"},
		{"write on a read row", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "scope": "read", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C2", "write": "may_have_run", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/write"},
		{"an answer row without methods", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "answer": true, "write": "took_it", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/answer"},
		{"a shape pointer that isn't RFC 6901", `{"schema_version": 1, "shapes": [{"id": "pol.s", "interface": "jsonrpc", "code": "error.code", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.1/shape_pointer"},
		{"a verdict no row may name (§4.2)", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "NODE_RATE_LIMITED", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`, specvalidate.ReasonRuleViolation, "4.2/error"},
		{"an unknown schema_version", `{"schema_version": 2, "rows": []}`, specvalidate.ReasonSchemaUnknown, "4.1/schema_version"},
		{"a key this router doesn't know", `{"schema_version": 1, "rows": [], "colour": "red"}`, specvalidate.ReasonSchemaUnknown, "4.1/schema"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			report, spec := loadPolicy(t, "POLBAD", policySpec("POLBAD", "", tc.section))
			require.Equal(t, tc.reason, report.Policy.Reason)
			var rules []string
			for _, finding := range report.Policy.Findings {
				rules = append(rules, finding.Rule)
			}
			require.Contains(t, rules, tc.rule)
			require.True(t, spec.Errors.Refused(), "the parser never sees a section the check refused")
			require.False(t, spec.Errors.TakesFromParents(spectypes.ErrorsPartRows), "nor its parents' rows: refused is not \"no section\"")
			require.NotEmpty(t, spec.ApiCollections, "the chain's apis load as before")
		})
	}
}

// A section that passes reaches the parser whole, and a section empty on purpose is not reduced
// coverage (PRD §5.6: no gauge, no alert).
func TestStaticSpecLoadKeepsASectionThatPasses(t *testing.T) {
	report, spec := loadPolicy(t, "POLGOOD", policySpec("POLGOOD", "", validPolicy))
	require.Empty(t, report.Policy.Reason)
	require.NotNil(t, spec.Errors)
	require.Len(t, spec.Errors.Rows, 1)
	require.Equal(t, "solana.node_unhealthy", spec.Errors.Rows[0].ID)

	report, spec = loadPolicy(t, "POLEMPTY", policySpec("POLEMPTY", "", `{"schema_version": 1, "inherit": false}`))
	require.Empty(t, report.Policy.Reason)
	require.False(t, report.Policy.Fallback())
	require.NotNil(t, spec.Errors)
}

// An invalid parent puts its dependants on the router's own rules, a valid section of their own
// included, and leaves a chain that doesn't import it untouched (PRD §8.3).
func TestStaticSpecLoadTakesADependantDownWithItsParent(t *testing.T) {
	badParent := policySpec("POLPARENT", "", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`)
	child := policySpec("POLCHILD", `"POLPARENT"`, validPolicy)
	unrelated := policySpec("POLOTHER", "", validPolicy)

	report, spec := loadPolicy(t, "POLCHILD", badParent, child, unrelated)
	require.Equal(t, specvalidate.ReasonDependencyInvalid, report.Policy.Reason)
	require.Equal(t, "POLPARENT", report.Policy.Findings[0].Spec, "the finding names the parent that failed")
	require.True(t, spec.Errors.Refused(), "one choice per chain: its own valid rows go with its parent's")
	require.Empty(t, spec.Errors.Rows)
	require.False(t, spec.Errors.TakesFromParents(spectypes.ErrorsPartRows), "and the parent's failing rows don't come back through inheritance")

	report, spec = loadPolicy(t, "POLOTHER", badParent, child, unrelated)
	require.Empty(t, report.Policy.Reason)
	require.NotNil(t, spec.Errors)
}

// A chain with no section of its own is not a refused one. With no section anywhere it reaches the
// parser with none (nil); importing a parent whose section passes, it reaches it with its effective
// section, its parent's rows (PRD §2.5, MAG-5606). Only a chain the check refused gets the refused
// section.
func TestStaticSpecLoadLeavesAChainWithoutASectionWithNone(t *testing.T) {
	parentOK := policySpec("POLPARENTOK", "", validPolicy)
	specs := []string{policySpec("POLNONE", "", ""), parentOK, policySpec("POLKIDNONE", `"POLPARENTOK"`, "")}

	report, spec := loadPolicy(t, "POLNONE", specs...)
	require.False(t, report.Policy.Fallback())
	require.Nil(t, spec.Errors, "no section anywhere, not a refused one")

	report, spec = loadPolicy(t, "POLKIDNONE", specs...)
	require.False(t, report.Policy.Fallback())
	require.False(t, spec.Errors.Refused())
	require.True(t, spec.Errors.Usable())
	require.Len(t, spec.Errors.Rows, 1, "its parent's row, through inheritance")
	require.Equal(t, "solana.node_unhealthy", spec.Errors.Rows[0].ID)
}

// A real chain spec with an errors section (the validator's SOLANA fixture: three rows) loads through
// the boot path with its policy standing and its rows intact.
func TestStaticSpecLoadOfASpecWithASectionKeepsItsRows(t *testing.T) {
	chainParser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
	require.NoError(t, err)
	parser := &recordingParser{ChainParser: chainParser}
	report, err := Load(context.Background(), parser, []string{"../specvalidate/testdata/specs/solana.json"},
		routersession.RPCEndpoint{ChainID: "SOLANA", ApiInterface: spectypes.APIInterfaceJsonRPC}, "", "")
	require.NoError(t, err)
	require.False(t, report.Policy.Fallback(), "%v", report.Policy.Findings)
	require.Len(t, parser.set, 1)
	require.False(t, parser.set[0].Errors.Refused())
	require.Len(t, parser.set[0].Errors.Rows, 3)
}

// The warning names each finding with its rule. The log redacts anything shaped like a scheme-less
// url, which a rule id written "4.1/class" is, so the line writes it "§4.1 class".
func TestStaticSpecLoadLogsEachFindingWithItsRule(t *testing.T) {
	utils.EnableDebugLogBuffer(256)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()

	loadPolicy(t, "POLLOG", policySpec("POLLOG", "", `{"schema_version": 1, "rows": [{"id": "pol.a", "interface": "jsonrpc", "code": 1, "error": "CHAIN_SOLANA_A", "class": "C6", "source": "https://github.com/anza-xyz/agave/blob/v2.1.0/rpc-client-api/src/custom_error.rs"}]}`))

	var findings string
	for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, 256) {
		record := map[string]any{}
		if json.Unmarshal(line, &record) != nil {
			continue
		}
		if message, _ := record["message"].(string); strings.HasPrefix(message, "Chain's errors section failed validation") && record["chain_id"] == "POLLOG" {
			findings, _ = record["findings"].(string)
		}
	}
	require.NotEmpty(t, findings, "the warning is logged with its findings")
	require.Contains(t, findings, "POLLOG pol.a: [§4.1 class]")
	require.NotContains(t, findings, "redacted")
}
