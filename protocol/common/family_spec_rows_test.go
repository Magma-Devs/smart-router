package common

import (
	"encoding/json"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"regexp"
	"regexp/syntax"
	"slices"
	"sort"
	"strconv"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	speckeeper "github.com/magma-Devs/smart-router/utils/keeper"
)

// The family check (PRD §8.2 "Families", MAG-5607): until the switch deletes the family tables,
// the error rows a chain gets from its spec, through every import, must give the verdicts the
// family rows on main give it. Step 1 copied six family tables into their root specs, and this
// is what keeps the two equal while both exist.
//
// Each comparison runs the router's own order (ClassifyInOrder) twice on the same reply: once with
// the chain's effective rows and once with none, which is main's verdict. A reply is built from
// each spec row (a row whose verdict differs from the family's) and from each family row (a family
// row no spec row reproduces, counted at the family stage even when a transport row would give the
// same final verdict, as §8.2 asks).

// The families compared are stepOneFamilies (verdict_ownership_test.go), the six whose tables Step
// 1 moved into their root specs. A family not listed has no spec rows yet, and its table is not
// compared.

// routerStageRow reports whether a family-table entry stays in router code by design, so no spec
// row is expected for it:
//   - the ten Cosmos broadcast refusal rows (cosmosTxRefusalRows), which the family table starts
//     with: transport rows on JSON-RPC and gRPC too, and a router stage ahead of the spec rows once
//     shapes apply (MAG-5606, decided 2026-11-29);
//   - XRP's te[fmlr] catch-all, one of the four XRP rows PRD §5.5 keeps in code (the other three
//     are xrpFirstRows, which run ahead of the spec rows and never reach this comparison).
func routerStageRow(family ChainFamily, mapping errorMapping) bool {
	switch family {
	case ChainFamilyCosmosSDK:
		for _, refusal := range cosmosTxRefusalRows {
			if mapping.Matcher == refusal.Matcher {
				return true
			}
		}
	case ChainFamilyXRP:
		if regex, ok := mapping.Matcher.(messageRegexMatcher); ok {
			return strings.Contains(regex.re.String(), xrplRejectionCode)
		}
	}
	return false
}

// effectiveErrorRows are the error rows index gets from its spec, in the order PRD §2.5 gives them:
// the spec's new rows (ids no parent has) in file order, then each parent's rows in the parents'
// order, a row the spec replaces by id in the parent row's place and one it disables dropped. A
// section with "inherit": false keeps only its own rows. A parent reached twice (a diamond) gives
// its rows once, at the first occurrence. A section the router cannot read gives none of its own,
// as the router drops it whole.
func effectiveErrorRows(index string, catalog map[string]spectypes.Spec, visiting map[string]bool) []*spectypes.ErrorRow {
	spec, ok := catalog[index]
	if !ok || visiting[index] {
		return nil
	}
	visiting[index] = true
	defer delete(visiting, index)

	var own []*spectypes.ErrorRow
	ownByID := map[string]*spectypes.ErrorRow{}
	disabled := map[string]bool{}
	if spec.Errors.Readable() {
		for _, row := range spec.Errors.Rows {
			if row == nil {
				continue
			}
			if row.Disabled {
				disabled[row.ID] = true
				continue
			}
			own = append(own, row)
			ownByID[row.ID] = row
		}
	}
	if !spec.Errors.Inherits() {
		return own
	}

	parents := make([][]*spectypes.ErrorRow, 0, len(spec.Imports))
	inherited := map[string]bool{}
	for _, parent := range spec.Imports {
		rows := effectiveErrorRows(parent, catalog, visiting)
		parents = append(parents, rows)
		for _, row := range rows {
			inherited[row.ID] = true
		}
	}
	var rows []*spectypes.ErrorRow
	seen := map[string]bool{}
	for _, row := range own {
		if !inherited[row.ID] {
			rows = append(rows, row)
			seen[row.ID] = true
		}
	}
	for _, parentRows := range parents {
		for _, row := range parentRows {
			if seen[row.ID] || disabled[row.ID] {
				continue
			}
			seen[row.ID] = true
			if replacement, ok := ownByID[row.ID]; ok {
				row = replacement
			}
			rows = append(rows, row)
		}
	}
	return rows
}

// familyRowDifferences compares, for every enabled spec and every interface it serves, the verdicts
// its effective rows give with the verdicts its family's rows on main give. It returns one line per
// difference, sorted. Disabled specs are left out: no router serves them (Appendix B's five
// disabled Cosmos roots).
func familyRowDifferences(t *testing.T, catalog map[string]spectypes.Spec) []string {
	t.Helper()
	ctx := ReplyContext{Method: "family_check_probe"}
	differences := map[string]bool{}
	pairs, probes := 0, 0
	defer func() { t.Logf("family check: %d chain-interface pairs, %d replies compared", pairs, probes) }()
	for _, index := range slices.Sorted(maps.Keys(catalog)) {
		if !catalog[index].Enabled {
			continue
		}
		family, hasFamily := resolveChainFamily(index, catalog, map[string]bool{})
		if !hasFamily {
			family = ChainFamilyUnknown
		}
		rows := effectiveErrorRows(index, catalog, map[string]bool{})
		checked := slices.Contains(stepOneFamilies, family)
		if len(rows) == 0 && !checked {
			continue
		}
		expanded, err := speckeeper.ExpandSpecWithDependencies(catalog, index)
		require.NoError(t, err, "spec %s does not expand", index)
		policy := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}
		for _, apiInterface := range servedInterfaces(expanded) {
			pairs++
			// From the spec: every row this chain reads on this interface gives the family's verdict.
			for _, row := range rows {
				if row.Answer || !row.AppliesToInterface(apiInterface) {
					continue
				}
				for _, record := range recordsMatchingRow(t, row, apiInterface) {
					probes++
					withRows, familyOnly := ClassifyInOrder(policy, family, record, ctx), ClassifyInOrder(nil, family, record, ctx)
					if verdictName(withRows) != verdictName(familyOnly) {
						differences[fmt.Sprintf("%s %s: spec row %s gives %s where the %s family gives %s (reply %s)",
							index, apiInterface, row.ID, verdictName(withRows), family, verdictName(familyOnly), describeRecord(record))] = true
					}
				}
			}
			if !checked {
				continue
			}
			// From the family: every family row this chain gets on this interface has a spec row.
			for position, mapping := range chainErrorMappings[family] {
				if routerStageRow(family, mapping) {
					continue
				}
				for _, record := range recordsMatchingMapping(t, mapping, apiInterface) {
					probes++
					familyOnly := ClassifyInOrder(nil, family, record, ctx)
					if familyOnly.Classified() != mapping.RouterError {
						continue // an earlier row decides this reply on main; not this family row's
					}
					withRows := ClassifyInOrder(policy, family, record, ctx)
					switch {
					case withRows.Stage != StageSpecRow && withRows.Stage != StageXRPFirst:
						differences[fmt.Sprintf("%s %s: the %s family's row %d (%s) has no spec row (reply %s)",
							index, apiInterface, family, position, mapping.RouterError.Name, describeRecord(record))] = true
					case verdictName(withRows) != mapping.RouterError.Name:
						differences[fmt.Sprintf("%s %s: the %s family's row %d gives %s where the spec gives %s (reply %s)",
							index, apiInterface, family, position, mapping.RouterError.Name, verdictName(withRows), describeRecord(record))] = true
					}
				}
			}
		}
	}
	return slices.Sorted(maps.Keys(differences))
}

// servedInterfaces are the interfaces of an expanded spec's enabled collections, sorted.
func servedInterfaces(spec *spectypes.Spec) []string {
	served := map[string]bool{}
	for _, collection := range spec.ApiCollections {
		if collection.Enabled {
			served[collection.CollectionData.ApiInterface] = true
		}
	}
	return slices.Sorted(maps.Keys(served))
}

// verdictName is the verdict's registry name, or the row's class when a spec row decided with a
// class of its own.
func verdictName(verdict Verdict) string {
	if verdict.RouterError == nil && verdict.Row != nil {
		return "class " + verdict.Row.Class + "/" + verdict.Row.EffectiveReason()
	}
	return verdict.Classified().Name
}

func describeRecord(record ErrorRecord) string {
	return fmt.Sprintf("code=%v text=%q", record.Code, record.Text)
}

// bodyCodeReachesRecord reports whether a reply's own code reaches the record on apiInterface
// without a shape: the JSON-RPC and Tendermint error object's code (§3.1).
func bodyCodeReachesRecord(apiInterface string) bool {
	return apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC
}

// probeRecord is an error reply on apiInterface carrying code and text, with the status a reply of
// that kind arrives under.
func probeRecord(apiInterface string, code any, text string) ErrorRecord {
	record := ErrorRecord{Interface: apiInterface, Code: code, Text: text, Status: 200}
	switch apiInterface {
	case spectypes.APIInterfaceGrpc:
		record.Status, record.GRPCCode = 2, 2
	case spectypes.APIInterfaceRest:
		record.Status = 500
	}
	return record
}

// recordsMatchingRow are replies on apiInterface that row matches: its code, and its phrase or a
// string its regex matches. A row with a code reads a body code, which reaches the record only on
// JSON-RPC and Tendermint (§3.1), so it gives no reply elsewhere.
func recordsMatchingRow(t *testing.T, row *spectypes.ErrorRow, apiInterface string) []ErrorRecord {
	t.Helper()
	var code any
	if row.HasCode() {
		if !bodyCodeReachesRecord(apiInterface) {
			return nil
		}
		decoder := json.NewDecoder(strings.NewReader(string(row.Code)))
		decoder.UseNumber()
		require.NoError(t, decoder.Decode(&code), "row %s: code %s", row.ID, row.Code)
	}
	texts := []string{"family check probe"}
	switch {
	case row.Contains != "":
		texts = []string{row.Contains}
	case row.Regex != "":
		texts = regexSamples(t, row.Regex)
	}
	records := make([]ErrorRecord, 0, len(texts))
	for _, text := range texts {
		record := probeRecord(apiInterface, code, text)
		if row.EffectiveField() == spectypes.ErrorRowFieldDetail {
			detail, err := json.Marshal(text)
			require.NoError(t, err)
			record.Detail, record.Text = detail, "family check probe"
		}
		records = append(records, record)
	}
	return records
}

// recordsMatchingMapping are replies on apiInterface that a family row matches. A code row reads
// the body code, so it gives replies on JSON-RPC and Tendermint only (ClassifyRecord reads a REST
// or gRPC status as the code there).
func recordsMatchingMapping(t *testing.T, mapping errorMapping, apiInterface string) []ErrorRecord {
	t.Helper()
	switch matcher := mapping.Matcher.(type) {
	case codeEqualsMatcher:
		if !bodyCodeReachesRecord(apiInterface) {
			return nil
		}
		return []ErrorRecord{probeRecord(apiInterface, json.Number(strconv.Itoa(matcher.code)), "family check probe")}
	case codeAndMessageMatcher:
		if !bodyCodeReachesRecord(apiInterface) {
			return nil
		}
		return []ErrorRecord{probeRecord(apiInterface, json.Number(strconv.Itoa(matcher.code)), matcher.substring)}
	case messageContainsMatcher:
		return []ErrorRecord{probeRecord(apiInterface, nil, matcher.substring)}
	case messageRegexMatcher:
		samples := regexSamples(t, matcher.re.String())
		records := make([]ErrorRecord, 0, len(samples))
		for _, sample := range samples {
			records = append(records, probeRecord(apiInterface, nil, sample))
		}
		return records
	default:
		t.Errorf("the family check cannot build a reply for a %T row: teach recordsMatchingMapping its shape", mapping.Matcher)
		return nil
	}
}

// regexSamples are strings pattern matches: one per alternative, with every optional part left
// out and every repeat taken at its minimum. Each is checked against the pattern; a pattern this
// cannot sample fails the test rather than going unchecked.
func regexSamples(t *testing.T, pattern string) []string {
	t.Helper()
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	require.NoError(t, err, "regex %q", pattern)
	compiled := regexp.MustCompile(pattern)
	var samples []string
	for _, sample := range sampleRegex(parsed.Simplify(), 64) {
		if compiled.MatchString(sample) {
			samples = append(samples, sample)
		}
	}
	require.NotEmpty(t, samples, "the family check found no string regex %q matches", pattern)
	return samples
}

func sampleRegex(re *syntax.Regexp, limit int) []string {
	switch re.Op {
	case syntax.OpLiteral:
		return []string{string(re.Rune)}
	case syntax.OpCharClass:
		if len(re.Rune) > 0 {
			return []string{string(re.Rune[0])}
		}
		return []string{""}
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		return []string{"a"}
	case syntax.OpCapture, syntax.OpPlus:
		return sampleRegex(re.Sub[0], limit)
	case syntax.OpRepeat:
		samples := []string{""}
		for range re.Min {
			samples = crossSamples(samples, sampleRegex(re.Sub[0], limit), limit)
		}
		return samples
	case syntax.OpConcat:
		samples := []string{""}
		for _, sub := range re.Sub {
			samples = crossSamples(samples, sampleRegex(sub, limit), limit)
		}
		return samples
	case syntax.OpAlternate:
		var samples []string
		for _, sub := range re.Sub {
			samples = append(samples, sampleRegex(sub, limit)...)
		}
		if len(samples) > limit {
			samples = samples[:limit]
		}
		return samples
	default: // star, quest, anchors, word boundaries, empty: leave them out
		return []string{""}
	}
}

func crossSamples(prefixes, suffixes []string, limit int) []string {
	var samples []string
	for _, prefix := range prefixes {
		for _, suffix := range suffixes {
			samples = append(samples, prefix+suffix)
			if len(samples) == limit {
				return samples
			}
		}
	}
	return samples
}

// TestLavaSpecRowsMatchTheRouterFamilies holds lava-specs main to PRD §8.2's family check: every
// enabled chain's spec rows give, on every interface it serves, the verdicts its family's rows on
// main give, apart from the rows that stay in router code (routerStageRow). It fails on a lava-specs
// change that gives a chain rows its family doesn't have or takes some away, until the switch
// deletes the family tables (MAG-5607). Like TestEveryLavaSpecHasAChainFamily it reads
// LAVA_SPECS_DIR, which the lava-specs chain families workflow sets, and skips without it.
func TestLavaSpecRowsMatchTheRouterFamilies(t *testing.T) {
	dir := os.Getenv("LAVA_SPECS_DIR")
	if dir == "" {
		require.Empty(t, os.Getenv("LAVA_SPECS_REQUIRED"), "LAVA_SPECS_DIR is unset: the lava-specs chain families workflow checks lava-specs out for this test")
		t.Skip("LAVA_SPECS_DIR is unset; point it at a lava-specs checkout to check its specs")
	}
	files, err := filepath.Glob(filepath.Join(dir, "*.json"))
	require.NoError(t, err)
	catalog := map[string]spectypes.Spec{}
	for _, file := range files {
		specs, err := speckeeper.GetAllSpecsFromFile(file)
		if err != nil {
			t.Logf("skipped, as the router skips it: %v", err)
			continue
		}
		maps.Copy(catalog, specs)
	}
	require.NotEmpty(t, catalog, "no spec found in %s", dir)

	withRows := 0
	for index := range catalog {
		if catalog[index].Errors.Readable() && len(catalog[index].Errors.Rows) > 0 {
			withRows++
		}
	}
	require.NotZero(t, withRows, "no lava-specs spec carries error rows: the family check would compare nothing")

	if differences := familyRowDifferences(t, catalog); len(differences) > 0 {
		t.Errorf("%d differences between lava-specs error rows and the rows each chain's family gives it on main (PRD §8.2). "+
			"Fix the spec rows or the family table, or declare the difference in routerStageRow:\n  %s",
			len(differences), strings.Join(differences, "\n  "))
	}
}

// familyCheckRow is a spec row for the synthetic catalogs below.
func familyCheckRow(id string, code int, errorName string) *spectypes.ErrorRow {
	return &spectypes.ErrorRow{
		ID: id, Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage(strconv.Itoa(code)), Error: errorName,
	}
}

// familyCheckSpec is an enabled spec serving jsonrpc, with rows (nil for no section).
func familyCheckSpec(index string, imports []string, rows []*spectypes.ErrorRow) spectypes.Spec {
	spec := spectypes.Spec{
		Index: index, Name: index, Enabled: true, Imports: imports,
		ApiCollections: []*spectypes.ApiCollection{{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, Type: "POST"},
		}},
	}
	if rows != nil {
		spec.Errors = &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}
	}
	return spec
}

// starknetRowsFromTheFamily are spec rows equal to the Starknet family table on main, which is all
// code rows.
func starknetRowsFromTheFamily(t *testing.T) []*spectypes.ErrorRow {
	t.Helper()
	var rows []*spectypes.ErrorRow
	for position, mapping := range chainErrorMappings[ChainFamilyStarknet] {
		matcher, ok := mapping.Matcher.(codeEqualsMatcher)
		require.True(t, ok, "the Starknet table gained a %T row: build it here", mapping.Matcher)
		rows = append(rows, familyCheckRow(fmt.Sprintf("starknet.row_%d", position), matcher.code, mapping.RouterError.Name))
	}
	require.NotEmpty(t, rows)
	return rows
}

// The check itself, on catalogs built here, so the required unit tests prove it can fail without a
// lava-specs checkout.
func TestFamilyCheck_PassesWhenTheSpecCarriesTheFamilyTable(t *testing.T) {
	catalog := map[string]spectypes.Spec{
		"STRK":  familyCheckSpec("STRK", nil, starknetRowsFromTheFamily(t)),
		"STRKS": familyCheckSpec("STRKS", []string{"STRK"}, nil),
	}
	assert.Empty(t, familyRowDifferences(t, catalog))
}

func TestFamilyCheck_ARowTakenAwayFailsOnEveryChainThatInheritsIt(t *testing.T) {
	rows := starknetRowsFromTheFamily(t)
	catalog := map[string]spectypes.Spec{
		"STRK":  familyCheckSpec("STRK", nil, rows[1:]),
		"STRKS": familyCheckSpec("STRKS", []string{"STRK"}, nil),
	}
	differences := familyRowDifferences(t, catalog)
	require.Len(t, differences, 2, "%v", differences)
	for i, index := range []string{"STRK", "STRKS"} {
		assert.True(t, strings.HasPrefix(differences[i], index+" jsonrpc: the Starknet family's row 0"), differences[i])
		assert.Contains(t, differences[i], "has no spec row")
	}
}

func TestFamilyCheck_ARowWithAnotherVerdictFails(t *testing.T) {
	rows := starknetRowsFromTheFamily(t)
	changed := *rows[0]
	changed.Error = RouterErrorChainBlockNotFound.Name
	if rows[0].Error == changed.Error {
		changed.Error = RouterErrorChainTxNotFound.Name
	}
	rows[0] = &changed
	catalog := map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)}
	differences := familyRowDifferences(t, catalog)
	require.NotEmpty(t, differences)
	assert.Contains(t, strings.Join(differences, "\n"), "STRK jsonrpc: spec row "+changed.ID+" gives "+changed.Error)
}

// A chain of another family that inherits a family's rows through a second import gains verdicts
// its own family doesn't give: CANTO's case, which "inherit": false closes.
func TestFamilyCheck_RowsReachingAChainOfAnotherFamilyFailUntilItStopsInheriting(t *testing.T) {
	strk := familyCheckSpec("STRK", nil, starknetRowsFromTheFamily(t))
	gainer := familyCheckSpec("EVMSTARK", []string{"ETH1", "STRK"}, nil)
	catalog := map[string]spectypes.Spec{
		"ETH1": familyCheckSpec("ETH1", nil, nil), "STRK": strk, "EVMSTARK": gainer,
	}
	differences := familyRowDifferences(t, catalog)
	require.NotEmpty(t, differences)
	for _, difference := range differences {
		assert.True(t, strings.HasPrefix(difference, "EVMSTARK jsonrpc: spec row starknet.row_"), difference)
		assert.Contains(t, difference, "where the EVM family gives")
	}

	off := false
	gainer.Errors = &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Inherit: &off}
	catalog["EVMSTARK"] = gainer
	assert.Empty(t, familyRowDifferences(t, catalog))
}

func TestFamilyCheck_ADisabledSpecIsNotChecked(t *testing.T) {
	rows := starknetRowsFromTheFamily(t)
	strk := familyCheckSpec("STRK", nil, rows[1:])
	strk.Enabled = false
	assert.Empty(t, familyRowDifferences(t, map[string]spectypes.Spec{"STRK": strk}))
}

// PRD §2.5's order: the child's new rows first, then the parents' rows in the parents' order, a
// replaced row in the parent row's place, a disabled one dropped, a diamond's rows once.
func TestEffectiveErrorRows_FollowsTheInheritanceOrder(t *testing.T) {
	a, b, c := familyCheckRow("x.a", 1, "A"), familyCheckRow("x.b", 2, "B"), familyCheckRow("x.c", 3, "C")
	b2, d := familyCheckRow("x.b", 22, "B2"), familyCheckRow("x.d", 4, "D")
	off := &spectypes.ErrorRow{ID: "x.c", Disabled: true}
	catalog := map[string]spectypes.Spec{
		"ROOT":  familyCheckSpec("ROOT", nil, []*spectypes.ErrorRow{a, b, c}),
		"MID":   familyCheckSpec("MID", []string{"ROOT"}, nil),
		"CHILD": familyCheckSpec("CHILD", []string{"ROOT", "MID"}, []*spectypes.ErrorRow{b2, d, off}),
	}
	ids := func(rows []*spectypes.ErrorRow) []string {
		out := make([]string, 0, len(rows))
		for _, row := range rows {
			out = append(out, fmt.Sprintf("%s:%s", row.ID, row.Error))
		}
		return out
	}
	assert.Equal(t, []string{"x.d:D", "x.a:A", "x.b:B2"}, ids(effectiveErrorRows("CHILD", catalog, map[string]bool{})))
	assert.Equal(t, []string{"x.a:A", "x.b:B", "x.c:C"}, ids(effectiveErrorRows("MID", catalog, map[string]bool{})))

	off2 := false
	child := catalog["CHILD"]
	child.Errors.Inherit = &off2
	catalog["CHILD"] = child
	assert.Equal(t, []string{"x.b:B2", "x.d:D"}, ids(effectiveErrorRows("CHILD", catalog, map[string]bool{})))
}

func TestRegexSamplesMatchTheirPattern(t *testing.T) {
	for _, pattern := range []string{`^(?:HTTP \d+: )?tooBusy`, `te[fmlr][A-Z][A-Z0-9_]*`, `(?i)ledger (not found|unknown)`, `^a{2,3}b+$`} {
		samples := regexSamples(t, pattern)
		sort.Strings(samples)
		for _, sample := range samples {
			assert.Regexp(t, pattern, sample)
		}
	}
}
