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
// family rows on main give it. Step 1 copied six family tables (stepOneFamilies) into their root
// specs, and this keeps the two equal while both exist.
//
// Every comparison runs the router's own order (ClassifyInOrder) on the same reply twice: once with
// the chain's effective policy and once with none, which is main's verdict. The replies cover what
// a row can be narrowed by: each code a row or a family row reads (where a code can reach the
// record), each phrase or regex sample, and each code with each phrase, so a reordered row shows;
// on reads and writes, under each status the interface answers with and any a row names, for the
// generic method and every method a row names. Two kinds of difference fail:
//   - a reply whose verdict differs (a spec row the family doesn't have, or one that runs before
//     the family's);
//   - a family row that decides a reply on main where no spec row does (PRD §8.2: counted at the
//     family stage, even when a transport row would give the same final verdict).

// stageDecidedRefusal stands for the router stage the ten Cosmos broadcast refusal rows become,
// ahead of the spec rows (MAG-5606, decided 2026-11-29). ClassifyInOrder doesn't run that stage
// yet; the check runs it, so it compares the order the router is to have.
const stageDecidedRefusal Stage = 100

// routerStageRow reports whether a family-table entry stays in router code by design, so no spec
// row is expected for it:
//   - the ten Cosmos broadcast refusal rows (cosmosTxRefusalRows), which the family table starts
//     with: transport rows on JSON-RPC and gRPC too, and the decided stage ahead of the spec rows;
//   - XRP's te[fmlr] catch-all, one of the four XRP rows PRD §5.5 keeps in code (the other three
//     are xrpFirstRows, which run ahead of the spec rows and never reach this comparison).
//
// TestFamilyCheck_DeclaresExactlyTheRouterStageRows pins the count.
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

// decidedRefusal is the verdict the decided refusal stage gives record, if one of the ten rows
// matches the text the router's rows read (ClassifyRecord's message).
func decidedRefusal(family ChainFamily, record ErrorRecord) (*RouterError, bool) {
	if family != ChainFamilyCosmosSDK {
		return nil, false
	}
	message := record.Text
	code := record.Status
	if ApiInterfaceToTransport(record.Interface) == TransportJsonRPC {
		if bodyCode, ok := record.IntCode(); ok && bodyCode != 0 {
			code = bodyCode
		}
		if record.Status != 0 && !IsSuccessStatus(record.Status) {
			message = fmt.Sprintf("HTTP %d: %s", record.Status, message)
		}
	}
	lowered := strings.ToLower(message)
	for _, refusal := range cosmosTxRefusalRows {
		if matchMapping(refusal.Matcher, code, message, lowered) {
			return refusal.RouterError, true
		}
	}
	return nil, false
}

// classifyWithPolicy is the router's order with the chain's policy, the decided refusal stage
// included.
func classifyWithPolicy(policy *spectypes.ErrorsSection, family ChainFamily, record ErrorRecord, ctx ReplyContext) Verdict {
	if ctx.ConnectionError == nil && record.Status != httpTooManyRequests {
		if refusal, ok := decidedRefusal(family, record); ok {
			return Verdict{Stage: stageDecidedRefusal, RouterError: refusal}
		}
	}
	return ClassifyInOrder(policy, family, record, ctx)
}

// effectivePolicy is what a chain's spec gives it after PRD §2.5, or why it runs on the router's
// own rules instead.
type effectivePolicy struct {
	rows   []*spectypes.ErrorRow
	shapes []*spectypes.ErrorShape
	// fallback says why the chain runs on the router's own rules (§2.1, §5.6): its section, or a
	// parent's, can't be read. Empty when it doesn't.
	fallback string
	// graphErrors are §2.5's: what the router refuses to resolve.
	graphErrors []string
}

// resolveEffectivePolicy follows §2.5: the spec's new rows (ids no parent has) in file order, then
// each parent's rows in the parents' order, a row the spec replaces by id in the parent row's
// place and one it disables dropped; shapes the same way. "inherit": false drops the parents' rows
// only. A diamond yields one copy at first occurrence. A section the router can't read, its own or
// a parent's, puts the chain on the router's own rules.
func resolveEffectivePolicy(index string, catalog map[string]spectypes.Spec, visiting map[string]bool) effectivePolicy {
	spec, ok := catalog[index]
	if !ok {
		return effectivePolicy{}
	}
	if visiting[index] {
		return effectivePolicy{graphErrors: []string{"import cycle through " + index}}
	}
	visiting[index] = true
	defer delete(visiting, index)

	var policy effectivePolicy
	if spec.Errors != nil && !spec.Errors.Readable() {
		policy.fallback = fmt.Sprintf("%s's errors section can't be read (schema_version %d)", index, spec.Errors.SchemaVersion)
	}
	parents := make([]effectivePolicy, 0, len(spec.Imports))
	for _, parent := range spec.Imports {
		resolved := resolveEffectivePolicy(parent, catalog, visiting)
		policy.graphErrors = append(policy.graphErrors, resolved.graphErrors...)
		if resolved.fallback != "" && policy.fallback == "" {
			policy.fallback = resolved.fallback
		}
		parents = append(parents, resolved)
	}
	if policy.fallback != "" {
		return effectivePolicy{fallback: policy.fallback, graphErrors: policy.graphErrors}
	}

	var ownRows []*spectypes.ErrorRow
	var ownShapes []*spectypes.ErrorShape
	if spec.Errors != nil {
		ownRows, ownShapes = spec.Errors.Rows, spec.Errors.Shapes
	}
	parentRows := make([][]*spectypes.ErrorRow, len(parents))
	parentShapes := make([][]*spectypes.ErrorShape, len(parents))
	for i, parent := range parents {
		parentRows[i], parentShapes[i] = parent.rows, parent.shapes
	}
	rowID := func(row *spectypes.ErrorRow) string { return row.ID }
	rowDisabled := func(row *spectypes.ErrorRow) bool { return row.Disabled }
	shapeID := func(shape *spectypes.ErrorShape) string { return shape.ID }
	shapeDisabled := func(shape *spectypes.ErrorShape) bool { return shape.Disabled }

	var rowErrors, shapeErrors []string
	policy.rows, rowErrors = mergeByID(index, "row", ownRows, parentRows, spec.Errors.Inherits(), rowID, rowDisabled)
	policy.shapes, shapeErrors = mergeByID(index, "shape", ownShapes, parentShapes, true, shapeID, shapeDisabled)
	policy.graphErrors = append(policy.graphErrors, rowErrors...)
	policy.graphErrors = append(policy.graphErrors, shapeErrors...)

	classes := map[string]string{}
	for _, row := range policy.rows {
		if row.Error == "" || row.Answer {
			continue
		}
		class := row.Class + "/" + row.EffectiveReason()
		if seen, ok := classes[row.Error]; ok && seen != class {
			policy.graphErrors = append(policy.graphErrors, fmt.Sprintf("%s: %s has two classes in the chain's rows (%s and %s)", index, row.Error, seen, class))
		}
		classes[row.Error] = class
	}
	return policy
}

// mergeByID is §2.5's merge for one list (rows or shapes), with its graph errors: a duplicate
// local id, a disabling entry naming no inherited id, and an id two parents define differently
// that the spec neither replaces nor disables. keepParents false ("inherit": false) keeps only the
// spec's own items; the parents' ids still count for the checks.
func mergeByID[T any](index, kind string, own []T, parents [][]T, keepParents bool, idOf func(T) string, disabledOf func(T) bool) ([]T, []string) {
	var graphErrors []string
	ownByID := map[string]T{}
	disabled := map[string]bool{}
	var ownLive []T
	for _, item := range own {
		id := idOf(item)
		if _, dup := ownByID[id]; dup || disabled[id] {
			graphErrors = append(graphErrors, fmt.Sprintf("%s: duplicate local %s id %s", index, kind, id))
			continue
		}
		if disabledOf(item) {
			disabled[id] = true
			continue
		}
		ownByID[id] = item
		ownLive = append(ownLive, item)
	}
	inherited := map[string]T{}
	for _, list := range parents {
		for _, item := range list {
			id := idOf(item)
			if first, ok := inherited[id]; ok {
				_, replaced := ownByID[id]
				if !replaced && !disabled[id] && !sameJSON(first, item) {
					graphErrors = append(graphErrors, fmt.Sprintf("%s: two parents define %s %s differently; replace or disable it", index, kind, id))
				}
				continue
			}
			inherited[id] = item
		}
	}
	for id := range disabled {
		if _, ok := inherited[id]; !ok {
			graphErrors = append(graphErrors, fmt.Sprintf("%s: disables %s %s, which no parent gives", index, kind, id))
		}
	}
	slices.Sort(graphErrors)
	if !keepParents {
		return ownLive, graphErrors
	}
	var merged []T
	seen := map[string]bool{}
	for _, item := range ownLive {
		if _, isInherited := inherited[idOf(item)]; !isInherited {
			merged = append(merged, item)
			seen[idOf(item)] = true
		}
	}
	for _, list := range parents {
		for _, item := range list {
			id := idOf(item)
			if seen[id] || disabled[id] {
				continue
			}
			seen[id] = true
			if replacement, ok := ownByID[id]; ok {
				item = replacement
			}
			merged = append(merged, item)
		}
	}
	return merged, graphErrors
}

func sameJSON(a, b any) bool {
	left, errLeft := json.Marshal(a)
	right, errRight := json.Marshal(b)
	return errLeft == nil && errRight == nil && string(left) == string(right)
}

// probeContext is what a reply is compared under besides its record: the request's method and
// whether it is a write, and the status the reply carried.
type probeContext struct {
	method   string
	isWrite  bool
	status   int
	grpcCode int
}

func (c probeContext) String() string {
	scope := "read"
	if c.isWrite {
		scope = "write"
	}
	return fmt.Sprintf("%s %s, status %d", scope, c.method, c.status)
}

const familyCheckMethod = "family_check_probe"

// interfaceStatuses are the statuses a reply on apiInterface is probed under: a success and a
// failure the interface answers with (gRPC: UNKNOWN and INTERNAL).
func interfaceStatuses(apiInterface string) [][2]int {
	switch apiInterface {
	case spectypes.APIInterfaceGrpc:
		return [][2]int{{2, 2}, {13, 13}}
	case spectypes.APIInterfaceRest:
		return [][2]int{{400, 0}, {500, 0}}
	case spectypes.APIInterfaceGraphQL:
		return [][2]int{{200, 0}}
	default:
		return [][2]int{{200, 0}, {500, 0}}
	}
}

// probeContexts are the contexts a chain's replies on apiInterface are compared under: reads and
// writes, every status of the interface and every status a row names, the generic method and every
// method a row names.
func probeContexts(apiInterface string, rows []*spectypes.ErrorRow) []probeContext {
	statuses := interfaceStatuses(apiInterface)
	methods := []string{familyCheckMethod}
	for _, row := range rows {
		if row.Answer || !row.AppliesToInterface(apiInterface) {
			continue
		}
		for _, method := range row.Methods {
			if !slices.Contains(methods, method) {
				methods = append(methods, method)
			}
		}
		if len(row.Status) > 0 {
			var status any
			if json.Unmarshal(row.Status, &status) == nil {
				switch value := status.(type) {
				case float64:
					grpcCode := 0
					if apiInterface == spectypes.APIInterfaceGrpc {
						grpcCode = 2 // a number on grpc is a gateway's HTTP status (D12)
					}
					statuses = append(statuses, [2]int{int(value), grpcCode})
				case string:
					if code, ok := GRPCStatusCodeNamed(value); ok {
						statuses = append(statuses, [2]int{code, code})
					}
				}
			}
		}
	}
	var contexts []probeContext
	for _, method := range methods {
		for _, isWrite := range []bool{false, true} {
			for _, status := range statuses {
				contexts = append(contexts, probeContext{method: method, isWrite: isWrite, status: status[0], grpcCode: status[1]})
			}
		}
	}
	return contexts
}

// codeReachesRecord reports whether a reply's own code reaches the record on apiInterface (§3.1):
// the JSON-RPC and Tendermint error object's code and GraphQL's extensions.code always; on REST
// and gRPC only through a shape that points at one.
func codeReachesRecord(apiInterface string, shapes []*spectypes.ErrorShape) bool {
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC, spectypes.APIInterfaceGraphQL:
		return true
	}
	for _, shape := range shapes {
		if shape.Interface == apiInterface && shape.Code != "" {
			return true
		}
	}
	return false
}

// probeInputs are the codes and texts a chain's replies on apiInterface are built from: every
// code and text its rows and its family's rows read, the decided refusal texts and each of them
// before each phrase, and the generic text.
func probeInputs(t *testing.T, family ChainFamily, rows []*spectypes.ErrorRow, apiInterface string, codeReaches bool) (codes []any, texts []string) {
	t.Helper()
	codeKeys := map[string]bool{}
	addCode := func(code any) {
		key := fmt.Sprintf("%T:%v", code, code)
		if !codeKeys[key] {
			codeKeys[key] = true
			codes = append(codes, code)
		}
	}
	textKeys := map[string]bool{}
	addText := func(text string) {
		if !textKeys[text] {
			textKeys[text] = true
			texts = append(texts, text)
		}
	}
	addCode(nil)
	addText("family check probe")
	var phrases []string
	for _, row := range rows {
		if row.Answer || !row.AppliesToInterface(apiInterface) {
			continue
		}
		if row.HasCode() && codeReaches {
			addCode(decodeRowCode(t, row))
		}
		for _, text := range rowTexts(t, row) {
			addText(text)
			phrases = append(phrases, text)
		}
	}
	for _, mapping := range chainErrorMappings[family] {
		code, mappingTexts := mappingInputs(t, mapping)
		if code != nil && codeReaches && apiInterface != spectypes.APIInterfaceGraphQL {
			addCode(json.Number(strconv.Itoa(*code)))
		}
		for _, text := range mappingTexts {
			addText(text)
			if !routerStageRow(family, mapping) {
				phrases = append(phrases, text)
			}
		}
	}
	if family == ChainFamilyCosmosSDK {
		for _, refusal := range cosmosTxRefusalRows {
			_, refusalTexts := mappingInputs(t, refusal)
			for _, refusalText := range refusalTexts {
				for _, phrase := range phrases {
					addText(refusalText + ": " + phrase)
				}
			}
		}
	}
	return codes, texts
}

func decodeRowCode(t *testing.T, row *spectypes.ErrorRow) any {
	t.Helper()
	var code any
	decoder := json.NewDecoder(strings.NewReader(string(row.Code)))
	decoder.UseNumber()
	require.NoError(t, decoder.Decode(&code), "row %s: code %s", row.ID, row.Code)
	return code
}

// rowTexts are texts row's contains or regex matches; none for a row that matches no text.
func rowTexts(t *testing.T, row *spectypes.ErrorRow) []string {
	t.Helper()
	switch {
	case row.Contains != "":
		return []string{row.Contains}
	case row.Regex != "":
		return regexSamples(t, row.Regex)
	}
	return nil
}

// mappingInputs are the code and texts a family row reads.
func mappingInputs(t *testing.T, mapping errorMapping) (*int, []string) {
	t.Helper()
	switch matcher := mapping.Matcher.(type) {
	case codeEqualsMatcher:
		return &matcher.code, nil
	case codeAndMessageMatcher:
		return &matcher.code, []string{matcher.substring}
	case messageContainsMatcher:
		return nil, []string{matcher.substring}
	case messageRegexMatcher:
		return nil, regexSamples(t, matcher.re.String())
	default:
		t.Errorf("the family check cannot read a %T row: teach mappingInputs its shape", mapping.Matcher)
		return nil, nil
	}
}

// probeRecord is an error reply on apiInterface with code and text, under the context's status.
func probeRecord(apiInterface string, code any, text string, context probeContext) ErrorRecord {
	record := ErrorRecord{Interface: apiInterface, Code: code, Text: text, Status: context.status}
	if apiInterface == spectypes.APIInterfaceGrpc {
		record.GRPCCode = context.grpcCode
	}
	return record
}

// familyRowDifferences compares, for every enabled spec and every interface it serves, the verdicts
// its effective policy gives with the verdicts its family's rows on main give. It returns one line
// per difference, sorted. Disabled specs are left out: no router serves them (Appendix B's five
// disabled Cosmos roots). A chain whose section, or a parent's, can't be read runs on the router's
// own rules, which give the family's verdicts; it is logged, not compared.
func familyRowDifferences(t *testing.T, catalog map[string]spectypes.Spec) []string {
	t.Helper()
	// One line per chain, interface and row, with the first reply that showed it.
	differences := map[string]string{}
	pairs, replies := 0, 0
	defer func() { t.Logf("family check: %d chain-interface pairs, %d replies compared", pairs, replies) }()
	noteKeyed := func(key, format string, args ...any) {
		if _, seen := differences[key]; !seen {
			differences[key] = fmt.Sprintf(format, args...)
		}
	}
	note := func(format string, args ...any) {
		line := fmt.Sprintf(format, args...)
		noteKeyed(line, "%s", line)
	}

	for _, index := range slices.Sorted(maps.Keys(catalog)) {
		if !catalog[index].Enabled {
			continue
		}
		family, hasFamily := resolveChainFamily(index, catalog, map[string]bool{})
		if !hasFamily {
			family = ChainFamilyUnknown
		}
		resolved := resolveEffectivePolicy(index, catalog, map[string]bool{})
		for _, graphError := range resolved.graphErrors {
			note("%s: PRD §2.5 graph error: %s", index, graphError)
		}
		if resolved.fallback != "" {
			t.Logf("%s runs on the router's own rules: %s", index, resolved.fallback)
			continue
		}
		checked := slices.Contains(stepOneFamilies, family)
		if len(resolved.rows) == 0 && !checked {
			continue
		}
		expanded, err := speckeeper.ExpandSpecWithDependencies(catalog, index)
		if err != nil {
			note("%s: does not expand, so it was not compared: %v", index, err)
			continue
		}
		for _, row := range resolved.rows {
			if row.Answer {
				note("%s: answer row %s has no counterpart in the %s family's rows on main", index, row.ID, family)
			}
		}
		policy := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: resolved.rows, Shapes: resolved.shapes}
		for _, apiInterface := range servedInterfaces(expanded) {
			pairs++
			reaches := codeReachesRecord(apiInterface, resolved.shapes)
			contexts := probeContexts(apiInterface, resolved.rows)

			// Every reply: the same verdict with the chain's rows as with its family's.
			codes, texts := probeInputs(t, family, resolved.rows, apiInterface, reaches)
			for _, context := range contexts {
				ctx := ReplyContext{Method: context.method, IsWrite: context.isWrite}
				for _, code := range codes {
					for _, text := range texts {
						record := probeRecord(apiInterface, code, text, context)
						replies++
						withRows := classifyWithPolicy(policy, family, record, ctx)
						familyOnly := ClassifyInOrder(nil, family, record, ctx)
						if verdictName(withRows) != verdictName(familyOnly) {
							decidedBy := "the router"
							if withRows.Row != nil {
								decidedBy = "spec row " + withRows.Row.ID
							}
							noteKeyed(strings.Join([]string{index, apiInterface, decidedBy, verdictName(withRows), verdictName(familyOnly)}, "|"),
								"%s %s: %s gives %s where the %s family gives %s (for example %s, reply %s)",
								index, apiInterface, decidedBy, verdictName(withRows), family, verdictName(familyOnly), context, describeRecord(record))
						}
					}
				}
			}
			if !checked {
				continue
			}

			// Every family row: where it decides a reply on main, a spec row decides it too.
			for position, mapping := range chainErrorMappings[family] {
				if routerStageRow(family, mapping) {
					continue
				}
				code, mappingTexts := mappingInputs(t, mapping)
				if code != nil && !reaches {
					continue // ClassifyRecord reads a REST or gRPC status as the code there
				}
				var recordCode any
				if code != nil {
					recordCode = json.Number(strconv.Itoa(*code))
				}
				if len(mappingTexts) == 0 {
					mappingTexts = []string{"family check probe"}
				}
				for _, context := range contexts {
					ctx := ReplyContext{Method: context.method, IsWrite: context.isWrite}
					for _, text := range mappingTexts {
						record := probeRecord(apiInterface, recordCode, text, context)
						replies++
						familyOnly := ClassifyInOrder(nil, family, record, ctx)
						if familyOnly.Classified() != mapping.RouterError {
							continue // an earlier row decides this reply on main; not this family row's
						}
						withRows := classifyWithPolicy(policy, family, record, ctx)
						if withRows.Stage != StageSpecRow {
							noteKeyed(fmt.Sprintf("%s|%s|family row %d", index, apiInterface, position),
								"%s %s: the %s family's row %d (%s) has no spec row (for example %s, reply %s)",
								index, apiInterface, family, position, mapping.RouterError.Name, context, describeRecord(record))
						}
					}
				}
			}
		}
	}
	return slices.Sorted(maps.Values(differences))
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

// regexSamples are strings pattern matches: one per alternative, with every optional part left
// out and every repeat taken at its minimum. A sample that the pattern doesn't match, or a pattern
// with more alternatives than are sampled, fails the test rather than going unchecked.
func regexSamples(t *testing.T, pattern string) []string {
	t.Helper()
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	require.NoError(t, err, "regex %q", pattern)
	compiled := regexp.MustCompile(pattern)
	const limit = 256
	samples := sampleRegex(parsed.Simplify(), limit+1)
	require.LessOrEqual(t, len(samples), limit, "regex %q has more alternatives than the family check samples", pattern)
	for _, sample := range samples {
		require.True(t, compiled.MatchString(sample), "the family check built %q from regex %q, which it doesn't match: teach sampleRegex the construct", sample, pattern)
	}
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
// LAVA_SPECS_DIR, which the lava-specs chain families workflow sets, and skips without it. It reads
// lava-specs main, not a bundled copy: the router bundles no specs yet (PRD §6, MAG-2673).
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

// familyRowsAsSpecRows are spec rows equal to family's table on main, in its order, the
// router-stage rows left out, reading interfaces.
func familyRowsAsSpecRows(t *testing.T, family ChainFamily, interfaces ...string) []*spectypes.ErrorRow {
	t.Helper()
	var rows []*spectypes.ErrorRow
	for position, mapping := range chainErrorMappings[family] {
		if routerStageRow(family, mapping) {
			continue
		}
		row := &spectypes.ErrorRow{
			ID:        fmt.Sprintf("%s.row_%d", strings.ToLower(family.String()), position),
			Interface: spectypes.InterfaceList(interfaces),
			Error:     mapping.RouterError.Name,
		}
		switch matcher := mapping.Matcher.(type) {
		case codeEqualsMatcher:
			row.Code = json.RawMessage(strconv.Itoa(matcher.code))
		case codeAndMessageMatcher:
			row.Code, row.Contains = json.RawMessage(strconv.Itoa(matcher.code)), matcher.substring
		case messageContainsMatcher:
			row.Contains = matcher.substring
		case messageRegexMatcher:
			row.Regex = matcher.re.String()
		default:
			t.Fatalf("the %s table has a %T row: build it here", family, mapping.Matcher)
		}
		rows = append(rows, row)
	}
	require.NotEmpty(t, rows)
	return rows
}

// familyCheckSpec is an enabled spec serving interfaces (jsonrpc when none), with rows (nil for no
// section).
func familyCheckSpec(index string, imports []string, rows []*spectypes.ErrorRow, interfaces ...string) spectypes.Spec {
	if len(interfaces) == 0 {
		interfaces = []string{spectypes.APIInterfaceJsonRPC}
	}
	spec := spectypes.Spec{Index: index, Name: index, Enabled: true, Imports: imports}
	for _, apiInterface := range interfaces {
		spec.ApiCollections = append(spec.ApiCollections, &spectypes.ApiCollection{
			Enabled:        true,
			CollectionData: spectypes.CollectionData{ApiInterface: apiInterface, Type: "POST"},
		})
	}
	if rows != nil {
		spec.Errors = &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows}
	}
	return spec
}

func familyCheckRow(id string, code int, errorName string) *spectypes.ErrorRow {
	return &spectypes.ErrorRow{
		ID: id, Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Code: json.RawMessage(strconv.Itoa(code)), Error: errorName,
	}
}

func requireDifferenceContaining(t *testing.T, differences []string, parts ...string) {
	t.Helper()
	for _, difference := range differences {
		all := true
		for _, part := range parts {
			all = all && strings.Contains(difference, part)
		}
		if all {
			return
		}
	}
	t.Fatalf("no difference contains %q among:\n  %s", parts, strings.Join(differences, "\n  "))
}

// The check's own cases, on catalogs built here, so the required unit tests prove it can fail
// without a lava-specs checkout. The roots are the real indexes, so each takes its family from
// rootChainFamilies.

func TestFamilyCheck_PassesWhenEachRootCarriesItsFamilyTable(t *testing.T) {
	roots := map[ChainFamily]string{
		ChainFamilyStarknet: "STRK", ChainFamilyBitcoin: "BTC", ChainFamilySolana: "SOLANA",
		ChainFamilyNEAR: "NEAR", ChainFamilyXRP: "XRP",
	}
	for family, root := range roots {
		catalog := map[string]spectypes.Spec{
			root:            familyCheckSpec(root, nil, familyRowsAsSpecRows(t, family, spectypes.APIInterfaceJsonRPC)),
			root + "CHILDX": familyCheckSpec(root+"CHILDX", []string{root}, nil),
		}
		assert.Empty(t, familyRowDifferences(t, catalog), "%s", family)
	}
}

func TestFamilyCheck_ARowTakenAwayFailsOnEveryChainThatInheritsIt(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	catalog := map[string]spectypes.Spec{
		"STRK":  familyCheckSpec("STRK", nil, rows[1:]),
		"STRKS": familyCheckSpec("STRKS", []string{"STRK"}, nil),
	}
	differences := familyRowDifferences(t, catalog)
	requireDifferenceContaining(t, differences, "STRK jsonrpc: the Starknet family's row 0", "has no spec row")
	requireDifferenceContaining(t, differences, "STRKS jsonrpc: the Starknet family's row 0", "has no spec row")
}

func TestFamilyCheck_ARowWithAnotherVerdictFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	changed := *rows[0]
	changed.Error = RouterErrorChainTxNotFound.Name
	if rows[0].Error == changed.Error {
		changed.Error = RouterErrorChainBlockNotFound.Name
	}
	rows[0] = &changed
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)})
	requireDifferenceContaining(t, differences, "STRK jsonrpc: spec row "+changed.ID+" gives "+changed.Error)
}

// Narrowing every row so it reads only reads, only one status or only one method leaves the family
// rows deciding the rest on main: each fails.
func TestFamilyCheck_ANarrowedRowFails(t *testing.T) {
	cases := []struct {
		missing string
		narrow  func(*spectypes.ErrorRow)
	}{
		{"write " + familyCheckMethod, func(row *spectypes.ErrorRow) { row.Scope = spectypes.ErrorRowScopeRead }},
		{"status 500", func(row *spectypes.ErrorRow) { row.Status = json.RawMessage("200") }},
		{"read " + familyCheckMethod, func(row *spectypes.ErrorRow) { row.Methods = []string{"starknet_call"} }},
	}
	for _, tc := range cases {
		rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
		for _, row := range rows {
			tc.narrow(row)
		}
		differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)})
		requireDifferenceContaining(t, differences, "STRK jsonrpc: the Starknet family's row 0", "has no spec row", tc.missing)
	}
}

// Moving a phrase row ahead of the code rows changes the verdict of a reply carrying both:
// bitcoind's -26 with "txn-mempool-conflict" is the family's CHAIN_BITCOIN_VERIFY_REJECTED.
func TestFamilyCheck_AReorderedRowFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyBitcoin, spectypes.APIInterfaceJsonRPC)
	last := rows[len(rows)-1]
	require.Equal(t, "txn-mempool-conflict", last.Contains)
	reordered := append([]*spectypes.ErrorRow{last}, rows[:len(rows)-1]...)
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"BTC": familyCheckSpec("BTC", nil, reordered)})
	requireDifferenceContaining(t, differences, "BTC jsonrpc: spec row "+last.ID+" gives CHAIN_DOUBLE_SPEND", "CHAIN_BITCOIN_VERIFY_REJECTED", "code=-26")
}

// A code row on REST reads a code only where a shape puts one on the record.
func TestFamilyCheck_ARestCodeRowIsComparedWhereAShapePutsTheCodeOnTheRecord(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceRest)
	spec := familyCheckSpec("STRK", nil, rows, spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceRest)
	assert.Empty(t, familyRowDifferences(t, map[string]spectypes.Spec{"STRK": spec}), "without a shape no code reaches a REST record, so the rows are inert there")

	spec.Errors.Shapes = []*spectypes.ErrorShape{{ID: "starknet.rest_code", Interface: spectypes.APIInterfaceRest, Code: "/code"}}
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": spec})
	requireDifferenceContaining(t, differences, "STRK rest: spec row starknet.row_")
}

func TestFamilyCheck_AnAnswerRowFails(t *testing.T) {
	rows := familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)
	present := true
	rows = append(rows, &spectypes.ErrorRow{
		ID: "starknet.not_found_answer", Interface: spectypes.InterfaceList{spectypes.APIInterfaceJsonRPC},
		Answer: true, Methods: []string{"starknet_getBlockWithTxs"}, At: "/result", Present: &present,
		Class: spectypes.ErrorClassC3, Reason: spectypes.ErrorReasonNotFound,
	})
	differences := familyRowDifferences(t, map[string]spectypes.Spec{"STRK": familyCheckSpec("STRK", nil, rows)})
	requireDifferenceContaining(t, differences, "STRK: answer row starknet.not_found_answer")
}

// A chain of another family that inherits a family's rows through a second import gains verdicts
// its own family doesn't give: CANTO's case, which "inherit": false closes.
func TestFamilyCheck_RowsReachingAChainOfAnotherFamilyFailUntilItStopsInheriting(t *testing.T) {
	gainer := familyCheckSpec("EVMSTARK", []string{"ETH1", "STRK"}, nil)
	catalog := map[string]spectypes.Spec{
		"ETH1":     familyCheckSpec("ETH1", nil, nil),
		"STRK":     familyCheckSpec("STRK", nil, familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)),
		"EVMSTARK": gainer,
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

// The Cosmos refusal rows are a router stage ahead of the spec rows (MAG-5606): a refused broadcast
// whose log carries a family phrase keeps the refusal's verdict, so the four phrase rows alone
// match the family.
func TestFamilyCheck_TheCosmosRefusalRowsRunAheadOfTheSpecRows(t *testing.T) {
	interfaces := []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceGrpc, spectypes.APIInterfaceTendermintRPC}
	rows := familyRowsAsSpecRows(t, ChainFamilyCosmosSDK, interfaces...)
	require.Len(t, rows, len(chainErrorMappings[ChainFamilyCosmosSDK])-len(cosmosTxRefusalRows))
	catalog := map[string]spectypes.Spec{
		"COSMOSSDK":  familyCheckSpec("COSMOSSDK", []string{"TENDERMINT"}, rows, interfaces...),
		"TENDERMINT": familyCheckSpec("TENDERMINT", nil, nil, spectypes.APIInterfaceTendermintRPC),
	}
	tendermint := catalog["TENDERMINT"]
	tendermint.Enabled = false // one of the five disabled Cosmos roots, as in lava-specs
	catalog["TENDERMINT"] = tendermint
	assert.Empty(t, familyRowDifferences(t, catalog))

	refused := ErrorRecord{Interface: spectypes.APIInterfaceRest, Status: 400, Text: "cosmos tx refused: code 5, codespace bank: insufficient fee"}
	verdict, ok := decidedRefusal(ChainFamilyCosmosSDK, refused)
	require.True(t, ok)
	assert.Equal(t, ClassifyInOrder(nil, ChainFamilyCosmosSDK, refused, ReplyContext{}).Classified(), verdict)
}

func TestFamilyCheck_ADisabledSpecIsNotChecked(t *testing.T) {
	strk := familyCheckSpec("STRK", nil, familyRowsAsSpecRows(t, ChainFamilyStarknet, spectypes.APIInterfaceJsonRPC)[1:])
	strk.Enabled = false
	assert.Empty(t, familyRowDifferences(t, map[string]spectypes.Spec{"STRK": strk}))
}

func TestFamilyCheck_DeclaresExactlyTheRouterStageRows(t *testing.T) {
	declared := map[ChainFamily]int{}
	for family, mappings := range chainErrorMappings {
		for _, mapping := range mappings {
			if routerStageRow(family, mapping) {
				declared[family]++
			}
		}
	}
	assert.Equal(t, map[ChainFamily]int{ChainFamilyCosmosSDK: len(cosmosTxRefusalRows), ChainFamilyXRP: 1}, declared)
	assert.Len(t, cosmosTxRefusalRows, 10)
}

// PRD §2.5's order: the child's new rows first, then the parents' rows in the parents' order, a
// replaced row in the parent row's place, a disabled one dropped, a diamond's rows once.
func TestEffectivePolicy_FollowsTheInheritanceOrder(t *testing.T) {
	a, b, c := familyCheckRow("x.a", 1, "A"), familyCheckRow("x.b", 2, "B"), familyCheckRow("x.c", 3, "C")
	b2, d := familyCheckRow("x.b", 22, "B2"), familyCheckRow("x.d", 4, "D")
	off := &spectypes.ErrorRow{ID: "x.c", Disabled: true}
	catalog := map[string]spectypes.Spec{
		"ROOT":  familyCheckSpec("ROOT", nil, []*spectypes.ErrorRow{a, b, c}),
		"MID":   familyCheckSpec("MID", []string{"ROOT"}, nil),
		"CHILD": familyCheckSpec("CHILD", []string{"ROOT", "MID"}, []*spectypes.ErrorRow{b2, d, off}),
	}
	ids := func(policy effectivePolicy) []string {
		require.Empty(t, policy.graphErrors)
		out := make([]string, 0, len(policy.rows))
		for _, row := range policy.rows {
			out = append(out, fmt.Sprintf("%s:%s", row.ID, row.Error))
		}
		return out
	}
	assert.Equal(t, []string{"x.d:D", "x.a:A", "x.b:B2"}, ids(resolveEffectivePolicy("CHILD", catalog, map[string]bool{})))
	assert.Equal(t, []string{"x.a:A", "x.b:B", "x.c:C"}, ids(resolveEffectivePolicy("MID", catalog, map[string]bool{})))

	inherit := false
	catalog["CHILD"].Errors.Inherit = &inherit
	assert.Equal(t, []string{"x.b:B2", "x.d:D"}, ids(resolveEffectivePolicy("CHILD", catalog, map[string]bool{})))
}

// A section the router can't read puts its chain and every chain importing it on the router's own
// rules (§2.1, §5.6), and the check compares neither.
func TestEffectivePolicy_AnUnreadableSectionFallsBackWithItsImporters(t *testing.T) {
	parent := familyCheckSpec("PARENT", nil, nil)
	parent.Errors = &spectypes.ErrorsSection{}
	require.NoError(t, json.Unmarshal([]byte(`{"schema_version": 2, "rows": [{"id": "p.x"}]}`), parent.Errors))
	require.False(t, parent.Errors.Readable())
	catalog := map[string]spectypes.Spec{
		"PARENT": parent,
		"CHILD":  familyCheckSpec("CHILD", []string{"PARENT"}, []*spectypes.ErrorRow{familyCheckRow("c.y", 1, "Y")}),
	}
	for _, index := range []string{"PARENT", "CHILD"} {
		policy := resolveEffectivePolicy(index, catalog, map[string]bool{})
		assert.Contains(t, policy.fallback, "PARENT's errors section can't be read", index)
		assert.Empty(t, policy.rows, index)
	}
}

func TestEffectivePolicy_ReportsTheGraphErrors(t *testing.T) {
	left := familyCheckSpec("LEFT", nil, []*spectypes.ErrorRow{familyCheckRow("x.shared", 1, "ONE")})
	right := familyCheckSpec("RIGHT", nil, []*spectypes.ErrorRow{familyCheckRow("x.shared", 2, "TWO")})
	child := familyCheckSpec("CHILD", []string{"LEFT", "RIGHT"}, []*spectypes.ErrorRow{{ID: "x.nothing", Disabled: true}})
	policy := resolveEffectivePolicy("CHILD", map[string]spectypes.Spec{"LEFT": left, "RIGHT": right, "CHILD": child}, map[string]bool{})
	assert.Contains(t, policy.graphErrors, "CHILD: two parents define row x.shared differently; replace or disable it")
	assert.Contains(t, policy.graphErrors, "CHILD: disables row x.nothing, which no parent gives")

	differences := familyRowDifferences(t, map[string]spectypes.Spec{"LEFT": left, "RIGHT": right, "CHILD": child})
	requireDifferenceContaining(t, differences, "CHILD: PRD §2.5 graph error: CHILD: two parents define row x.shared differently")
}

func TestRegexSamplesMatchTheirPattern(t *testing.T) {
	for _, pattern := range []string{`^(?:HTTP \d+: )?tooBusy`, `te[fmlr][A-Z][A-Z0-9_]*`, `(?i)ledger (not found|unknown)`, `^a{2,3}b+$`} {
		for _, sample := range regexSamples(t, pattern) {
			assert.Regexp(t, pattern, sample)
		}
	}
}
