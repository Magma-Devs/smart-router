package specvalidate

import (
	"fmt"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// ChainResult is the boot check's one choice for a chain (PRD §5.6): its error policy stands, or the
// chain runs on the router's own rules (reduced coverage), on every interface it serves.
type ChainResult struct {
	// Reason is why the chain runs on the router's own rules: ReasonSchemaUnknown or
	// ReasonRuleViolation when its own section fails, ReasonDependencyInvalid when a section it
	// imports does. "" when the policy stands, and for a chain with no section in its own spec or any
	// it imports: it has no rows to lose, so that is not reduced coverage.
	Reason string
	// Findings are what the failing sections break: the chain's own, or under
	// ReasonDependencyInvalid the imported specs'.
	Findings []Finding
}

// Fallback reports whether the chain runs on the router's own rules.
func (r ChainResult) Fallback() bool { return r.Reason != "" }

// Chain is the boot check for the chain index over every spec the router loaded (PRD §5.6): the
// chain's own section, decoded strictly and checked against the interfaces the chain serves, then
// the section of every spec it imports, directly or through another import. A chain takes its
// parents' rows and shapes (§2.5; "inherit": false drops only the rows), so a parent whose section
// fails takes its dependants with it, and a chain that imports neither stays untouched.
func Chain(specs map[string]spectypes.Spec, index string) ChainResult {
	if findings := own(specs, index, strictFinding(specs[index])); len(findings) > 0 {
		return ChainResult{Reason: ownReason(findings), Findings: findings}
	}
	var inherited []Finding
	for _, parent := range imported(specs, index) {
		inherited = append(inherited, own(specs, parent, strictFinding(specs[parent]))...)
	}
	if len(inherited) > 0 {
		return ChainResult{Reason: ReasonDependencyInvalid, Findings: inherited}
	}
	return ChainResult{}
}

// own is what spec index's own section breaks: strict, the strict decoding's finding, alone when it
// is set (the section is then not what the router decoded), otherwise §4's rules against the
// interfaces the spec serves. Nothing for a spec without a section.
func own(specs map[string]spectypes.Spec, index string, strict *Finding) []Finding {
	if strict != nil {
		return []Finding{*strict}
	}
	spec := specs[index]
	served, missing := ServedInterfaces(specs, index)
	var findings []Finding
	if len(missing) > 0 {
		// Its interfaces can't be known, so §2.2's interface check can't run: say so rather than
		// pass the section unchecked.
		served = nil
		if spec.Errors != nil {
			findings = append(findings, Finding{
				Spec: index, Rule: "4.1/imports", Reason: ReasonDependencyInvalid,
				Detail: fmt.Sprintf("imports %s, which is not among the specs read: validate the spec with its imports", strings.Join(missing, ", ")),
			})
		}
	}
	findings = append(findings, Section(spec, served)...)
	if len(missing) == 0 {
		findings = append(findings, plainTextAPIs(specs, index)...)
	}
	findings = append(findings, graph(specs, index)...)
	return append(findings, effective(specs, index, served)...)
}

// graph is what PRD §2.5's merge of spec index's section with its imports' refuses, the spec's own
// merge only (spectypes.ResolveErrors): an import's merge is that import's finding, which takes its
// dependants with it (Chain). A duplicate id within the spec is Section's finding already (2.2/id,
// 2.4/id), so it is not reported twice.
func graph(specs map[string]spectypes.Spec, index string) []Finding {
	graphErrors := spectypes.ResolveErrors(specs, index).GraphErrors()
	findings := make([]Finding, 0, len(graphErrors))
	for _, graphError := range graphErrors {
		rule := "2.5/" + graphError.Kind
		switch graphError.Kind {
		case spectypes.GraphErrorDuplicateID:
			continue
		case spectypes.GraphErrorTwoClasses:
			rule = "4.1/two_classes"
		}
		findings = append(findings, Finding{Spec: index, Item: graphError.Item, Rule: rule, Reason: ReasonRuleViolation, Detail: graphError.Detail})
	}
	return findings
}

// strictFinding decodes spec's section strictly from the bytes its file wrote (PRD §4.1: a key this
// router version doesn't know is a schema mismatch), nil when it decodes, or when the spec has no
// section or one built in code.
func strictFinding(spec spectypes.Spec) *Finding {
	raw := spec.Errors.Raw()
	if len(raw) == 0 {
		return nil
	}
	if _, err := DecodeSectionStrict(raw); err != nil {
		return &Finding{Spec: spec.Index, Rule: "4.1/schema", Reason: ReasonSchemaUnknown, Detail: err.Error()}
	}
	return nil
}

// ownReason is the drop reason for a chain whose own section has findings: schema_unknown when the
// router can't read it at all, rule_violation when it reads it and a rule fails, and
// dependency_invalid when the only finding is an import that wasn't loaded.
func ownReason(findings []Finding) string {
	reason := ReasonDependencyInvalid
	for _, finding := range findings {
		switch finding.Reason {
		case ReasonSchemaUnknown:
			return ReasonSchemaUnknown
		case ReasonRuleViolation:
			reason = ReasonRuleViolation
		}
	}
	return reason
}

// imported is every spec index imports, directly or through another import, each once, in the
// order a depth-first walk of the imports meets them. An import specs lacks is left out: the spec
// importing it reports it (own).
func imported(specs map[string]spectypes.Spec, index string) []string {
	seen := map[string]bool{index: true}
	var order []string
	var walk func(string)
	walk = func(current string) {
		for _, parent := range specs[current].Imports {
			if seen[parent] {
				continue
			}
			seen[parent] = true
			if _, found := specs[parent]; !found {
				continue
			}
			order = append(order, parent)
			walk(parent)
		}
	}
	walk(index)
	return order
}
