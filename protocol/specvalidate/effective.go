package specvalidate

import (
	"fmt"
	"sort"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/keeper"
)

// The rules over a chain's effective rows (PRD §4.1, §4.4; MAG-5848): what no single section shows,
// read over the rows the chain gets from its imports as well, as the router resolves them
// (spectypes.ResolveErrors). One name with two classes is the merge's own refusal (graph). These two
// read the chain's place too, its family, the interfaces it serves and its writes:
//
//   - the write-safety replay (4.4/write_safety): the router's write-safety evidence through the
//     chain's rows as write copies, its write rows on, refused when a reply gets a verdict outside the
//     ones its kind allows (common.WriteSafetyEvidence);
//   - an inherited write verdict (4.4/inherited_write): a row a chain inherits that decides a write
//     copy's verdict (took_it or refused_it) and reaches a stateful api of the chain that the spec
//     declaring the row doesn't have. Product approves each row's write for the writes its spec has
//     (Q229); a write that only a descendant has was never approved, so the descendant restates the row
//     (repeating its id, in its own file and review) or disables it.
//
// A finding is the spec's whose row it is, in that spec's own place, so its dependants fall back with
// it (dependency_invalid). A row that breaks a rule only in an importer's place (another family,
// another interface, a write only the importer has) is the importer's.

// effective is what spec index's effective rows break, in its own place.
func effective(specs map[string]spectypes.Spec, index string, served map[string]bool) []Finding {
	section := spectypes.ResolveErrors(specs, index)
	if !section.Usable() || served == nil {
		return nil // unreadable, refused or unresolved: other findings say why
	}
	origin := rowOrigins(specs, index)
	var findings []Finding
	for _, violation := range replayWriteSafety(specs, index, section, served) {
		declaring := origin[violation.row]
		if declaring != index && declaring != "" && hasReplayViolation(specs, declaring, violation) {
			continue // the declaring spec answers for it in its own place
		}
		findings = append(findings, Finding{
			Spec: index, Item: violation.row.ID, Rule: "4.4/write_safety", Reason: ReasonRuleViolation,
			Detail: fmt.Sprintf("the router's write-safety evidence %q (%s) gets %s from this row on %s, its kind allows %s",
				violation.evidence.Name, violation.evidence.Kind, violation.verdict, describeMethod(violation.method), strings.Join(violation.evidence.Allowed, " or ")),
		})
	}
	findings = append(findings, inheritedWrites(specs, index, section, origin)...)
	return findings
}

// replayViolation is one evidence reply the chain's rows give a verdict its kind doesn't allow.
type replayViolation struct {
	evidence common.WriteEvidence
	row      *spectypes.ErrorRow
	verdict  string
	method   string
}

// replayWriteSafety replays the evidence through the chain's effective rows, on each interface the
// chain serves, for each method a write row names and for any other write.
func replayWriteSafety(specs map[string]spectypes.Spec, index string, section *spectypes.ErrorsSection, served map[string]bool) []replayViolation {
	family := common.ChainFamilyOfCatalog(specs, index)
	methods := []string{""}
	for _, row := range section.Rows {
		if row == nil || row.EffectiveScope() == spectypes.ErrorRowScopeRead {
			continue
		}
		for _, method := range row.Methods {
			if !containsMethod(methods, method) {
				methods = append(methods, method)
			}
		}
	}
	servesEVM := servesEVMJSONRPC(specs, index, family)
	var violations []replayViolation
	for _, evidence := range common.WriteSafetyEvidence() {
		if !served[evidence.Record.Interface] || !evidenceApplies(evidence, family, servesEVM) {
			continue
		}
		for _, method := range methods {
			verdict, row, applicable := common.ReplayWriteVerdict(section.Rows, family, evidence, method)
			if !applicable || row == nil || containsMethod(evidence.Allowed, verdict) {
				continue
			}
			violations = append(violations, replayViolation{evidence: evidence, row: row, verdict: verdict, method: method})
		}
	}
	return violations
}

// evidenceApplies reports whether evidence is a reply a chain of family can get: evidence for every
// chain, its family's, and on JSON-RPC the EVM node software's on a chain that serves EVM JSON-RPC
// whatever its family. The router reads those words there (common.ChainScope.ServesEVMJSONRPC): Sei's
// node, on a Cosmos SDK chain, answers a duplicate with geth's "already known".
func evidenceApplies(evidence common.WriteEvidence, family common.ChainFamily, servesEVM bool) bool {
	switch {
	case evidence.Family == common.ChainFamilyUnknown || evidence.Family == family:
		return true
	case evidence.Family == common.ChainFamilyEVM:
		return servesEVM && evidence.Record.Interface == spectypes.APIInterfaceJsonRPC
	}
	return false
}

// servesEVMJSONRPC reports whether the router reads spec index's JSON-RPC replies in the EVM node
// software's words, as common.ChainScopeOf does at boot: a chain of the EVM or Quai family, or one
// that enables eth_sendRawTransaction on JSON-RPC (common.RegisterEVMJSONRPCChain).
func servesEVMJSONRPC(specs map[string]spectypes.Spec, index string, family common.ChainFamily) bool {
	if family == common.ChainFamilyEVM || family == common.ChainFamilyQuai {
		return true
	}
	return statefulAPIs(specs, index)[spectypes.APIInterfaceJsonRPC]["eth_sendRawTransaction"]
}

// hasReplayViolation reports whether spec index's own replay gives the same evidence the same verdict
// through the same row.
func hasReplayViolation(specs map[string]spectypes.Spec, index string, want replayViolation) bool {
	section := spectypes.ResolveErrors(specs, index)
	served, missing := ServedInterfaces(specs, index)
	if !section.Usable() || len(missing) > 0 {
		return false
	}
	for _, violation := range replayWriteSafety(specs, index, section, served) {
		if violation.row == want.row && violation.evidence.Name == want.evidence.Name && violation.verdict == want.verdict {
			return true
		}
	}
	return false
}

// inheritedWrites is every row index inherits that decides a write copy's verdict on a stateful api of
// index that the spec declaring the row doesn't have.
func inheritedWrites(specs map[string]spectypes.Spec, index string, section *spectypes.ErrorsSection, origin map[*spectypes.ErrorRow]string) []Finding {
	var findings []Finding
	writes := statefulAPIs(specs, index)
	for _, row := range section.Rows {
		declaring := origin[row]
		if row == nil || declaring == "" || declaring == index || row.EffectiveScope() == spectypes.ErrorRowScopeRead {
			continue
		}
		if write := row.EffectiveWrite(); write != spectypes.ErrorWriteTookIt && write != spectypes.ErrorWriteRefusedIt {
			continue
		}
		declared := statefulAPIs(specs, declaring)
		var reached []string
		for _, apiInterface := range row.Interface {
			for method := range writes[apiInterface] {
				if !declared[apiInterface][method] && row.AppliesToMethod(method) {
					reached = append(reached, apiInterface+" "+method)
				}
			}
		}
		if len(reached) == 0 {
			continue
		}
		sort.Strings(reached)
		findings = append(findings, Finding{
			Spec: index, Item: row.ID, Rule: "4.4/inherited_write", Reason: ReasonRuleViolation,
			Detail: fmt.Sprintf("%s's row gives write %s to this chain's writes %s, which %s doesn't have: restate the row here (repeat its id) or disable it",
				declaring, row.EffectiveWrite(), strings.Join(reached, ", "), declaring),
		})
	}
	return findings
}

// rowOrigins maps each row of index's effective section to the spec whose own section declares it:
// the merge keeps each row as its spec wrote it, so the row is the declaring spec's own value.
func rowOrigins(specs map[string]spectypes.Spec, index string) map[*spectypes.ErrorRow]string {
	origin := map[*spectypes.ErrorRow]string{}
	for _, candidate := range append([]string{index}, imported(specs, index)...) {
		section := specs[candidate].Errors
		if section == nil {
			continue
		}
		for _, row := range section.Rows {
			if row != nil {
				origin[row] = candidate
			}
		}
	}
	return origin
}

// statefulAPIs are the apis the router loads stateful on spec index, by interface, as a row's methods
// name them (common.ErrorRowMethod): the enabled apis of the spec and of every spec it imports whose
// collection is enabled, stateful in the spec or by the write-method lock (keeper.LoadsStateful).
func statefulAPIs(specs map[string]spectypes.Spec, index string) map[string]map[string]bool {
	writes := map[string]map[string]bool{}
	for _, candidate := range append([]string{index}, imported(specs, index)...) {
		for _, collection := range specs[candidate].ApiCollections {
			if collection == nil || !collection.Enabled {
				continue
			}
			data := collection.CollectionData
			for _, api := range collection.Apis {
				if api == nil || !api.Enabled || !keeper.LoadsStateful(specs, index, data.ApiInterface, data.Type, data.InternalPath, api) {
					continue
				}
				if writes[data.ApiInterface] == nil {
					writes[data.ApiInterface] = map[string]bool{}
				}
				writes[data.ApiInterface][common.ErrorRowMethod(data.ApiInterface, data.Type, api.Name)] = true
			}
		}
	}
	return writes
}

func containsMethod(values []string, value string) bool {
	for _, v := range values {
		if v == value {
			return true
		}
	}
	return false
}

func describeMethod(method string) string {
	if method == "" {
		return "a write"
	}
	return "a write to " + method
}
