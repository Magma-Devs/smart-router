package common

import (
	"strings"
	"sync/atomic"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The side by side (PRD PER-CHAIN-ERROR-CLASSIFICATION §7 Step 1, §8.2 "Families"; MAG-5606): on
// every node error, the chain's spec rows are evaluated beside the router's family rows, and the two
// family stages are compared, the same stages ahead of them on both sides. Counting never acts: the
// reply keeps the verdict the router's own rows give until the switch (MAG-5609) says otherwise.
//
// The comparison is at the family stage, not only the final verdict: a family row the spec lacks
// counts as code_only even when the transport rows behind it give the same verdict, so the read and
// write windows (PRD §7 Step 2) can't report zero mismatches over coverage the table deletion would
// lose. What runs ahead on both sides is the prefix (§3.2 steps 1 to 3, with no policy: write rows
// act only at stage all), the router-owned XRP rows that come first (§5.5) and the Cosmos refusal
// stage; a reply one of them decides is compared nowhere.

// The kinds smartrouter_spec_error_rows_mismatch_total counts.
const (
	// SpecRowsDiffer is a spec row and a family row that both read the reply, with different verdicts.
	SpecRowsDiffer = "differ"
	// SpecRowsCodeOnly is a family row reading a reply no spec row reads.
	SpecRowsCodeOnly = "code_only"
	// SpecRowsSpecOnly is a spec row reading a reply no family row reads.
	SpecRowsSpecOnly = "spec_only"
)

// The scopes a comparison is counted in: a write copy (a stateful api) or a read.
const (
	SpecRowsScopeRead  = "read"
	SpecRowsScopeWrite = "write"
)

// SpecRowFamilies are the families whose tables Step 1 moved into their root specs (PRD §7 Step 1,
// MAG-5607): SOLANA, BTC, COSMOSSDK, STRK, NEAR and XRP. Their tables are the family stage the side by
// side compares, and the ones the switch deletes (PRD §7 Step 2). A family table that arrived after
// the PRD's baseline (Tron, Stellar, Aptos) moves into its specs before reads and is deleted with
// the rest, but it is not compared: its chains' row hits count as spec_only, which the windows
// leave out (PRD §7 Step 1).
var SpecRowFamilies = []ChainFamily{
	ChainFamilySolana, ChainFamilyBitcoin, ChainFamilyNEAR, ChainFamilyStarknet, ChainFamilyXRP, ChainFamilyCosmosSDK,
}

// SpecRowsComparison is one reply's family stage, compared.
type SpecRowsComparison struct {
	ChainID      string
	APIInterface string
	// Scope is SpecRowsScopeRead or SpecRowsScopeWrite.
	Scope string
	// Row is the spec row that read the reply at the family stage, nil when none did: a hit when set.
	Row *spectypes.ErrorRow
	// SpecError is Row's verdict name, CodeError the family row's; "" for a side that read nothing.
	SpecError string
	CodeError string
	// Kind is SpecRowsDiffer, SpecRowsCodeOnly or SpecRowsSpecOnly; "" when the two stages agree.
	Kind string
}

// CompareAtFamilyStage compares the policy's spec rows with the router's family rows on record, a
// reply to the request ctx describes, on a chain of scope. ok is false when there is nothing to
// compare: a stage ahead of the family stage decided, or neither side reads the reply.
func (p *ChainErrorPolicy) CompareAtFamilyStage(scope ChainScope, record ErrorRecord, ctx ReplyContext) (SpecRowsComparison, bool) {
	if p == nil {
		return SpecRowsComparison{}, false
	}
	family := scope.Family
	if _, decided := ClassifyPrefix(nil, family, record, ctx); decided {
		return SpecRowsComparison{}, false
	}
	if _, decided := classifyXRPFirst(family, record); decided {
		return SpecRowsComparison{}, false
	}
	if _, decided := classifyCosmosRefusal(family, record); decided {
		return SpecRowsComparison{}, false
	}
	comparison := SpecRowsComparison{ChainID: p.chainID, APIInterface: record.Interface, Scope: SpecRowsScopeRead}
	if ctx.IsWrite {
		comparison.Scope = SpecRowsScopeWrite
	}
	if row, ok := MatchErrorRow(p.section.Rows, record, ctx.Method, ctx.IsWrite); ok {
		comparison.Row = row
		comparison.SpecError = row.Error
	}
	if familyRow, ok := familyStageVerdict(family, record); ok {
		comparison.CodeError = familyRow.Name
	}
	switch {
	case comparison.Row == nil && comparison.CodeError == "":
		return SpecRowsComparison{}, false
	case comparison.Row == nil:
		comparison.Kind = SpecRowsCodeOnly
	case comparison.CodeError == "":
		comparison.Kind = SpecRowsSpecOnly
	case comparison.SpecError != comparison.CodeError:
		comparison.Kind = SpecRowsDiffer
	}
	return comparison, true
}

// familyStageVerdict is the verdict the router's family stage gives record on a chain of family: the
// first row of the family's table (chainErrorMappings) that reads it, with the inputs and the rule
// for an application's text ClassifyErrorIn reads it with. The rows that stay router code are no part
// of it: the Cosmos refusal rows run as their own stage ahead (StageCosmosRefusal), and a reply XRP's
// te[fmlr] catch-all reads (§5.5, a router row after the spec rows) has no family-stage verdict. A
// family whose table Step 1 did not move has none either (SpecRowFamilies).
func familyStageVerdict(family ChainFamily, record ErrorRecord) (*RouterError, bool) {
	if !isSpecRowFamily(family) {
		return nil, false
	}
	_, code, message := routerRowInputs(record)
	fromApplication := applicationText(message)
	lowered := strings.ToLower(message)
	for _, mapping := range chainErrorMappings[family] {
		if fromApplication && speaksForTheNode(mapping.RouterError) {
			continue
		}
		if !matchMapping(mapping.Matcher, code, message, lowered) {
			continue
		}
		if RouterOwnedFamilyRow(family, mapping) {
			return nil, false
		}
		return mapping.RouterError, true
	}
	return nil, false
}

// RouterOwnedFamilyRow reports whether a family-table entry stays router code by design, so no spec
// row is expected for it (PRD §5.5; MAG-5606, decided 2026-11-29):
//   - the ten Cosmos broadcast refusal rows (cosmosTxRefusalRows), which the Cosmos SDK table starts
//     with and which run as the router stage ahead of the spec rows (StageCosmosRefusal);
//   - XRP's te[fmlr] catch-all, one of the four XRP rows PRD §5.5 keeps in code (the other three are
//     xrpFirstRows, which are not in the table).
func RouterOwnedFamilyRow(family ChainFamily, mapping errorMapping) bool {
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

func isSpecRowFamily(family ChainFamily) bool {
	for _, moved := range SpecRowFamilies {
		if moved == family {
			return true
		}
	}
	return false
}

// SpecRowsCallback receives every comparison the side by side makes
// (smartrouter_spec_error_rows_hits_total, smartrouter_spec_error_rows_mismatch_total).
type SpecRowsCallback func(SpecRowsComparison)

var specRowsCallbackPtr atomic.Pointer[SpecRowsCallback]

// SetSpecRowsCallback registers the side by side's counter, nil to stop counting.
func SetSpecRowsCallback(cb SpecRowsCallback) {
	if cb == nil {
		specRowsCallbackPtr.Store(nil)
		return
	}
	specRowsCallbackPtr.Store(&cb)
}

// ObserveSpecRows runs the side by side on each record of a node error on chainID, a reply to the
// request ctx describes, and counts what it finds. It does nothing for a chain on the router's own
// rules, or when nothing counts. It never changes a verdict.
func ObserveSpecRows(chainID string, records []ErrorRecord, ctx ReplyContext) {
	cb := specRowsCallbackPtr.Load()
	if cb == nil || len(records) == 0 {
		return
	}
	policy := ChainErrorPolicyOf(chainID)
	if policy == nil {
		return
	}
	scope := ChainScopeOf(chainID)
	for _, record := range records {
		if comparison, ok := policy.CompareAtFamilyStage(scope, record, ctx); ok {
			(*cb)(comparison)
		}
	}
}
