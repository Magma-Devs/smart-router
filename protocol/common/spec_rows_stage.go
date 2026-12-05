package common

import (
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
)

// The switch (PRD PER-CHAIN-ERROR-CLASSIFICATION §7 Step 2; MAG-5609): a router setting that says
// which replies a chain's spec rows decide.
//
//	shadow  reads: prefix, family table, transport; spec rows counted. Writes: the same.
//	reads   reads: prefix, spec rows, family table, transport. Writes: as shadow, spec rows counted.
//	all     reads and writes: prefix, spec rows, family table, transport; and a chain's write rows
//	        (write_rows) act on the interfaces it declares.
//
// reads goes on after 7 days of zero read mismatches on the bundled commit, all after 30 days of zero
// write mismatches (smartrouter_spec_error_rows_mismatch_total); a new bundle or a mismatch restarts
// the window. Rollback is the previous setting. Whatever the stage, only a policy from the specs the
// router's image bundles acts (PRD §5.4, invariant 6): a loaded source's rows are counted, never used.
// The family tables stay in code at every stage; they go in the release after all passes its canary.

// SpecRowsStage is the switch's setting.
type SpecRowsStage string

const (
	SpecRowsStageShadow SpecRowsStage = "shadow"
	SpecRowsStageReads  SpecRowsStage = "reads"
	SpecRowsStageAll    SpecRowsStage = "all"
)

// SpecRowsStages are the settings, in rollout order.
var SpecRowsStages = []SpecRowsStage{SpecRowsStageShadow, SpecRowsStageReads, SpecRowsStageAll}

// ParseSpecRowsStage reads the setting's value: shadow, reads or all.
func ParseSpecRowsStage(value string) (SpecRowsStage, error) {
	for _, stage := range SpecRowsStages {
		if string(stage) == strings.TrimSpace(strings.ToLower(value)) {
			return stage, nil
		}
	}
	names := make([]string, 0, len(SpecRowsStages))
	for _, stage := range SpecRowsStages {
		names = append(names, string(stage))
	}
	return "", fmt.Errorf("spec error rows stage %q: one of %s", value, strings.Join(names, ", "))
}

var specRowsStage atomic.Pointer[SpecRowsStage]

// SetSpecRowsStage sets the switch, once at startup (and in tests).
func SetSpecRowsStage(stage SpecRowsStage) {
	specRowsStage.Store(&stage)
}

// CurrentSpecRowsStage is the switch's setting, shadow until one is set.
func CurrentSpecRowsStage() SpecRowsStage {
	if stage := specRowsStage.Load(); stage != nil {
		return *stage
	}
	return SpecRowsStageShadow
}

// ActsOn reports whether the policy's spec rows decide a reply to a request of this kind: only a
// policy from the bundled specs (PRD §5.4), a read's from stage reads, a write's from stage all.
func (p *ChainErrorPolicy) ActsOn(isWrite bool) bool {
	if p == nil || !p.bundled {
		return false
	}
	switch CurrentSpecRowsStage() {
	case SpecRowsStageAll:
		return true
	case SpecRowsStageReads:
		return !isWrite
	}
	return false
}

// ReadsJSONAnswersOnly reports whether a 2xx answer to the REST read method (common.ErrorRowMethod:
// "GET /path") is JSON only (rulebook Part V §3.1, R-D6; MAG-5254 item 2): where the chain's spec rows
// act on reads (ActsOn), for a method its plain_text does not name. A 2xx that is not valid JSON is
// then a provider fault, and another provider is asked. Where the rows do not act, a chain keeps
// today's reading of a non-JSON 2xx: only an HTML page is no answer (RestMessage.IsNotTheNodesAnswer).
func (p *ChainErrorPolicy) ReadsJSONAnswersOnly(method string) bool {
	if !p.ActsOn(false) {
		return false
	}
	return !slices.Contains(p.section.PlainText, method)
}

// WriteRowsAct reports whether the chain's write rows act on apiInterface (PRD §2.1 write_rows): at
// stage all, from the bundled specs, on an interface the chain's own write_rows names (never an
// import's). smartrouter_spec_write_rows publishes it, and the chain's unknown-write alert reads that.
func (p *ChainErrorPolicy) WriteRowsAct(apiInterface string) bool {
	if p == nil || !p.bundled || CurrentSpecRowsStage() != SpecRowsStageAll {
		return false
	}
	for _, declared := range p.section.WriteRows {
		if declared == apiInterface {
			return true
		}
	}
	return false
}

// ActingVerdict is the verdict the chain's spec rows give record, a reply to the request ctx
// describes, where the switch lets them act (ActsOn): ok is true only when a spec row decided (a write
// row at step 2 where the write rows act, the over-limit row at step 3, a row at step 4.2). Otherwise
// the router's own rules decide, as on main. The order is PRD §3.2's, so the prefix still runs ahead
// of every spec row.
func (p *ChainErrorPolicy) ActingVerdict(scope ChainScope, record ErrorRecord, ctx ReplyContext) (Verdict, bool) {
	if !p.ActsOn(ctx.IsWrite) {
		return Verdict{}, false
	}
	section := p.section
	if len(section.WriteRows) > 0 && !p.WriteRowsAct(record.Interface) {
		// The chain's write rows are off here: step 2 reads no success or duplicate row.
		copied := *section
		copied.WriteRows = nil
		section = &copied
	}
	verdict := ClassifyInOrderIn(section, scope, record, ctx)
	if verdict.Row == nil {
		return Verdict{}, false
	}
	if verdict.RouterError == nil {
		verdict.RouterError = p.VerdictOf(verdict.Row)
	}
	if verdict.RouterError == nil {
		// A success row names no verdict: the copy took it, which the write outcome reads once it
		// reads a body's write verdicts (MAG-5232); until then the router's own rules decide.
		return Verdict{}, false
	}
	return verdict, true
}
