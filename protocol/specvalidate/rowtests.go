package specvalidate

import (
	"bytes"
	"encoding/json"
	"fmt"
	"regexp"
	"regexp/syntax"
	"sort"
	"strconv"
	"strings"
	"unicode/utf8"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The generated row tests (PRD §8.2 "Generated row tests"; MAG-5847). For each row of a chain's
// effective policy they build a reply the row reads (a positive reply, one per regex alternative)
// and one it doesn't (a near-miss), and run each through the chain's complete policy in the router's
// own order (common.ChainErrorPolicy.Classify, PRD §3.2). Each case records the row that won the
// reply, its verdict, class, reason and write verdict. A row that wins none of its positive replies
// is unreachable: an earlier row, or a router stage ahead of the rows, takes every reply it reads.
//
//   - The replies are built from the row's own match keys: its status, code, text (contains, and a
//     sample of each regex alternative as the spec wrote it) and GraphQL path, under each interface
//     the chain serves and each method the row names, on reads and writes as its scope allows. An
//     answer row's reply is a body with its `at` value. Each result names the row's source, where
//     the reply should be found: these tests don't fetch it.
//   - A positive reply is tried in a few forms (the text alone and inside other words, a reply with
//     and without a code where the row reads none, each status the interface answers with): the row
//     is reachable if it wins one. A code that no reply on the interface can carry (REST and gRPC
//     carry one only through a shape) is a problem, not a reply.
//   - A near-miss changes one match key so the row no longer reads it: its text, else its code, its
//     status, its path, the method. It records what the chain does instead.
//   - The policy acts as at stage all (ChainErrorPolicy.ActingVerdict): the rows decide reads and
//     writes, and the chain's own write_rows decide whether its success and duplicate rows run
//     ahead of the status on a write. The stage that decided is recorded.
//
// A chain whose policy doesn't stand at boot (Chain) runs on the router's own rules, so it has no
// row tests; the validator's findings say why.

// The kinds of a generated case.
const (
	RowCasePositive = "positive"
	RowCaseNearMiss = "near_miss"
)

// RowTestStageAnswer is the stage an answer row's reply is read at: the answer rows, not the
// order's stages, which read error records.
const RowTestStageAnswer = "answer_row"

// RowTestReply is a generated reply as the rows read it: the error record (common.ErrorRecord), or an
// answer row's reply body.
type RowTestReply struct {
	Status   int             `json:"status,omitempty"`
	GRPCCode int             `json:"grpc_code,omitempty"`
	Code     json.RawMessage `json:"code,omitempty"`
	Text     string          `json:"text,omitempty"`
	Detail   json.RawMessage `json:"detail,omitempty"`
	Path     []string        `json:"path,omitempty"`
	Body     json.RawMessage `json:"body,omitempty"`
}

// RowTestOutcome is what the chain's complete policy did with a reply.
type RowTestOutcome struct {
	// Stage is the stage of PRD §3.2's order that decided (common.Stage's name), or
	// RowTestStageAnswer.
	Stage string `json:"stage"`
	// Row is the id of the row that decided, "" when a router stage did.
	Row     string `json:"row,omitempty"`
	Verdict string `json:"verdict,omitempty"`
	Class   string `json:"class,omitempty"`
	Reason  string `json:"reason,omitempty"`
	// Write is the write verdict on a write copy: took_it, refused_it or may_have_run from the row
	// that decided, "" when a router stage did (the router's own write rules apply).
	Write string `json:"write,omitempty"`
}

// RowTestCase is one generated reply and what the chain did with it.
type RowTestCase struct {
	Kind      string `json:"kind"`
	Interface string `json:"interface"`
	// Method is the api the reply answers, "" for a row that names none (any method).
	Method string `json:"method,omitempty"`
	Write  bool   `json:"write"`
	// Alternative is the regex alternative the text was built from, as the spec wrote it.
	Alternative string         `json:"alternative,omitempty"`
	Reply       RowTestReply   `json:"reply"`
	Outcome     RowTestOutcome `json:"outcome"`
	// Wins says the row under test decided the reply: what a positive reply needs, and a near-miss
	// must not.
	Wins bool `json:"wins"`
}

// RowTestResult is one row of a chain's effective policy, with its cases.
type RowTestResult struct {
	Chain string `json:"chain"`
	Row   string `json:"row"`
	// DeclaredIn is the spec whose own section declares the row: the chain, or an import.
	DeclaredIn string `json:"declared_in"`
	Source     string `json:"source,omitempty"`
	// Changed says the row is new or differs from the base policy's row with its id (RowTestsAgainst).
	Changed bool          `json:"changed,omitempty"`
	Cases   []RowTestCase `json:"cases"`
	// Problems are what fails the row: a positive reply it can't win, a reply or near-miss that can't
	// be built. Empty when the row passes.
	Problems []string `json:"problems,omitempty"`
	// Skipped says why the row has no cases: the chain serves none of its interfaces.
	Skipped string `json:"skipped,omitempty"`
}

// RowTests runs the generated row tests on chains, each an index of specs: every row of each chain's
// effective policy, in chain order and then the policy's.
func RowTests(specs map[string]spectypes.Spec, chains []string) []RowTestResult {
	results := make([]RowTestResult, 0, len(chains))
	for _, chain := range chains {
		results = append(results, chainRowTests(specs, chain)...)
	}
	return results
}

// RowTestChains are the chains of specs the row tests run on: every enabled spec, sorted. A disabled
// spec serves nothing, and its rows are tested on the enabled chains that import it.
func RowTestChains(specs map[string]spectypes.Spec) []string {
	var chains []string
	for index, spec := range specs {
		if spec.Enabled {
			chains = append(chains, index)
		}
	}
	sort.Strings(chains)
	return chains
}

// RowTestsAgainst runs the row tests on the enabled chains of head whose row tests read something base
// gives differently (rowTestInputs): its effective policy (a row or shape added, removed, changed or
// moved, another write_rows or plain_text), and also whether it is an enabled chain whose policy
// stands at boot, the interfaces it serves and its family scope. These are the chains a change
// reaches, every one that inherits it included. Each of their rows is tested, so a new row that takes
// an unchanged row's replies shows; Changed marks the rows that differ.
func RowTestsAgainst(base, head map[string]spectypes.Spec) []RowTestResult {
	var chains []string
	for _, chain := range RowTestChains(head) {
		if rowTestInputs(base, chain) != rowTestInputs(head, chain) {
			chains = append(chains, chain)
		}
	}
	results := RowTests(head, chains)
	before, after := map[string]map[string]string{}, map[string]map[string]string{}
	for i := range results {
		chain := results[i].Chain
		if _, resolved := after[chain]; !resolved {
			before[chain] = rowsByID(spectypes.ResolveErrors(base, chain))
			after[chain] = rowsByID(spectypes.ResolveErrors(head, chain))
		}
		previous, existed := before[chain][results[i].Row]
		results[i].Changed = !existed || previous != after[chain][results[i].Row]
	}
	return results
}

// rowsByID is each row of an effective section as text, by id.
func rowsByID(section *spectypes.ErrorsSection) map[string]string {
	rows := map[string]string{}
	if section == nil {
		return rows
	}
	for _, row := range section.Rows {
		if row != nil {
			rows[row.ID] = jsonText(row)
		}
	}
	return rows
}

// rowTestInputs is all that chain's row tests read from specs, as text, to tell whether two catalogs
// test it the same: whether it is an enabled chain whose policy stands at boot, its effective policy,
// the interfaces it serves and its family scope. A chain that turns on an interface, or a testnet
// that is enabled, changes no policy but can change what its rows reach.
func rowTestInputs(specs map[string]spectypes.Spec, chain string) string {
	spec, found := specs[chain]
	served, _ := ServedInterfaces(specs, chain)
	return jsonText(struct {
		Enabled  bool
		Fallback bool
		Policy   string
		Served   map[string]bool
		Scope    common.ChainScope
	}{found && spec.Enabled, Chain(specs, chain).Fallback(), effectiveJSON(spectypes.ResolveErrors(specs, chain)), served, rowTestScope(specs, chain)})
}

// rowTestScope is chain's scope as the router's stages read it (common.ChainScopeOf): its family, and
// whether it serves EVM JSON-RPC by its family or by its spec.
func rowTestScope(specs map[string]spectypes.Spec, chain string) common.ChainScope {
	family := common.ChainFamilyOfCatalog(specs, chain)
	scope := common.FamilyScope(family)
	scope.ServesEVMJSONRPC = scope.ServesEVMJSONRPC || servesEVMJSONRPC(specs, chain, family)
	return scope
}

// effectiveJSON is a chain's effective policy as text, to tell whether two catalogs give it the same.
func effectiveJSON(section *spectypes.ErrorsSection) string {
	if section == nil {
		return ""
	}
	return jsonText(struct {
		Usable    bool
		Rows      []*spectypes.ErrorRow
		Shapes    []*spectypes.ErrorShape
		WriteRows []string
		PlainText []string
	}{section.Usable(), section.Rows, section.Shapes, section.WriteRows, section.PlainText})
}

func jsonText(value any) string {
	encoded, err := json.Marshal(value)
	if err != nil {
		return fmt.Sprintf("%#v", value)
	}
	return string(encoded)
}

// rowTester runs one chain's row tests.
type rowTester struct {
	chain   string
	section *spectypes.ErrorsSection
	policy  *common.ChainErrorPolicy
	scope   common.ChainScope
	served  map[string]bool
}

// chainRowTests are the row tests of one chain: none when its policy doesn't stand at boot or has no
// rows.
func chainRowTests(specs map[string]spectypes.Spec, chain string) []RowTestResult {
	if Chain(specs, chain).Fallback() {
		return nil
	}
	section := spectypes.ResolveErrors(specs, chain)
	policy := common.NewChainErrorPolicy(chain, section, true)
	if policy == nil || len(section.Rows) == 0 {
		return nil
	}
	served, _ := ServedInterfaces(specs, chain)
	tester := rowTester{chain: chain, section: section, policy: policy, scope: rowTestScope(specs, chain), served: served}
	origin := rowOrigins(specs, chain)
	var results []RowTestResult
	for _, row := range section.Rows {
		if row == nil || row.Disabled {
			continue
		}
		results = append(results, tester.row(row, origin[row]))
	}
	return results
}

// row is one row's cases: on each interface it names that the chain serves, each method it names (or
// any), each kind of request its scope reads.
func (t *rowTester) row(row *spectypes.ErrorRow, declaredIn string) RowTestResult {
	result := RowTestResult{Chain: t.chain, Row: row.ID, DeclaredIn: declaredIn, Source: row.Source, Cases: []RowTestCase{}}
	var interfaces []string
	for _, apiInterface := range row.Interface {
		if t.served[apiInterface] {
			interfaces = append(interfaces, apiInterface)
		}
	}
	if len(interfaces) == 0 {
		result.Skipped = fmt.Sprintf("the chain serves none of the row's interfaces (%s)", strings.Join(row.Interface, ", "))
		return result
	}
	methods := row.Methods
	if len(methods) == 0 {
		methods = []string{""}
	}
	for _, apiInterface := range interfaces {
		for _, method := range methods {
			for _, isWrite := range requestKinds(row) {
				var cases []RowTestCase
				var problems []string
				if row.Answer {
					cases, problems = t.answerCases(row, apiInterface, method, isWrite)
				} else {
					cases, problems = t.errorCases(row, apiInterface, method, isWrite)
				}
				result.Cases = append(result.Cases, cases...)
				result.Problems = append(result.Problems, problems...)
			}
		}
	}
	return result
}

// requestKinds are the kinds of request a row's scope reads: reads, writes, or both (false is a read).
func requestKinds(row *spectypes.ErrorRow) []bool {
	switch row.EffectiveScope() {
	case spectypes.ErrorRowScopeRead:
		return []bool{false}
	case spectypes.ErrorRowScopeWrite:
		return []bool{true}
	}
	return []bool{false, true}
}

// errorCases are an error row's positive replies, one per text the row reads (one per regex
// alternative), and a near-miss for each.
func (t *rowTester) errorCases(row *spectypes.ErrorRow, apiInterface, method string, isWrite bool) ([]RowTestCase, []string) {
	where := describeWhere(apiInterface, method, isWrite)
	if row.HasCode() && !codeReachesRecord(row, apiInterface, method, t.section.Shapes) {
		return nil, []string{fmt.Sprintf("%s: no reply carries its code %s: on %s a code reaches the record only through a shape that points at one, and none of the chain's does for this method",
			where, row.Code, apiInterface)}
	}
	texts, problems := rowTexts(row)
	var cases []RowTestCase
	for _, text := range texts {
		at := where
		if text.alternative != "" {
			at += fmt.Sprintf(", alternative %q", text.alternative)
		}
		variants := t.recordVariants(row, apiInterface, method, isWrite, text.texts)
		if len(variants) == 0 {
			problems = append(problems, fmt.Sprintf("%s: no reply built that the row reads", at))
			continue
		}
		// The router reads a REST read's reply in the chapter's order (MAG-5254): the status decides a
		// 401, 402 or 403 ahead of every row, and RESTReadVerdict goes on top where no row decided.
		ctx := common.ReplyContext{Method: method, IsWrite: isWrite, RESTRead: common.IsRESTReadMethod(apiInterface, method, isWrite)}
		chosen, verdict, wins := variants[0], t.classify(variants[0], ctx), false
		for _, record := range variants {
			if decided := t.classify(record, ctx); decided.Row == row {
				chosen, verdict, wins = record, decided, true
				break
			}
		}
		outcome := t.outcome(verdict, isWrite)
		if !wins {
			problems = append(problems, fmt.Sprintf("unreachable %s: %s", at, describeOutcome(outcome)))
		}
		cases = append(cases, RowTestCase{
			Kind: RowCasePositive, Interface: apiInterface, Method: method, Write: isWrite, Alternative: text.alternative,
			Reply: replyOf(chosen), Outcome: outcome, Wins: wins,
		})

		miss, missMethod, missWrite, ok := nearMissRecord(row, chosen, method, isWrite)
		if !ok {
			problems = append(problems, fmt.Sprintf("%s: no near-miss: every change to the reply that was tried is still read by the row", at))
			continue
		}
		missVerdict := t.classify(miss, common.ReplyContext{Method: missMethod, IsWrite: missWrite, RESTRead: common.IsRESTReadMethod(apiInterface, missMethod, missWrite)})
		missOutcome := t.outcome(missVerdict, missWrite)
		if missVerdict.Row == row {
			problems = append(problems, fmt.Sprintf("%s: the near-miss is still decided by the row", at))
		}
		cases = append(cases, RowTestCase{
			Kind: RowCaseNearMiss, Interface: apiInterface, Method: missMethod, Write: missWrite, Alternative: text.alternative,
			Reply: replyOf(miss), Outcome: missOutcome, Wins: missVerdict.Row == row,
		})
	}
	return cases, problems
}

// rowText is the text of a positive reply: the forms tried, all built from one regex alternative.
type rowText struct {
	alternative string
	texts       []string
}

// rowTexts are the texts a row's positive replies carry: one per regex alternative (each with the
// contains text around it, when the row has both), the contains text alone, or none for a row that
// reads no text.
func rowTexts(row *spectypes.ErrorRow) ([]rowText, []string) {
	if row.Regex == "" {
		return []rowText{{texts: []string{row.Contains}}}, nil
	}
	var texts []rowText
	var problems []string
	alternatives := regexAlternatives(row.Regex)
	for _, alternative := range alternatives {
		sample, ok := regexSample(alternative.pattern)
		if !ok {
			problems = append(problems, fmt.Sprintf("alternative %q: no text built that it matches", alternative.label))
			continue
		}
		forms := []string{sample}
		if row.Contains != "" {
			forms = []string{sample, row.Contains + " " + sample, sample + " " + row.Contains}
		}
		label := alternative.label
		if len(alternatives) == 1 {
			label = ""
		}
		texts = append(texts, rowText{alternative: label, texts: forms})
	}
	return texts, problems
}

// recordVariants are the forms of a positive reply the row reads, in the order they are tried: each
// text inside other words too, under each status and code the reply could have.
func (t *rowTester) recordVariants(row *spectypes.ErrorRow, apiInterface, method string, isWrite bool, texts []string) []common.ErrorRecord {
	var variants []common.ErrorRecord
	for _, status := range statusVariants(row, apiInterface) {
		for _, code := range codeVariants(row, apiInterface) {
			for _, text := range textVariants(texts) {
				for _, path := range pathVariants(row, apiInterface) {
					record := common.ErrorRecord{Interface: apiInterface, Status: status[0], GRPCCode: status[1], Code: code, Path: path}
					if row.EffectiveField() == spectypes.ErrorRowFieldDetail {
						record.Detail = jsonString(text)
					} else {
						record.Text = text
					}
					if rowReads(row, record, method, isWrite) {
						variants = append(variants, record)
					}
				}
			}
		}
	}
	return variants
}

// rowReads reports whether row, on its own, reads record: the row's match keys, interface, method
// and scope.
func rowReads(row *spectypes.ErrorRow, record common.ErrorRecord, method string, isWrite bool) bool {
	_, ok := common.MatchErrorRow([]*spectypes.ErrorRow{row}, record, method, isWrite)
	return ok
}

// statusVariants are the statuses a reply is built with, each {status, gRPC code}: the row's own, or
// a failure the interface answers with (gRPC: UNKNOWN and INTERNAL; JSON-RPC: inside a 200 and a 500).
func statusVariants(row *spectypes.ErrorRow, apiInterface string) [][2]int {
	if len(row.Status) > 0 {
		var status any
		if json.Unmarshal(row.Status, &status) == nil {
			switch value := status.(type) {
			case float64:
				if apiInterface == spectypes.APIInterfaceGrpc {
					return [][2]int{{int(value), grpcUnavailable}} // a gateway's HTTP status (Part III D12)
				}
				return [][2]int{{int(value), 0}}
			case string:
				if code, ok := common.GRPCStatusCodeNamed(value); ok {
					return [][2]int{{code, code}}
				}
			}
		}
		return nil
	}
	switch apiInterface {
	case spectypes.APIInterfaceGrpc:
		return [][2]int{{grpcUnknown, grpcUnknown}, {grpcInternal, grpcInternal}}
	case spectypes.APIInterfaceRest:
		return [][2]int{{400, 0}, {500, 0}}
	case spectypes.APIInterfaceGraphQL:
		return [][2]int{{200, 0}}
	}
	return [][2]int{{200, 0}, {500, 0}}
}

const (
	grpcUnknown     = 2
	grpcInternal    = 13
	grpcUnavailable = 14
)

// codeVariants are the codes a reply is built with: the row's own; for a row that reads none, a
// JSON-RPC or Tendermint reply's generic code (such an error always has one), and on the other
// interfaces none.
func codeVariants(row *spectypes.ErrorRow, apiInterface string) []any {
	if row.HasCode() {
		code, _ := decodeJSONValue(row.Code)
		return []any{code}
	}
	switch apiInterface {
	case spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC:
		return []any{json.Number("-32603"), json.Number("-32000")}
	}
	return []any{nil}
}

// textVariants are the texts tried: each one alone, then after and before other words.
func textVariants(texts []string) []string {
	var variants []string
	for _, text := range texts {
		variants = append(variants, text)
		if text != "" {
			variants = append(variants, "error: "+text, text+" (row test)")
		}
	}
	return variants
}

// pathVariants are a GraphQL reply's error paths: what the row's path asks, or none and one.
func pathVariants(row *spectypes.ErrorRow, apiInterface string) [][]string {
	if apiInterface != spectypes.APIInterfaceGraphQL {
		return [][]string{nil}
	}
	if len(row.Path) > 0 {
		var path any
		if json.Unmarshal(row.Path, &path) == nil {
			switch value := path.(type) {
			case bool:
				if value {
					return [][]string{{rowTestField}}
				}
				return [][]string{nil}
			case string:
				return [][]string{{value}}
			}
		}
		return nil
	}
	return [][]string{nil, {rowTestField}}
}

const (
	rowTestField  = "row_test_field"
	rowTestMethod = "row_test_other_method"
)

// codeReachesRecord reports whether a reply on apiInterface to method can carry the row's code
// (PRD §3.1): a JSON-RPC or Tendermint error's number and a GraphQL extensions.code always, a null
// (no code) always; anything else only through one of the chain's shapes that points at a code.
func codeReachesRecord(row *spectypes.ErrorRow, apiInterface, method string, shapes []*spectypes.ErrorShape) bool {
	code, ok := decodeJSONValue(row.Code)
	if !ok {
		return false
	}
	switch code.(type) {
	case nil:
		return true
	case json.Number:
		if apiInterface == spectypes.APIInterfaceJsonRPC || apiInterface == spectypes.APIInterfaceTendermintRPC {
			return true
		}
	case string:
		if apiInterface == spectypes.APIInterfaceGraphQL {
			return true
		}
	}
	for _, shape := range shapes {
		if shape != nil && !shape.Disabled && shape.Interface == apiInterface && shape.Code != "" && shape.AppliesToMethod(method) {
			return true
		}
	}
	return false
}

// nearMissRecord is record with one of the row's match keys changed so the row no longer reads it:
// its text, else its code, its status, its path; failing those, the request's method or kind. ok is
// false when every change tried is still read by the row.
func nearMissRecord(row *spectypes.ErrorRow, record common.ErrorRecord, method string, isWrite bool) (common.ErrorRecord, string, bool, bool) {
	try := func(candidate common.ErrorRecord) bool { return !rowReads(row, candidate, method, isWrite) }
	if row.Contains != "" || row.Regex != "" {
		detail := row.EffectiveField() == spectypes.ErrorRowFieldDetail
		text := record.Text
		if detail {
			text = record.DetailText()
		}
		for _, changed := range textNearMisses(text, row.Contains) {
			candidate := record
			if detail {
				candidate.Detail = jsonString(changed)
			} else {
				candidate.Text = changed
			}
			if try(candidate) {
				return candidate, method, isWrite, true
			}
		}
	}
	if row.HasCode() {
		candidate := record
		candidate.Code = otherCode(record.Code)
		if try(candidate) {
			return candidate, method, isWrite, true
		}
	}
	if len(row.Status) > 0 {
		candidate := record
		if record.Interface == spectypes.APIInterfaceGrpc && record.Status == record.GRPCCode {
			candidate.GRPCCode = otherGRPCCode(record.GRPCCode)
			candidate.Status = candidate.GRPCCode
		} else {
			candidate.Status = record.Status + 1
		}
		if try(candidate) {
			return candidate, method, isWrite, true
		}
	}
	if len(row.Path) > 0 {
		for _, path := range [][]string{nil, {rowTestField + "_other"}} {
			candidate := record
			candidate.Path = path
			if try(candidate) {
				return candidate, method, isWrite, true
			}
		}
	}
	if len(row.Methods) > 0 && !rowReads(row, record, rowTestMethod, isWrite) {
		return record, rowTestMethod, isWrite, true
	}
	if row.EffectiveScope() != spectypes.ErrorRowScopeBoth && !rowReads(row, record, method, !isWrite) {
		return record, method, !isWrite, true
	}
	return common.ErrorRecord{}, "", false, false
}

// textNearMisses are texts close to text, in the order tried: the row's contains text with its last
// letter gone, then text with its last or first letter gone, a letter changed, or a letter added at
// either end.
func textNearMisses(text, contains string) []string {
	var misses []string
	if contains != "" {
		// Lower-casing keeps an ASCII text's length; a text whose length it changes skips this miss.
		if at := strings.Index(strings.ToLower(text), strings.ToLower(contains)); at >= 0 && at+len(contains) <= len(text) {
			cut := dropLastRune(text[at : at+len(contains)])
			misses = append(misses, text[:at]+cut+text[at+len(contains):])
		}
	}
	if text == "" {
		return append(misses, "row test")
	}
	misses = append(misses, dropLastRune(text))
	_, first := utf8.DecodeRuneInString(text)
	misses = append(misses, text[first:])
	for i, r := range text {
		if replacement := otherLetter(r); replacement != r {
			misses = append(misses, text[:i]+string(replacement)+text[i+utf8.RuneLen(r):])
			break
		}
	}
	return append(misses, "x"+text, text+"x", "#"+text+"#")
}

func dropLastRune(text string) string {
	_, last := utf8.DecodeLastRuneInString(text)
	return text[:len(text)-last]
}

// otherLetter is a letter that isn't r in any case, r itself when r isn't a letter.
func otherLetter(r rune) rune {
	switch {
	case r >= 'a' && r <= 'z', r >= 'A' && r <= 'Z':
		if r == 'q' || r == 'Q' {
			return 'z'
		}
		return 'q'
	}
	return r
}

// otherCode is a code of the same JSON type that isn't code: a number one more, a string with a
// suffix, the other boolean, and 1 for none.
func otherCode(code any) any {
	switch value := code.(type) {
	case json.Number:
		if n, err := value.Int64(); err == nil {
			return json.Number(strconv.FormatInt(n+1, 10))
		}
		return json.Number(value.String() + "1")
	case string:
		return value + "_other"
	case bool:
		return !value
	}
	return json.Number("1")
}

func otherGRPCCode(code int) int {
	if code == grpcUnknown {
		return grpcInternal
	}
	return grpcUnknown
}

// answerCases are an answer row's positive reply, a body with the value the row reads at its
// pointer, and a near-miss: the value changed, or another method.
func (t *rowTester) answerCases(row *spectypes.ErrorRow, apiInterface, method string, isWrite bool) ([]RowTestCase, []string) {
	where := describeWhere(apiInterface, method, isWrite)
	doc, ok := answerDocument(row, false)
	if !ok || !answerRowReads(row, apiInterface, method, isWrite, doc) {
		return nil, []string{fmt.Sprintf("%s: no answer built that the row reads", where)}
	}
	winner, _ := common.MatchAnswerRow(t.section.Rows, apiInterface, method, isWrite, true, doc)
	outcome := t.answerOutcome(winner, isWrite)
	var problems []string
	if winner != row {
		problems = append(problems, fmt.Sprintf("unreachable %s: %s", where, describeOutcome(outcome)))
	}
	cases := make([]RowTestCase, 0, 2)
	cases = append(cases, RowTestCase{
		Kind: RowCasePositive, Interface: apiInterface, Method: method, Write: isWrite,
		Reply: RowTestReply{Status: 200, Body: jsonRaw(doc)}, Outcome: outcome, Wins: winner == row,
	})

	missMethod := method
	missDoc, ok := answerDocument(row, true)
	if !ok || answerRowReads(row, apiInterface, method, isWrite, missDoc) {
		missDoc, missMethod = doc, rowTestMethod
		if answerRowReads(row, apiInterface, missMethod, isWrite, missDoc) {
			return cases, append(problems, fmt.Sprintf("%s: no near-miss: every change to the answer that was tried is still read by the row", where))
		}
	}
	missWinner, _ := common.MatchAnswerRow(t.section.Rows, apiInterface, missMethod, isWrite, true, missDoc)
	cases = append(cases, RowTestCase{
		Kind: RowCaseNearMiss, Interface: apiInterface, Method: missMethod, Write: isWrite,
		Reply: RowTestReply{Status: 200, Body: jsonRaw(missDoc)}, Outcome: t.answerOutcome(missWinner, isWrite), Wins: missWinner == row,
	})
	return cases, problems
}

func answerRowReads(row *spectypes.ErrorRow, apiInterface, method string, isWrite bool, doc any) bool {
	_, ok := common.MatchAnswerRow([]*spectypes.ErrorRow{row}, apiInterface, method, isWrite, true, doc)
	return ok
}

// answerDocument is an answer the row reads, or with miss one that differs only where the row looks:
// the value at its pointer equal to its code (another code for a miss), present or absent as it asks
// (the other for a miss), or any value. A row without a pointer reads any answer, so it has no miss.
func answerDocument(row *spectypes.ErrorRow, miss bool) (any, bool) {
	if row.At == "" {
		if miss {
			return nil, false
		}
		return map[string]any{"result": "row test"}, true
	}
	var value any = "row test"
	present := true
	switch {
	case row.Present != nil:
		present = *row.Present != miss
	case row.HasCode():
		code, ok := decodeJSONValue(row.Code)
		if !ok {
			return nil, false
		}
		value = code
		if miss {
			value = otherCode(code)
		}
	case miss:
		present = false
	}
	if !present {
		return map[string]any{}, true
	}
	return withPointer(row.At, value)
}

// withPointer is a document whose value at pointer (RFC 6901) is value, every step an object.
func withPointer(pointer string, value any) (any, bool) {
	if pointer == "" {
		return value, true
	}
	if !strings.HasPrefix(pointer, "/") {
		return nil, false
	}
	tokens := strings.Split(pointer[1:], "/")
	for i := len(tokens) - 1; i >= 0; i-- {
		token := strings.ReplaceAll(strings.ReplaceAll(tokens[i], "~1", "/"), "~0", "~")
		value = map[string]any{token: value}
	}
	return value, true
}

// outcome is what a verdict of the order says, as a case records it.
// classify is the verdict the router gives record under ctx with the chain's rows acting: the order,
// and on a REST read or a JSON-RPC or Tendermint RPC reply the chapter's order on top where no row
// decided (common.RESTReadOnTop, common.JSONRPCReplyOnTop).
func (t *rowTester) classify(record common.ErrorRecord, ctx common.ReplyContext) common.Verdict {
	return common.JSONRPCReplyOnTop(common.RESTReadOnTop(t.policy.Classify(t.scope, record, ctx), record, ctx), record)
}

func (t *rowTester) outcome(verdict common.Verdict, isWrite bool) RowTestOutcome {
	outcome := RowTestOutcome{Stage: verdict.Stage.String()}
	if verdict.Row != nil {
		outcome.Row = verdict.Row.ID
	}
	switch {
	case verdict.RouterError != nil:
		outcome.Verdict, outcome.Class, outcome.Reason = verdict.RouterError.Name, verdict.RouterError.Class, verdict.RouterError.Reason
		if outcome.Class == "" {
			outcome.Class, _ = common.ClassOfFlags(verdict.RouterError)
		}
	case verdict.Row != nil:
		outcome.Class, outcome.Reason = verdict.Row.Class, verdict.Row.EffectiveReason()
	}
	if isWrite {
		switch {
		case verdict.TookIt:
			outcome.Write = spectypes.ErrorWriteTookIt
		case verdict.Row != nil:
			outcome.Write = verdict.Row.EffectiveWrite()
		}
	}
	return outcome
}

// answerOutcome is what an answer row that read a reply says; the answer stays an answer when none did.
func (t *rowTester) answerOutcome(row *spectypes.ErrorRow, isWrite bool) RowTestOutcome {
	outcome := RowTestOutcome{Stage: RowTestStageAnswer}
	if row == nil {
		return outcome
	}
	outcome.Row = row.ID
	outcome.Class, outcome.Reason = row.Class, row.EffectiveReason()
	if routerError := t.policy.VerdictOf(row); routerError != nil {
		outcome.Verdict = routerError.Name
		if routerError.Class != "" {
			outcome.Class, outcome.Reason = routerError.Class, routerError.Reason
		}
	}
	if isWrite {
		outcome.Write = row.EffectiveWrite()
	}
	return outcome
}

func describeWhere(apiInterface, method string, isWrite bool) string {
	kind := "read"
	if isWrite {
		kind = "write"
	}
	if method == "" {
		method = "any method"
	}
	return fmt.Sprintf("%s %s, %s", apiInterface, method, kind)
}

// describeOutcome says who took a reply the row should have won.
func describeOutcome(outcome RowTestOutcome) string {
	verdict := outcome.Verdict
	if verdict == "" {
		verdict = "class " + outcome.Class
	}
	if outcome.Row != "" {
		return fmt.Sprintf("row %s takes every form of the reply tried (%s, stage %s)", outcome.Row, verdict, outcome.Stage)
	}
	if outcome.Stage == RowTestStageAnswer {
		return "no answer row reads the answer"
	}
	return fmt.Sprintf("the router decides every form of the reply tried ahead of the row (%s, stage %s)", outcome.Verdict, outcome.Stage)
}

// replyOf is a record as a case reports it.
func replyOf(record common.ErrorRecord) RowTestReply {
	reply := RowTestReply{Status: record.Status, Text: record.Text, Detail: record.Detail, Path: record.Path}
	if record.Interface == spectypes.APIInterfaceGrpc {
		reply.GRPCCode = record.GRPCCode
	}
	if record.Code != nil {
		reply.Code = jsonRaw(record.Code)
	}
	return reply
}

// decodeJSONValue decodes a raw JSON value with its numbers as json.Number, as the reply readers do.
func decodeJSONValue(raw json.RawMessage) (any, bool) {
	decoder := json.NewDecoder(bytes.NewReader(raw))
	decoder.UseNumber()
	var value any
	if err := decoder.Decode(&value); err != nil {
		return nil, false
	}
	return value, true
}

func jsonRaw(value any) json.RawMessage {
	encoded, err := json.Marshal(value)
	if err != nil {
		return nil
	}
	return encoded
}

func jsonString(text string) json.RawMessage {
	return jsonRaw(text)
}

// regexAlternative is one alternative of a row's regex: the pattern with only that branch, and the
// branch as the spec wrote it.
type regexAlternative struct {
	pattern string
	label   string
}

// regexAlternatives are pattern's alternatives as the spec wrote them: for each group that holds an
// alternation at the outermost depth any alternation sits at, the pattern with that group reduced to
// one of its branches (the other groups keeping all of theirs), the pattern itself when it has no
// alternation. regexp/syntax would merge "internal|internalJson" into one factored branch, so the
// branches are read from the pattern's text: escapes, \Q…\E, character classes and group kinds are
// skipped as RE2 reads them. A leading flag group, (?i), is kept on every branch of a top-level
// alternation, which it covers.
func regexAlternatives(pattern string) []regexAlternative {
	type group struct {
		depth        int
		contentStart int // -1 for a flag group, which has no content
		end          int
		bars         []int
	}
	top := &group{contentStart: 0, end: len(pattern)}
	groups := []*group{top}
	stack := []*group{top}
	inClass, classStart := false, 0
	for i := 0; i < len(pattern); i++ {
		c := pattern[i]
		if c == '\\' {
			if i+1 < len(pattern) && pattern[i+1] == 'Q' {
				end := strings.Index(pattern[i+2:], `\E`)
				if end < 0 {
					break
				}
				i += 2 + end + 1
				continue
			}
			i++
			continue
		}
		if inClass {
			if c == '[' && i+1 < len(pattern) && pattern[i+1] == ':' {
				if end := strings.Index(pattern[i+2:], ":]"); end >= 0 {
					i += 2 + end + 1
				}
				continue
			}
			literal := i == classStart+1 || (pattern[classStart+1] == '^' && i == classStart+2)
			if c == ']' && !literal {
				inClass = false
			}
			continue
		}
		switch c {
		case '[':
			inClass, classStart = true, i
		case '(':
			opened := &group{depth: len(stack), contentStart: groupContentStart(pattern, i), end: len(pattern)}
			stack = append(stack, opened)
			groups = append(groups, opened)
		case ')':
			if len(stack) > 1 {
				stack[len(stack)-1].end = i
				stack = stack[:len(stack)-1]
			}
		case '|':
			stack[len(stack)-1].bars = append(stack[len(stack)-1].bars, i)
		}
	}
	depth := -1
	for _, g := range groups {
		if len(g.bars) > 0 && g.contentStart >= 0 && (depth < 0 || g.depth < depth) {
			depth = g.depth
		}
	}
	if depth < 0 {
		return []regexAlternative{{pattern: pattern}}
	}
	leadingFlags := ""
	if strings.HasPrefix(pattern, "(?") {
		if end := strings.IndexByte(pattern, ')'); end > 0 && groupContentStart(pattern, 0) < 0 {
			leadingFlags = pattern[:end+1]
		}
	}
	var alternatives []regexAlternative
	for _, g := range groups {
		if g.depth != depth || len(g.bars) == 0 || g.contentStart < 0 {
			continue
		}
		start := g.contentStart
		for i, bar := range append(append([]int(nil), g.bars...), g.end) {
			branch := pattern[start:bar]
			prefix := pattern[:g.contentStart]
			if g == top && i > 0 {
				prefix = leadingFlags
			}
			alternatives = append(alternatives, regexAlternative{pattern: prefix + branch + pattern[g.end:], label: strings.TrimPrefix(branch, leadingFlags)})
			start = bar + 1
		}
	}
	return alternatives
}

// groupContentStart is where the content of the group opened at open starts: after "(", "(?:", a
// flagged "(?i:", or a named "(?P<name>" or "(?<name>"; -1 for a flag group, "(?i)", which has none.
func groupContentStart(pattern string, open int) int {
	if open+1 >= len(pattern) || pattern[open+1] != '?' {
		return open + 1
	}
	rest := pattern[open+2:]
	if strings.HasPrefix(rest, "P<") || strings.HasPrefix(rest, "<") {
		if end := strings.IndexByte(rest, '>'); end >= 0 {
			return open + 2 + end + 1
		}
		return len(pattern)
	}
	for i := 0; i < len(rest); i++ {
		switch rest[i] {
		case ':':
			return open + 2 + i + 1
		case ')':
			return -1
		}
	}
	return len(pattern)
}

// regexSample is a short text pattern matches: each optional part left out, each repeat at its
// minimum, the first branch of each alternation, a letter for a class. A sample a word boundary or
// anchor makes fail is tried with a letter or space at either end. ok is false for a pattern that
// doesn't compile, or when no form tried matches.
func regexSample(pattern string) (string, bool) {
	compiled, err := regexp.Compile(pattern)
	if err != nil {
		return "", false
	}
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return "", false
	}
	sample := sampleText(parsed.Simplify())
	for _, form := range []string{sample, "x" + sample, sample + "x", " " + sample, sample + " ", "x" + sample + "x"} {
		if compiled.MatchString(form) {
			return form, true
		}
	}
	return "", false
}

func sampleText(re *syntax.Regexp) string {
	switch re.Op {
	case syntax.OpLiteral:
		return string(re.Rune)
	case syntax.OpCharClass:
		return string(classRune(re.Rune))
	case syntax.OpAnyChar, syntax.OpAnyCharNotNL:
		return "x"
	case syntax.OpCapture, syntax.OpPlus:
		return sampleText(re.Sub[0])
	case syntax.OpRepeat:
		return strings.Repeat(sampleText(re.Sub[0]), re.Min)
	case syntax.OpConcat:
		var text strings.Builder
		for _, sub := range re.Sub {
			text.WriteString(sampleText(sub))
		}
		return text.String()
	case syntax.OpAlternate:
		return sampleText(re.Sub[0])
	}
	return "" // star, quest, empty match, anchors and word boundaries add nothing
}

// classRune is a readable rune of a character class (pairs of low and high runes): a letter, digit
// or common punctuation where the class has one, else its first rune.
func classRune(ranges []rune) rune {
	const readable = "abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789 _-.:/"
	for _, r := range readable {
		for i := 0; i+1 < len(ranges); i += 2 {
			if ranges[i] <= r && r <= ranges[i+1] {
				return r
			}
		}
	}
	if len(ranges) > 0 {
		return ranges[0]
	}
	return 'x'
}
