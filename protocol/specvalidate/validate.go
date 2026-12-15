// Package specvalidate is the spec validator lava-specs CI and the router share (PRD §4,
// MAG-5604): it checks a spec's `errors` section against the contract, reading every list it
// enforces from the router (common, keeper) rather than keeping its own.
//
// Per section (Section): the schema, §4.1's vocabulary, names and row and shape rules, a migrated
// verdict's class against the router's flags, a gRPC shape's bundled methods, §4.2's verdicts, §4.3's
// matches, §4.4's source (origin and pin) and §4.5's table. Over a chain's effective rows, its imports'
// included, as the router resolves them (spectypes.ResolveErrors, MAG-5606; Chain): §2.5's graph
// errors with one name given two classes, the write-safety replay (§4.4) and an inherited row's write
// verdict reaching a stateful api its declaring spec doesn't have (MAG-5848).
//
// The router runs the same rules at boot (Chain, PRD §5.6; MAG-5847): a chain whose section, or an
// imported spec's section, breaks them runs on the router's own rules.
package specvalidate

import (
	"encoding/json"
	"fmt"
	"regexp"
	"regexp/syntax"
	"sort"
	"strconv"
	"strings"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The reasons a section is dropped for (PRD §5.6, smartrouter_spec_errors_section_dropped_total).
const (
	ReasonSchemaUnknown     = "schema_unknown"
	ReasonRuleViolation     = "rule_violation"
	ReasonDependencyInvalid = "dependency_invalid"
	// ReasonInterfaceNotBundled is a chain serving an interface its bundled spec doesn't declare. No
	// check gives it yet: it compares the loaded spec with the bundled one, which arrives with the
	// bundled specs (MAG-5601). The boot gauge writes it, at 0, beside the others.
	ReasonInterfaceNotBundled = "interface_not_bundled"
)

// Reasons are the reasons a boot check writes smartrouter_spec_policy_fallback and
// smartrouter_spec_errors_section_dropped_total with, each at boot, 0 included (PRD §5.6). The fifth,
// source_file_failed, belongs to the loaded-source fallback (MAG-5601).
var Reasons = []string{ReasonSchemaUnknown, ReasonRuleViolation, ReasonDependencyInvalid, ReasonInterfaceNotBundled}

// SchemaVersion is the `errors` format this router reads.
const SchemaVersion = 1

// Finding is one thing a spec's `errors` section breaks.
type Finding struct {
	Spec string `json:"spec"`
	// Item is the row's or shape's id, "" for the section itself.
	Item string `json:"item,omitempty"`
	// Rule names the PRD rule, e.g. "4.1/class".
	Rule string `json:"rule"`
	// Reason is the drop reason a boot check counts (PRD §5.6): schema_unknown, rule_violation, or
	// dependency_invalid for a spec whose imports were not all read.
	Reason string `json:"reason"`
	Detail string `json:"detail"`
}

// LogString is String for a log line. The log redacts anything shaped like a scheme-less url, and a
// rule id ("4.1/class") is one, so the rule is written "§4.1 class".
func (f Finding) LogString() string {
	rule := "§" + strings.Replace(f.Rule, "/", " ", 1)
	if f.Item == "" {
		return fmt.Sprintf("%s: [%s] %s", f.Spec, rule, f.Detail)
	}
	return fmt.Sprintf("%s %s: [%s] %s", f.Spec, f.Item, rule, f.Detail)
}

func (f Finding) String() string {
	if f.Item == "" {
		return fmt.Sprintf("%s: [%s] %s", f.Spec, f.Rule, f.Detail)
	}
	return fmt.Sprintf("%s %s: [%s] %s", f.Spec, f.Item, f.Rule, f.Detail)
}

var apiInterfaces = map[string]bool{
	spectypes.APIInterfaceJsonRPC:       true,
	spectypes.APIInterfaceTendermintRPC: true,
	spectypes.APIInterfaceRest:          true,
	spectypes.APIInterfaceGrpc:          true,
	spectypes.APIInterfaceGraphQL:       true,
}

var (
	classes = map[string][]string{
		spectypes.ErrorClassC2: {spectypes.ErrorReasonInvalid, spectypes.ErrorReasonOverLimit},
		spectypes.ErrorClassC3: {
			spectypes.ErrorReasonNotFound, spectypes.ErrorReasonPruned, spectypes.ErrorReasonBehind,
			spectypes.ErrorReasonLimit, spectypes.ErrorReasonVersion, spectypes.ErrorReasonMethodOff,
		},
		spectypes.ErrorClassC4: nil,
		spectypes.ErrorClassC5: nil,
	}
	writeVerdicts = []string{spectypes.ErrorWriteTookIt, spectypes.ErrorWriteRefusedIt, spectypes.ErrorWriteMayHaveRun}
	scopes        = []string{spectypes.ErrorRowScopeRead, spectypes.ErrorRowScopeWrite, spectypes.ErrorRowScopeBoth}
	fields        = []string{spectypes.ErrorRowFieldText, spectypes.ErrorRowFieldDetail}
	rowIDPattern  = regexp.MustCompile(`^[a-z][a-z0-9]*\.[a-z0-9]+(_[a-z0-9]+)*$`)
	// plainTextMethodPattern is a plain_text entry: a REST method as a row's methods name one
	// (common.ErrorRowMethod), "VERB name": the verb, one space, then the api's name as the spec
	// writes it, which may hold spaces (CONCORDIUM's "/v0/accBalance/{account address}") or start
	// without a slash (ARWEAVE's POST "transaction").
	plainTextMethodPattern = regexp.MustCompile(`^(GET|POST|PUT|PATCH|DELETE|HEAD|OPTIONS) \S.*$`)
)

// Section checks spec's own `errors` section. served is every interface the spec serves, its
// imports included (ServedInterfaces); nil when the caller can't tell, which skips the checks that
// need it.
func Section(spec spectypes.Spec, served map[string]bool) []Finding {
	section := spec.Errors
	if section == nil {
		return nil
	}
	v := &validator{spec: spec.Index, served: served, names: ownNamePattern()}
	// A section of this version the router could not decode is dropped whole at boot (PRD §5.6),
	// whatever its fields say: report it rather than check the empty struct it decoded to.
	if err := section.DecodeError(); err != nil {
		v.add("", "4.1/schema", ReasonSchemaUnknown, "the router cannot decode the section: %v", err)
		return v.findings
	}
	if section.SchemaVersion != SchemaVersion {
		v.add("", "4.1/schema_version", ReasonSchemaUnknown, "schema_version %d: this router reads %d", section.SchemaVersion, SchemaVersion)
		return v.findings
	}
	for _, apiInterface := range section.WriteRows {
		v.checkInterface("", "2.1/write_rows", apiInterface)
	}
	v.unique("", "2.1/write_rows", section.WriteRows)
	v.unique("", "2.1/plain_text", section.PlainText)
	// plain_text matches a read's or a write's method exactly, so a malformed entry would leave the
	// method it meant JSON-only (MAG-5254, MAG-6260); whether it names an api the chain declares is
	// plainTextAPIs'.
	for _, method := range section.PlainText {
		if !plainTextMethodPattern.MatchString(method) {
			v.add("", "2.1/plain_text", ReasonRuleViolation, "%q is not a REST method: \"VERB name\", the verb, one space and the api's name, as a row's methods name one", method)
		}
	}
	shapeIDs := map[string]bool{}
	for _, shape := range section.Shapes {
		if shape == nil {
			continue
		}
		if shapeIDs[shape.ID] {
			v.add(shape.ID, "2.4/id", ReasonRuleViolation, "a second shape with this id")
		}
		shapeIDs[shape.ID] = true
		v.shape(shape)
	}
	rowIDs := map[string]bool{}
	for _, row := range section.Rows {
		if row == nil {
			continue
		}
		if rowIDs[row.ID] {
			v.add(row.ID, "2.2/id", ReasonRuleViolation, "a second row with this id in the same spec")
		}
		rowIDs[row.ID] = true
		v.row(row)
	}
	return v.findings
}

// plainTextAPIs checks spec index's own plain_text against the REST apis it serves (PRD §2.1,
// MAG-5254): each method names an api of an enabled REST collection the spec or one of its imports
// declares, as common.ErrorRowMethod names it ("GET /blocks/{height}"). The list matches a read's
// method exactly, so an entry that names no api leaves the read it meant JSON-only. The caller runs it
// only when every import was read. A malformed entry is Section's finding already.
func plainTextAPIs(specs map[string]spectypes.Spec, index string) []Finding {
	section := specs[index].Errors
	if section == nil || len(section.PlainText) == 0 {
		return nil
	}
	declared := map[string]bool{}
	for _, candidate := range append([]string{index}, imported(specs, index)...) {
		for _, collection := range specs[candidate].ApiCollections {
			if collection == nil || !collection.Enabled || collection.CollectionData.ApiInterface != spectypes.APIInterfaceRest {
				continue
			}
			for _, api := range collection.Apis {
				if api != nil && api.Enabled {
					declared[common.ErrorRowMethod(spectypes.APIInterfaceRest, collection.CollectionData.Type, api.Name)] = true
				}
			}
		}
	}
	var findings []Finding
	for _, method := range section.PlainText {
		if plainTextMethodPattern.MatchString(method) && !declared[method] {
			findings = append(findings, Finding{
				Spec: index, Rule: "2.1/plain_text", Reason: ReasonRuleViolation,
				Detail: fmt.Sprintf("%q names no REST api the spec or its imports declare", method),
			})
		}
	}
	return findings
}

// ServedInterfaces is every interface the spec index serves: an enabled collection of its own or,
// through its imports, of theirs. A collection a spec declares replaces the same collection of its
// imports, as spec expansion combines them, so one the spec disables is not served whatever its
// parent says; a disabled collection is never served. missing names the imports specs lacks, whose
// collections are then unknown.
func ServedInterfaces(specs map[string]spectypes.Spec, index string) (served map[string]bool, missing []string) {
	served = map[string]bool{}
	seen := map[string]bool{}
	declared := map[spectypes.CollectionData]bool{}
	var walk func(string)
	walk = func(index string) {
		if seen[index] {
			return
		}
		seen[index] = true
		spec, found := specs[index]
		if !found {
			missing = append(missing, index)
			return
		}
		for _, collection := range spec.ApiCollections {
			if collection == nil || declared[collection.CollectionData] {
				continue
			}
			declared[collection.CollectionData] = true
			if collection.Enabled && collection.CollectionData.ApiInterface != "" {
				served[collection.CollectionData.ApiInterface] = true
			}
		}
		for _, imported := range spec.Imports {
			walk(imported)
		}
	}
	walk(index)
	return served, missing
}

type validator struct {
	spec     string
	served   map[string]bool
	names    *regexp.Regexp
	findings []Finding
}

func (v *validator) add(item, rule, reason, format string, args ...any) {
	v.findings = append(v.findings, Finding{Spec: v.spec, Item: item, Rule: rule, Reason: reason, Detail: fmt.Sprintf(format, args...)})
}

func (v *validator) checkInterface(item, rule, apiInterface string) {
	if !apiInterfaces[apiInterface] {
		v.add(item, rule, ReasonRuleViolation, "%q is not an interface (jsonrpc, tendermintrpc, rest, grpc, graphql)", apiInterface)
		return
	}
	if v.served != nil && !v.served[apiInterface] {
		v.add(item, rule, ReasonRuleViolation, "%s is not an interface this spec or its imports serve", apiInterface)
	}
}

// source checks a row's or shape's source (PRD §4.4): present, on the router's allowlist of origins,
// pinned to a tag or commit (sourceProblem).
func (v *validator) source(item, source string) {
	if source == "" {
		v.add(item, "2.2/source", ReasonRuleViolation, "a row or shape names its source: the node software's definition, pinned (§4.4)")
		return
	}
	if problem := sourceProblem(source); problem != "" {
		v.add(item, "4.4/source", ReasonRuleViolation, "%s: %s", source, problem)
	}
}

// grpcShapeMethods checks a gRPC shape's methods (PRD §4.1): each is one whose definition the router
// bundles (common.BundledGRPCMethods), the only replies whose fields its pointers can read; a shape
// naming none would read every method's.
func (v *validator) grpcShapeMethods(shape *spectypes.ErrorShape) {
	bundled := common.BundledGRPCMethods()
	if len(shape.Methods) == 0 {
		v.add(shape.ID, "4.1/shape_grpc_method", ReasonRuleViolation, "a gRPC shape names its methods, each one whose definition the router bundles (MAG-5128)")
		return
	}
	for _, method := range shape.Methods {
		if !bundled[method] {
			v.add(shape.ID, "4.1/shape_grpc_method", ReasonRuleViolation, "%s: the router bundles no definition of this method, so it can't read its replies' fields (MAG-5128)", method)
		}
	}
}

// unique reports the first value that repeats in a list the schema declares unique.
func (v *validator) unique(item, rule string, values []string) {
	seen := map[string]bool{}
	for _, value := range values {
		if seen[value] {
			v.add(item, rule, ReasonRuleViolation, "%q appears twice", value)
			return
		}
		seen[value] = true
	}
}

func (v *validator) shape(shape *spectypes.ErrorShape) {
	// A disabled shape removes the inherited shape with its id, so it needs one as much as any
	// shape does (the schema requires it too).
	if shape.ID == "" {
		v.add("", "2.4/id", ReasonRuleViolation, "a shape without an id")
	}
	if shape.Disabled {
		return
	}
	v.checkInterface(shape.ID, "4.1/shape_interface", shape.Interface)
	v.unique(shape.ID, "2.4/methods", shape.Methods)
	v.source(shape.ID, shape.Source)
	if shape.Interface == spectypes.APIInterfaceGrpc {
		v.grpcShapeMethods(shape)
	}
	if shape.Code == "" {
		v.add(shape.ID, "2.4/code", ReasonRuleViolation, "a shape points at the chain's code")
	}
	if shape.When != nil {
		equals, not := len(shape.When.Equals) > 0, len(shape.When.Not) > 0
		if equals == not {
			v.add(shape.ID, "2.4/when", ReasonRuleViolation, "when takes one check, equals or not")
		}
		for _, value := range []json.RawMessage{shape.When.Equals, shape.When.Not} {
			if !isMatchValue(value) {
				v.add(shape.ID, "2.4/when", ReasonRuleViolation, "%s: a check's value is a number, string, boolean or null", string(value))
			}
		}
	}
	pointers := []string{shape.Code, shape.Space, shape.Message}
	if shape.When != nil {
		pointers = append(pointers, shape.When.At)
	}
	for _, pointer := range pointers {
		if pointer != "" && !common.IsJSONPointer(pointer) {
			v.add(shape.ID, "4.1/shape_pointer", ReasonRuleViolation, "%q is not a JSON Pointer (RFC 6901)", pointer)
		}
	}
}

func (v *validator) row(row *spectypes.ErrorRow) {
	id := row.ID
	if !rowIDPattern.MatchString(id) {
		v.add(id, "2.2/id", ReasonRuleViolation, "an id is <family>.<snake_case>")
	}
	if row.Disabled {
		if len(row.Interface) > 0 || len(row.Methods) > 0 || row.Error != "" || row.Class != "" || row.HasCode() || row.Contains != "" || row.Regex != "" {
			v.add(id, "2.2/disabled", ReasonRuleViolation, "a disabled row carries only id, disabled and note")
		}
		return
	}
	if len(row.Interface) == 0 {
		v.add(id, "2.2/interface", ReasonRuleViolation, "a row names its interface")
	}
	for _, apiInterface := range row.Interface {
		v.checkInterface(id, "2.2/interface", apiInterface)
	}
	v.unique(id, "2.2/interface", []string(row.Interface))
	v.unique(id, "2.2/methods", row.Methods)
	v.source(id, row.Source)
	if row.Scope != "" && !oneOf(row.Scope, scopes) {
		v.add(id, "2.2/scope", ReasonRuleViolation, "scope %q: read, write or both", row.Scope)
	}
	v.matchers(row)
	v.verdict(row)
	if row.Answer {
		v.answerRow(row)
	} else {
		v.errorRow(row)
	}
}

// matchers checks a row's match keys: their own rules (§2.2) and the ones a row may not use (§4.3).
func (v *validator) matchers(row *spectypes.ErrorRow) {
	id := row.ID
	if row.Contains != "" && row.Regex != "" {
		v.add(id, "2.2/regex", ReasonRuleViolation, "contains and regex together")
	}
	var re *regexp.Regexp
	if row.Regex != "" {
		compiled, err := regexp.Compile(row.Regex)
		if err != nil {
			v.add(id, "2.2/regex", ReasonRuleViolation, "the regex does not compile: %v", err)
		} else {
			re = compiled
		}
	}
	if row.Field != "" {
		if !oneOf(row.Field, fields) {
			v.add(id, "2.2/field", ReasonRuleViolation, "field %q: text or detail", row.Field)
		}
		if row.Contains == "" && row.Regex == "" {
			v.add(id, "2.2/field", ReasonRuleViolation, "field without contains or regex")
		}
	}
	if len(row.Path) > 0 && !(len(row.Interface) == 1 && row.Interface[0] == spectypes.APIInterfaceGraphQL) {
		v.add(id, "4.1/path", ReasonRuleViolation, "path is GraphQL's only")
	}
	if len(row.Status) > 0 {
		v.status(row)
	}
	if row.HasCode() && !isMatchValue(row.Code) {
		v.add(id, "2.2/code", ReasonRuleViolation, "code %s: a number, string, boolean or null", string(row.Code))
	}
	if row.HasCode() && is429(row.Code) {
		v.add(id, "4.3/code", ReasonRuleViolation, "code 429: a 429 code inside a 2xx body is unknown (Part IV decision 1)")
	}
	matches := func(text string) bool {
		lower := strings.ToLower(text)
		if row.Contains != "" {
			c := strings.ToLower(row.Contains)
			return strings.Contains(lower, c) || strings.Contains(c, lower)
		}
		return re != nil && regexReaches(row.Regex, text)
	}
	if row.Contains == "" && re == nil {
		return
	}
	for _, status := range common.StatusDecidedHTTPStatuses {
		if prefix := fmt.Sprintf("HTTP %d: ", status); matches(prefix) {
			v.add(id, "4.3/text", ReasonRuleViolation, "matches the router's %q prefix: the status %d decides", prefix, status)
		}
	}
	if appliesToAny(row, spectypes.APIInterfaceGrpc) && matches(common.GRPCGatewayStatusText) {
		v.add(id, "4.3/text", ReasonRuleViolation, "matches grpc-go's %q: a gateway's status, not the node's answer", common.GRPCGatewayStatusText)
	}
	if appliesToAny(row, spectypes.APIInterfaceRest, spectypes.APIInterfaceGraphQL) {
		for _, phrase := range common.RouteRefusalPhrases() {
			if matches(phrase) {
				v.add(id, "4.3/text", ReasonRuleViolation, "matches the route-refusal phrase %q the router's REST rows read (until MAG-5840)", phrase)
			}
		}
	}
}

// status checks a row's status against each interface it applies to (§2.2, §4.3).
func (v *validator) status(row *spectypes.ErrorRow) {
	id := row.ID
	var number int
	var name string
	if err := json.Unmarshal(row.Status, &number); err != nil {
		if err := json.Unmarshal(row.Status, &name); err != nil {
			v.add(id, "2.2/status", ReasonRuleViolation, "status %s: an HTTP status number or a gRPC status name", string(row.Status))
			return
		}
	}
	for _, apiInterface := range row.Interface {
		// On grpc a number is an HTTP status too: a gateway's, which a record carries when grpc-go
		// reports "unexpected HTTP status code received from server: NNN" (PRD §3.1, Part III D12),
		// and which the matcher reads as such (statusMatches).
		if apiInterface == spectypes.APIInterfaceGrpc && name != "" {
			if _, ok := common.GRPCStatusCodeNamed(name); !ok {
				v.add(id, "4.3/status", ReasonRuleViolation, "%q is not a gRPC status", name)
				continue
			}
			if oneOf(name, common.StatusDecidedGRPCStatuses) {
				v.add(id, "4.3/status", ReasonRuleViolation, "the status %s decides: never a row's", name)
			}
			if name == "RESOURCE_EXHAUSTED" && !(row.Class == spectypes.ErrorClassC4 ||
				(row.Class == spectypes.ErrorClassC2 && row.EffectiveReason() == spectypes.ErrorReasonOverLimit)) {
				v.add(id, "4.3/status", ReasonRuleViolation, "RESOURCE_EXHAUSTED only on a C2 over_limit or a C4 row")
			}
			continue
		}
		if name != "" || number < 100 || number > 599 {
			v.add(id, "4.3/status", ReasonRuleViolation, "status %s is not an HTTP status, which %s replies carry", string(row.Status), apiInterface)
			continue
		}
		for _, decided := range common.StatusDecidedHTTPStatuses {
			if number == decided {
				v.add(id, "4.3/status", ReasonRuleViolation, "the status %d decides: never a row's", number)
			}
		}
	}
}

// verdict checks the row's error, class, reason and write (§4.1, §4.2).
func (v *validator) verdict(row *spectypes.ErrorRow) {
	id := row.ID
	if row.Class != "" {
		reasons, known := classes[row.Class]
		switch {
		case !known:
			v.add(id, "4.1/class", ReasonRuleViolation, "class %q: a row gives C2, C3, C4 or C5", row.Class)
		case row.Reason != "" && !oneOf(row.Reason, reasons):
			v.add(id, "4.1/reason", ReasonRuleViolation, "reason %q: class %s takes %s", row.Reason, row.Class, describe(reasons))
		case row.Class == spectypes.ErrorClassC3 && row.Reason == "":
			v.add(id, "4.1/reason", ReasonRuleViolation, "a C3 row gives its reason")
		}
	} else if row.Reason != "" {
		v.add(id, "4.1/reason", ReasonRuleViolation, "a reason without a class")
	}
	if row.Write != "" {
		if !oneOf(row.Write, writeVerdicts) {
			v.add(id, "4.1/write", ReasonRuleViolation, "write %q: took_it, refused_it or may_have_run", row.Write)
		}
		if row.Scope == spectypes.ErrorRowScopeRead {
			v.add(id, "4.1/write", ReasonRuleViolation, "write on a read row")
		}
	}
	if row.Error == "" {
		return
	}
	routerError, registered := routerErrorByName(row.Error)
	if registered {
		if reason := forbiddenVerdict(routerError, row); reason != "" {
			v.add(id, "4.2/error", ReasonRuleViolation, "%s: %s", row.Error, reason)
		}
		v.registeredClass(row, routerError)
		return
	}
	// The chain's own verdict: named for its family, with a class (and a C3's reason).
	if !v.names.MatchString(row.Error) {
		v.add(id, "4.1/error", ReasonRuleViolation, "%s: a chain's own verdict is CHAIN_<TOKEN>_* or NODE_<TOKEN>_*, TOKEN its family's (COSMOS for Cosmos SDK)", row.Error)
	}
	if row.Class == "" {
		v.add(id, "4.1/class", ReasonRuleViolation, "%s is the chain's own verdict: the row gives its class", row.Error)
	}
}

// registeredClass checks a row naming a registered verdict against the class the router declares
// for it (§4.1): a chain's own verdict declares its class, and a C3 its reason, where it is
// registered (common.RouterError.Class), and a row naming it gives exactly those; a verdict the
// router relies on declares none, and an error row naming it gives none. An answer row's not-found
// keeps the C3 and not_found answerRow requires, whatever verdict it names. A verdict whose class or
// reason the router changed before lava-specs main's rows followed (common.RowClassesPendingInLavaSpecs)
// also takes an error row giving what the entry says those rows give: the registered class acts for
// it.
func (v *validator) registeredClass(row *spectypes.ErrorRow, routerError *common.RouterError) {
	id := row.ID
	if routerError.Class != "" {
		// A migrated verdict is checked against the router's flags while the router still carries it
		// (PRD §4.1, Steps 1 and 2): its declaration is what a row must give, and it must be the class
		// the flags give, or the row's class means something the relay path won't do.
		if flagsClass, ok := common.ClassOfFlags(routerError); !ok || flagsClass != routerError.Class {
			v.add(id, "4.1/migrated_flags", ReasonRuleViolation, "%s is registered as class %s, but the router's flags for it give %q: the router's definition and its declaration disagree, so no row can name it", row.Error, routerError.Class, flagsClass)
			return
		}
	}
	if routerError.Class == "" {
		if !row.Answer && (row.Class != "" || row.Reason != "") {
			v.add(id, "4.1/class", ReasonRuleViolation, "%s declares no class where it is registered (the router relies on it, or its family's table has not moved): a row naming it gives none", row.Error)
		}
		return
	}
	if pending, ok := common.RowClassesPendingInLavaSpecs[routerError.Name]; ok && !row.Answer && row.Class == pending.Class && row.Reason == pending.Reason {
		// A row written before the router changed the class: the registered class acts.
		return
	}
	if row.Class != routerError.Class {
		v.add(id, "4.1/class", ReasonRuleViolation, "%s is a chain's own verdict, registered as class %s: the row gives %q", row.Error, routerError.Class, row.Class)
		return
	}
	if routerError.Reason != "" && row.Reason != routerError.Reason {
		v.add(id, "4.1/reason", ReasonRuleViolation, "%s is registered as %s %s: the row gives reason %q", row.Error, routerError.Class, routerError.Reason, row.Reason)
	}
}

// routerErrorByName is the registry's lookup (common.RouterErrorByName); a test swaps it for a verdict
// the registry can't hold, one whose flags and declaration disagree.
var routerErrorByName = common.RouterErrorByName

// forbiddenVerdict is why no row may name routerError (§4.2), "" when one may.
func forbiddenVerdict(routerError *common.RouterError, row *spectypes.ErrorRow) string {
	switch {
	case routerError == common.RouterErrorUnknown:
		return "the router's unknown default"
	case strings.HasPrefix(routerError.Name, "PROTOCOL_"):
		return "a protocol verdict"
	case routerError.SubCategory == common.SubCategoryRateLimit:
		return "a rate-limit verdict: a chain's quota row names its own C4 verdict"
	case routerError == common.RouterErrorChainTxAlreadyKnown && row.Write != spectypes.ErrorWriteTookIt:
		return "only a duplicate row (write: took_it) names it"
	}
	for _, decided := range common.StatusDecidedVerdicts {
		if routerError == decided {
			return "C6: the status decides it"
		}
	}
	return ""
}

// answerRow checks a row that reads a 2xx answer (§2.2, §4.1).
func (v *validator) answerRow(row *spectypes.ErrorRow) {
	id := row.ID
	if len(row.Methods) == 0 {
		v.add(id, "4.1/answer", ReasonRuleViolation, "an answer row names its methods")
	}
	if row.Contains != "" || row.Regex != "" || len(row.Status) > 0 || len(row.Path) > 0 {
		v.add(id, "4.1/answer", ReasonRuleViolation, "an answer row matches by at with code or present, nothing else")
	}
	if row.At == "" && (row.HasCode() || row.Present != nil) {
		v.add(id, "4.1/answer", ReasonRuleViolation, "code or present on an answer row needs at")
	}
	if row.At != "" {
		if !common.IsJSONPointer(row.At) {
			v.add(id, "4.1/answer", ReasonRuleViolation, "at %q is not a JSON Pointer (RFC 6901)", row.At)
		}
		if !row.HasCode() && row.Present == nil {
			v.add(id, "4.1/answer", ReasonRuleViolation, "at with code or present")
		}
	}
	success := row.Write == spectypes.ErrorWriteTookIt && row.Error == "" && row.Class == "" && row.Reason == ""
	notFound := row.Error != "" && row.Class == spectypes.ErrorClassC3 && row.Reason == spectypes.ErrorReasonNotFound && row.Write == ""
	if !success && !notFound {
		v.add(id, "4.1/answer", ReasonRuleViolation, "an answer row gives a success (write: took_it alone) or a not-found (error, C3, not_found)")
	}
}

// errorRow checks a row that reads an error record (§2.2, §4.1).
func (v *validator) errorRow(row *spectypes.ErrorRow) {
	id := row.ID
	if row.At != "" || row.Present != nil {
		v.add(id, "4.1/at", ReasonRuleViolation, "at and present are an answer row's")
	}
	if row.Error == "" {
		v.add(id, "2.2/error", ReasonRuleViolation, "an error row names its verdict")
	}
	if row.HasCode() || row.Contains != "" || row.Regex != "" {
		return
	}
	statusAlone := len(row.Status) > 0 && (onlyInterface(row, spectypes.APIInterfaceGrpc) || string(row.Status) == "409")
	if !statusAlone {
		v.add(id, "2.2/match", ReasonRuleViolation, "an error row matches code, contains or regex (status alone only on a gRPC-only row or a bare HTTP 409)")
	}
}

// ownNamePattern is CHAIN_<TOKEN>_* / NODE_<TOKEN>_* over the registry's families' tokens.
func ownNamePattern() *regexp.Regexp {
	families := common.ChainFamilies()
	names := make([]string, 0, len(families))
	for _, family := range families {
		names = append(names, regexp.QuoteMeta(common.ChainFamilyToken(family)))
	}
	sort.Sort(sort.Reverse(sort.StringSlice(names)))
	return regexp.MustCompile(`^(CHAIN|NODE)_(` + strings.Join(names, "|") + `)_[A-Z0-9]+(_[A-Z0-9]+)*$`)
}

// isMatchValue reports whether raw, a match value (a row's code, a check's equals or not), is a
// number, string, boolean or null, or absent: never an object or array (PRD §2.2).
func isMatchValue(raw json.RawMessage) bool {
	trimmed := strings.TrimSpace(string(raw))
	return trimmed == "" || (trimmed[0] != '{' && trimmed[0] != '[')
}

// regexReaches reports whether a row's regex can match text as a reply carries it: in any casing,
// since the record keeps the node's casing and the router's own rows read these texts
// case-insensitively, or followed by more, when a literal run of the pattern holds the text
// ("route not found: /v1" holds "route not found"; "^HTTP 429: Too Many" holds "HTTP 429: ").
func regexReaches(pattern, text string) bool {
	if folded, err := regexp.Compile("(?i)" + pattern); err == nil && folded.MatchString(text) {
		return true
	}
	lower := strings.ToLower(text)
	for _, literal := range regexLiterals(pattern) {
		if strings.Contains(strings.ToLower(literal), lower) {
			return true
		}
	}
	return false
}

// regexLiterals are the runs of literal text a pattern requires, each as written.
func regexLiterals(pattern string) []string {
	parsed, err := syntax.Parse(pattern, syntax.Perl)
	if err != nil {
		return nil
	}
	var runs []string
	var walk func(*syntax.Regexp)
	walk = func(re *syntax.Regexp) {
		switch re.Op {
		case syntax.OpLiteral:
			runs = append(runs, string(re.Rune))
		case syntax.OpConcat:
			var run []rune
			for _, sub := range re.Sub {
				if sub.Op == syntax.OpLiteral {
					run = append(run, sub.Rune...)
					continue
				}
				if len(run) > 0 {
					runs = append(runs, string(run))
					run = nil
				}
				walk(sub)
			}
			if len(run) > 0 {
				runs = append(runs, string(run))
			}
		default:
			for _, sub := range re.Sub {
				walk(sub)
			}
		}
	}
	walk(parsed.Simplify())
	return runs
}

func is429(raw json.RawMessage) bool {
	var number json.Number
	if err := json.Unmarshal(raw, &number); err == nil {
		return number.String() == "429"
	}
	var text string
	if err := json.Unmarshal(raw, &text); err == nil {
		return strings.TrimSpace(text) == strconv.Itoa(429)
	}
	return false
}

func appliesToAny(row *spectypes.ErrorRow, apiInterfaces ...string) bool {
	for _, apiInterface := range row.Interface {
		if oneOf(apiInterface, apiInterfaces) {
			return true
		}
	}
	return false
}

func onlyInterface(row *spectypes.ErrorRow, apiInterface string) bool {
	return len(row.Interface) == 1 && row.Interface[0] == apiInterface
}

func oneOf(value string, set []string) bool {
	for _, member := range set {
		if value == member {
			return true
		}
	}
	return false
}

func describe(reasons []string) string {
	if len(reasons) == 0 {
		return "none"
	}
	return strings.Join(reasons, ", ")
}
