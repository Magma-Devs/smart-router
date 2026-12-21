package common

import (
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The matching order (PRD PER-CHAIN-ERROR-CLASSIFICATION §3.2; MAG-5597): for a reply, first match
// wins, in these stages. Steps 1 to 3 are the prefix (§5.1): router code that runs ahead of every
// spec row, whatever a row's text says, with the two exceptions the rulebook sets, a write's success
// and duplicate rows (step 2) and the chain's over-limit row on gRPC RESOURCE_EXHAUSTED (step 3).
// Then the router-owned XRP rows that come first (§5.5), the chain's spec rows, and the router's own
// tables (the XRP catch-all, the family rows, the family's rows keyed by interface, the transport
// rows, the bare status) last.
//
// The status a stage reads is the record's Status (§3.1), never a number inside the body: the
// HTTPStatusContains text rows (httpStatusMessageMappings) are transport rows at the last stage,
// where evm_http_429 and evm_http_503 keep their verdicts.
//
// What the prefix decides on every interface: a 429 is a rate limit (the senders fail the attempt on
// that status alone before the body is read; MAG-3030), and a connection-level fault in the reply's
// text is no reply. On a REST read, a 401, 402 or 403 is the provider refusing the router (C6),
// whatever the body (MAG-5254 item 3). The rulebook's other status rules (401, 402 and 403 on
// JSON-RPC, gRPC PERMISSION_DENIED and UNAUTHENTICATED, as C6) are MAG-5248 item 1's and MAG-5132's
// to add here; until they land those replies reach the rows, as on main.

// Stage is the stage of the order that decided a reply.
type Stage int

const (
	StageNone Stage = iota
	// StageNoReply is §3.2 step 1: a connection-level fault, no reply.
	StageNoReply
	// StageWriteRow is step 2: on a write copy whose chain's write rows have shipped, a success or
	// duplicate row said the copy took it.
	StageWriteRow
	// StageStatus is step 3: the status decided, or the chain's over-limit row on RESOURCE_EXHAUSTED.
	StageStatus
	// StageXRPFirst is step 4.1: a router-owned XRP row that comes first (§5.5).
	StageXRPFirst
	// StageSpecRow is step 4.2: one of the chain's spec rows.
	StageSpecRow
	// StageRouterRows is steps 4.3 and 6: the router's own tables, the XRP catch-all, the family
	// rows, the family's rows keyed by interface (chainInterfaceErrorMappings), and the transport
	// rows with their status rows (ClassifyRecord).
	StageRouterRows
	// StageCosmosRefusal is the router stage the ten Cosmos broadcast refusal rows run as, ahead of the
	// chain's spec rows (cosmosTxRefusalRows; MAG-5606, decided 2026-11-29): they read the text the
	// broadcast checker writes ("cosmos tx refused: code N, codespace …"), which a shape would replace
	// with the raw_log, so they can't wait for the family stage. Appended last: a stage's number says
	// nothing about its place in the order.
	StageCosmosRefusal
)

func (s Stage) String() string {
	switch s {
	case StageNoReply:
		return "no_reply"
	case StageWriteRow:
		return "write_row"
	case StageStatus:
		return "status"
	case StageXRPFirst:
		return "xrp_first"
	case StageSpecRow:
		return "spec_row"
	case StageRouterRows:
		return "router_rows"
	case StageCosmosRefusal:
		return "cosmos_refusal"
	default:
		return "none"
	}
}

// ReplyContext is what the order needs about the request the reply answers, beside the record.
type ReplyContext struct {
	// Method is the api's name as the spec writes it ("eth_sendRawTransaction",
	// "POST /cosmos/tx/v1beta1/txs"), which a row's methods name.
	Method string
	// IsWrite says the api is stateful: a write copy, which step 2 and a row's scope read.
	IsWrite bool
	// RESTRead says the reply answers a REST read: neither a write nor a broadcast, the one notion
	// the REST sender and the results manager share (rpcInterfaceMessages.RestMessage.IsRead). A
	// broadcast the spec does not mark stateful is no write (IsWrite false) and no read either. Step 3
	// reads a REST read's 401, 402 and 403 by their status (MAG-5254).
	RESTRead bool
	// Body is the reply body, for a success row's `at` on a write copy (step 2). Decoded only then.
	Body []byte
	// ConnectionError is a connection-level fault the caller found in the reply's text
	// (DetectConnectionErrorInReplyText) or on the call (DetectConnectionError); nil when none.
	ConnectionError *RouterError
}

// Verdict is what the order decided and where.
type Verdict struct {
	Stage Stage
	// RouterError is the router's verdict. Nil only when a spec row decided with a class of its own
	// (Row set, no `error` name): what the router does with a chain's own class is MAG-5606's.
	RouterError *RouterError
	// Row is the spec row that decided, at StageWriteRow, StageStatus (the over-limit row) and
	// StageSpecRow; nil elsewhere.
	Row *spectypes.ErrorRow
	// TookIt says a write copy's reply was read as the write landing (step 2; PRD §5.2, R-L).
	TookIt bool
}

// Classified is the router's verdict, RouterErrorUnknown when a spec row's own class decided.
func (v Verdict) Classified() *RouterError {
	if v.RouterError == nil {
		return RouterErrorUnknown
	}
	return v.RouterError
}

// ClassifyInOrder runs the order on record, a reply to the request ctx describes, with the chain's
// policy (nil for a chain without one) and family.
func ClassifyInOrder(policy *spectypes.ErrorsSection, family ChainFamily, record ErrorRecord, ctx ReplyContext) Verdict {
	return ClassifyInOrderIn(policy, FamilyScope(family), record, ctx)
}

// ClassifyInOrderIn is ClassifyInOrder in the chain's scope, as ClassifyErrorIn is ClassifyError's: a
// caller that knows the chain passes ChainScopeOf, so the router's rows read the EVM node software's
// words on a chain of another family that serves EVM JSON-RPC. The prefix and the XRP rows read the
// family.
func ClassifyInOrderIn(policy *spectypes.ErrorsSection, scope ChainScope, record ErrorRecord, ctx ReplyContext) Verdict {
	family := scope.Family
	if verdict, ok := ClassifyPrefix(policy, family, record, ctx); ok {
		return verdict
	}
	if routerError, ok := classifyXRPFirst(family, record); ok {
		return Verdict{Stage: StageXRPFirst, RouterError: routerError}
	}
	if routerError, ok := classifyCosmosRefusal(family, record); ok {
		return Verdict{Stage: StageCosmosRefusal, RouterError: routerError}
	}
	if policy != nil {
		if row, ok := matchSpecRow(policy.Rows, record, ctx); ok {
			return specRowVerdict(StageSpecRow, row)
		}
	}
	return Verdict{Stage: StageRouterRows, RouterError: ClassifyRecordIn(scope, record)}
}

// matchSpecRow is step 4.2: the first of the chain's spec rows that reads record, a reply to the
// request ctx describes. An application's own text (applicationText: a failed abci_query's log, a
// failed contract query's text) can say anything, the node's words included, so a row whose verdict
// says something about the node (speaksForTheNode: a strike or a hold-off) is not applied to it, as
// the router's own rows are not (ClassifyError, familyStageVerdict). A row about the request or the
// chain still is.
func matchSpecRow(rows []*spectypes.ErrorRow, record ErrorRecord, ctx ReplyContext) (*spectypes.ErrorRow, bool) {
	if _, _, message := routerRowInputs(record); applicationText(message) {
		rows = rowsNotSpeakingForTheNode(rows)
	}
	return MatchErrorRow(rows, record, ctx.Method, ctx.IsWrite)
}

// rowsNotSpeakingForTheNode are the rows whose verdict says nothing about the node (speaksForTheNode).
func rowsNotSpeakingForTheNode(rows []*spectypes.ErrorRow) []*spectypes.ErrorRow {
	kept := make([]*spectypes.ErrorRow, 0, len(rows))
	for _, row := range rows {
		if row != nil && !speaksForTheNode(rowVerdict(row)) {
			kept = append(kept, row)
		}
	}
	return kept
}

// rowVerdict is the verdict a row names, for its flags, as ChainErrorPolicy.VerdictOf resolves it:
// the registered verdict, else the chain's own verdict its class and reason make (chainOwnVerdict;
// a chain's rows give one class per name). A row that names none, such as a success row, gives nil,
// which says nothing about the node.
func rowVerdict(row *spectypes.ErrorRow) *RouterError {
	if row.Error == "" {
		return nil
	}
	if routerError, registered := RouterErrorByName(row.Error); registered {
		return routerError
	}
	return chainOwnVerdict(row.Error, row.Class, row.EffectiveReason())
}

// ClassifyPrefix is §3.2 steps 1 to 3 alone: ok is false when the prefix leaves the reply to the
// rows. A reader that still gives the router's rows the inputs it reads today (the results manager,
// until MAG-5248 moves the JSON-RPC rows onto the record) runs the prefix and then its own rows.
func ClassifyPrefix(policy *spectypes.ErrorsSection, family ChainFamily, record ErrorRecord, ctx ReplyContext) (Verdict, bool) {
	// Step 1: no reply.
	if ctx.ConnectionError != nil {
		return Verdict{Stage: StageNoReply, RouterError: ctx.ConnectionError}, true
	}
	// Step 2: a write copy's success and duplicate rows, once the chain's write rows have shipped.
	if ctx.IsWrite && writeRowsShipped(policy, record.Interface) {
		if row, ok := tookItRow(policy.Rows, record, ctx); ok {
			verdict := specRowVerdict(StageWriteRow, row)
			verdict.TookIt = true
			return verdict, true
		}
	}
	// Step 3: the status decides.
	if record.Interface == spectypes.APIInterfaceGrpc && record.GRPCCode == grpcResourceExhausted {
		if policy != nil {
			if row, ok := MatchErrorRow(overLimitRows(policy.Rows), record, ctx.Method, ctx.IsWrite); ok {
				return specRowVerdict(StageStatus, row), true
			}
		}
		// The rate-limit and quota rows, the pushback metadata and the router's own receive limit
		// are MAG-5132's; the text rows at the last stage read them today.
	}
	if record.Status == httpTooManyRequests {
		return Verdict{Stage: StageStatus, RouterError: RouterErrorNodeRateLimited}, true
	}
	// A REST read's 401, 402 or 403 is the provider refusing the router, whatever the body says
	// (MAG-5254 item 3; RESTReadVerdict): ahead of the chain's spec rows too.
	if record.Interface == spectypes.APIInterfaceRest && ctx.RESTRead && RESTStatusRefusesRouter(record.Status) {
		return Verdict{Stage: StageStatus, RouterError: RouterErrorNodeAccessDenied}, true
	}
	// A JSON-RPC or Tendermint RPC reply's 401, 402 or 403 is the provider refusing the router, whatever
	// the body (rulebook Part IV, 3.1; MAG-5248 item 1), ahead of the chain's spec rows too. A write's
	// copy refused so is refused by its status in the write's outcome as well.
	if (record.Interface == spectypes.APIInterfaceJsonRPC || record.Interface == spectypes.APIInterfaceTendermintRPC) && RESTStatusRefusesRouter(record.Status) {
		return Verdict{Stage: StageStatus, RouterError: JSONRPCRefusalVerdict(record.Status)}, true
	}
	return Verdict{}, false
}

const (
	httpTooManyRequests   = 429
	grpcResourceExhausted = 8 // codes.ResourceExhausted
)

// writeRowsShipped reports whether the chain's write rows are on for apiInterface (PRD §2.1
// write_rows): until then a write copy's reply is judged as a read's, and by the §5.2 signatures.
func writeRowsShipped(policy *spectypes.ErrorsSection, apiInterface string) bool {
	if policy == nil {
		return false
	}
	for _, shipped := range policy.WriteRows {
		if shipped == apiInterface {
			return true
		}
	}
	return false
}

// tookItRow is the first success or duplicate row (`write: took_it`) that reads a write copy's reply:
// an answer row through the reply's body (a success row with `at` reads it under any status, R-L),
// an error row through the record. A plain success beats a duplicate: the answer rows run first.
//
// The reply is an error (it has a record), never an answer: a well-formed error under a 2xx is not
// an answer (§3.1), and an error a shape found inside a success never ends a write's fan-out as its
// success (§8.2, Shapes). So a success row without `at`, which reads a 2xx answer only (§2.2), never
// reads it; only a success row's pointer can show the write landed in an error's body.
func tookItRow(rows []*spectypes.ErrorRow, record ErrorRecord, ctx ReplyContext) (*spectypes.ErrorRow, bool) {
	var answerRows, errorRows []*spectypes.ErrorRow
	for _, row := range rows {
		if row == nil || row.Disabled || row.EffectiveWrite() != spectypes.ErrorWriteTookIt {
			continue
		}
		if row.Answer {
			answerRows = append(answerRows, row)
		} else {
			errorRows = append(errorRows, row)
		}
	}
	if len(answerRows) > 0 && len(ctx.Body) > 0 {
		if doc, ok := DecodeJSONDocument(ctx.Body); ok {
			// success false: an error's body is read as a non-2xx's is, by a success row with `at` only.
			if row, ok := MatchAnswerRow(answerRows, record.Interface, ctx.Method, true, false, doc); ok {
				return row, true
			}
		}
	}
	return MatchErrorRow(errorRows, record, ctx.Method, true)
}

// overLimitRows are the rows that say a reply is the request over a size or count limit (C2
// over_limit): the one spec verdict that beats the status at step 3, on gRPC RESOURCE_EXHAUSTED.
func overLimitRows(rows []*spectypes.ErrorRow) []*spectypes.ErrorRow {
	var over []*spectypes.ErrorRow
	for _, row := range rows {
		if row != nil && !row.Answer && row.Class == spectypes.ErrorClassC2 && row.EffectiveReason() == spectypes.ErrorReasonOverLimit {
			over = append(over, row)
		}
	}
	return over
}

// specRowVerdict is the verdict a spec row gives: the registry's error when the row names one,
// else the row alone with its class.
func specRowVerdict(stage Stage, row *spectypes.ErrorRow) Verdict {
	verdict := Verdict{Stage: stage, Row: row}
	if row.Error != "" {
		if routerError, ok := RouterErrorByName(row.Error); ok {
			verdict.RouterError = routerError
		}
	}
	return verdict
}

// classifyCosmosRefusal runs the ten Cosmos broadcast refusal rows (cosmosTxRefusalRows) as the
// router stage ahead of the chain's spec rows (StageCosmosRefusal), with the inputs the family table
// reads them with (routerRowInputs) and its rule for an application's own text. The family table
// opens with the same rows, so a chain without spec rows gets the verdict it got before the stage.
// They read the record's text, which is the broadcast checker's when no shape read the reply: a shape
// would put the raw_log there and the code on the record, for the chain's code rows to read, and
// lava-specs carries no Cosmos broadcast shape until a shape's `when` can say "code ≠ 0 and height 0"
// (Avi, 29 Nov: a BLOCK-mode transaction that ran and failed is no refusal).
func classifyCosmosRefusal(family ChainFamily, record ErrorRecord) (*RouterError, bool) {
	if family != ChainFamilyCosmosSDK {
		return nil, false
	}
	_, code, message := routerRowInputs(record)
	fromApplication := applicationText(message)
	lowered := strings.ToLower(message)
	for _, mapping := range cosmosTxRefusalRows {
		if fromApplication && speaksForTheNode(mapping.RouterError) {
			continue
		}
		if matchMapping(mapping.Matcher, code, message, lowered) {
			return mapping.RouterError, true
		}
	}
	return nil, false
}

// classifyXRPFirst runs the router-owned XRP rows that come ahead of the chain's spec rows (PRD
// §5.5, §3.2 step 4.1) on an XRP reply's text, as ClassifyError runs them ahead of the family table.
func classifyXRPFirst(family ChainFamily, record ErrorRecord) (*RouterError, bool) {
	if family != ChainFamilyXRP {
		return nil, false
	}
	lowered := strings.ToLower(record.Text)
	for _, mapping := range xrpFirstRows {
		if matchMapping(mapping.Matcher, 0, record.Text, lowered) {
			return mapping.RouterError, true
		}
	}
	return nil, false
}
