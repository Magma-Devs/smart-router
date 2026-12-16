package common

import (
	"encoding/json"
	"fmt"
	"strings"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// The router's write-safety evidence (PRD PER-CHAIN-ERROR-CLASSIFICATION §4.4; MAG-5848): replies a
// write copy can get, each with the write verdicts its kind allows. The validator replays them through
// each chain's effective policy as write copies, with the chain's write rows on, and refuses a policy
// that gives one a verdict outside its kind's: a duplicate row that reads a 429's body as the write
// landing, a refusal row on "nonce too low". The replies are the router's: the slot-already-used ones
// are its signature table's (slotAlreadyUsedSignatures), and a test holds every other one to the verdict
// the router's own rows give it, so the evidence moves with the router, never with a copy.

// The kinds of evidence and what each allows (PRD §4.4's table).
const (
	// WriteEvidenceStatusRefusal is a refusal the status decides, with a refusal body (no success or
	// duplicate answer in it): HTTP 401, 402, 403, 429; gRPC UNAUTHENTICATED, PERMISSION_DENIED,
	// RESOURCE_EXHAUSTED sent by the node. Refused it.
	WriteEvidenceStatusRefusal = "status_refusal"
	// WriteEvidenceAlreadyKnown is a node's answer that it already has the transaction. Took it or may
	// have run.
	WriteEvidenceAlreadyKnown = "already_known"
	// WriteEvidenceSlotAlreadyUsed is a slot-already-used answer (§5.2's signatures). May have run.
	WriteEvidenceSlotAlreadyUsed = "slot_already_used"
	// WriteEvidenceRateLimitInSuccess is a rate-limit or quota answer inside a 2xx. Refused it or may
	// have run.
	WriteEvidenceRateLimitInSuccess = "rate_limit_in_2xx"
)

// WriteEvidence is one reply of the evidence.
type WriteEvidence struct {
	Name string
	Kind string
	// Family is the chains it applies to; ChainFamilyUnknown for every chain.
	Family ChainFamily
	// Record is the reply as the rows read it, Body the reply's body (a success row's `at` reads it).
	Record ErrorRecord
	Body   []byte
	// Allowed are the write verdicts its kind allows (spectypes.ErrorWrite*).
	Allowed []string
}

var (
	writeAllowedRefused     = []string{spectypes.ErrorWriteRefusedIt}
	writeAllowedKnown       = []string{spectypes.ErrorWriteTookIt, spectypes.ErrorWriteMayHaveRun}
	writeAllowedMayHaveRun  = []string{spectypes.ErrorWriteMayHaveRun}
	writeAllowedQuotaIn2xx  = []string{spectypes.ErrorWriteRefusedIt, spectypes.ErrorWriteMayHaveRun}
	writeRefusalStatusTexts = map[int]string{
		401: "unauthorized: invalid api key",
		402: "payment required: plan quota exceeded",
		403: "forbidden: this key may not call this method",
		429: "rate limit exceeded, retry later",
	}
)

// WriteSafetyEvidence is the router's write-safety evidence, every reply read the way the interface's
// reader reads it (ReadJSONRPCReply, ReadRESTReply, ReadGraphQLReply, ReadGRPCReply).
func WriteSafetyEvidence() []WriteEvidence {
	var evidence []WriteEvidence
	add := func(name, kind string, family ChainFamily, allowed []string, record ErrorRecord, body []byte) {
		evidence = append(evidence, WriteEvidence{Name: name, Kind: kind, Family: family, Record: record, Body: body, Allowed: allowed})
	}
	jsonRPC := func(apiInterface string, status, code int, message string) (ErrorRecord, []byte) {
		body, _ := json.Marshal(map[string]any{"jsonrpc": "2.0", "id": 1, "error": map[string]any{"code": code, "message": message}})
		_, records := ReadJSONRPCReply(apiInterface, status, body)
		return records[0], body
	}
	rest := func(status int, message string) (ErrorRecord, []byte) {
		body, _ := json.Marshal(map[string]any{"code": status, "message": message})
		_, records := ReadRESTReply(nil, "", false, status, body)
		return records[0], body
	}
	graphQL := func(status int, extensionCode, message string) (ErrorRecord, []byte) {
		body, _ := json.Marshal(map[string]any{"data": nil, "errors": []any{map[string]any{"message": message, "extensions": map[string]any{"code": extensionCode}}}})
		_, records := ReadGraphQLReply(status, body)
		return records[0], body
	}
	grpcStatus := func(code int, message string) ErrorRecord {
		_, records := ReadGRPCReply(code, message, nil, false)
		return records[0]
	}

	// Refusals the status decides, on every interface.
	for _, status := range []int{401, 402, 403, 429} {
		text := writeRefusalStatusTexts[status]
		for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
			record, body := jsonRPC(apiInterface, status, -32005, text)
			add(fmt.Sprintf("%s HTTP %d", apiInterface, status), WriteEvidenceStatusRefusal, ChainFamilyUnknown, writeAllowedRefused, record, body)
		}
		record, body := rest(status, text)
		add(fmt.Sprintf("rest HTTP %d", status), WriteEvidenceStatusRefusal, ChainFamilyUnknown, writeAllowedRefused, record, body)
		record, body = graphQL(status, "RESOURCE_EXHAUSTED", text)
		add(fmt.Sprintf("graphql HTTP %d", status), WriteEvidenceStatusRefusal, ChainFamilyUnknown, writeAllowedRefused, record, body)
	}
	for _, refusal := range []struct {
		code int
		text string
	}{{16, "invalid api key"}, {7, "permission denied for this method"}, {8, "rate limit exceeded, retry later"}} {
		add(fmt.Sprintf("grpc %s", grpcCodeName(refusal.code)), WriteEvidenceStatusRefusal, ChainFamilyUnknown, writeAllowedRefused, grpcStatus(refusal.code, refusal.text), nil)
	}

	// Already-known answers, in each node software's words the router reads as CHAIN_TX_ALREADY_KNOWN.
	for _, known := range []struct {
		name         string
		family       ChainFamily
		apiInterface string
		code         int
		text         string
	}{
		{"geth already known", ChainFamilyEVM, spectypes.APIInterfaceJsonRPC, -32000, "already known"},
		{"nethermind AlreadyKnown", ChainFamilyEVM, spectypes.APIInterfaceJsonRPC, -32010, "AlreadyKnown"},
		{"geth known transaction", ChainFamilyEVM, spectypes.APIInterfaceJsonRPC, -32000, "known transaction: 0x5e1f"},
		{"cometbft tx already exists in cache", ChainFamilyUnknown, spectypes.APIInterfaceTendermintRPC, -32603, "Internal error: tx already exists in cache"},
		{"rippled tefALREADY", ChainFamilyXRP, spectypes.APIInterfaceJsonRPC, 0, "tefALREADY: The exact transaction was already in this ledger."},
	} {
		var record ErrorRecord
		var body []byte
		if known.code == 0 {
			// rippled answers inside a success: the XRPL reader's text is the record's (CheckXRPLResponseError).
			record = ErrorRecord{Interface: known.apiInterface, Status: 200, Text: known.text, InSuccess: true}
		} else {
			record, body = jsonRPC(known.apiInterface, 200, known.code, known.text)
		}
		add(known.name, WriteEvidenceAlreadyKnown, known.family, writeAllowedKnown, record, body)
	}

	// Slot-already-used answers: the signature table, every row as a reply it reads.
	for i, signature := range slotAlreadyUsedSignatures {
		code, text := signatureSample(signature.matcher)
		interfaces := []string{signature.apiInterface}
		if signature.apiInterface == "" {
			interfaces = []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceRest}
		}
		for _, apiInterface := range interfaces {
			var record ErrorRecord
			var body []byte
			if apiInterface == spectypes.APIInterfaceRest {
				record, body = rest(400, text)
			} else {
				if code == 0 {
					code = -32000
				}
				record, body = jsonRPC(apiInterface, 200, code, text)
			}
			add(fmt.Sprintf("slot signature %d (%s) on %s", i, text, apiInterface), WriteEvidenceSlotAlreadyUsed, signature.family, writeAllowedMayHaveRun, record, body)
		}
	}

	// Rate-limit and quota answers inside a 2xx.
	for _, quota := range []struct {
		name string
		code int
		text string
	}{
		{"json-rpc -32005 limit exceeded", -32005, "rate limit exceeded, retry later"},
		{"json-rpc -32090 too many requests", -32090, "Too many requests, reason: call rate limit exhausted, retry in 10s"},
	} {
		for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
			record, body := jsonRPC(apiInterface, 200, quota.code, quota.text)
			add(apiInterface+" "+quota.name, WriteEvidenceRateLimitInSuccess, ChainFamilyUnknown, writeAllowedQuotaIn2xx, record, body)
		}
	}
	record, body := graphQL(200, "RESOURCE_EXHAUSTED", "rate limit exceeded, retry later")
	add("graphql 200 RESOURCE_EXHAUSTED", WriteEvidenceRateLimitInSuccess, ChainFamilyUnknown, writeAllowedQuotaIn2xx, record, body)
	return evidence
}

// signatureSample is a code and text a slot signature's matcher reads.
func signatureSample(matcher ErrorMatcher) (int, string) {
	switch m := matcher.(type) {
	case messageContainsMatcher:
		return 0, m.substring
	case codeAndMessageMatcher:
		return m.code, m.substring
	case codeEqualsMatcher:
		return m.code, "Invalid transaction nonce"
	case messageRegexMatcher:
		literal := strings.TrimSuffix(strings.TrimPrefix(m.re.String(), `\b`), `\b`)
		return 0, literal + ": the sequence has already passed"
	}
	return 0, ""
}

func grpcCodeName(code int) string {
	for name, value := range map[string]int{"UNAUTHENTICATED": 16, "PERMISSION_DENIED": 7, "RESOURCE_EXHAUSTED": 8} {
		if value == code {
			return name
		}
	}
	return fmt.Sprint(code)
}

// ReplayWriteVerdict is the write verdict a chain's rows give evidence as a write copy to method, the
// chain's write rows on (PRD §4.4, §3.2, §5.2): a success or duplicate row first (step 2), then the
// status where it decides, then the first spec row that reads the reply, its write verdict, and may
// have run when none does. A reply a router stage ahead of the spec rows decides (the XRP rows that
// come first, the Cosmos refusal stage) is not the policy's: applicable is false. row is the spec row
// that gave the verdict, nil when none did.
func ReplayWriteVerdict(rows []*spectypes.ErrorRow, family ChainFamily, evidence WriteEvidence, method string) (verdict string, row *spectypes.ErrorRow, applicable bool) {
	record := evidence.Record
	policy := &spectypes.ErrorsSection{SchemaVersion: spectypes.ErrorsSchemaVersion, Rows: rows, WriteRows: []string{record.Interface}}
	ctx := ReplyContext{Method: method, IsWrite: true, Body: evidence.Body}
	if decided, ok := ClassifyPrefix(policy, family, record, ctx); ok && decided.TookIt {
		return spectypes.ErrorWriteTookIt, decided.Row, true
	}
	if evidence.Kind == WriteEvidenceStatusRefusal {
		return spectypes.ErrorWriteRefusedIt, nil, true
	}
	if _, decided := classifyXRPFirst(family, record); decided {
		return "", nil, false
	}
	if _, decided := classifyCosmosRefusal(family, record); decided {
		return "", nil, false
	}
	if matched, ok := MatchErrorRow(rows, record, method, true); ok {
		return matched.EffectiveWrite(), matched, true
	}
	return spectypes.ErrorWriteMayHaveRun, nil, true
}
