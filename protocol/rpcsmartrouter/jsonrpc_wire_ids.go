package rpcsmartrouter

import (
	"bytes"
	"fmt"
	"sort"
	"strconv"
	"strings"
	"sync/atomic"
	"unsafe"

	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// The router sends each JSON-RPC and Tendermint RPC request, and each request of a batch, upstream
// under an id it assigns, and writes the caller's id back onto the reply byte for byte (MAG-5279
// item 2, Part IV row 30). The caller's id is the caller's: a string, a number of any size, null,
// the same id twice in one batch. The node only ever sees the router's own small integers, so a
// batch's replies pair with its requests whatever the caller sent, and a reply whose id is not one
// the router sent is the provider's fault, not something to hand the caller.
//
// Only the id members change. Every other byte of the request and of the reply goes as it came, and
// a request with no id, a notification, gets none: an id would turn it into a request the node
// answers.
//
// A request whose id a node may read differently from the router (ambiguousID: a second "id", or a
// member named "ID" or "Id"; disallowedID: an id that is not a string, a number or null, such as an
// object a node refuses) gets no router id, and neither does any other request of its batch: the
// body goes as the caller sent it and the reply is not paired, as before router ids. So does a batch
// that holds an element with an id and no method (idWithNoMethod), which a node may answer with
// nothing. Part I's id check
// (C5: a reply whose id differs from the id the router assigned) is for an id the router assigned; a
// request it sends with none is not checked, as a Tendermint URI request is not.
//
// A reply object under id null or with no id member names no request the router sent, so it is C5 too
// (Part I §1: "a JSON-RPC reply whose id differs, compared as text, from the id the router assigned"),
// except where §1 itself reads it: "a reply with id: null and a well-formed error is read by its code".
// One well-formed error object answering a batch of reads is read by its code whatever its id (Part I
// R-O, readBatchErrorObject); one answering a batch that holds a write follows the single-write rules.
// An array of one error element answering a whole batch that holds a write, under null, no id or one of
// the router's ids, is that node's refusal of the batch and pairs, as main reads it
// (refusesWholeWriteBatch).
// The one guard is node software that never sends a reply id (familiesWithoutReplyIDs): there the
// router has nothing to compare, as §1 says of a Tendermint URI request ("carry no id, so the check
// does not apply"), and a reply with no id or under null is read as before.

// familiesWithoutReplyIDs is the chain families whose JSON-RPC node software answers with no reply id,
// whatever id the request carries. Only the XRP Ledger's: rippled and Clio answer {"result": {...}}
// with no "jsonrpc" and no "id" member (verified live against both, 2026-12-10). Every other family
// that serves JSON-RPC in the catalog echoes the request's id, success and error alike: live replies
// (EVM nodes including HyperEVM and Hedera's relay, bitcoind and Dash Core, java-tron, Stellar RPC,
// Sui and IOTA, AvalancheGo's P-Chain, Casper, monerod, go-quai, VeChain) or the node's server code
// (Celestia's go-jsonrpc, dcrd, the Bitcoin Core forks' JSONRPCReplyObj). A family added here keeps a
// reply with no id, or a result under null, as the node's answer.
var familiesWithoutReplyIDs = map[common.ChainFamily]bool{
	common.ChainFamilyXRP: true,
}

// repliesCarryNoID reports whether scope's node software sends no reply id (familiesWithoutReplyIDs).
func repliesCarryNoID(scope common.ChainScope) bool {
	return familiesWithoutReplyIDs[scope.Family]
}

// maxWireID keeps the router's ids inside a 32-bit signed integer, the narrowest id type a JSON-RPC
// server is known to parse ids into.
const maxWireID = 1<<31 - 1

// wireIDCounter hands out the router's ids. Uniqueness across requests is not needed over HTTP, where
// each request has its own exchange; it keeps the ids of one batch distinct and makes a node that
// answers every request under one fixed id visible.
var wireIDCounter atomic.Uint64

// nextWireIDs reserves n consecutive router ids and returns the first; wireIDAt gives the i-th.
func nextWireIDs(n int) uint64 {
	return wireIDCounter.Add(uint64(n)) - uint64(n)
}

func wireIDAt(base uint64, i int) string {
	return strconv.FormatUint((base+uint64(i))%maxWireID+1, 10)
}

// wireElement is one request as the router sent it: its id and the caller's, as raw JSON text. A
// notification has neither.
type wireElement struct {
	wire   string
	caller []byte
}

// wireRequest is a JSON-RPC body as the router sends it upstream, and what restoreCallerIDs needs to
// put the caller's ids back.
type wireRequest struct {
	body     []byte
	batch    bool
	elements []wireElement
	// ids is how many elements carry an id: the requests the node must answer.
	ids int
	// repeatedCallerID is set when two of the batch's requests carry the same caller id. Once the
	// caller's ids are back on the reply, an element no longer says which of them it answers, so
	// restore puts a reply that pairs in the batch's order (byRequestOrder).
	repeatedCallerID bool
	// noReplyIDs is set for a chain whose node software sends no reply id (repliesCarryNoID): one
	// reply object with no id or under id null is not checked.
	noReplyIDs bool
	// holdsWrite is set for a request every provider gets a copy of, a write's: a lone write, a batch
	// of writes, a split batch's write part. One object answering such a batch follows the single-write
	// rules (Part I R-O), not a read batch's (readBatchErrorObject).
	holdsWrite bool
}

// onlyNotifications reports whether r holds requests and none of them has an id: a notification, or a
// batch of notifications. Such a request asks for no reply (JSON-RPC 2.0: "The Server MUST NOT reply
// to a Notification"; to a batch of them "the Server should return nothing at all"), so a 2xx with an
// empty body is its node's answer.
func (r *wireRequest) onlyNotifications() bool {
	return r != nil && len(r.elements) > 0 && r.ids == 0
}

// splice is one id value replaced: body[start:end] becomes with.
type splice struct {
	start, end int
	with       []byte
}

// applySplices returns body with each splice applied. The splices are in body order and do not
// overlap. body itself comes back, with no copy, when no splice changes a byte; otherwise the result
// is one allocation of exactly its size, so a megabyte reply is copied once (MAG-5279 round 3).
func applySplices(body []byte, splices []splice) []byte {
	size, changed := len(body), false
	for _, s := range splices {
		size += len(s.with) - (s.end - s.start)
		changed = changed || !bytes.Equal(body[s.start:s.end], s.with)
	}
	if !changed {
		return body
	}
	out := make([]byte, 0, size)
	at := 0
	for _, s := range splices {
		out = append(out, body[at:s.start]...)
		out = append(out, s.with...)
		at = s.end
	}
	return append(out, body[at:]...)
}

// objectID is where the "id" member's value sits in obj, a JSON object parsed from the whole body: its
// value, and its start and end offsets in that body. found is false for an
// object with no id member and for anything that is not an object.
func objectID(obj gjson.Result) (value gjson.Result, start, end int, found bool) {
	if !obj.IsObject() {
		return gjson.Result{}, 0, 0, false
	}
	obj.ForEach(func(key, member gjson.Result) bool {
		if key.Str != "id" {
			return true
		}
		value, start, end, found = member, member.Index, member.Index+len(member.Raw), true
		return false
	})
	return value, start, end, found
}

// ambiguousID reports whether obj, a JSON object, holds a member a node may read as its id other than
// one "id": a second "id", or a name that differs from it only in case ("ID", "Id"), with or without
// an "id" beside it. Go's encoding/json, which go-ethereum uses, matches a member name to the id case-
// insensitively and keeps the last match, so such a node can answer under a value the router never
// replaced, and a reply under the caller's own value would read as the provider's fault.
func ambiguousID(obj gjson.Result) bool {
	if !obj.IsObject() {
		return false
	}
	idLike, exact := 0, 0
	obj.ForEach(func(key, _ gjson.Result) bool {
		if strings.EqualFold(key.Str, "id") {
			idLike++
			if key.Str == "id" {
				exact++
			}
		}
		return true
	})
	return idLike > 1 || idLike != exact
}

// arrayMembers is a JSON array's members with their offsets in the whole body (gjson's Array does not
// keep them).
func arrayMembers(array gjson.Result) []gjson.Result {
	var members []gjson.Result
	array.ForEach(func(_, member gjson.Result) bool {
		members = append(members, member)
		return true
	})
	return members
}

// trimmedJSON is body without a byte order mark and surrounding whitespace, and the offset where it
// starts in body.
func trimmedJSON(body []byte) (trimmed []byte, offset int) {
	withoutBOM := rpcInterfaceMessages.TrimUTF8BOM(body)
	offset = len(body) - len(withoutBOM)
	left := bytes.TrimLeft(withoutBOM, " \t\r\n")
	offset += len(withoutBOM) - len(left)
	return bytes.TrimRight(left, " \t\r\n"), offset
}

// withWireIDs is body, a JSON-RPC request or batch, with each request's id replaced by one the router
// assigns. A body that is neither an object nor an array, such as an empty one, goes as it is and
// restoreCallerIDs leaves its reply alone. So does a request whose id a node may read differently
// from the router (ambiguousID, disallowedID), and a batch that holds one or an element with an id
// and no method (holdsAmbiguousID).
func withWireIDs(body []byte) *wireRequest {
	trimmed, offset := trimmedJSON(body)
	parsed := gjson.ParseBytes(trimmed)
	request := &wireRequest{body: body}
	if holdsAmbiguousID(parsed) {
		return request
	}
	var splices []splice
	switch {
	case parsed.IsObject():
		value, start, end, found := objectID(parsed)
		if !found {
			request.elements = []wireElement{{}}
			return request
		}
		wire := wireIDAt(nextWireIDs(1), 0)
		request.elements = []wireElement{{wire: wire, caller: []byte(value.Raw)}}
		request.ids = 1
		splices = append(splices, splice{offset + start, offset + end, []byte(wire)})
	case parsed.IsArray():
		request.batch = true
		members := arrayMembers(parsed)
		base := nextWireIDs(len(members))
		request.elements = make([]wireElement, len(members))
		callers := make(map[string]bool, len(members))
		for i, member := range members {
			value, start, end, found := objectID(member)
			if !found {
				continue
			}
			wire := wireIDAt(base, i)
			request.elements[i] = wireElement{wire: wire, caller: []byte(value.Raw)}
			request.ids++
			request.repeatedCallerID = request.repeatedCallerID || callers[value.Raw]
			callers[value.Raw] = true
			splices = append(splices, splice{offset + start, offset + end, []byte(wire)})
		}
	default:
		return request
	}
	request.body = applySplices(body, splices)
	return request
}

// asOneElementBatch is body, one JSON-RPC request, as a batch of that request alone, and true; body
// and false when body is not one JSON object. A split batch's part that holds one request goes so
// (Part I R-O: "each as a one-element batch"), and its node's answer comes back out of the array
// (answerOfOneElementBatch).
func asOneElementBatch(body []byte) ([]byte, bool) {
	trimmed, _ := trimmedJSON(body)
	if len(trimmed) == 0 || trimmed[0] != '{' {
		return body, false
	}
	batch := make([]byte, 0, len(trimmed)+2)
	batch = append(batch, '[')
	batch = append(batch, trimmed...)
	return append(batch, ']'), true
}

// answerOfOneElementBatch is reply, a node's 2xx answer to a one-element batch the router made of a
// single request (asOneElementBatch), as the answer to that request: the array's one element, the
// node's own bytes. An empty array answers nothing, as an empty body does: it is a node's answer to a
// batch of a notification alone, which asks for none (JSON-RPC 2.0: "the Server should return
// nothing at all"), so the request reads it as the empty answer to that notification. Any other
// reply, an array of two or more or one object, comes back as it is. A write part's array is read per
// element before it gets here (oneElementWriteAnswer), so its one element is the write's answer only
// when it carries the router's id for the write, or is Part I §1's null-id -32600 / -32700, that copy's
// refusal, which the split reads across every copy.
//
// reply is valid JSON: the sender fails a 2xx that is not before it gets here (sendJSONRPCRelay's
// malformed-reply check), so the reply is read once, for its count, and not validated again.
func answerOfOneElementBatch(reply []byte) []byte {
	trimmed, _ := trimmedJSON(reply)
	if len(trimmed) < 2 || trimmed[0] != '[' || trimmed[len(trimmed)-1] != ']' {
		return reply
	}
	// The count is read without copying the reply (gjson.GetBytes), which may be megabytes.
	switch gjson.GetBytes(trimmed, "#").Int() {
	case 0:
		return trimmed[:0]
	case 1:
		return bytes.TrimSpace(trimmed[1 : len(trimmed)-1])
	default:
		return reply
	}
}

// oneElementWriteAnswer reads reply, a node's 2xx answer to a split batch's part of one write that went
// as a one-element batch (asOneElementBatch), with the caller's ids back on it, as Part I R-O reads a
// copy's array on a write part: "A copy's array is read per element: a well-formed element matched by
// id keeps its own verdict; an element missing from it, or present with an id the router did not
// send, is may have run for that copy". answers is how its objects paired on the router's own ids
// (replyAnswers).
//
// It reports false for an array of one element that does not carry the router's id for the write:
// under id null, with no id member, or under another id. That copy may have run, and its reply is no
// answer for the write: the sender fails it as unpaired, so it "still counts once as C5 for scoring
// and N" (R-O) and the write's outcome is read without it.
//
// The one exception is Part I §1's: "a batch element answered id: null with -32600 or -32700 matches
// the element the router forwarded as the caller wrote it, not a valid Request object, and is C2".
// That element is that copy refusing the write, its own element for it, but it names no request by id:
// answers then holds answeredByNullIDRefusal, and the split forwards it only as R-O's element rule for
// a chain whose write rows have not shipped lets it ("an element with an error is forwarded only when
// every other copy has come back without a result element and none may have run; otherwise the slot
// follows the single-write rule"), read across every copy (fillPartObjects).
//
// Any other reply, an element under the router's id, one object (not an array) or an array of more
// or fewer elements, is left as it is, with answers. reply is valid JSON: the sender fails a 2xx that
// is not before it gets here.
func oneElementWriteAnswer(reply []byte, answers []int) ([]int, bool) {
	trimmed, _ := trimmedJSON(reply)
	if len(trimmed) == 0 || trimmed[0] != '[' {
		return answers, true
	}
	members := arrayMembers(gjson.ParseBytes(trimmed))
	if len(members) != 1 || (len(answers) == 1 && answers[0] == 0) {
		return answers, true
	}
	if nullIDRefusal(members[0]) {
		return []int{answeredByNullIDRefusal}, true
	}
	return answers, false
}

// answeredByNullIDRefusal is the entry replyAnswers' list holds for a write part's one-element array
// whose element is Part I §1's null-id -32600 / -32700 (oneElementWriteAnswer): that copy's refusal of
// the write, which names no request by id.
const answeredByNullIDRefusal = -2

// nullIDRefusal reports whether element, a batch reply's element, is Part I §1's null-id refusal: "a
// batch element answered id: null with -32600 or -32700 matches the element the router forwarded as the
// caller wrote it, not a valid Request object, and is C2". It is the one element under id null that
// stands for a request (restoreArray).
func nullIDRefusal(element gjson.Result) bool {
	id, _, _, found := objectID(element)
	if !found || id.Type != gjson.Null || !element.Get("error").IsObject() {
		return false
	}
	code := element.Get("error.code")
	return code.Type == gjson.Number && (code.Num == -32600 || code.Num == -32700)
}

// holdsAmbiguousID reports whether parsed, a request or a batch, holds a request with an ambiguous id
// (ambiguousID) or an id JSON-RPC does not allow (disallowedID), or, in a batch, an element with an id
// and no method (idWithNoMethod). These are the batches common.JSONRPCBatchReplyMismatch does not
// pair either (batchIDsReadOtherwise): their reply is read as main reads it.
func holdsAmbiguousID(parsed gjson.Result) bool {
	if parsed.IsArray() {
		for _, member := range arrayMembers(parsed) {
			if ambiguousID(member) || disallowedID(member) || idWithNoMethod(member) {
				return true
			}
		}
		return false
	}
	return ambiguousID(parsed) || disallowedID(parsed)
}

// idWithNoMethod reports whether obj, a batch's element, carries an id member (in any case) and names no
// method: no "method" string, or an empty one. go-ethereum reads such an element as a response to a
// call of its own and answers nothing for it (rpc/handler.go, handleResponses), so the batch's reply
// can hold fewer elements than the ids the router would send, and could not be paired with them. The
// batch goes as the caller sent it, as common.JSONRPCBatchReplyMismatch reads it
// (batchIDsReadOtherwise).
func idWithNoMethod(obj gjson.Result) bool {
	if !obj.IsObject() {
		return false
	}
	hasID := false
	obj.ForEach(func(key, _ gjson.Result) bool {
		hasID = strings.EqualFold(key.Str, "id")
		return !hasID
	})
	method := obj.Get("method")
	return hasID && (method.Type != gjson.String || method.Str == "")
}

// disallowedID reports whether obj, a JSON object, carries an id JSON-RPC 2.0 does not allow: anything
// but a string, a number or null ("An identifier established by the Client that MUST contain a String,
// Number, or NULL value if included"). A node reads such a request its own way: go-ethereum takes an id
// that is an object or an array for no valid id and refuses the request without running it
// (rpc/json.go, hasValidID). The router's id in its place would make the node run what the caller's own
// bytes do not let it run, a write included, so the request goes as the caller sent it, as one with an
// ambiguous id does.
func disallowedID(obj gjson.Result) bool {
	value, _, _, found := objectID(obj)
	if !found {
		return false
	}
	switch value.Type {
	case gjson.String, gjson.Number, gjson.Null:
		return false
	default:
		return true
	}
}

// namesWireID reports whether a reply's id is the router's id wire: the same number, or that number
// written as a string, as some servers echo a numeric id.
func namesWireID(id gjson.Result, wire string) bool {
	switch id.Type {
	case gjson.Number:
		if id.Raw == wire {
			return true
		}
		want, err := strconv.ParseFloat(wire, 64)
		return err == nil && id.Num == want
	case gjson.String:
		return id.Str == wire
	default:
		return false
	}
}

// restoreCallerIDs is reply, the node's answer to the request, with the caller's ids written back in
// place of the router's: every element under one of the router's ids gets the caller's id of that
// request, and an element under any other id keeps it as the node sent it. With check, a reply the
// router cannot pair with what it sent is also routersession.ErrReplyIDMismatch, returned beside the restored reply:
//
//   - a single request's reply whose id is not null and not the router's id;
//   - one reply object, answering a request or a whole batch, with no id member, or under id null
//     without a well-formed error (unnamedObjectMismatch), except on a chain whose node software sends
//     no reply id. One well-formed error object answering a batch of reads pairs whatever its id
//     (readBatchErrorObject);
//   - a batch reply element whose id is not null and not one of the router's ids, or one the reply
//     already answered; an element under id null, or with no id member, that is not Part I §1's null-id
//     -32600 / -32700 (restoreArray); a request with an id that no element answers, unless such a §1
//     element (a server's answer to a request it could not read) stands for it; more elements than
//     requests. A batch that holds a write, refused whole by an array of one error element under null,
//     no id or one of the router's ids, pairs: that element is the node's answer for the whole batch
//     (refusesWholeWriteBatch).
//
// The reply's shape does not decide whether it pairs. A single request answered by an array is
// paired as a batch of one is, and a batch answered by one object is paired by that object's id: a
// node that answers a batch of one with the object alone, under the router's id, gets the caller's
// id back on it, and an object under an id the router did not send is a mismatch (Part I §1, C5),
// unless it is one well-formed error answering a batch of reads, which is read by its code. The
// client never gets one of the router's ids.
//
// Such a reply is still the node's reply, and the client gets it when no other provider answers (Part
// IV §3.7): restored where it pairs, so no object carries the id of a request it does not answer.
//
// A reply the router cannot read as one, such as an empty body or a body that is not JSON, goes back
// as it is. So does one reply object with no id member or under id null: there is no id of the
// router's to put the caller's in place of. It pairs only when it is a well-formed error under null,
// a well-formed error answering a batch of reads (a server's refusal of the whole batch), or comes from
// node software that sends no reply id.
// Without check, a failed reply already read by its status, the mismatch is not reported.
//
// A reply is megabytes when it carries a block. Its ids are found without copying it (gjson.GetBytes
// copies the values it returns, never the document), and it is copied once, only when an id changes
// (applySplices).
func (r *wireRequest) restoreCallerIDs(reply []byte, check bool) ([]byte, error) {
	if r == nil || r.ids == 0 {
		return reply, nil
	}
	restored, mismatch := r.restore(reply)
	if check && mismatch != nil {
		return restored, mismatch
	}
	return restored, nil
}

// replyIDMember is one id member found in a reply: its value and where it sits in the whole reply.
type replyIDMember struct {
	value      gjson.Result
	start, end int
}

// restore is restoreCallerIDs: the reply with the caller's ids written back, and why it does not pair
// with the request, nil when it does.
func (r *wireRequest) restore(reply []byte) ([]byte, error) {
	trimmed, offset := trimmedJSON(reply)
	if len(trimmed) == 0 {
		return reply, nil
	}
	switch trimmed[0] {
	case '{':
		id, ok := topLevelID(trimmed, offset)
		if r.batch && !r.holdsWrite && wellFormedJSONRPCError(trimmed) {
			return r.readBatchErrorObject(reply, id, ok), nil
		}
		if !ok || id.value.Type == gjson.Null {
			return reply, r.unnamedObjectMismatch(trimmed, ok)
		}
		if !r.batch {
			element := r.elements[0]
			if !namesWireID(id.value, element.wire) {
				return reply, fmt.Errorf("%w: sent %s, the reply names %.64s", routersession.ErrReplyIDMismatch, element.wire, id.value.Raw)
			}
			return applySplices(reply, []splice{{id.start, id.end, element.caller}}), nil
		}
		// One object answering a batch: the node's answer to the request it names.
		index, known := r.wireIndex(id.value, r.byWire())
		if !known {
			return reply, fmt.Errorf("%w: a batch answered by one object under %.64s", routersession.ErrReplyIDMismatch, id.value.Raw)
		}
		restored := applySplices(reply, []splice{{id.start, id.end, r.elements[index].caller}})
		if r.ids > 1 {
			return restored, fmt.Errorf("%w: %d requests with an id, 1 answered", routersession.ErrReplyIDMismatch, r.ids)
		}
		return restored, nil
	case '[':
		return r.restoreArray(reply, trimmed, offset)
	}
	return reply, nil
}

// readBatchErrorObject is reply, one well-formed JSON-RPC error object answering r, a batch of reads (a
// client's batch, or a split batch's read part), which pairs whatever its id. Part I R-O: "A batch
// answered with a single well-formed JSON-RPC error object is one reply classified by its code under §1
// step 2 (for a batch the router parsed, -32600 is C3); it is not the short-array case". A batch has no
// one id the router assigned for the object's to differ from, so §1's id check (C5) does not reach it.
// Under one of the router's ids the object gets that request's caller id back, so the client never
// gets one of the router's ids; under null, no id or another id it goes as the node sent it.
//
// A batch that holds a write is not read so: "A copy's non-array reply follows the single-write rules"
// (R-O), so one object answering it is held to §1 as a lone write's reply is (unnamedObjectMismatch,
// and a mismatch under an id the router did not send).
func (r *wireRequest) readBatchErrorObject(reply []byte, id replyIDMember, hasID bool) []byte {
	if !hasID || id.value.Type == gjson.Null {
		return reply
	}
	index, known := r.wireIndex(id.value, r.byWire())
	if !known {
		return reply
	}
	return applySplices(reply, []splice{{id.start, id.end, r.elements[index].caller}})
}

// unnamedObjectMismatch is why trimmed, one reply object with no id member (hasID false) or under id
// null, does not pair with r; nil when it does. r is a single request, or a batch that holds a write
// (one well-formed error answering a batch of reads is readBatchErrorObject's). Part I §1 reads it:
//
//   - under id null with a well-formed error, it pairs: "a reply with id: null and a well-formed error
//     is read by its code (§1 step 2)". A batch that holds a write so answered pairs too: "A copy's
//     non-array reply follows the single-write rules" (R-O);
//   - anything else, a result under null or any object with no id member, names no id the router
//     assigned and is C5: "a JSON-RPC reply whose id differs, compared as text, from the id the router
//     assigned". The sender asks another provider for a read so answered, and a write's copy so
//     answered may have run;
//   - on a chain whose node software sends no reply id (noReplyIDs), it pairs: there is nothing to
//     compare, as §1 says of a Tendermint URI request ("carry no id, so the check does not apply").
func (r *wireRequest) unnamedObjectMismatch(trimmed []byte, hasID bool) error {
	if r.noReplyIDs || (hasID && wellFormedJSONRPCError(trimmed)) {
		return nil
	}
	carries := "no id"
	if hasID {
		carries = "id null and no well-formed error"
	}
	if !r.batch {
		return fmt.Errorf("%w: sent %s, the reply carries %s", routersession.ErrReplyIDMismatch, r.elements[0].wire, carries)
	}
	return fmt.Errorf("%w: a batch answered by one object with %s", routersession.ErrReplyIDMismatch, carries)
}

// wellFormedJSONRPCError reports whether object, one JSON-RPC reply object, carries a well-formed
// error: an error object with an integer code, the error the router's reader reads by its code
// (common.ReadJSONRPCReply).
func wellFormedJSONRPCError(object []byte) bool {
	errorObject := gjson.GetBytes(object, "error")
	if !errorObject.IsObject() {
		return false
	}
	code := errorObject.Get("code")
	if code.Type != gjson.Number {
		return false
	}
	_, err := strconv.ParseInt(code.Raw, 10, 64)
	return err == nil
}

// topLevelID is the "id" member of trimmed, a JSON object that starts offset bytes into the reply. ok
// is false when it has none.
func topLevelID(trimmed []byte, offset int) (replyIDMember, bool) {
	value := gjson.GetBytes(trimmed, "id")
	if !value.Exists() {
		return replyIDMember{}, false
	}
	start, ok := located(trimmed, value)
	if !ok {
		// A value gjson cannot place: find it the slow way, as the whole document.
		v, s, e, found := objectID(gjson.ParseBytes(trimmed))
		if !found {
			return replyIDMember{}, false
		}
		return replyIDMember{v, offset + s, offset + e}, true
	}
	return replyIDMember{value, offset + start, offset + start + len(value.Raw)}, true
}

// located is where value, found in trimmed by gjson, starts in it: gjson's Index, checked against the
// bytes. ok is false when gjson could not say.
func located(trimmed []byte, value gjson.Result) (int, bool) {
	start := value.Index
	if start <= 0 || start+len(value.Raw) > len(trimmed) || string(trimmed[start:start+len(value.Raw)]) != value.Raw {
		return 0, false
	}
	return start, true
}

// byWire is the request each of the router's ids names.
func (r *wireRequest) byWire() map[string]int {
	byWire := make(map[string]int, r.ids)
	for i, element := range r.elements {
		if element.wire != "" {
			byWire[element.wire] = i
		}
	}
	return byWire
}

// replyArrayIDs is the id members of trimmed's elements, a JSON array that starts offset bytes into the
// reply, in order, and how many elements it holds. An element with no id member has no entry.
func replyArrayIDs(trimmed []byte, offset int) (ids []replyIDMember, elements int) {
	elements = int(gjson.GetBytes(trimmed, "#").Int())
	found := gjson.GetBytes(trimmed, "#.id")
	values := found.Array()
	if len(found.Indexes) == len(values) {
		ids = make([]replyIDMember, 0, len(values))
		placed := true
		for _, value := range values {
			start, ok := located(trimmed, value)
			if !ok {
				placed = false
				break
			}
			ids = append(ids, replyIDMember{value, offset + start, offset + start + len(value.Raw)})
		}
		if placed {
			return ids, elements
		}
	}
	// Values gjson cannot place: read the array the slow way, as the whole document.
	ids = ids[:0]
	members := arrayMembers(gjson.ParseBytes(trimmed))
	for _, member := range members {
		if value, start, end, ok := objectID(member); ok {
			ids = append(ids, replyIDMember{value, offset + start, offset + end})
		}
	}
	return ids, len(members)
}

// restoreArray is restore for a reply that is a JSON array: a batch's, or a single request's answered
// by an array, paired as a batch of one is.
//
// An element under id null, or with no id member, names no request: "2xx whose body is not the
// protocol's shape (... an element whose id matches no request element, included: C5 at once ...)"
// (Part I §1). The one such element that stands for a request with an id no element answers is §1's
// own (nullIDRefusal): "a batch element answered id: null with -32600 or -32700 matches the element the
// router forwarded as the caller wrote it, not a valid Request object, and is C2". Any other, a result
// or another error under null, and any element with no id, is a mismatch, as one such object is
// (unnamedObjectMismatch). Node software that sends no reply id (noReplyIDs) is held to none here
// either: each such element stands for a request, as before. The XRP Ledger's takes no batch (rippled
// answers an array with HTTP 400, Clio with one object, "batched requests are not supported"), so only
// a gateway that splits a batch for it answers with an array.
func (r *wireRequest) restoreArray(reply, trimmed []byte, offset int) ([]byte, error) {
	byWire := r.byWire()
	ids, elements := replyArrayIDs(trimmed, offset)
	var mismatch error
	if elements > len(r.elements) {
		mismatch = fmt.Errorf("%w: %d requests, %d replies", routersession.ErrReplyIDMismatch, len(r.elements), elements)
	}
	answered := make(map[int]bool, r.ids)
	unnamed := elements - len(ids) // elements with no id member
	unpaired := 0                  // elements under null or with no id that stand for a request
	var splices []splice
	for _, id := range ids {
		if id.value.Type == gjson.Null {
			unnamed++
			continue
		}
		index, known := r.wireIndex(id.value, byWire)
		if !known || answered[index] {
			if mismatch == nil {
				mismatch = fmt.Errorf("%w: a reply names %.64s", routersession.ErrReplyIDMismatch, id.value.Raw)
			}
			if !known {
				continue
			}
		}
		answered[index] = true
		splices = append(splices, splice{id.start, id.end, r.elements[index].caller})
	}
	if unnamed > 0 {
		if r.noReplyIDs {
			unpaired = unnamed
		} else {
			unpaired = nullIDRefusals(trimmed)
			if unpaired < unnamed && mismatch == nil {
				mismatch = fmt.Errorf("%w: a batch reply element under id null or with no id that is not a -32600 or -32700 under null", routersession.ErrReplyIDMismatch)
			}
		}
	}
	if mismatch == nil && len(answered)+unpaired < r.ids {
		mismatch = fmt.Errorf("%w: %d requests with an id, %d answered", routersession.ErrReplyIDMismatch, r.ids, len(answered)+unpaired)
	}
	if mismatch != nil && r.refusesWholeWriteBatch(trimmed, ids, elements, byWire) {
		// The node refusing the whole batch: its one element is its reply, with the caller's id back on
		// it where it carries one of the router's (the splice above).
		mismatch = nil
	}
	if mismatch == nil && unnamed == 0 && r.repeatedCallerID {
		if ordered, ok := r.byRequestOrder(reply, trimmed, offset, byWire); ok {
			return ordered, nil
		}
	}
	return applySplices(reply, splices), mismatch
}

// refusesWholeWriteBatch reports whether trimmed, a node's reply array to r that does not pair with
// r's requests, is that node refusing r whole: r is a batch of two requests or more that holds a write
// (holdsWrite), and the array is one error answering the whole batch (wholeBatchRefusal) whose id is
// null, missing, or one of the router's (ids and elements as replyArrayIDs read them). go-ethereum
// answers a batch over its limit so, before it runs any of its requests: an array of one -32600
// "batch too large" under the first call's id (rpc/handler.go, respondWithBatchTooLarge).
//
// Such a reply is read as main reads it: the node's answer for the whole batch, read by its code, not
// a reply that answers another batch (MAG-5279, review item 957-2). So no copy of the write is failed
// as the provider's fault, and the client gets the node's reply with the caller's id back on its
// element. This departs on purpose from Part I R-O for a batch that holds a write: R-O's batch-shape
// rule (Q142) makes any array shorter than the batch C5 at once, and reads by its code only a single
// error object that is not an array. A batch of reads keeps R-O's reading: its such reply stays the
// provider's fault (C5), held as a read's is. A short array of results, an element under an id the
// router did not send, and an array of two elements or more still do not pair.
func (r *wireRequest) refusesWholeWriteBatch(trimmed []byte, ids []replyIDMember, elements int, byWire map[string]int) bool {
	if !r.batch || !r.holdsWrite || len(r.elements) < 2 || elements != 1 {
		return false
	}
	if len(ids) == 1 && ids[0].value.Type != gjson.Null {
		if _, known := r.wireIndex(ids[0].value, byWire); !known {
			return false
		}
	}
	return wholeBatchRefusal(trimmed)
}

// wholeBatchRefusal reports whether trimmed, a JSON array, holds exactly one JSON-RPC object, and that
// object carries a well-formed error (wellFormedJSONRPCError) and no result: the shape of one error
// answering a whole batch. A JSON-RPC 1.0 "result": null beside the error is no result.
func wholeBatchRefusal(trimmed []byte) bool {
	if len(trimmed) < 2 || trimmed[0] != '[' || gjson.GetBytes(trimmed, "#").Int() != 1 {
		return false
	}
	element := gjson.GetBytes(trimmed, "0")
	if !element.IsObject() {
		return false
	}
	if result := element.Get("result"); result.Exists() && result.Type != gjson.Null {
		return false
	}
	raw := []byte(element.Raw)
	return wellFormedJSONRPCError(raw) && rpcInterfaceMessages.IsJsonrpcReply(raw)
}

// nullIDRefusals is how many of trimmed's elements, a batch reply array, are Part I §1's null-id
// refusal (nullIDRefusal). It reads the array whole, so restoreArray asks only when an element is
// under null or has no id.
func nullIDRefusals(trimmed []byte) int {
	count := 0
	for _, member := range arrayMembers(gjson.ParseBytes(trimmed)) {
		if nullIDRefusal(member) {
			count++
		}
	}
	return count
}

// byRequestOrder is a batch reply that pairs, every element under one of the router's ids, with the
// caller's ids written back and its elements in the batch's order. Only a batch that repeats a caller
// id needs it: once the caller's ids are back, two elements under the same id no longer say which
// request each answers, and whoever reads the reply (the client, or a split batch putting its reply
// back together, partReplyObjects) pairs by order. JSON-RPC 2.0 lets a server answer a batch in any
// order, and every element is still the node's own. ok is false when an element cannot be placed.
func (r *wireRequest) byRequestOrder(reply, trimmed []byte, offset int, byWire map[string]int) ([]byte, bool) {
	members := arrayMembers(gjson.ParseBytes(trimmed))
	byRequest := make([][]byte, len(r.elements))
	for _, member := range members {
		value, start, end, found := objectID(member)
		if !found {
			return nil, false
		}
		index, known := r.wireIndex(value, byWire)
		if !known || byRequest[index] != nil {
			return nil, false
		}
		raw := []byte(member.Raw)
		at := start - member.Index
		byRequest[index] = applySplices(raw, []splice{{at, at + (end - start), r.elements[index].caller}})
	}
	out := make([]byte, 0, len(reply)+len(r.elements)*8)
	out = append(out, reply[:offset]...)
	out = append(out, '[')
	first := true
	for _, element := range byRequest {
		if element == nil {
			continue
		}
		if !first {
			out = append(out, ',')
		}
		out = append(out, element...)
		first = false
	}
	out = append(out, ']')
	return append(out, reply[offset+len(trimmed):]...), true
}

// replyAnswers is the request each object of reply, the node's answer before the caller's ids go back
// on it, answers, read on the router's own ids: one entry per object, in the order restoreCallerIDs
// leaves them, the index of the request whose router id the object carries, or -1 for an object that
// carries none (no id, null, an id the router did not send, or one an earlier object already
// answered). Once the caller's ids are back, a request the caller sent under id null and a node's own
// null-id object (a request it could not read) carry the same id; only this tells them apart, so a
// split batch's part pairs its reply by it (partReplyObjects). nil for a reply that is not a JSON
// object or array, or a request the router sent no id for. A write part's one-element array whose
// element is Part I §1's null-id refusal is noted as answeredByNullIDRefusal instead
// (oneElementWriteAnswer).
//
// The reply, which may be tens of megabytes, is read in place (parsedInPlace), with no copy per
// attempt; nothing read from it outlives the call.
func (r *wireRequest) replyAnswers(reply []byte) []int {
	if r == nil || r.ids == 0 {
		return nil
	}
	trimmed, _ := trimmedJSON(reply)
	if len(trimmed) == 0 || (trimmed[0] != '{' && trimmed[0] != '[') {
		return nil
	}
	parsed := parsedInPlace(trimmed)
	members := []gjson.Result{parsed}
	if parsed.IsArray() {
		members = arrayMembers(parsed)
	}
	byWire := r.byWire()
	answers := make([]int, len(members))
	answered := make(map[int]bool, len(members))
	for k, member := range members {
		answers[k] = -1
		value, _, _, found := objectID(member)
		if !found {
			continue
		}
		index, known := r.wireIndex(value, byWire)
		if !known || answered[index] {
			continue
		}
		if !r.batch && !namesWireID(value, r.elements[0].wire) {
			continue
		}
		answers[k], answered[index] = index, true
	}
	// restoreArray puts a reply that pairs whole in the batch's order when the batch repeats a caller id
	// (byRequestOrder): every object under a router id, one per request with an id.
	if parsed.IsArray() && r.repeatedCallerID && len(answered) == len(members) && len(members) == r.ids {
		sort.Ints(answers)
	}
	return answers
}

// parsedInPlace is body parsed without copying it: gjson.ParseBytes is Parse(string(body)), a copy of
// the whole body. The result, and every string read from it, shares body's bytes, so body must not
// change while they are in use and none may be kept past the call that reads them: copy what is kept.
// body is not empty.
func parsedInPlace(body []byte) gjson.Result {
	return gjson.Parse(unsafe.String(unsafe.SliceData(body), len(body)))
}

// wireIndex is the request a reply's id names, by the router's ids in byWire.
func (r *wireRequest) wireIndex(id gjson.Result, byWire map[string]int) (int, bool) {
	switch id.Type {
	case gjson.Number:
		if index, ok := byWire[id.Raw]; ok {
			return index, true
		}
		if id.Num == float64(int64(id.Num)) {
			index, ok := byWire[strconv.FormatInt(int64(id.Num), 10)]
			return index, ok
		}
	case gjson.String:
		index, ok := byWire[id.Str]
		return index, ok
	}
	return 0, false
}
