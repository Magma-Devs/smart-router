package rpcsmartrouter

import (
	"bytes"
	"errors"
	"fmt"
	"strconv"
	"strings"
	"sync/atomic"

	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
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
// member named "ID" or "Id") gets no router id, and neither does any other request of its batch: the
// body goes as the caller sent it and the reply is not paired, as before router ids. Part I's id check
// (C5: a reply whose id differs from the id the router assigned) is for an id the router assigned; a
// request it sends with none is not checked, as a Tendermint URI request is not.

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

// errReplyIDMismatch is a reply the router cannot pair with the request it sent: an id it did not
// send, a request answered twice or not at all, or more replies than requests. The provider is at
// fault, and a read is asked of another provider.
var errReplyIDMismatch = errors.New("the node's JSON-RPC reply does not answer the request ids the router sent")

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
}

// splice is one id value replaced: body[start:end] becomes with.
type splice struct {
	start, end int
	with       []byte
}

// applySplices returns body with each splice applied. The splices are in body order and do not
// overlap.
func applySplices(body []byte, splices []splice) []byte {
	if len(splices) == 0 {
		return body
	}
	out := make([]byte, 0, len(body)+8*len(splices))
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
// from the router (ambiguousID), and a batch that holds one.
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
		for i, member := range members {
			value, start, end, found := objectID(member)
			if !found {
				continue
			}
			wire := wireIDAt(base, i)
			request.elements[i] = wireElement{wire: wire, caller: []byte(value.Raw)}
			request.ids++
			splices = append(splices, splice{offset + start, offset + end, []byte(wire)})
		}
	default:
		return request
	}
	request.body = applySplices(body, splices)
	return request
}

// holdsAmbiguousID reports whether parsed, a request or a batch, holds a request with an ambiguous id
// (ambiguousID).
func holdsAmbiguousID(parsed gjson.Result) bool {
	if parsed.IsArray() {
		for _, member := range arrayMembers(parsed) {
			if ambiguousID(member) {
				return true
			}
		}
		return false
	}
	return ambiguousID(parsed)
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
// router cannot pair with what it sent is also errReplyIDMismatch, returned beside the restored reply:
//
//   - a single request's reply whose id is not null and not the router's id;
//   - a batch reply element whose id is not null and not one of the router's ids, or one the reply
//     already answered; a request with an id that no element answers, unless a null-id element (a
//     server's answer to a request it could not read) stands for it; more elements than requests.
//
// Such a reply is still the node's reply, and the client gets it when no other provider answers (Part
// IV §3.7): restored where it pairs, so no object carries the id of a request it does not answer.
//
// A reply the router cannot read as one, such as an empty body, a body that is not JSON, or a single
// object answering a batch (a server's refusal of the whole batch), goes back as it is. So does a
// reply with no id member at all: some servers never echo the id, and the router has nothing to
// compare or restore. Without check, a failed reply already read by its status, the mismatch is not
// reported.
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

// restore is restoreCallerIDs: the reply with the caller's ids written back, and why it does not pair
// with the request, nil when it does.
func (r *wireRequest) restore(reply []byte) ([]byte, error) {
	trimmed, offset := trimmedJSON(reply)
	parsed := gjson.ParseBytes(trimmed)
	if !r.batch {
		if !parsed.IsObject() {
			return reply, nil
		}
		value, start, end, found := objectID(parsed)
		if !found || value.Type == gjson.Null {
			return reply, nil
		}
		element := r.elements[0]
		if !namesWireID(value, element.wire) {
			return reply, fmt.Errorf("%w: sent %s, the reply names %.64s", errReplyIDMismatch, element.wire, value.Raw)
		}
		return applySplices(reply, []splice{{offset + start, offset + end, element.caller}}), nil
	}
	if !parsed.IsArray() {
		return reply, nil
	}
	byWire := make(map[string]int, r.ids)
	for i, element := range r.elements {
		if element.wire != "" {
			byWire[element.wire] = i
		}
	}
	members := arrayMembers(parsed)
	var mismatch error
	if len(members) > len(r.elements) {
		mismatch = fmt.Errorf("%w: %d requests, %d replies", errReplyIDMismatch, len(r.elements), len(members))
	}
	answered := make(map[int]bool, r.ids)
	unpaired := 0
	var splices []splice
	for _, member := range members {
		value, start, end, found := objectID(member)
		if !found || value.Type == gjson.Null {
			unpaired++
			continue
		}
		index, known := r.wireIndex(value, byWire)
		if !known || answered[index] {
			if mismatch == nil {
				mismatch = fmt.Errorf("%w: a reply names %.64s", errReplyIDMismatch, value.Raw)
			}
			if !known {
				continue
			}
		}
		answered[index] = true
		splices = append(splices, splice{offset + start, offset + end, r.elements[index].caller})
	}
	if mismatch == nil && len(answered)+unpaired < r.ids {
		mismatch = fmt.Errorf("%w: %d requests with an id, %d answered", errReplyIDMismatch, r.ids, len(answered)+unpaired)
	}
	return applySplices(reply, splices), mismatch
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
