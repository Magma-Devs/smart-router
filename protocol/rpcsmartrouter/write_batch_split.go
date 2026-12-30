package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/tidwall/gjson"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/chainproxy/rpcInterfaceMessages"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/relaycore"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
)

// A JSON-RPC or Tendermint RPC batch that holds a write and a read is split by kind before any copy
// leaves (MAG-5279 item 3, Part IV row 32, Part I R-O). Its reads go as a read request: one provider,
// retried on another, read from and written to the cache. Its writes go as a write request: one copy
// to each provider, all at once, never sent again, with the write's verdict. The client gets one
// batch reply, an object for each request with an id, under that id, in the batch's order.
//
// The writes of a batch stay together, as one write request in the batch's order: a node such as
// go-ethereum takes a batch's requests in their order, and a chain with sequence numbers refuses a
// transaction that arrives before the one it follows, so the writes are not sent apart.
//
// A part that holds one request is parsed as that request, so it is a read or a write like any other,
// with a write's verdict, hash and outcome headers, and goes upstream as a one-element batch (Part I
// R-O: "each as a one-element batch"; the sender wraps it and reads its node's 2xx answer out of the
// array, asOneElementBatch). A node answers a batch with a 200 array where it may answer the request
// alone otherwise, such as bitcoind's JSON-RPC 1.0 error under HTTP 500. A write's array is read per
// element first (oneElementWriteAnswer): an element under an id the router did not send is no answer
// for the write.
//
// The two parts are sent at once, so a read is not ordered against the writes: a read placed after
// a write in the batch can reach its node before the write reaches any. Part I R-O puts the reply
// back in the batch's order; it orders no send, and Part I's client contract tells a client to send
// requests that depend on each other one by one, as JSON-RPC 2.0 lets a server take a batch's
// requests in any order.
//
// Each part is relayed as a request of its own (SendParsedRelay). The request is still one request
// (Part I R-O): it writes one relay_end for both parts (splitRelayEnd).

// writeBatchPart is one part of a split batch: the request made of some of the batch's requests, and
// their positions in the batch, in order.
type writeBatchPart struct {
	message   chainlib.ProtocolMessage
	positions []int
}

// writeBatchSplit is a batch that holds a write and a read, split into its reads and its writes.
type writeBatchSplit struct {
	elements      []chainlib.BatchElement
	reads, writes writeBatchPart
	// writeHashes is each write's hash by its position in the batch, computed from the write alone
	// with its chain's formula (writeTxHash): the router computes no hash for a batch, and a write the
	// part's reply holds no element for gets the router's, which carries one (Part I R-O: "Both router
	// elements carry router_error, guid and tx_hash in data"; "Lava-Write-Outcome and Lava-Tx-Hash ...
	// one value per element"). A write part of one write that states its own hash keeps it.
	writeHashes map[int]string
	// readsRouterOnly and writesRouterOnly are set by writeBatchReply: every object of that part in the
	// client's reply is the router's own (partFallbackObject), or the part holds notifications alone and
	// has none, so no attempt of the part was returned to the client (splitRelayEnd).
	readsRouterOnly, writesRouterOnly bool
	// unknownWrite is set by writeBatchReply when a write's object in the client's reply is the router's
	// OUTCOME_UNKNOWN element, which makes the request's outcome unknown (splitRelayEnd).
	unknownWrite bool
	// rejectedWrite is set by writeBatchReply when a write's object in the client's reply is the
	// router's rejected element (NODE_REPLY_UNFRAMED): a node refused it, so the request did not end ok
	// (splitRelayEnd).
	rejectedWrite bool
	// heldBackWriteError is set by fillPartObjects when a write's node error under a 2xx, its own
	// element or a part of one write's object under null, was not forwarded because another copy of the
	// write took it or may have run (Part I R-O's element rule, forwardableWriteError): that copy is not
	// why the write is unknown (splitWriteUnknownCode).
	heldBackWriteError bool
	// rejectingElements is each node element fillPartObjects forwarded for a write rejected across
	// every copy (rejectingWriteElement), in the batch's order: relay_end names the first one's verdict
	// (splitRelayEnd).
	rejectingElements []rejectingElement
}

// rejectingElement is a node's array element that rejects a write, as one copy returned it, and that
// copy's status (a 401, 402 or 403): the registry reads the element under it (splitRelayEnd).
type rejectingElement struct {
	status  int
	element []byte
}

// holdsAWriteAndARead reports whether protocolMessage is a JSON-RPC or Tendermint RPC batch that holds
// a write and a request that is not one, as the parser recorded them (chainlib.BatchElements).
func holdsAWriteAndARead(protocolMessage chainlib.ProtocolMessage) bool {
	if !protocolMessage.IsBatch() || !statesWriteOutcome(protocolMessage) {
		return false
	}
	elements, ok := chainlib.BatchElements(protocolMessage)
	if !ok {
		return false
	}
	writes := 0
	for _, element := range elements {
		if element.Write {
			writes++
		}
	}
	return writes > 0 && writes < len(elements)
}

// partBody is the request made of members: the member alone for one, which the sender sends as a
// one-element batch (asOneElementBatch), a batch for more.
func partBody(members []json.RawMessage) []byte {
	if len(members) == 1 {
		return members[0]
	}
	var body bytes.Buffer
	body.WriteByte('[')
	for i, member := range members {
		if i > 0 {
			body.WriteByte(',')
		}
		body.Write(member)
	}
	body.WriteByte(']')
	return body.Bytes()
}

// splitWriteBatch splits protocolMessage, a batch that holds a write and a read, into its reads and
// its writes, each parsed as the batch was (chainlib.PartParserOf). ok is false when it is no such
// batch, it holds a request whose id the router does not replace (holdsAmbiguousID), or a part cannot
// be made: the batch then goes as it did before, whole, as a write.
func (rpcss *RPCSmartRouterServer) splitWriteBatch(ctx context.Context, protocolMessage chainlib.ProtocolMessage) (split *writeBatchSplit, ok bool) {
	if !holdsAWriteAndARead(protocolMessage) {
		return nil, false
	}
	parse := chainlib.PartParserOf(protocolMessage)
	relayData := protocolMessage.RelayPrivateData()
	if parse == nil || relayData == nil {
		return nil, false
	}
	elements, _ := chainlib.BatchElements(protocolMessage)
	var members []json.RawMessage
	if json.Unmarshal(rpcInterfaceMessages.TrimUTF8BOM(relayData.Data), &members) != nil || len(members) != len(elements) {
		return nil, false
	}
	// A batch that holds a request whose id the router does not replace (holdsAmbiguousID: one a node
	// may read differently from the router, or one JSON-RPC does not allow) goes whole, as the caller
	// sent it, as it did before. Split, the part that holds that request would go with no id of the
	// router's, so its reply could not be paired back to its places (partReplyObjects), and a write
	// copy a node ran and accepted would be read as no answer from that node.
	if trimmed, _ := trimmedJSON(relayData.Data); holdsAmbiguousID(gjson.ParseBytes(trimmed)) {
		utils.FormatDebug("a batch that holds a write is sent whole: it holds a request whose id the router does not replace", utils.LogAttr("GUID", ctx))
		return nil, false
	}
	split = &writeBatchSplit{elements: elements}
	var readMembers, writeMembers []json.RawMessage
	for position, element := range elements {
		if element.Write {
			split.writes.positions = append(split.writes.positions, position)
			writeMembers = append(writeMembers, members[position])
		} else {
			split.reads.positions = append(split.reads.positions, position)
			readMembers = append(readMembers, members[position])
		}
	}
	var err error
	if split.reads.message, err = parse(ctx, partBody(readMembers)); err != nil {
		utils.FormatDebug("a batch that holds a write is sent whole: its reads do not parse alone", utils.LogAttr("error", err.Error()), utils.LogAttr("GUID", ctx))
		return nil, false
	}
	if split.writes.message, err = parse(ctx, partBody(writeMembers)); err != nil {
		utils.FormatDebug("a batch that holds a write is sent whole: its writes do not parse alone", utils.LogAttr("error", err.Error()), utils.LogAttr("GUID", ctx))
		return nil, false
	}
	if chainlib.GetStateful(split.reads.message) == common.CONSISTENCY_SELECT_ALL_PROVIDERS || !statesWriteOutcome(split.writes.message) {
		return nil, false
	}
	split.writeHashes = make(map[int]string, len(writeMembers))
	for _, position := range split.writes.positions {
		write := split.writes.message
		if len(writeMembers) > 1 {
			if write, err = parse(ctx, members[position]); err != nil {
				continue
			}
		}
		if hash := rpcss.writeTxHash(write, nil); hash != "" {
			split.writeHashes[position] = hash
		}
	}
	return split, true
}

// partOutcome is how one part's relay ended.
type partOutcome struct {
	result    *common.RelayResult
	err       error
	analytics *metrics.RelayMetrics
	// relayEnd is the part's relay_end, held instead of written (relayEndHold): the request writes one
	// for both parts (splitRelayEnd).
	relayEnd *relayEnd
	// hold is the part's relayEndHold, which also keeps how its replies paired on the router's ids.
	hold *relayEndHold
}

// sendWriteBatchSplit relays split's reads and writes at once, each as a request of its own, and
// answers the batch with one reply built from both (writeBatchReply).
//
// The request is one request (Part I R-O): "one relay_end, one increment of the per-request counter".
// Each part's relay_end is held, and the request writes one built from both (splitRelayEnd). The
// analytics merge into the request's, which the listener counts once.
func (rpcss *RPCSmartRouterServer) sendWriteBatchSplit(ctx context.Context, analytics *metrics.RelayMetrics, protocolMessage chainlib.ProtocolMessage, split *writeBatchSplit) (relayResult *common.RelayResult, errRet error) {
	start := time.Now()
	// The request is one open relay and one end-to-end latency sample, whatever its parts (isSplitPart).
	rpcss.openRelays.Add(1)
	defer rpcss.openRelays.Add(-1)
	// So is its wait on its providers: the time an attempt of either part was out (providerWait).
	ctx, providers := withProviderWait(ctx)
	relayPart := func(part writeBatchPart) partOutcome {
		var partAnalytics *metrics.RelayMetrics
		if analytics != nil {
			copied := *analytics
			partAnalytics = &copied
		}
		partCtx, hold := withRelayEndHold(ctx)
		result, err := rpcss.SendParsedRelay(partCtx, partAnalytics, part.message)
		return partOutcome{result: result, err: err, analytics: partAnalytics, relayEnd: hold.end, hold: hold}
	}
	var reads, writes partOutcome
	var wg sync.WaitGroup
	wg.Add(2)
	go func() { defer wg.Done(); reads = relayPart(split.reads) }()
	go func() { defer wg.Done(); writes = relayPart(split.writes) }()
	wg.Wait()
	providers.stop(time.Now())
	defer func() {
		end := rpcss.splitRelayEnd(ctx, protocolMessage, split, start, reads, writes, relayResult, errRet)
		// The request is counted once on smartrouter_requests_outcome_total, from its one event, as a
		// request that is not split is (writeRelayEnd): its parts count nothing (Part I R-O: "one
		// relay_end, one increment of the per-request counter").
		in := relayEndInput{protocolMessage: protocolMessage, result: relayResult, err: errRet, cause: errRet, start: start, providers: providers}
		rpcss.countRelayEnd(in, end)
		emitRelayEnd(end)
		if in.result == nil {
			in.result = &common.RelayResult{}
		}
		splitCustomerOutcome(in, end, writes.relayEnd, reads.relayEnd).ofRequest(ctx, in, end).stamp(analytics)
	}()

	// A pin on a name the router does not have is the listener's refusal of the whole request (MAG-3800):
	// both parts end with it, and the listener answers it once, with the write's not-sent header.
	for _, part := range []partOutcome{writes, reads} {
		if errors.Is(part.err, routersession.SelectedProviderNotConfiguredError) {
			mergePartAnalytics(analytics, protocolMessage, reads.analytics, writes.analytics, false)
			if part.result != nil && part.result.Reply != nil {
				metadata, worst := splitWriteOutcomeHeaders(part.result.Reply.Metadata, split, statedWriteValues(split, writes.result), nil)
				part.result.Reply.Metadata = withClientRequestType(metadata, protocolMessage.GetApi().GetName())
				part.result.BatchWriteOutcome = worst
			}
			return part.result, part.err
		}
	}

	err := writes.err
	if err == nil {
		err = reads.err
	}
	mergePartAnalytics(analytics, protocolMessage, reads.analytics, writes.analytics, err == nil)
	if err == nil && analytics != nil && rpcss.smartRouterEndpointMetrics != nil {
		// As SendParsedRelay records a served request's: once, under the batch's method.
		rpcss.smartRouterEndpointMetrics.RecordRouterEndToEndLatency(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface,
			protocolMessage.GetApi().GetName(), float64(time.Since(start).Milliseconds()))
	}
	return rpcss.writeBatchReply(ctx, protocolMessage.GetApi().GetName(), split, reads, writes, err), err
}

// writeBatchReply is the reply to a split batch: one object for each request with an id, under that
// id, in the batch's order, each taken from its part's reply (partReplyObjects), and HTTP 200. Its
// headers are the write's, then any of the reads' the write's do not carry, with
// Router-User-Request-Type naming the client's whole batch, apiName (withClientRequestType). When a
// part failed, the reply is carried as an upstream's answer is (ClientFacing), so the listener sends
// it as it is.
func (rpcss *RPCSmartRouterServer) writeBatchReply(ctx context.Context, apiName string, split *writeBatchSplit, reads, writes partOutcome, err error) *common.RelayResult {
	objects := make([][]byte, len(split.elements))
	stated := statedWriteValues(split, writes.result)
	routerReads := rpcss.fillPartObjects(ctx, objects, split, split.reads, reads, nil)
	routerWrites := rpcss.fillPartObjects(ctx, objects, split, split.writes, writes, &stated)
	split.readsRouterOnly = allRouterObjects(split, split.reads, routerReads)
	split.writesRouterOnly = allRouterObjects(split, split.writes, routerWrites)
	for _, verdict := range routerWrites {
		split.unknownWrite = split.unknownWrite || verdict == writeOutcomeUnknown
		split.rejectedWrite = split.rejectedWrite || verdict == writeOutcomeRejected
	}
	var body []byte
	answered := 0
	for _, object := range objects {
		if object == nil {
			continue
		}
		if answered == 0 {
			body = append(body, '[')
		} else {
			body = append(body, ',')
		}
		body = append(body, object...)
		answered++
	}
	if answered > 0 {
		body = append(body, ']')
	}

	metadata, worst := splitWriteOutcomeHeaders(mergedPartMetadata(writes.result, reads.result), split, stated, routerWrites)
	reply := &common.RelayResult{
		StatusCode:        http.StatusOK,
		Finalized:         true,
		Reply:             &pairingtypes.RelayReply{Metadata: withClientRequestType(metadata, apiName)},
		BatchWriteOutcome: worst,
	}
	if err != nil {
		reply.ClientFacing = &common.ClientFacingError{
			UpstreamStatus:      http.StatusOK,
			UpstreamBody:        body,
			UpstreamContentType: common.JSONContentType,
		}
		return reply
	}
	reply.Reply.Data = body
	return reply
}

// withClientRequestType is metadata with Router-User-Request-Type set to apiName, the client's whole
// request: a split batch's reply names the batch's methods, as the reply to any other batch does, not
// those of the part whose headers it carries. metadata is a copy the caller owns.
func withClientRequestType(metadata []pairingtypes.Metadata, apiName string) []pairingtypes.Metadata {
	for i := range metadata {
		if strings.EqualFold(metadata[i].Name, common.USER_REQUEST_TYPE) {
			metadata[i].Value = apiName
			return metadata
		}
	}
	return append(metadata, pairingtypes.Metadata{Name: common.USER_REQUEST_TYPE, Value: apiName})
}

// mergedPartMetadata is the write part's reply headers, then each of the read part's that the write's
// do not carry by name.
func mergedPartMetadata(writes, reads *common.RelayResult) []pairingtypes.Metadata {
	merged := append([]pairingtypes.Metadata(nil), writes.GetReply().GetMetadata()...)
	for _, md := range reads.GetReply().GetMetadata() {
		carried := false
		for _, have := range merged {
			if strings.EqualFold(have.Name, md.Name) {
				carried = true
				break
			}
		}
		if !carried {
			merged = append(merged, md)
		}
	}
	return merged
}

// fillPartObjects puts each of part's requests with an id its object in objects, at its position in
// the batch: the one the part's reply holds for it, or, when the reply holds none, the router's own
// (partFallbackObject). A write's element is the node's only under a 2xx, and an error element only as
// R-O's element rule lets it go (forwardableWriteError); otherwise the write gets the router's own. stated is the write part's stated values (statedWriteValues), nil for the
// read part; a write that gets the router's element gets its hash there too, so Router-Tx-Hash names
// what the element carries. It returns the positions whose object is the router's own, each with the
// write outcome that object states ("" for a read).
func (rpcss *RPCSmartRouterServer) fillPartObjects(ctx context.Context, objects [][]byte, split *writeBatchSplit, part writeBatchPart, outcome partOutcome, stated *writeValues) map[int]string {
	elements := make([]chainlib.BatchElement, len(part.positions))
	inPart := make(map[int]bool, len(part.positions))
	for i, position := range part.positions {
		elements[i] = split.elements[position]
		inPart[position] = true
	}
	others := make([]chainlib.BatchElement, 0, len(split.elements)-len(part.positions))
	for position, element := range split.elements {
		if !inPart[position] {
			others = append(others, element)
		}
	}
	status := partReplyStatus(outcome)
	body := partReplyBody(outcome)
	replies, unnamed := partReplyObjects(body, status, elements, others, outcome.hold.answersFor(body))
	// nullIDRefusal: the part, one write, forwarded a copy whose one-element array held Part I §1's
	// null-id -32600 / -32700, that copy's refusal of the write (oneElementWriteAnswer), now unnamed.
	nullIDRefusal := outcome.forwardedNullIDRefusal() && unnamed != nil
	// copies is every copy of the write part, read once, when a write the reply holds no element for
	// needs them (unansweredWriteVerdict).
	var copies []writeCopy
	copiesOf := func() []writeCopy {
		if copies == nil {
			copies = rpcss.writePartCopies(outcome, elements, others, relaycore.SlotWriteOf(part.message))
		}
		return copies
	}

	routers := map[int]string{}
	guid := requestGUID(ctx)
	for i, position := range part.positions {
		if elements[i].ID == nil {
			continue
		}
		if stated == nil {
			if replies[i] != nil {
				objects[position] = replies[i]
				continue
			}
			objects[position] = rpcss.partFallbackObject(ctx, elements[i], outcome, false, "", "")
			routers[position] = ""
			continue
		}
		hash := statedValue(stated.hashes, position)
		if hash == "" {
			hash = split.writeHashes[position]
		}
		if replies[i] != nil {
			if verdict, own := routerWriteElement(replies[i], guid); own {
				// The write part's own reply is the router's element (an unknown or not-sent write).
				// One built with no hash, as the router computes none for a batch, is built again with
				// the hash computed for this write, as every router element carries one (R-O).
				objects[position] = replies[i]
				if gjson.GetBytes(replies[i], "error.data.tx_hash").String() == "" && hash != "" {
					objects[position] = rpcss.partFallbackObject(ctx, elements[i], outcome, true, verdict, hash)
					stated.hashes[position] = hash
				}
				routers[position] = verdict
				continue
			}
		}
		statedOutcome := statedValue(stated.outcomes, position)
		// Only a 2xx reply in the protocol's shape is read by its body. A non-2xx copy "is judged by its
		// status alone until the chain's Layer 2 chapter ships, whatever its body says" (Part I R-L,
		// "When R-L applies"): the status sets its verdict, and the write's slot is decided across
		// every copy below (unansweredWriteVerdict), each copy's own verdict its status's
		// (copyWriteVerdict).
		under2xx := status >= http.StatusOK && status < http.StatusMultipleChoices
		switch {
		case !under2xx:
		case replies[i] != nil:
			// The node's element under the write's own id (R-O: "matching node elements to request
			// elements by id"). A result, or the node saying it already holds the transaction, goes
			// back as it came, with the verdict its part stated. An error element its part forwarded
			// with no verdict is held to R-O's element rule, as one object under null is below: the
			// node's element goes only when no copy took the write or may have run
			// (forwardableWriteError), else the router's element for its outcome.
			if statedOutcome != "" || !rpcss.heldWriteErrorElement(replies[i]) || rpcss.forwardableWriteError(i, replies[i], copiesOf()) {
				objects[position] = replies[i]
				continue
			}
			split.heldBackWriteError = true
		case unnamed == nil:
		case statedOutcome == writeOutcomeAccepted:
			// The one object of a part of one write took it ("already known"): that copy's answer,
			// under the write's id (loneWriteAnswer). An accepted copy wins (R-O: "accepted if any copy
			// took it").
			if answer := loneWriteAnswer(elements, unnamed); answer != nil {
				objects[position] = answer
				continue
			}
		case nullIDRefusal || statedOutcome == "":
			// Part I §1's null-id refusal, or one error object its part forwarded with no verdict, as
			// main forwards a node's 2xx body on a chain whose write rows have not shipped (R-L, "When
			// R-L applies"). R-O, on such a chain: "an element with an error is forwarded only when
			// every other copy has come back without a result element and none may have run;
			// otherwise the slot follows the single-write rule. Its place in Lava-Write-Outcome reads
			// -". So the node's object goes, with no verdict ("-"), only when no copy took the write
			// or may have run (forwardableWriteError); §1's element untouched, id null included, and
			// any other under the write's id (loneWriteAnswer). Otherwise the write gets the router's
			// element for its outcome, unknown.
			if rpcss.forwardableWriteError(i, unnamed, copiesOf()) {
				answer := unnamed
				if !nullIDRefusal {
					answer = loneWriteAnswer(elements, unnamed)
				}
				if answer != nil {
					objects[position] = answer
					continue
				}
			} else {
				split.heldBackWriteError = true
			}
		}
		verdict := rpcss.unansweredWriteVerdict(statedOutcome, i, copiesOf)
		if verdict == writeOutcomeRejected {
			// A write rejected across every copy takes the node's element that rejects it when a copy
			// returned one: "A write element rejected for which no copy returned an array element that
			// rejects it ... gets the router's NODE_REPLY_UNFRAMED element; when a copy did return such
			// an element, that node element is forwarded, whatever its rank against the non-array
			// replies" (R-O). The router speaks only for "a batch write element no node reply can fill"
			// (R-C). rejectingWriteElement finds it, in any copy, whichever was forwarded.
			if rejecting, ok := rejectingWriteElement(i, copiesOf()); ok {
				objects[position] = rejecting.element
				stated.outcomes[position] = writeOutcomeRejected
				split.rejectingElements = append(split.rejectingElements, rejecting)
				continue
			}
		}
		objects[position] = rpcss.partFallbackObject(ctx, elements[i], outcome, true, verdict, hash)
		if hash != "" {
			stated.hashes[position] = hash
		}
		routers[position] = verdict
	}
	return routers
}

// rejectingWriteElement is the node's element that rejects the write at index write, from the copies
// of its part: the write's own element, in an array, of a copy refused by its status (a 401, 402 or
// 403), that carries an error. That copy is refused whatever its body says (Part I R-L), and "a
// well-formed element matched by id keeps its own verdict" (R-O); partReplyObjects pairs only a
// JSON-RPC reply, an error object. One object under such a status is no array element, nor is a 2xx
// element: its body is read only once the chain's write rows ship. ok is false when no copy returned
// one; otherwise it is the first in the copies' order (writePartCopies), with that copy's status.
func rejectingWriteElement(write int, copies []writeCopy) (rejectingElement, bool) {
	for _, copied := range copies {
		if copied.verdict != writeOutcomeRejected || statusEvidence(copied.status) != copyRefused || !copied.inArray {
			continue
		}
		if write < len(copied.objects) && copied.objects[write] != nil && carriesError(copied.objects[write]) {
			return rejectingElement{status: copied.status, element: copied.objects[write]}, true
		}
	}
	return rejectingElement{}, false
}

// heldWriteErrorElement reports whether element, a node's element under a write's own id in a 2xx
// reply, is one R-O's element rule holds back beside a copy that took the write or may have run
// (forwardableWriteError): "an element with an error is forwarded only when every other copy has come
// back without a result element and none may have run". An element that carries no error (a result,
// JSON-RPC 1.0's "error": null beside it included, as bitcoind answers) is not, nor one that says the
// node already holds the transaction, read as the registry reads it (CHAIN_TX_ALREADY_KNOWN,
// rywReplyIsAlreadyKnown): a part of one write states that copy accepted (evmAcceptedCopy), and on a
// part of several it never tells the client to sign again.
func (rpcss *RPCSmartRouterServer) heldWriteErrorElement(element []byte) bool {
	return carriesError(element) && !rywReplyIsAlreadyKnown(element, rpcss.directRelayChainScope())
}

// carriesError reports whether element, a node's JSON-RPC object, carries an error: an "error" member
// that is not null (JSON-RPC 1.0 sends "error": null beside a result, as bitcoind answers).
func carriesError(element []byte) bool {
	errorMember := gjson.GetBytes(element, "error")
	return errorMember.Exists() && errorMember.Type != gjson.Null
}

// routerWriteElement reports whether object is the router's own element of this request (Part I §2:
// "it is the router's only when that guid equals the reply's Lava-Guid"), and the write outcome it
// states.
func routerWriteElement(object []byte, guid string) (verdict string, own bool) {
	data := gjson.GetBytes(object, "error.data")
	if guid == "" || !data.Get("router_error").Exists() || data.Get("guid").String() != guid {
		return "", false
	}
	return data.Get("write_outcome").String(), true
}

// unansweredWriteVerdict is the outcome of the write at index write of its part, which the part's
// reply holds no element for and which gets the router's element (Part I R-O: a write element is "the
// copy R-L picks for that transaction"):
//
//   - the verdict its part stated for it, rejected, not_sent or unknown, the one R-L gives its copies;
//     a write the part stated accepted has no element of the router's that says so: unknown;
//   - else, when the part forwarded a node's answer with no verdict, its R-L outcome across every copy
//     of the part (copies, writePartCopies), never the one copy whose reply was forwarded: "Each write
//     element gets its R-L outcome across every copy: accepted if any copy took it, then unknown,
//     rejected and not_sent in R-L's order" (R-O). Unknown when any copy may have run, else rejected
//     when any copy refused it, else not_sent. A write is told rejected only when no copy may have
//     run, whichever copy came back first or was forwarded. Each copy is read by copyWriteVerdict.
//
// Only a write that gets the router's element is read so: one the forwarded reply holds no element for,
// one whose element is under a status other than a 2xx (judged by that status alone, R-L), and one whose
// 2xx error element R-O's element rule holds back (forwardableWriteError). A write the forwarded copy's
// array names under a 2xx with a result, an "already known", or an error element no other copy's
// answer holds back keeps that element (fillPartObjects). The copy forwarded is picked by the relay's
// own rules (the first success, else the rank of a failed answer's kind, then arrival), not by every
// copy's verdict for each write: of two copies' error elements for a write that neither holds back, the
// client gets the forwarded copy's. Nor does a copy that was not forwarded make a write accepted: its
// own result element for the write, or an "already known" no element attributes to the write, reads
// unknown, so a write one copy took while the forwarded copy holds an error element for it is unknown,
// not that copy's element; and an "already known" element in a part of several writes goes back with
// no outcome, not accepted. Those are the gap left against R-O ("accepted if any copy took it"; "never
// simply by the first element to arrive"), with main's lone write and write-only batch, to a follow-up
// on the write path.
func (rpcss *RPCSmartRouterServer) unansweredWriteVerdict(stated string, write int, copies func() []writeCopy) string {
	switch stated {
	case writeOutcomeRejected, writeOutcomeNotSent, writeOutcomeUnknown:
		return stated
	case writeOutcomeAccepted:
		return writeOutcomeUnknown
	}
	verdict := writeOutcomeNotSent
	for _, copied := range copies() {
		switch rpcss.copyWriteVerdict(copied, write) {
		case writeOutcomeUnknown, writeOutcomeAccepted:
			return writeOutcomeUnknown
		case writeOutcomeRejected:
			verdict = writeOutcomeRejected
		}
	}
	return verdict
}

// writeCopy is one copy of a split batch's write part, read for a write its reply may hold no element
// for: verdict when the copy is read whole (by its status, its transport, or its silence), and its
// HTTP status and its reply's objects, paired with the part's writes as the client's reply is
// (partReplyObjects), when it came back with a reply (a copy refused by its status keeps them too).
type writeCopy struct {
	verdict string
	status  int
	objects [][]byte // each write's own element in this copy's reply, nil for one it holds none for
	unnamed []byte   // the reply's object that names no request (partReplyObjects)
	inArray bool
	// nullIDRefusal: the copy answered a part of one write with Part I §1's null-id -32600 / -32700
	// in a one-element array (oneElementWriteAnswer), its element for the write.
	nullIDRefusal bool
	// slot is the request the copy's reply answers, as the slot reading needs it: the part's own
	// message read as the results manager reads that copy's reply (relaycore.SlotWriteOf), one write's
	// method and first parameter for a part of one write, none for a part of several (MAG-5268).
	slot common.SlotWrite
	// wholeRefusal is the copy's one error element when its 2xx array refuses a part of two writes or
	// more whole (wholePartRefusal), read as one object answering the part: it gives every write that
	// copy's verdict, as R-O has a copy's non-array reply do. R-O itself reads such an array per
	// element; wholePartRefusal says why this departs from it.
	wholeRefusal []byte
}

// wholePartRefusal is the one element of trimmed, a copy's reply to a write part of two requests or
// more (elements), when that reply is the node refusing the part whole as the sender reads it
// (wireRequest.refusesWholeWriteBatch): a 2xx array of one error element under null, with no id, or
// under the id of one of the part's requests, which answers says it carried on the router's ids. Such
// a reply is read as the node's answer for the whole part, as a copy's one error object answering it
// would be (Part I R-O: "A copy's non-array reply follows the single-write rules: it gives every write
// element that copy's verdict"), not as an array with no element for a write (MAG-5279, review item
// 957-2). This departs on purpose from R-O, which reads a write part's array per element and counts
// the copy once as C5, as refusesWholeWriteBatch departs from it for a whole batch: a node's refusal
// of a whole write batch is read as main reads it. ok is false otherwise.
func wholePartRefusal(status int, trimmed []byte, elements []chainlib.BatchElement, answers []int) (element []byte, ok bool) {
	if status < http.StatusOK || status >= http.StatusMultipleChoices || len(elements) < 2 || !wholeBatchRefusal(trimmed) {
		return nil, false
	}
	first := gjson.GetBytes(trimmed, "0")
	if id := first.Get("id"); id.Exists() && id.Type != gjson.Null && (len(answers) != 1 || answers[0] < 0) {
		return nil, false
	}
	return []byte(first.Raw), true
}

// writePartCopies is every copy of the write part outcome, elements its writes and others the batch's
// other requests: each one that came back, from the part's relay processor as the lone write's
// verdict reads them (writeVerdictFor), and one unknown copy for every copy dispatched that never came
// back, which may hold the transaction. With no processor (a reply no attempt returned as it is), the
// one reply the part forwarded is its only copy.
func (rpcss *RPCSmartRouterServer) writePartCopies(outcome partOutcome, elements, others []chainlib.BatchElement, slot common.SlotWrite) []writeCopy {
	read := func(status int, body []byte) writeCopy {
		answers := outcome.hold.answersFor(body)
		objects, unnamed := partReplyObjects(body, status, elements, others, answers)
		trimmed, _ := trimmedJSON(body)
		copied := writeCopy{
			status: status, objects: objects, unnamed: unnamed, inArray: len(trimmed) > 0 && trimmed[0] == '[',
			nullIDRefusal: len(answers) == 1 && answers[0] == answeredByNullIDRefusal, slot: slot,
		}
		copied.wholeRefusal, _ = wholePartRefusal(status, trimmed, elements, answers)
		if statusEvidence(status) == copyRefused {
			// Refused by its status, whatever its body says (R-L); its objects are kept for the element
			// that rejects the write (rejectingWriteElement).
			copied.verdict = writeOutcomeRejected
		}
		return copied
	}
	var processor *relaycore.RelayProcessor
	if outcome.hold != nil {
		processor = outcome.hold.processor
	}
	if processor == nil {
		return []writeCopy{read(partReplyStatus(outcome), partReplyBody(outcome))}
	}
	successes, nodeErrors, protocolErrors := processor.GetResultsDetail()
	copies := make([]writeCopy, 0, len(successes)+len(nodeErrors)+len(protocolErrors)+1)
	for i := range successes {
		copies = append(copies, read(successes[i].StatusCode, successes[i].GetReply().GetData()))
	}
	for _, nodeError := range nodeErrors {
		if nodeError.Response == nil {
			copies = append(copies, writeCopy{verdict: writeOutcomeUnknown})
			continue
		}
		result := nodeError.Response.RelayResult
		copies = append(copies, read(result.StatusCode, result.GetReply().GetData()))
	}
	for _, protocolError := range protocolErrors {
		// A 5xx or a 429 the sender failed the attempt on is read by its status and body; any other
		// failure by the transport's proof (protocolErrorEvidence): not_sent only for a request
		// never written, else unknown.
		var httpErr *routersession.HTTPStatusError
		if errors.As(protocolError.Err, &httpErr) && httpErr != nil {
			copies = append(copies, read(httpErr.StatusCode, httpErr.Body))
			continue
		}
		verdict := writeOutcomeUnknown
		switch protocolErrorEvidence(protocolError) {
		case copyNotSent:
			verdict = writeOutcomeNotSent
		case copyRefused:
			verdict = writeOutcomeRejected
		}
		copies = append(copies, writeCopy{verdict: verdict})
	}
	if used := processor.GetUsedProviders(); used != nil && len(successes)+len(nodeErrors)+len(protocolErrors) < used.SessionsDispatched() {
		copies = append(copies, writeCopy{verdict: writeOutcomeUnknown})
	}
	if len(copies) == 0 {
		return []writeCopy{read(partReplyStatus(outcome), partReplyBody(outcome))}
	}
	return copies
}

// copyWriteVerdict is what one copy says of the write at index write of its part:
//
//   - a 401, 402 or 403 refuses it, whatever the body says (statusEvidence); a copy that failed
//     without a reply is read by its transport (protocolErrorEvidence: not_sent only on proof, else
//     unknown), and a silent one may hold the transaction;
//   - Part I §1's null-id -32600 / -32700 in the copy's one-element array refuses it, whatever the
//     registry reads the code as: the element "matches the element the router forwarded as the caller
//     wrote it, not a valid Request object, and is C2", the node's word that it could not read the
//     write, which never came back with a result and cannot have run;
//   - a 2xx array of one error element that refuses the whole part (wholeRefusal, wholePartRefusal) is
//     read as one object for every write of the part (oneObjectWriteVerdict), as the copy's non-array
//     reply would be: the node's answer for the whole part, not an array with no element for a write;
//   - its reply's own element for the write is read as one object (oneObjectWriteVerdict): a result is
//     that copy taking it, which no router element says, so unknown;
//   - an array that holds no element for it: unknown. "A copy's array is read per element: a
//     well-formed element matched by id keeps its own verdict; an element missing from it, or present
//     with an id the router did not send, is may have run for that copy" (Part I R-O), whatever an
//     object in it under null, no id or another id says;
//   - any other status but a 2xx may have run, whatever its body says: "A non-2xx copy is judged by
//     its status alone until the chain's Layer 2 chapter ships, whatever its body says", "may have
//     run (everything else: every other non-2xx status, every 5xx included ...)" (Part I R-L, "When
//     R-L applies"). A 429 included (ticket 5232's ruling: a gateway may throttle after forwarding);
//   - one object (not an array) under a 2xx: "A copy's non-array reply follows the single-write rules:
//     it gives every write element that copy's verdict" (R-O), oneObjectWriteVerdict.
func (rpcss *RPCSmartRouterServer) copyWriteVerdict(copied writeCopy, write int) string {
	switch {
	case copied.verdict != "":
		return copied.verdict
	case copied.nullIDRefusal:
		return writeOutcomeRejected
	case copied.status < http.StatusOK || copied.status >= http.StatusMultipleChoices:
		return writeOutcomeUnknown
	case copied.wholeRefusal != nil:
		return rpcss.oneObjectWriteVerdict(copied.status, copied.wholeRefusal, copied.slot)
	case write < len(copied.objects) && copied.objects[write] != nil:
		return rpcss.oneObjectWriteVerdict(copied.status, copied.objects[write], copied.slot)
	case copied.inArray:
		return writeOutcomeUnknown
	default:
		return rpcss.oneObjectWriteVerdict(copied.status, copied.unnamed, copied.slot)
	}
}

// oneObjectWriteVerdict is the verdict the lone write's reader gives object, a copy's one JSON-RPC
// object under status, a 2xx (copyWriteVerdict reads any other status by itself): rejected only for a
// refusal the registry flags as the node's answer (flaggedWriteAnswer: "insufficient funds", a -32600
// or -32602 refusing the whole part), whose element is NODE_REPLY_UNFRAMED (R-O: "A write element
// rejected for which no copy returned an array element that rejects it ... gets the router's
// NODE_REPLY_UNFRAMED element"). An answer that says the transaction's slot is used (a nonce too low,
// tefPAST_SEQ, an account sequence mismatch, inputs already spent) is unknown: "A 'slot already used'
// answer ... on a write is may have run, never a refusal. With no copy that took it, the write is
// unknown" (Part I change log, 4 Nov). Anything else is unknown: no definite verdict, and a write the
// router cannot place may have run (Part I R-L): a gateway's internal error, a timeout, a throttle, an
// upstream's connect error, a transaction already known, what the registry cannot read, a result, and
// no object at all.
func (rpcss *RPCSmartRouterServer) oneObjectWriteVerdict(status int, object []byte, slot common.SlotWrite) string {
	if object == nil || !gjson.GetBytes(object, "error").IsObject() || !rpcInterfaceMessages.IsJsonrpcReply(object) {
		return writeOutcomeUnknown
	}
	scope := rpcss.directRelayChainScope()
	slotUsed := slotUsedAnswer(rpcss.listenEndpoint.ChainID, rpcss.listenEndpoint.ApiInterface, slot, object)
	if !slotUsed && flaggedWriteAnswer(status, object, scope) {
		return writeOutcomeRejected
	}
	return writeOutcomeUnknown
}

// forwardableWriteError reports whether R-O's element rule, on a chain whose write rows have not
// shipped, lets the part forward a node's error element for the write at index write: "an element
// with an error is forwarded only when every other copy has come back without a result element and
// none may have run". Each copy is read by R-L's day-one evidence, which reads no body but a 2xx's
// shape ("When R-L applies": refused by status, not sent on transport proof, "may have run (everything
// else: every other non-2xx status, every 5xx included, and a 2xx not in the protocol's shape)"):
//
//   - a copy read whole (copied.verdict): refused or not sent lets it go; unknown, a copy that failed
//     without proof it was not sent or never came back, may have run;
//   - Part I §1's null-id -32600 / -32700 is that copy refusing the write: it lets it go;
//   - any other status but a 2xx may have run (a 401, 402 or 403 is read whole, refused);
//   - under a 2xx, the copy's element for the write, else its one element that refuses the whole part
//     (wholeRefusal), else its one object that names no request: an error object in the protocol's
//     shape came back without a result element and lets it go (the body of a 2xx in the protocol's
//     shape is read only once the chain's write rows ship: a nonce too low or a gateway's -32603 under
//     a 2xx lets it go too, as main's lone write reads such a reply, answerUnder2xx); a result took
//     the write, which this element does not say, and so does an error that says the node already
//     holds the transaction (CHAIN_TX_ALREADY_KNOWN by the registry, rywReplyIsAlreadyKnown, as main
//     reads an EVM send's copy, evmCopyAlreadyKnown), when forwarded, the error that would go back,
//     does not say so itself: "a rejection never goes back after a copy accepted" (R-O); anything else
//     is not the protocol's shape and may have run, an array with no element for the write included
//     ("an element missing from it ... is may have run for that copy", R-O).
//
// The copy whose reply the part forwarded is one of copies, and lets it go: its reply is that error.
func (rpcss *RPCSmartRouterServer) forwardableWriteError(write int, forwarded []byte, copies []writeCopy) bool {
	scope := rpcss.directRelayChainScope()
	rejection := !rywReplyIsAlreadyKnown(forwarded, scope)
	for _, copied := range copies {
		switch {
		case copied.verdict != "":
			if copied.verdict != writeOutcomeRejected && copied.verdict != writeOutcomeNotSent {
				return false
			}
			continue
		case copied.nullIDRefusal:
			continue
		case copied.status < http.StatusOK || copied.status >= http.StatusMultipleChoices:
			return false
		}
		element := copied.unnamed
		switch {
		case write < len(copied.objects) && copied.objects[write] != nil:
			element = copied.objects[write]
		case copied.wholeRefusal != nil:
			element = copied.wholeRefusal
		case copied.inArray:
			return false
		}
		if element == nil || !wellFormedJSONRPCError(element) || !rpcInterfaceMessages.IsJsonrpcReply(element) || rejection && rywReplyIsAlreadyKnown(element, scope) {
			return false
		}
	}
	return true
}

// allRouterObjects reports whether none of part's node replies reached the client: every request of
// part that has an id got the router's own object in the client's reply (routers, fillPartObjects's
// result). A part of notifications alone puts nothing in the client's reply, so none of its replies
// reached the client either (Part I R-O: "A write element sent as a notification (no id) gets no
// reply element").
func allRouterObjects(split *writeBatchSplit, part writeBatchPart, routers map[int]string) bool {
	for _, position := range part.positions {
		if _, router := routers[position]; split.elements[position].ID != nil && !router {
			return false
		}
	}
	return true
}

// writeValues is what a split batch's write part stated for each of its writes, by the write's
// position in the batch: its Router-Write-Outcome and Router-Tx-Hash values. A write's value is ""
// when the part stated none, and "-" when the part stated a value that is not the write's own.
type writeValues struct {
	outcomes, hashes map[int]string
}

// statedWriteValues is what the write part's reply, writes, stated for each write of split. The part
// states one verdict for its request: each write gets that verdict, or its own when the part listed
// one per write. A write's hash is the part's when it names one per write, or its only one when the
// part holds one write; else "-".
func statedWriteValues(split *writeBatchSplit, writes *common.RelayResult) writeValues {
	partValues := func(name string) []string {
		for _, md := range writes.GetReply().GetMetadata() {
			if strings.EqualFold(md.Name, name) && strings.TrimSpace(md.Value) != "" {
				values := strings.Split(md.Value, ",")
				for i := range values {
					values[i] = strings.TrimSpace(values[i])
				}
				return values
			}
		}
		return nil
	}
	writeCount := len(split.writes.positions)
	perWrite := func(values []string, replicate bool) map[int]string {
		byPosition := make(map[int]string, writeCount)
		for i, position := range split.writes.positions {
			value := "-"
			switch {
			case len(values) == writeCount:
				value = values[i]
			case len(values) == 1 && (replicate || writeCount == 1):
				value = values[0]
			case len(values) == 0:
				value = ""
			}
			byPosition[position] = value
		}
		return byPosition
	}
	return writeValues{
		outcomes: perWrite(partValues(common.WRITE_OUTCOME_HEADER_NAME), true),
		hashes:   perWrite(partValues(common.TX_HASH_HEADER_NAME), false),
	}
}

// statedValue is a write's stated value, "" for none: "-" states nothing either.
func statedValue(values map[int]string, position int) string {
	if value := values[position]; value != "-" {
		return value
	}
	return ""
}

// splitWriteOutcomeHeaders is metadata with Router-Write-Outcome and Router-Tx-Hash as a batch carries
// them: one value per request, in the batch's order, "-" for a read (Part I §2, "on a batch, one value
// per element in the client's element order, - for a read element", and R-O, Q113). Each write gets
// what the write part stated for it (statedWriteValues). A write whose object is the router's own
// (routerWrites, fillPartObjects's result) gets the outcome that object states; a write forwarded
// with its node's element and no verdict reads "-". Router-Tx-Hash is left out when no write has a
// hash. worst is the outcome the request is counted under (metrics.WorstWriteOutcome), read from
// every write: the header stops at 100 values.
func splitWriteOutcomeHeaders(metadata []pairingtypes.Metadata, split *writeBatchSplit, stated writeValues, routerWrites map[int]string) (kept []pairingtypes.Metadata, worst string) {
	withMissing := func(values map[int]string, missing func(position int) string) (map[int]string, bool) {
		byPosition := make(map[int]string, len(values))
		anyValue := false
		for position, value := range values {
			if value == "" {
				value = missing(position)
			}
			byPosition[position] = value
			anyValue = anyValue || value != "-"
		}
		return byPosition, anyValue
	}
	outcomes, anyOutcome := withMissing(stated.outcomes, func(int) string { return "-" })
	for position, verdict := range routerWrites {
		if _, write := outcomes[position]; write && verdict != "" {
			outcomes[position] = verdict
			anyOutcome = true
		}
	}
	hashes, anyHash := withMissing(stated.hashes, func(int) string { return "-" })

	kept = make([]pairingtypes.Metadata, 0, len(metadata)+2)
	for _, md := range metadata {
		if strings.EqualFold(md.Name, common.WRITE_OUTCOME_HEADER_NAME) || strings.EqualFold(md.Name, common.TX_HASH_HEADER_NAME) {
			continue
		}
		kept = append(kept, md)
	}
	list := func(byPosition map[int]string) string {
		values := make([]string, len(split.elements))
		for position := range split.elements {
			if value, ok := byPosition[position]; ok {
				values[position] = value
			} else {
				values[position] = "-"
			}
		}
		return chainlib.BatchHeaderList(values)
	}
	if anyOutcome {
		kept = append(kept, pairingtypes.Metadata{Name: common.WRITE_OUTCOME_HEADER_NAME, Value: list(outcomes)})
	}
	if anyHash {
		kept = append(kept, pairingtypes.Metadata{Name: common.TX_HASH_HEADER_NAME, Value: list(hashes)})
	}
	return kept, metrics.WorstWriteOutcome(slices.Collect(maps.Values(outcomes)))
}

// partReplyBody is the body a part's relay ended with: the answer it was served, or, when it failed,
// the answer an upstream gave that the listener would have forwarded, or the node's own reply; nil
// when there is none.
func partReplyBody(outcome partOutcome) []byte {
	if outcome.result == nil {
		return nil
	}
	if outcome.err != nil && outcome.result.ClientFacing != nil && len(outcome.result.ClientFacing.UpstreamBody) > 0 {
		return outcome.result.ClientFacing.UpstreamBody
	}
	return outcome.result.GetReply().GetData()
}

// partReplyStatus is the HTTP status of the body partReplyBody returns: the upstream's status the
// listener would have forwarded when the part failed, else the result's.
func partReplyStatus(outcome partOutcome) int {
	if outcome.result == nil {
		return 0
	}
	if outcome.err != nil && outcome.result.ClientFacing != nil && len(outcome.result.ClientFacing.UpstreamBody) > 0 {
		return outcome.result.ClientFacing.UpstreamStatus
	}
	return outcome.result.StatusCode
}

// partReplyObjects pairs body, a part's reply, with the part's requests, elements: the object that
// answers each, nil for one it holds none for. Only a JSON-RPC reply answers a request
// (rpcInterfaceMessages.IsJsonrpcReply): a gateway's own body, such as {"message":"no healthy
// upstream"} under a 503, answers none.
//
// An object answers the request whose id it carries, and no other (Part I R-O: "Every element is a
// node's own element, untouched"), whether the reply is an array or a single object, and whether the
// part went as one request or as a batch. The id it carries is the router's: answers, how the sender
// paired the reply on the router's own ids before it wrote the caller's back (notePairing), names the
// request each object answers, in the reply's order. A request the caller sent under id null is
// answered by the object the node sent under that request's router id, never by a node's own null-id
// object (a request it could not read): the two read the same once the caller's null is back on the
// first. When answers is nil (a cached reply, one the router built or encoded again), each object
// answers the first request not yet answered that has its id as the caller wrote it (answerByID), null
// included: the sender put a reply to a part that repeats an id in the part's order (byRequestOrder),
// so two reads under the same id each get their own answer. An object under an id no request of the
// part has, which the sender already failed as the provider's (C5) unless it is one well-formed error
// object answering a read part (read by its code, readBatchErrorObject), answers none, with one
// exception: a part of one read, which no other provider
// answered, gets that object as it came, under its own id (Part IV §3.7: the node's reply reaches the
// client, as it does for a read that is not split). It is not put under the read's id: it may be the
// answer to another request. Nor is it placed when its id is that of another request of the batch
// (others, the batch's requests outside the part): the client would read it as that request's answer,
// and find two objects under one id and none under the read's. That read gets the router's object
// instead. Its id being the read's own is no collision: the client reads the object as the read's. A write's object is never taken from it: a write whose copies all
// answered so may have run (Part I R-L), and gets the router's unknown-outcome object.
//
// An object with no id, or a null one no request with id null is left to take, names no request:
//
//   - a read part of one read holds one read, so such an object is what the read gets when it is the
//     reply served (Part IV §3.7): a result with no id member untouched, an error under the read's id
//     (fillUnanswered). Under a 2xx the sender has already read it as Part I §1 does: a result under
//     null or with no id, or an object under null with no well-formed error, is C5 against its
//     provider; one well-formed error object is read by its code (Part I R-O);
//   - in a read part of several, only an error object can stand for them all: a node's refusal of the
//     whole batch it could not read. It answers each read with an id that no object answered, under
//     that read's id. A result under no id answers none of them: it cannot say which it answers.
//
// A reply under an error status (status, outside 2xx) that is one JSON-RPC error object answers the
// request whose id it carries, a write included, and refuses the rest of the part, as a vendor's 429
// does: it answers every other read of the part with an id, under that read's id. Filling a read
// from a reply that is not an array is R&D's: "In a batch with reads, what fills a read element when
// the read part's reply is not an array is for R&D" (Part I R-O).
//
// A write is paired with the object that carries its own id, whatever the reply's status: that object
// is the node's element for that write (Part I R-O: "matching node elements to request elements by
// id"). Whether the client gets it is fillPartObjects's: under a 2xx a result, an "already known" and an
// error element no other copy's answer holds back (forwardableWriteError) go untouched, with the verdict
// their part stated; under any other status the copy is judged by its status alone (Part I R-L), and
// the write gets the router's object for its outcome across every copy.
//
// No other object answers a write here, a part of one write included: the one object its node
// answered with under id null or no id names no request, and is returned as unnamed. A write no object
// names gets the router's object for its verdict (unansweredWriteVerdict, partFallbackObject), and
// unnamed is read for that verdict as any copy's non-array reply is (copyWriteVerdict). The exceptions
// are fillPartObjects's, for a part of one write under a 2xx: one object its part stated accepted
// (loneWriteAnswer), and one error object its part forwarded with no verdict or Part I §1's null-id
// refusal, each forwarded only when no copy took the write or may have run (forwardableWriteError).
func partReplyObjects(body []byte, status int, elements, others []chainlib.BatchElement, answers []int) (objects [][]byte, unnamed []byte) {
	objects = make([][]byte, len(elements))
	trimmed, _ := trimmedJSON(body)
	if len(trimmed) == 0 || !json.Valid(trimmed) {
		return objects, nil
	}
	parsed := gjson.ParseBytes(trimmed)
	var candidates []gjson.Result
	switch {
	case parsed.IsArray():
		candidates = arrayMembers(parsed)
	case parsed.IsObject():
		candidates = []gjson.Result{parsed}
	}
	if len(answers) != len(candidates) {
		answers = nil
	}
	// answer puts the k-th object at the request it answers, and reports whether one took it.
	answer := func(k int, id gjson.Result, found bool, raw []byte) bool {
		if answers == nil {
			return found && answerByID(objects, elements, id, raw)
		}
		if at := answers[k]; at >= 0 && at < len(elements) && objects[at] == nil && elements[at].ID != nil {
			objects[at] = raw
			return true
		}
		return false
	}
	if (status < http.StatusOK || status >= http.StatusMultipleChoices) && parsed.IsObject() &&
		parsed.Get("error").IsObject() && rpcInterfaceMessages.IsJsonrpcReply(trimmed) {
		if id, _, _, found := objectID(parsed); !answer(0, id, found, trimmed) {
			unnamed = trimmed
		}
		fillUnanswered(objects, elements, trimmed)
		return objects, unnamed
	}
	// unnamed is the first JSON-RPC object with no id, or a null one no request took.
	unnamedIsError := false
	var foreign []byte // the first JSON-RPC object under an id no request of the part has
	var foreignID gjson.Result
	for k, member := range candidates {
		raw := []byte(member.Raw)
		if !rpcInterfaceMessages.IsJsonrpcReply(raw) {
			continue
		}
		id, _, _, found := objectID(member)
		if answer(k, id, found, raw) {
			continue
		}
		switch {
		case (!found || id.Type == gjson.Null) && unnamed == nil:
			unnamed, unnamedIsError = raw, member.Get("error").IsObject()
		case found && id.Type != gjson.Null && foreign == nil:
			foreign, foreignID = raw, id
		}
	}
	if unnamed != nil && (len(elements) == 1 || unnamedIsError) {
		fillUnanswered(objects, elements, unnamed)
	}
	if foreign != nil && len(elements) == 1 && objects[0] == nil && elements[0].ID != nil && !elements[0].Write && !namesARequest(foreignID, others) {
		// A part of one read answered under an id the router did not send: the node's reply, as it
		// came, its id untouched (Part IV §3.7, "If any provider replied, the client gets that
		// reply"), as the same reply to a read that is not split reaches its client. The sender
		// already failed it as the provider's (C5), and no other provider answered.
		objects[0] = foreign
	}
	if unnamed == nil {
		unnamed = foreign
	}
	return objects, unnamed
}

// loneWriteAnswer is the node's answer to a part of one write, elements, put under that write's id:
// the object of the part's reply that names no request, unnamed (partReplyObjects), under id null
// (spliced over it) or with no id member (added as its first member, withIDMember); nil otherwise.
// The write went alone, as a one-element batch, so that object can be no other request's answer.
//
// "A copy's non-array reply follows the single-write rules: it gives every write element that copy's
// verdict" (Part I R-O). fillPartObjects forwards it only under a 2xx, by the verdict its part stated,
// the one the lone write's reader gives:
//
//   - accepted, an "already known": that copy took it, and a write element comes "from the copy R-L
//     picks for that transaction (the copy that took it ...)" (R-O, "Put back together");
//   - none, the node's 2xx body forwarded as main forwards it on a chain whose write rows have not
//     shipped (Part I R-L, "When R-L applies": "the 2xx body is forwarded, with no
//     Lava-Write-Outcome"; "insufficient funds", a -32600 or -32602, a nonce too low): the object is
//     the write's element, with no outcome ("-"), only when no copy took the write or may have run
//     (forwardableWriteError; R-O: "an element with an error is forwarded only when every other copy
//     has come back without a result element and none may have run");
//   - rejected (a rejection row once the chain's write rows ship), unknown or not_sent: the router's
//     element for it (unansweredWriteVerdict, partFallbackObject).
//
// Under any other status the object is not read: "A non-2xx copy is judged by its status alone until
// the chain's Layer 2 chapter ships, whatever its body says" (R-L). A 401, 402 or 403 refuses the
// write (NODE_REPLY_UNFRAMED, "A write element rejected for which no copy returned an array element
// that rejects it (only non-array replies ...)", R-O), and any other status may have run
// (OUTCOME_UNKNOWN). Main's lone write reads a JSON-RPC body under such a status by the registry
// (readJSONRPCAnswer), a deviation from R-L left to a follow-up on the write path: a part of one write
// does not copy it.
//
// Putting the object under the write's id, so a client that pairs by id finds it, is an R&D detail R-O
// does not settle. Under a 2xx such an object reaches here only as Part I §1 lets it: a well-formed
// error under id null, which "is read by its code (§1 step 2)". A result under null, or any object with
// no id member, is C5 (§1: "a JSON-RPC reply whose id differs, compared as text, from the id the router
// assigned"): the sender fails that copy as unpaired, so it never states the write accepted or forwards
// it. Only on a chain whose node software sends no reply id (repliesCarryNoID) is such an object read as
// before.
//
// An array is never read so: "A copy's array is read per element: a well-formed element matched by id
// keeps its own verdict; an element missing from it, or present with an id the router did not send, is
// may have run for that copy" (R-O). The sender fails a 2xx array of two or more answering one write as
// unpaired (more elements than requests, C5), and an array of one element unless its element carries
// the router's id for the write, which then answers the write by id, or is Part I §1's null-id -32600 /
// -32700, which fillPartObjects forwards only by R-O's element rule (oneElementWriteAnswer).
//
// An error with no id member is read as one under id null is, as the lone write's reader reads it.
func loneWriteAnswer(elements []chainlib.BatchElement, unnamed []byte) []byte {
	if len(elements) != 1 || !elements[0].Write || elements[0].ID == nil || unnamed == nil {
		return nil
	}
	id, start, end, found := objectID(gjson.ParseBytes(unnamed))
	switch {
	case !found:
		return withIDMember(unnamed, elements[0].ID)
	case id.Type == gjson.Null:
		return applySplices(unnamed, []splice{{start, end, elements[0].ID}})
	}
	return nil
}

// namesARequest reports whether id, a node's object's id, is the id of one of requests as the client
// wrote it, or the same number or string written otherwise (1 and 1.0): a client that pairs by id
// would read the object as that request's answer.
func namesARequest(id gjson.Result, requests []chainlib.BatchElement) bool {
	for _, element := range requests {
		if element.ID == nil {
			continue
		}
		requestID := gjson.ParseBytes(element.ID)
		switch {
		case requestID.Raw == id.Raw:
			return true
		case requestID.Type == gjson.Number && id.Type == gjson.Number && requestID.Num == id.Num:
			return true
		case requestID.Type == gjson.String && id.Type == gjson.String && requestID.Str == id.Str:
			return true
		}
	}
	return false
}

// answerByID puts raw, a node's object under id, at the first request of elements not yet answered
// whose id is id, as the caller wrote it, null included: the sender wrote each request's own id back
// onto its object (restoreCallerIDs), so the node's answer to a request the caller sent under id null
// comes back under null. It reports whether a request took it.
func answerByID(objects [][]byte, elements []chainlib.BatchElement, id gjson.Result, raw []byte) bool {
	for i, element := range elements {
		if objects[i] == nil && element.ID != nil && bytes.Equal(bytes.TrimSpace(element.ID), []byte(id.Raw)) {
			objects[i] = raw
			return true
		}
	}
	return false
}

// fillUnanswered puts object, a node's JSON-RPC object that stands for a part's reads, at each read
// with an id that objects holds nothing for. An error object, the node's refusal of the reads (R&D's
// call: "what fills a read element when the read part's reply is not an array is for R&D", Part I
// R-O), goes under each read's id: in place of the object's own, or, when it has no id
// member, as a new first member (withIDMember), so the client can pair every object it gets. Every
// other byte is the node's. A result with no id member, which only a part of one read takes
// (partReplyObjects), goes untouched (R-O: "Every element is a node's own element, untouched"). A
// write is left for the router's object.
func fillUnanswered(objects [][]byte, elements []chainlib.BatchElement, object []byte) {
	parsed := gjson.ParseBytes(object)
	_, start, end, found := objectID(parsed)
	refusal := parsed.Get("error").IsObject()
	for i, element := range elements {
		if objects[i] != nil || element.ID == nil || element.Write {
			continue
		}
		switch {
		case found:
			objects[i] = applySplices(object, []splice{{start, end, element.ID}})
		case refusal:
			objects[i] = withIDMember(object, element.ID)
		default:
			objects[i] = object
		}
	}
}

// withIDMember is object, a JSON object with no id member, with "id": id as its first member.
func withIDMember(object, id []byte) []byte {
	trimmed, _ := trimmedJSON(object)
	if len(trimmed) < 2 || trimmed[0] != '{' {
		return object
	}
	rest := trimmed[1:]
	out := make([]byte, 0, len(trimmed)+len(id)+7)
	out = append(out, `{"id":`...)
	out = append(out, bytes.TrimSpace(id)...)
	if members := bytes.TrimLeft(rest, " \t\r\n"); len(members) > 0 && members[0] != '}' {
		out = append(out, ',')
	}
	return append(out, rest...)
}

// partFallbackObject is the router's own object for a request its part's reply holds none for, under
// the request's id. A write's verdict is unansweredWriteVerdict's, and txHash its hash.
//
// A write's object follows that verdict, and carries its hash and the guid in data (Part I R-O: "Both
// router elements carry router_error, guid and tx_hash in data"):
//
//   - rejected: NODE_REPLY_UNFRAMED, with write_outcome rejected and the rejection's HTTP status in
//     node_status. The node did answer, with a reply that is not an array and so has no element to
//     forward, such as a bare 403 (R-O: "A write element rejected for which no copy returned an array
//     element that rejects it ... gets the router's NODE_REPLY_UNFRAMED element"). A copy's array
//     element that rejects it never gets here: fillPartObjects forwards it (rejectingWriteElement);
//   - not_sent: the code and sentence of a write that was not sent (notSentWriteReply),
//     NO_PROVIDER_ANSWER when it was sent to a provider, with write_outcome not_sent;
//   - any other: the full reply of a write whose outcome is unknown: the router cannot say it was not
//     sent.
//
// A read's code and sentence are those of any read no provider served (notServedReadReply,
// chainlib.NotServedRouterReplyCode's reading): PROVIDER_UNAVAILABLE for a provider the request named
// that cannot be asked or already failed it, NO_PROVIDERS when its part reached no provider and none
// could serve it, else NO_PROVIDER_ANSWER. A read's object is compact, as a read's is in the router's
// reply to a batch that holds a write (writeOutcomeReply): its code, a short sentence, and
// router_error alone in data, and the guid too on a WebSocket frame, which has no Router-Guid header.
func (rpcss *RPCSmartRouterServer) partFallbackObject(ctx context.Context, element chainlib.BatchElement, outcome partOutcome, write bool, verdict, txHash string) []byte {
	err := outcome.err
	guid := requestGUID(ctx)
	var replyElement chainlib.RouterReplyElement
	if write {
		fields := map[string]string{"guid": guid, "tx_hash": txHash}
		switch verdict {
		case writeOutcomeRejected:
			fields["write_outcome"] = writeOutcomeRejected
			fields["node_status"] = strconv.Itoa(nodeReplyStatus(outcome.result))
			replyElement = chainlib.RouterReplyElement{Code: chainlib.RouterReplyNodeReplyUnframed, Message: nodeReplyUnframedMessage, Fields: fields}
		case writeOutcomeNotSent:
			dispatched := 0
			if answeredBy(outcome) {
				dispatched = 1
			}
			code, message := notSentWriteReply(err, dispatched)
			fields["write_outcome"] = writeOutcomeNotSent
			replyElement = chainlib.RouterReplyElement{Code: code, Message: message, Fields: fields}
		default:
			fields["write_outcome"] = writeOutcomeUnknown
			replyElement = chainlib.RouterReplyElement{Code: chainlib.RouterReplyOutcomeUnknown, Message: unknownWriteMessage(txHash), Fields: fields}
		}
	} else {
		code, message := notServedReadReply(err, !answeredBy(outcome))
		replyElement = chainlib.RouterReplyElement{Code: code, Message: message}
		if _, onWebSocket := utils.GetConnectionIdentifier(ctx); onWebSocket {
			replyElement.Fields = map[string]string{"guid": guid}
		}
	}
	element.Write = write
	array := chainlib.ConvertToJsonRpcRouterBatchReply([]chainlib.BatchElement{element}, replyElement, replyElement)
	var objects []json.RawMessage
	if json.Unmarshal(array, &objects) != nil || len(objects) != 1 {
		return nil
	}
	return objects[0]
}

// nodeReplyUnframedMessage is the sentence of the router's NODE_REPLY_UNFRAMED element: a node rejected
// the write with a reply that has no element for it, whose status data.node_status carries.
const nodeReplyUnframedMessage = "A node rejected this transaction with a reply that has no element for it."

// forwardedNullIDRefusal reports whether the reply the part ended with is a copy's answer to a part of
// one write that Part I §1 reads as that copy refusing it: "a batch element answered id: null with
// -32600 or -32700 ... is C2", in a one-element array (oneElementWriteAnswer, answeredByNullIDRefusal).
func (outcome partOutcome) forwardedNullIDRefusal() bool {
	answers := outcome.hold.answersFor(partReplyBody(outcome))
	return len(answers) == 1 && answers[0] == answeredByNullIDRefusal
}

// nodeReplyStatus is the HTTP status of the node reply result carries: the upstream's, when the
// result is carried as an upstream's answer is (ClientFacing), else the result's own.
func nodeReplyStatus(result *common.RelayResult) int {
	if result == nil {
		return 0
	}
	if result.ClientFacing != nil && result.ClientFacing.UpstreamStatus != 0 {
		return result.ClientFacing.UpstreamStatus
	}
	return result.StatusCode
}

// answeredBy reports whether an upstream is named on a part's result: the part reached a provider.
func answeredBy(outcome partOutcome) bool {
	return outcome.result != nil && outcome.result.ProviderInfo.ProviderAddress != ""
}

// mergePartAnalytics is the batch's request analytics from its parts': the write's, under the batch's
// method, a success when both parts were, the longer of the two latencies, and the compute units and
// hedges of both.
func mergePartAnalytics(into *metrics.RelayMetrics, protocolMessage chainlib.ProtocolMessage, reads, writes *metrics.RelayMetrics, success bool) {
	if into == nil || reads == nil || writes == nil {
		return
	}
	merged := *writes
	merged.ApiMethod = protocolMessage.GetApi().GetName()
	merged.Success = success
	merged.Latency = max(reads.Latency, writes.Latency)
	merged.ComputeUnits = reads.ComputeUnits + writes.ComputeUnits
	merged.HedgeCount = reads.HedgeCount + writes.HedgeCount
	merged.CacheHit = reads.CacheHit && writes.CacheHit
	merged.IsBatch = true
	*into = merged
}
