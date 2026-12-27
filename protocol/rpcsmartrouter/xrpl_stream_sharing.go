package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"math/bits"

	gojson "github.com/goccy/go-json"
)

// An XRP Ledger node's pushes name no subscription, so the router gives an XRPL subscription an
// upstream connection of its own (rippledConvention). A subscription that follows only streams is
// the exception: every stream frame says which stream it is in its "type", so subscriptions that
// follow streams can share one connection, and each client is handed the frames of the streams it
// asked for.
//
// The router keeps such a subscription on a stream subscription: one upstream subscription, on one
// connection, to a fixed set of streams, which several client subscriptions share
// (xrplStreamVersion). A client subscription goes to a live stream subscription that follows all of
// its streams. When none does, a new one opens for the client's streams together with those of the
// largest stream subscription open now, so every stream subscription open at one time follows a
// superset of the ones opened before it, and there are never more of them for one api_version than
// there are streams to follow. A stream subscription's set does not change once it is open: a
// restore re-subscribes exactly it, and the node is told to drop exactly it when its last client
// goes.

// xrplStreams is a set of the streams an XRP Ledger node publishes (rippledStreams), one bit each.
type xrplStreams uint16

const (
	xrplStreamBookChanges xrplStreams = 1 << iota
	xrplStreamConsensus
	xrplStreamLedger
	xrplStreamManifests
	xrplStreamServer
	xrplStreamTransactions
	xrplStreamTransactionsProposed
	xrplStreamValidations
)

// xrplStreamNames are the stream names in the order a stream subscription names them to the node.
// rt_transactions, transactions_proposed's old name, is read as transactions_proposed
// (xrplStreamByName) and never sent.
var xrplStreamNames = []struct {
	stream xrplStreams
	name   string
}{
	{xrplStreamBookChanges, "book_changes"},
	{xrplStreamConsensus, "consensus"},
	{xrplStreamLedger, "ledger"},
	{xrplStreamManifests, "manifests"},
	{xrplStreamServer, "server"},
	{xrplStreamTransactions, "transactions"},
	{xrplStreamTransactionsProposed, "transactions_proposed"},
	{xrplStreamValidations, "validations"},
}

// xrplStreamByName is each stream name rippledStreams accepts, as its bit.
var xrplStreamByName = map[string]xrplStreams{
	"book_changes":          xrplStreamBookChanges,
	"consensus":             xrplStreamConsensus,
	"ledger":                xrplStreamLedger,
	"manifests":             xrplStreamManifests,
	"rt_transactions":       xrplStreamTransactionsProposed,
	"server":                xrplStreamServer,
	"transactions":          xrplStreamTransactions,
	"transactions_proposed": xrplStreamTransactionsProposed,
	"validations":           xrplStreamValidations,
}

// xrplStreamByFrameType is the stream each kind of stream frame belongs to, by the frame's "type"
// as rippled (NetworkOPs, BookChanges) and Clio write it. A "transaction" frame is in either
// transaction stream, which xrplFrameCopies tells apart.
var xrplStreamByFrameType = map[string]xrplStreams{
	"bookChanges":        xrplStreamBookChanges,
	"consensusPhase":     xrplStreamConsensus,
	"ledgerClosed":       xrplStreamLedger,
	"manifestReceived":   xrplStreamManifests,
	"serverStatus":       xrplStreamServer,
	"validationReceived": xrplStreamValidations,
}

// xrplLedgerResultFields and xrplServerResultFields are the fields rippled's subscribe adds to its
// answer for the ledger stream and for the server stream (NetworkOPs subLedger and subServer); no
// other stream adds any. A client is handed the answer to its stream subscription's subscribe
// without the fields of a stream it did not ask for (filterXRPLStreamResult).
var (
	xrplLedgerResultFields = []string{
		"bytecode_size_limit", "fee_base", "fee_ref", "gas_limit", "gas_price", "ledger_hash", "ledger_index",
		"ledger_time", "network_id", "reserve_base", "reserve_inc", "validated_ledgers",
	}
	xrplServerResultFields = []string{
		"hostid", "load_base", "load_factor", "pubkey_node", "random", "server_status", "stand_alone",
	}
)

// canonical is streams as a stream subscription follows them. It never follows both transaction
// streams: the proposed stream carries every validated transaction as well, the same frame the
// transactions stream sends (rippled's pubValidatedTransaction sends one frame to both, and Clio's
// TransactionFeed does the same), so a subscription that needs both follows the proposed one alone,
// and a client that asked for transactions is handed its validated frames (xrplFrameCopies). On one
// connection that follows both, each validated transaction would come twice, with nothing to say
// which copy was which.
func (s xrplStreams) canonical() xrplStreams {
	if s&xrplStreamTransactionsProposed != 0 {
		return s &^ xrplStreamTransactions
	}
	return s
}

// covers reports whether a stream subscription following s sends every frame of the streams in
// asked: a client asking for transactions is served by one that follows the proposed stream.
func (s xrplStreams) covers(asked xrplStreams) bool {
	if asked&xrplStreamTransactions != 0 && s&(xrplStreamTransactions|xrplStreamTransactionsProposed) == 0 {
		return false
	}
	rest := asked &^ xrplStreamTransactions
	return s&rest == rest
}

// size is how many streams s holds.
func (s xrplStreams) size() int {
	return bits.OnesCount16(uint16(s))
}

// reach is how many streams a stream subscription following s serves (covers), the proposed
// transaction stream counting for the transactions stream as well. Of two stream subscriptions, one
// that covers the other reaches further, so the largest one open is the one with the most reach.
func (s xrplStreams) reach() int {
	if s&xrplStreamTransactionsProposed != 0 {
		s |= xrplStreamTransactions
	}
	return s.size()
}

// names is s as a stream subscription names it to the node.
func (s xrplStreams) names() []interface{} {
	names := make([]interface{}, 0, s.size())
	for _, entry := range xrplStreamNames {
		if s&entry.stream != 0 {
			names = append(names, entry.name)
		}
	}
	return names
}

// xrplStreamsOnly reads the fields of an XRP Ledger subscribe (rippledSubscribeFields) that the
// router has accepted (rippledSubscribeRefusal): the streams it follows, when it follows streams
// and nothing else, as a set, and ok. ok is false for a subscribe that follows an account, a book or
// an account's history, even alongside streams: a frame of one of those does not say which
// subscription it is for.
func xrplStreamsOnly(fields map[string]interface{}) (streams xrplStreams, ok bool) {
	for _, name := range rippledSubscriptionFields {
		if name == "streams" {
			continue
		}
		if list, _ := fields[name].([]interface{}); len(list) > 0 {
			return 0, false
		}
	}
	if _, present := fields[rippledAccountHistoryField]; present {
		return 0, false
	}
	list, _ := fields["streams"].([]interface{})
	for _, entry := range list {
		name, _ := entry.(string)
		stream, known := xrplStreamByName[name]
		if !known {
			return 0, false
		}
		streams |= stream
	}
	return streams, streams != 0
}

// xrplStreamSubscribe is one client subscription on a stream subscription: the params the client
// subscribed with, as rippledSubscriptionParams normalized them, which it unsubscribes by, and the
// streams they name.
type xrplStreamSubscribe struct {
	params  []byte
	streams xrplStreams
}

type xrplStreamSubscribeCtxKey struct{}

// withXRPLStreamSubscribe hands sub to whichever path attaches the client (attachClientLocked's
// callers), as withSubscriptionClient hands the client's record.
func withXRPLStreamSubscribe(ctx context.Context, sub *xrplStreamSubscribe) context.Context {
	return context.WithValue(ctx, xrplStreamSubscribeCtxKey{}, sub)
}

// xrplStreamSubscribeFrom returns the client subscription withXRPLStreamSubscribe attached, nil
// when there is none.
func xrplStreamSubscribeFrom(ctx context.Context) *xrplStreamSubscribe {
	sub, _ := ctx.Value(xrplStreamSubscribeCtxKey{}).(*xrplStreamSubscribe)
	return sub
}

// xrplStreamVersion is a stream subscription: the streams it follows, the api_version it was opened
// with (marshaled, "" when it named none), and its subscribe's params. The router keeps one on each
// live subscription that is one (directActiveSubscription.streams), and in streamVersions while a
// subscribe that chose it has not attached or failed yet, so a subscribe arriving meanwhile sees it.
type xrplStreamVersion struct {
	streams    xrplStreams
	apiVersion string
	params     []byte
	choosing   int
}

// xrplStreamVersionOf reads a subscription's params into the stream subscription they open, or nil
// when they follow anything but streams.
func xrplStreamVersionOf(params []byte) *xrplStreamVersion {
	fields, err := rippledFields(params)
	if err != nil {
		return nil
	}
	streams, ok := xrplStreamsOnly(fields)
	if !ok {
		return nil
	}
	return &xrplStreamVersion{streams: streams.canonical(), apiVersion: xrplAPIVersionOf(fields), params: params}
}

// streamVersionOf is xrplStreamVersionOf on an XRP Ledger chain, and nil on every other chain.
func (dwsm *DirectWSSubscriptionManager) streamVersionOf(params []byte) *xrplStreamVersion {
	if !dwsm.rippledConvention() {
		return nil
	}
	return xrplStreamVersionOf(params)
}

// xrplAPIVersionOf is the api_version a subscribe names, marshaled, or "" when it names none. A
// stream subscription is shared only by subscribes with the same api_version, which sets the shape
// of what the node sends on the connection. No api_version is kept apart from an explicit 1: the
// default is the node's to set.
func xrplAPIVersionOf(fields map[string]interface{}) string {
	version, present := fields["api_version"]
	if !present {
		return ""
	}
	encoded, err := gojson.Marshal(version)
	if err != nil {
		return ""
	}
	return string(encoded)
}

// xrplStreamParams is the params of a stream subscription to streams, with the api_version the
// client's subscribe named, marshaled as rippledSubscriptionParams marshals params.
func xrplStreamParams(streams xrplStreams, fields map[string]interface{}) ([]byte, error) {
	opened := map[string]interface{}{"streams": streams.canonical().names()}
	if version, present := fields["api_version"]; present {
		opened["api_version"] = version
	}
	return gojson.Marshal([]interface{}{opened})
}

// chooseStreamVersion picks the stream subscription a client subscription to streams goes to, and
// returns its key and params: the largest live or opening one with the same api_version that
// follows all of them, or else a new one that follows them and every stream of the largest one open
// now. release ends the choice, once the subscribe has attached its client or failed.
func (dwsm *DirectWSSubscriptionManager) chooseStreamVersion(subscribeMethod string, streams xrplStreams, fields map[string]interface{}) (hashedParams string, params []byte, release func(), err error) {
	apiVersion := xrplAPIVersionOf(fields)
	dwsm.lock.Lock()
	defer dwsm.lock.Unlock()

	var covering, largest *xrplStreamVersion
	consider := func(version *xrplStreamVersion) {
		if version == nil || version.apiVersion != apiVersion {
			return
		}
		if largest == nil || version.streams.reach() > largest.streams.reach() {
			largest = version
		}
		if version.streams.covers(streams) && (covering == nil || version.streams.reach() > covering.streams.reach()) {
			covering = version
		}
	}
	for _, live := range dwsm.liveSubscriptions {
		for _, activeSub := range live {
			consider(activeSub.streams)
		}
	}
	for _, version := range dwsm.streamVersions {
		consider(version)
	}

	chosen := covering
	if chosen == nil {
		opened := streams
		if largest != nil {
			opened |= largest.streams
		}
		params, err := xrplStreamParams(opened, fields)
		if err != nil {
			return "", nil, nil, err
		}
		chosen = &xrplStreamVersion{streams: opened.canonical(), apiVersion: apiVersion, params: params}
	}
	hashedParams = subscriptionKey(subscribeMethod, chosen.params)
	if dwsm.streamVersions == nil {
		dwsm.streamVersions = make(map[string]*xrplStreamVersion)
	}
	held := dwsm.streamVersions[hashedParams]
	if held == nil {
		held = &xrplStreamVersion{streams: chosen.streams, apiVersion: chosen.apiVersion, params: chosen.params}
		dwsm.streamVersions[hashedParams] = held
	}
	held.choosing++
	return hashedParams, held.params, func() {
		dwsm.lock.Lock()
		defer dwsm.lock.Unlock()
		held.choosing--
		if held.choosing <= 0 && dwsm.streamVersions[hashedParams] == held {
			delete(dwsm.streamVersions, hashedParams)
		}
	}, nil
}

// xrplFrameCopies is how many times a frame a stream subscription following version received goes
// to a client holding subs on it: one copy for each client subscription whose streams include the
// frame's, as each would get on a connection of its own. A client subscription that asked for both
// transaction streams gets a validated transaction twice, as rippled sends it to a connection that
// follows both, and one that asked for transactions alone, on a stream subscription that follows
// the proposed stream, gets only the validated ones. A frame whose type names no stream, which no
// subscribe the router sends should bring, goes to the client once.
func xrplFrameCopies(frame []byte, version xrplStreams, subs []xrplStreamSubscribe) int {
	return readXRPLFrame(frame).copies(version, subs)
}

// xrplFrame is what xrplFrameCopies reads of a stream frame: its type, and whether a transaction is
// validated. routeMessageToClients reads it once for a frame, not once for each client.
type xrplFrame struct {
	Type      string `json:"type"`
	Validated bool   `json:"validated"`
}

// readXRPLFrame reads frame. A frame that does not read reads as one whose type names no stream.
func readXRPLFrame(frame []byte) xrplFrame {
	var read xrplFrame
	if err := gojson.Unmarshal(frame, &read); err != nil {
		return xrplFrame{}
	}
	return read
}

// copies is xrplFrameCopies for the frame read.
func (read xrplFrame) copies(version xrplStreams, subs []xrplStreamSubscribe) int {
	copies := 0
	if read.Type == "transaction" {
		for _, sub := range subs {
			if version&xrplStreamTransactionsProposed != 0 {
				if sub.streams&xrplStreamTransactionsProposed != 0 {
					copies++
				}
				if sub.streams&xrplStreamTransactions != 0 && read.Validated {
					copies++
				}
			} else if sub.streams&xrplStreamTransactions != 0 {
				copies++
			}
		}
		return copies
	}
	stream, known := xrplStreamByFrameType[read.Type]
	if !known {
		return 1
	}
	for _, sub := range subs {
		if sub.streams&stream != 0 {
			copies++
		}
	}
	return copies
}

// filterXRPLStreamResult is a stream subscription's subscribe answer as a client that asked for
// streams gets it: without the fields of the ledger stream or the server stream when the client did
// not ask for that stream (xrplLedgerResultFields, xrplServerResultFields). Every other field is
// kept, and an answer that is not an object, or holds none of those fields, is returned as it is.
func filterXRPLStreamResult(result json.RawMessage, streams xrplStreams) json.RawMessage {
	var drop []string
	if streams&xrplStreamLedger == 0 {
		drop = append(drop, xrplLedgerResultFields...)
	}
	if streams&xrplStreamServer == 0 {
		drop = append(drop, xrplServerResultFields...)
	}
	if len(drop) == 0 || len(result) == 0 {
		return result
	}
	var fields map[string]json.RawMessage
	if err := json.Unmarshal(result, &fields); err != nil || fields == nil {
		return result
	}
	dropped := false
	for _, name := range drop {
		if _, present := fields[name]; present {
			delete(fields, name)
			dropped = true
		}
	}
	if !dropped {
		return result
	}
	filtered, err := json.Marshal(fields)
	if err != nil {
		return result
	}
	return filtered
}

// streamSubscribesLocked returns the client subscriptions clientKey holds on activeSub, a stream
// subscription. Caller holds dwsm.lock.
func (s *directActiveSubscription) streamSubscribesLocked(clientKey string) []xrplStreamSubscribe {
	return s.clientStreamSubscribes[clientKey]
}

// addStreamSubscribeLocked records sub, one of clientKey's client subscriptions, on activeSub, a
// stream subscription, unless clientKey holds one with the same params already: a subscribe sent
// again is the one the client holds. Caller holds dwsm.lock.
func (s *directActiveSubscription) addStreamSubscribeLocked(clientKey string, sub *xrplStreamSubscribe) {
	if s.streams == nil || sub == nil {
		return
	}
	for _, held := range s.clientStreamSubscribes[clientKey] {
		if string(held.params) == string(sub.params) {
			return
		}
	}
	if s.clientStreamSubscribes == nil {
		s.clientStreamSubscribes = make(map[string][]xrplStreamSubscribe)
	}
	s.clientStreamSubscribes[clientKey] = append(s.clientStreamSubscribes[clientKey], *sub)
}

// placesOfLocked is how many places of holder's under the per-client cap on XRP Ledger
// subscriptions (reserveSubscriptionPlace) this subscription takes: none when no client of holder's
// is attached to it, one on any subscription but a stream subscription, and on a stream
// subscription one for each distinct subscribe holder's clients hold there, as each took a
// connection, and a place, of its own before subscriptions to streams were shared. A subscribe its
// clients sent with the same params is one. Caller holds dwsm.lock.
func (s *directActiveSubscription) placesOfLocked(holder string) int {
	if s.holders[holder] <= 0 {
		return 0
	}
	if s.streams == nil {
		return 1
	}
	held := make(map[string]struct{})
	for clientKey, subs := range s.clientStreamSubscribes {
		if s.clientHolders[clientKey] != holder {
			continue
		}
		for _, sub := range subs {
			held[string(sub.params)] = struct{}{}
		}
	}
	return max(1, len(held))
}

// holdsStreamSubscribeLocked reports whether a client of holder's holds a subscribe with params on
// this stream subscription. Caller holds dwsm.lock.
func (s *directActiveSubscription) holdsStreamSubscribeLocked(holder string, params []byte) bool {
	for clientKey, subs := range s.clientStreamSubscribes {
		if s.clientHolders[clientKey] != holder {
			continue
		}
		for _, sub := range subs {
			if string(sub.params) == string(params) {
				return true
			}
		}
	}
	return false
}

// removeStreamSubscribeLocked drops the client subscription with params from what clientKey holds
// on activeSub, a stream subscription, and returns how many it still holds there. Caller holds
// dwsm.lock.
func (s *directActiveSubscription) removeStreamSubscribeLocked(clientKey string, params []byte) int {
	held := s.clientStreamSubscribes[clientKey]
	for i, sub := range held {
		if string(sub.params) == string(params) {
			held = append(held[:i:i], held[i+1:]...)
			break
		}
	}
	if len(held) == 0 {
		delete(s.clientStreamSubscribes, clientKey)
		return 0
	}
	s.clientStreamSubscribes[clientKey] = held
	return len(held)
}

// streamSubscribeNamed returns the params of the client subscription clientKey holds on activeSub,
// a stream subscription, that an unsubscribe with params and identity names: the one subscribed
// with exactly those params, or else one that follows the same streams. nil when none does. Caller
// holds dwsm.lock.
func (s *directActiveSubscription) streamSubscribeNamed(clientKey string, params, identity []byte) []byte {
	var byIdentity []byte
	for _, sub := range s.clientStreamSubscribes[clientKey] {
		if string(sub.params) == string(params) {
			return sub.params
		}
		if byIdentity == nil && identity != nil && rippledParamsIdentity(sub.params) == string(identity) {
			byIdentity = sub.params
		}
	}
	return byIdentity
}

// resultFor is the node's answer to the subscribe that opened s as the client subscription sub
// gets it: on a stream subscription, without the fields of the streams sub did not ask for
// (filterXRPLStreamResult); on any other subscription, or for a client without one, as the node
// sent it.
func (s *directActiveSubscription) resultFor(sub *xrplStreamSubscribe) json.RawMessage {
	if s.streams == nil || sub == nil {
		return s.originalResult
	}
	return filterXRPLStreamResult(s.originalResult, sub.streams)
}
