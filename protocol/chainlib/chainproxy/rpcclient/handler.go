// Copyright 2019 The go-ethereum Authors
// This file is part of the go-ethereum library.
//
// The go-ethereum library is free software: you can redistribute it and/or modify
// it under the terms of the GNU Lesser General Public License as published by
// the Free Software Foundation, either version 3 of the License, or
// (at your option) any later version.
//
// The go-ethereum library is distributed in the hope that it will be useful,
// but WITHOUT ANY WARRANTY; without even the implied warranty of
// MERCHANTABILITY or FITNESS FOR A PARTICULAR PURPOSE. See the
// GNU Lesser General Public License for more details.
//
// You should have received a copy of the GNU Lesser General Public License
// along with the go-ethereum library. If not, see <http://www.gnu.org/licenses/>.

package rpcclient

import (
	"bytes"
	"context"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goccy/go-json"

	"github.com/ethereum/go-ethereum/log"
	"github.com/magma-Devs/smart-router/utils"
)

// handler handles JSON-RPC messages. There is one handler per connection. Note that
// handler is not safe for concurrent use. Message handling never blocks indefinitely
// because RPCs are processed on background goroutines launched by handler.
//
// The entry points for incoming messages are:
//
//	h.handleMsg(message)
//	h.handleBatch(message)
//
// Outgoing calls use the requestOp struct. Register the request before sending it
// on the connection:
//
//	op := newRequestOp(ids)
//	h.addRequestOp(op)
//
// Now send the request, then wait for the reply to be delivered through handleMsg:
//
//	if err := op.wait(...); err != nil {
//	    h.giveUpRequestOp(op) // the caller gave up: a subscribe is recorded for its late reply
//	}
type handler struct {
	reg            *serviceRegistry
	unsubscribeCb  *callback
	idgen          func() ID                      // subscription ID generator
	respWait       map[string]*requestOp          // active client requests
	clientSubs     map[string]*ClientSubscription // active client subscriptions
	callWG         sync.WaitGroup                 // pending call goroutines
	rootCtx        context.Context                // canceled by close()
	cancelRoot     func()                         // cancel function for rootCtx
	conn           jsonWriter                     // where responses will be sent
	log            log.Logger
	allowSubscribe bool

	// subsByRequestID finds a live client subscription by the id of the request that
	// opened it: a node can end a subscription with an error frame under that id long
	// after the request was answered (see handleResponse). Like clientSubs, only the
	// dispatch goroutine reads or writes it.
	subsByRequestID map[string]*ClientSubscription

	// gaveUp holds the subscribe requests whose callers gave up before their reply came, by
	// request id, so a reply that arrives later still ends its subscription on the node
	// (endLateSubscription). Only the dispatch goroutine reads or writes it.
	gaveUp map[string]gaveUpSubscribe
	// asked holds the subscription ids (or Tendermint queries) the node has been told to end,
	// or whose owner ended them, so a push or late reply naming one is not sent again
	// (endOnce). askedOrder is the order they came in, for the eviction at orphanAskedLimit.
	// unsubscribeFor holds, by subscribe method, the unsubscribe method its caller named
	// (SubscribeWithUnsubscribe), read by orphanUnsubscribeMethod. Only the dispatch goroutine
	// reads or writes them.
	asked          map[string]struct{}
	askedOrder     []string
	unsubscribeFor map[string]string
	// orphanWindow is when the current second of push unsubscribes began, and orphanSent how
	// many were sent in it (orphanPushBudget). Only the dispatch goroutine reads or writes them.
	orphanWindow time.Time
	orphanSent   int
	// endOnNode sends the node an unsubscribe off the dispatch goroutine, and reports whether
	// it did; nil on a server.
	endOnNode func(method string, params interface{}) bool
	now       func() time.Time

	subLock    utils.Mutex
	serverSubs map[ID]*Subscription
}

type callProc struct {
	ctx       context.Context
	notifiers []*Notifier
}

func newHandler(connCtx context.Context, conn jsonWriter, idgen func() ID, reg *serviceRegistry) *handler {
	rootCtx, cancelRoot := context.WithCancel(connCtx)
	h := &handler{
		reg:            reg,
		idgen:          idgen,
		conn:           conn,
		respWait:       make(map[string]*requestOp),
		clientSubs:     make(map[string]*ClientSubscription),
		rootCtx:        rootCtx,
		cancelRoot:     cancelRoot,
		allowSubscribe: true,
		serverSubs:     make(map[ID]*Subscription),
		log:            log.Root(),

		subsByRequestID: make(map[string]*ClientSubscription),
		gaveUp:          make(map[string]gaveUpSubscribe),
		asked:           make(map[string]struct{}),
		unsubscribeFor:  make(map[string]string),
		now:             time.Now,
	}
	if conn.remoteAddr() != "" {
		h.log = h.log.New("conn", conn.remoteAddr())
	}
	h.unsubscribeCb = newCallback(reflect.Value{}, reflect.ValueOf(h.unsubscribe))
	return h
}

// handleBatch executes all messages in a batch and returns the responses.
func (h *handler) handleBatch(msgs []*JsonrpcMessage) {
	// Emit error response for empty batches:
	if len(msgs) == 0 {
		h.startCallProc(func(cp *callProc) {
			h.conn.writeJSON(cp.ctx, errorMessage(&invalidRequestError{"empty batch"}))
		})
		return
	}

	// Handle non-call messages first:
	calls := make([]*JsonrpcMessage, 0, len(msgs))
	for _, msg := range msgs {
		if handled := h.handleImmediate(msg); !handled {
			calls = append(calls, msg)
		}
	}
	if len(calls) == 0 {
		return
	}
	// Process calls on a goroutine because they may block indefinitely:
	h.startCallProc(func(cp *callProc) {
		answers := make([]*JsonrpcMessage, 0, len(msgs))
		for _, msg := range calls {
			if answer := h.handleCallMsg(cp, msg); answer != nil {
				answers = append(answers, answer)
			}
		}
		h.addSubscriptions(cp.notifiers)
		if len(answers) > 0 {
			h.conn.writeJSON(cp.ctx, answers)
		}
		for _, n := range cp.notifiers {
			n.activate()
		}
	})
}

// handleMsg handles a single message.
func (h *handler) handleMsg(msg *JsonrpcMessage) {
	if ok := h.handleImmediate(msg); ok {
		return
	}
	h.startCallProc(func(cp *callProc) {
		answer := h.handleCallMsg(cp, msg)
		h.addSubscriptions(cp.notifiers)
		if answer != nil {
			h.conn.writeJSON(cp.ctx, answer)
		}
		for _, n := range cp.notifiers {
			n.activate()
		}
	})
}

// close cancels all requests except for inflightReq and waits for
// call goroutines to shut down.
func (h *handler) close(err error, inflightReq *requestOp) {
	h.cancelAllRequests(err, inflightReq)
	h.callWG.Wait()
	h.cancelRoot()
	h.cancelServerSubscriptions(err)
}

// addRequestOp registers a request operation.
// An id registered again is no longer one a caller gave up on: a reply under it is not
// read as a late one.
// A subscribe whose caller named its unsubscribe method records that method for its subscribe
// method, for pushes no subscription owns (orphanUnsubscribeMethod).
func (h *handler) addRequestOp(op *requestOp) {
	op.conn = h.conn
	for _, id := range op.ids {
		h.respWait[string(id)] = op
		delete(h.gaveUp, string(id))
	}
	if op.sub != nil && op.nodeUnsub.named {
		u := op.nodeUnsub
		if _, known := h.unsubscribeFor[u.subscribeMethod]; known || len(h.unsubscribeFor) < unsubscribeForLimit {
			h.unsubscribeFor[u.subscribeMethod] = u.method
		}
	}
}

// removeRequestOps stops waiting for the given request IDs.
func (h *handler) removeRequestOp(op *requestOp) {
	for _, id := range op.ids {
		delete(h.respWait, string(id))
	}
}

// gaveUpSubscribe is a subscribe request whose caller gave up before its reply came: how the
// node is told to end its subscription, and until when a reply under its id is read as its own.
type gaveUpSubscribe struct {
	unsub   nodeUnsubscribe
	expires time.Time
}

const (
	// gaveUpSubscribeTTL is how long after its caller gave up a subscribe's reply still ends
	// the subscription on the node.
	gaveUpSubscribeTTL = time.Minute
	// gaveUpSubscribeLimit bounds the records one connection holds.
	gaveUpSubscribeLimit = 256
)

// giveUpRequestOp is removeRequestOp for a request whose caller gave up (dispatch's
// reqTimeout). A subscribe still waiting for its reply is recorded, if the node can be told to
// end its subscription: wait never sees that reply, and without the record it is dropped as
// unsolicited while its subscription stays on the node.
func (h *handler) giveUpRequestOp(op *requestOp) {
	for _, id := range op.ids {
		key := string(id)
		waiting := h.respWait[key] == op
		delete(h.respWait, key)
		if waiting && op.sub != nil && op.nodeUnsub.method != "" {
			h.recordGaveUp(key, op.nodeUnsub)
		}
	}
}

// recordGaveUp records key, first dropping the expired records and, at the limit, the one
// that expires first.
func (h *handler) recordGaveUp(key string, unsub nodeUnsubscribe) {
	now := h.now()
	if len(h.gaveUp) >= gaveUpSubscribeLimit {
		for k, rec := range h.gaveUp {
			if !now.Before(rec.expires) {
				delete(h.gaveUp, k)
			}
		}
	}
	if len(h.gaveUp) >= gaveUpSubscribeLimit {
		oldest := ""
		for k, rec := range h.gaveUp {
			if oldest == "" || rec.expires.Before(h.gaveUp[oldest].expires) {
				oldest = k
			}
		}
		delete(h.gaveUp, oldest)
	}
	h.gaveUp[key] = gaveUpSubscribe{unsub: unsub, expires: now.Add(gaveUpSubscribeTTL)}
}

// endLateSubscription reads msg, a reply no request waits for, as the late reply to a
// subscribe whose caller gave up, and reports whether it was one. Its record is used once. A
// reply that opened a subscription is ended on the node, off dispatch, through endOnce.
func (h *handler) endLateSubscription(msg *JsonrpcMessage) bool {
	key := string(msg.ID)
	rec, ok := h.gaveUp[key]
	if !ok {
		return false
	}
	delete(h.gaveUp, key)
	if !h.now().Before(rec.expires) {
		return false
	}
	params, known := rec.unsub.params(msg)
	if !known {
		utils.FormatTrace("rpcclient: the late reply to a subscribe whose caller gave up opened no subscription",
			utils.LogAttr("req-id", idForLog{msg.ID}.String()),
		)
		return true
	}
	h.endOnce(rec.unsub.subscriptionKey(msg), rec.unsub.method, params, false)
	return true
}

const (
	// orphanAskedLimit bounds the keys one connection remembers in asked. Past it the oldest
	// goes, and a push naming it can have the node told again.
	orphanAskedLimit = 1024
	// unsubscribeForLimit bounds the subscribe methods one connection records an unsubscribe
	// method for. A method past it falls back to the derived name.
	unsubscribeForLimit = 64
	// orphanPushUnsubscribesPerSecond bounds the unsubscribes pushes have one connection send
	// in a second. A push past it sends and records nothing, so a later push for its id asks
	// again.
	orphanPushUnsubscribesPerSecond = 8
	// orphanIDMaxLen is the longest subscription id a push has the node told to end. A push
	// naming a longer one sends and records nothing.
	orphanIDMaxLen = 256
)

// endOnce tells the node, with method and params, to end the subscription key names, and adds
// key to asked. It sends nothing while another subscription on this connection holds key, live
// or with its subscribe in flight (heldElsewhere): that one is not nobody's, and a Tendermint
// unsubscribe ends every subscription to its query. For a push (fromPush), it also sends nothing
// when:
//   - key is in asked: the node was told already, or the subscription's owner ended it;
//   - the connection sent orphanPushUnsubscribesPerSecond for pushes in this second;
//   - a subscribe on this connection still waits for its reply: a node can push on a fresh
//     subscription before it answers the subscribe, and that reply may name key.
//
// The last two record nothing, so the next push for key asks again.
//
// A recorded late reply is a subscription just opened, so asked does not stop it: a Tendermint
// key is the query, which the next subscribe to that query reuses.
func (h *handler) endOnce(key, method string, params interface{}, fromPush bool) {
	if h.endOnNode == nil || h.clientSubs[key] != nil {
		return
	}
	if fromPush {
		if _, done := h.asked[key]; done {
			return
		}
		if !h.orphanPushBudget() || h.subscribeInFlight() {
			return
		}
	}
	if h.heldElsewhere(key) {
		return
	}
	if !h.endOnNode(method, params) {
		return
	}
	if fromPush {
		h.orphanSent++
	}
	h.markAsked(key)
	utils.FormatTrace("rpcclient: the node is told to end a subscription nobody on the connection holds",
		utils.LogAttr("method", method),
		utils.LogAttr("subscription", key),
	)
}

// orphanPushBudget reports whether a push may have the node told to end a subscription now:
// fewer than orphanPushUnsubscribesPerSecond were sent for pushes in the current second.
func (h *handler) orphanPushBudget() bool {
	now := h.now()
	if now.Sub(h.orphanWindow) >= time.Second {
		h.orphanWindow, h.orphanSent = now, 0
	}
	return h.orphanSent < orphanPushUnsubscribesPerSecond
}

// heldElsewhere reports whether a subscription on this connection holds key: one live under it,
// or a Tendermint subscribe to the query key still waiting for its reply.
func (h *handler) heldElsewhere(key string) bool {
	if h.clientSubs[key] != nil {
		return true
	}
	for _, sub := range h.subsByRequestID {
		if sub.subid == key {
			return true
		}
	}
	for _, op := range h.respWait {
		if op.sub != nil && op.subId != "" && op.subId == key {
			return true
		}
	}
	return false
}

// subscribeInFlight reports whether a subscribe on this connection waits for its reply.
func (h *handler) subscribeInFlight() bool {
	for _, op := range h.respWait {
		if op.sub != nil {
			return true
		}
	}
	return false
}

// markAsked adds key to asked, dropping the oldest key past orphanAskedLimit.
func (h *handler) markAsked(key string) {
	if _, done := h.asked[key]; done {
		return
	}
	h.asked[key] = struct{}{}
	h.askedOrder = append(h.askedOrder, key)
	if len(h.askedOrder) > orphanAskedLimit {
		delete(h.asked, h.askedOrder[0])
		h.askedOrder = h.askedOrder[1:]
	}
}

// endOrphanPush tells the node to end the subscription a push names when no subscription on
// this connection owns it: its subscribe's reply came after its caller gave up, however late.
// The unsubscribe is orphanUnsubscribeMethod's for the push's method, sent with the id as the
// node sent it (a number stays a number).
func (h *handler) endOrphanPush(msg *JsonrpcMessage) {
	method := h.orphanUnsubscribeMethod(msg.Method)
	if method == "" {
		return
	}
	var envelope struct {
		Subscription json.RawMessage `json:"subscription"`
	}
	if json.Unmarshal(msg.Params, &envelope) != nil || !isScalarID(envelope.Subscription) {
		return
	}
	key, named := CanonicalSubscriptionID(envelope.Subscription)
	if !named || len(key) > orphanIDMaxLen {
		return
	}
	h.endOnce(key, method, []interface{}{envelope.Subscription}, true)
}

// orphanUnsubscribeMethod returns the unsubscribe for a subscription whose pushes carry
// notification:
//
//	push method              subscribe method     unsubscribe sent
//	<ns>_subscription        <ns>_subscribe       <ns>_unsubscribe
//	<x>Notification (Solana) <x>Subscribe         <x>Unsubscribe
//
// When a subscribe with that subscribe method on this connection named its unsubscribe method
// (the router resolves it from the chain's spec), that method is used instead, an empty one
// included. Any other push gets none.
func (h *handler) orphanUnsubscribeMethod(notification string) string {
	var subscribe, derived string
	switch {
	case strings.HasSuffix(notification, ethereumNotificationMethodSuffix) && len(notification) > len(ethereumNotificationMethodSuffix):
		ns := strings.TrimSuffix(notification, ethereumNotificationMethodSuffix)
		subscribe, derived = ns+subscribeMethodSuffix, ns+unsubscribeMethodSuffix
	case strings.HasSuffix(notification, solanaNotificationMethodSuffix) && len(notification) > len(solanaNotificationMethodSuffix):
		x := strings.TrimSuffix(notification, solanaNotificationMethodSuffix)
		subscribe, derived = x+"Subscribe", x+"Unsubscribe"
	default:
		return ""
	}
	if named, ok := h.unsubscribeFor[subscribe]; ok {
		return named
	}
	return derived
}

// cancelAllRequests unblocks and removes pending requests and active subscriptions.
func (h *handler) cancelAllRequests(err error, inflightReq *requestOp) {
	didClose := make(map[*requestOp]bool)
	if inflightReq != nil {
		didClose[inflightReq] = true
	}

	for id, op := range h.respWait {
		// Remove the op so that later calls will not close op.resp again.
		delete(h.respWait, id)

		if !didClose[op] {
			op.err = err
			close(op.resp)
			didClose[op] = true
		}
	}
	for id, sub := range h.clientSubs {
		delete(h.clientSubs, id)
		sub.close(err)
	}
	clear(h.subsByRequestID)
}

func (h *handler) addSubscriptions(nn []*Notifier) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	for _, n := range nn {
		if sub := n.takeSubscription(); sub != nil {
			h.serverSubs[sub.ID] = sub
		}
	}
}

// cancelServerSubscriptions removes all subscriptions and closes their error channels.
func (h *handler) cancelServerSubscriptions(err error) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	for id, s := range h.serverSubs {
		s.err <- err
		close(s.err)
		delete(h.serverSubs, id)
	}
}

// startCallProc runs fn in a new goroutine and starts tracking it in the h.calls wait group.
func (h *handler) startCallProc(fn func(*callProc)) {
	h.callWG.Add(1)
	go func() {
		ctx, cancel := context.WithCancel(h.rootCtx)
		defer h.callWG.Done()
		defer cancel()
		fn(&callProc{ctx: ctx})
	}()
}

// handleImmediate executes non-call messages. It returns false if the message is a
// call or requires a reply.
func (h *handler) handleImmediate(msg *JsonrpcMessage) bool {
	start := time.Now()
	switch {
	case msg.isTendermintNotification():
		h.handleSubscriptionResultTendermint(msg)
		return true
	case msg.isEthereumNotification():
		if strings.HasSuffix(msg.Method, ethereumNotificationMethodSuffix) {
			h.handleSubscriptionResultEthereum(msg)
			return true
		} else if strings.HasSuffix(msg.Method, solanaNotificationMethodSuffix) {
			// Unreachable: isEthereumNotification above already required the
			// "_subscription" suffix, which no *Notification method has. Solana frames
			// are served by the shape-based case below instead — left in place only so
			// removing it is not confused with a behaviour change (MAG-3359).
			h.handleSubscriptionResultSolana(msg)
			return true
		}
		return false
	case msg.Method != "" && msg.Params != nil:
		// Shape-based delivery: a method-bearing frame whose params name a subscription.
		// The method-name cases above keep first claim on anything they already
		// recognise; this catches the rest, which is how Substrate and Solana pushes
		// arrive — see subscriptionIDFromParams.
		//
		// It sits BEFORE the StarkNet case deliberately. That predicate matches any
		// id-less method-bearing frame carrying a result, so a push that also sets a
		// top-level result would be swallowed there and answered with "invalid request"
		// — the very MAG-3345 symptom this exists to remove. StarkNet's own frames put
		// the id in result and carry no params, so they never enter this case.
		//
		// The id is parsed once and handed to the delivery path. The sibling handlers
		// above re-parse inside the handler, which here would mean decoding the whole
		// payload twice for every frame delivered.
		id, named := subscriptionIDFromParams(msg.Params)
		if !named {
			return false
		}
		return h.deliverSubscriptionPush(msg, id)
	case msg.isStarkNetPathfinderNotification():
		if strings.HasSuffix(msg.Method, ethereumNotificationMethodSuffix) {
			h.handleSubscriptionResultStarkNetPathfinder(msg)
			return true
		}
		return false
	case msg.isResponse():
		h.handleResponse(msg)
		h.log.Trace("Handled RPC response", "reqid", idForLog{msg.ID}, "duration", time.Since(start))
		return true
	case msg.frame != nil && msg.namesNothing():
		h.deliverUntaggedPush(msg)
		return true
	default:
		return false
	}
}

// deliverSubscriptionPush hands a push frame to the subscription it names, reporting
// whether this handler claimed the frame.
//
// Claiming matters as much as delivering. Before MAG-3345 an unrecognised push fell
// through to handleCallMsg, which had no id and no matching method to serve, so the router
// answered the node with an "invalid request" for every frame it received. But a frame that
// carries a request id is a request the peer expects answered, and swallowing it silently
// would leave the peer waiting on a reply that never comes — so an id-bearing frame that
// matches no subscription is handed back to the call path, while an id-less one (a genuine
// JSON-RPC notification, which nobody is waiting on) is claimed and dropped with a trace.
// Either way, an unmatched push goes to endOrphanPush.
func (h *handler) deliverSubscriptionPush(msg *JsonrpcMessage, subscriptionID string) bool {
	if sub := h.clientSubs[subscriptionID]; sub != nil {
		sub.deliver(msg)
		return true
	}
	h.endOrphanPush(msg)
	// An explicit "id":null is not a request id — hasValidID only rejects objects and
	// arrays, so `null` passes it. Letting that through to the call path answers the node
	// with "invalid request" for a late push, which is the MAG-3345 symptom itself.
	if msg.hasValidID() && !bytes.Equal(msg.ID, null) {
		return false
	}
	// Late frames after an unsubscribe land here routinely, so this is a trace and not a
	// warning — but it is logged, because a subscription registered under a key the push
	// does not name is otherwise indistinguishable from a healthy idle one, which is
	// exactly the failure mode MAG-3345 was.
	utils.FormatTrace("Dropping subscription push with no matching subscription",
		utils.LogAttr("method", msg.Method),
		utils.LogAttr("subscriptionID", subscriptionID),
	)
	return true
}

func (h *handler) handleSubscriptionResultStarkNetPathfinder(msg *JsonrpcMessage) {
	var result integerIdSubscriptionResult
	if err := json.Unmarshal(msg.Result, &result); err != nil {
		utils.FormatTrace("Dropping invalid starknet pathfinder subscription message",
			utils.LogAttr("err", err),
			utils.LogAttr("result", string(msg.Result)),
		)
		h.log.Debug("Dropping invalid subscription message")
		return
	}

	id := strconv.Itoa(result.ID)
	if h.clientSubs[id] != nil {
		h.clientSubs[id].deliver(msg)
	}
}

// handleSubscriptionResult processes subscription notifications.
func (h *handler) handleSubscriptionResultEthereum(msg *JsonrpcMessage) {
	var result ethereumSubscriptionResult
	if err := json.Unmarshal(msg.Params, &result); err != nil {
		utils.FormatTrace("Dropping invalid ethereum subscription message",
			utils.LogAttr("err", err),
			utils.LogAttr("params", string(msg.Params)),
		)
		h.log.Debug("Dropping invalid subscription message")
		return
	}
	if h.clientSubs[result.ID] != nil {
		h.clientSubs[result.ID].deliver(msg)
		return
	}
	h.endOrphanPush(msg)
}

func (h *handler) handleSubscriptionResultSolana(msg *JsonrpcMessage) {
	var result integerIdSubscriptionResult
	if err := json.Unmarshal(msg.Params, &result); err != nil {
		utils.FormatTrace("Dropping invalid solana subscription message",
			utils.LogAttr("err", err),
			utils.LogAttr("params", string(msg.Params)),
		)
		h.log.Debug("Dropping invalid subscription message")
		return
	}
	if h.clientSubs[strconv.Itoa(result.ID)] != nil {
		h.clientSubs[strconv.Itoa(result.ID)].deliver(msg)
	}
}

func (h *handler) handleSubscriptionResultTendermint(msg *JsonrpcMessage) {
	var result tendermintSubscriptionResult
	if err := json.Unmarshal(msg.Result, &result); err != nil {
		utils.FormatTrace("Dropping invalid tendermint subscription message",
			utils.LogAttr("err", err),
			utils.LogAttr("result", string(msg.Result)),
		)
		h.log.Debug("Dropping invalid subscription message")
		return
	}
	if h.clientSubs[result.Query] != nil {
		h.clientSubs[result.Query].deliver(msg)
	}
}

// handleResponse processes method call responses.
func (h *handler) handleResponse(msg *JsonrpcMessage) {
	op := h.respWait[string(msg.ID)]
	if op == nil {
		// A node can end a subscription with an error frame under the id of the request that
		// opened it, long after that request was answered: CometBFT does when it cancels a
		// subscription (its event buffer is out of capacity, for one), and older Tendermint
		// uses that id plus "#event". The frame matches no pending call, so it was dropped
		// here and the subscription stalled with nobody told (MAG-5327). It goes to that
		// subscription instead, which then ends with the node's error.
		if msg.Error != nil {
			if sub := h.subscriptionOpenedBy(msg.ID); sub != nil {
				sub.deliver(msg)
				return
			}
		}
		if h.endLateSubscription(msg) {
			return
		}
		utils.FormatWarning("Unsolicited RPC response", nil, utils.LogAttr("req-id", idForLog{msg.ID}.String()))
		return
	}
	delete(h.respWait, string(msg.ID))
	if op.flat && msg.Error.isUnread() {
		if nodeError := rippledError(msg.frame); nodeError != nil {
			msg.Error = nodeError
		}
	}
	// op.resp has room for this reply (newRequestOp), so neither send below waits on the caller,
	// who may have given up on the request already.
	if op.sub == nil {
		// Normal call response: forward the reply to Call/BatchCall. op.err stays nil.
		op.resp <- msg
		return
	}
	// Subscription response: populate op.err and start the subscription BEFORE signaling the waiter.
	// op.resp<-msg is the happens-before edge wait() relies on to read op.err, so it comes after
	// op.err and the subscription are fully set; sent earlier, wait() could read op.err while these
	// lines still wrote it (a data race under -race).
	defer close(op.resp)
	if msg.Error != nil {
		op.err = msg.Error
	} else if op.sub.untagged {
		// The node names the subscription nowhere (SubscribeFlat), so it is registered under a
		// key no node id can be, made unique by the request's id. Pushes find it by its flag;
		// the key is what forgetClientSub removes it by.
		op.sub.subid = untaggedSubscriptionKeyPrefix + string(msg.ID)
		h.startClientSub(op.sub.subid, op.sub, msg.ID)
	} else if op.subId != "" {
		op.sub.subid = op.subId
		h.startClientSub(op.subId, op.sub, msg.ID)
	} else if op.err = json.Unmarshal(msg.Result, &op.sub.subid); op.err == nil {
		h.startClientSub(op.sub.subid, op.sub, msg.ID)
	} else {
		// This is because StarkNet Pathfinder is returning an integer instead of a string in the result.
		// int64 rather than int so this key cannot drift from CanonicalSubscriptionID's on a 32-bit build.
		var integerSubId int64
		if json.Unmarshal(msg.Result, &integerSubId) == nil {
			op.err = nil
			op.sub.subid = strconv.FormatInt(integerSubId, 10)
			h.startClientSub(op.sub.subid, op.sub, msg.ID)
		}
	}
	op.resp <- msg
}

// startClientSub registers sub under key, the identity its pushes carry, and under
// requestID, the id of the subscribe request that opened it; then it starts sub's
// forwarding loop.
func (h *handler) startClientSub(key string, sub *ClientSubscription, requestID json.RawMessage) {
	sub.requestID = string(requestID)
	h.clientSubs[key] = sub
	h.subsByRequestID[sub.requestID] = sub
	go sub.run()
}

// untaggedSubscriptionKeyPrefix starts the key an untagged subscription (SubscribeFlat) is
// registered under. A node's subscription id is decoded JSON text, which never holds a NUL, so
// no id a node sends can be one of these keys.
const untaggedSubscriptionKeyPrefix = "\x00untagged:"

// deliverUntaggedPush hands a push that carries no JSON-RPC members (rippled's stream frames, see
// SubscribeFlat) to every untagged subscription on this connection.
//
// A push no subscription takes is dropped. It has no method and no id, so it is no request and
// there is nothing to answer; the call path would answer it with "invalid request" all the same,
// and rippled answers each of those with an error frame of its own. A node goes on pushing a
// stream for a moment after it is unsubscribed, so this is routine.
func (h *handler) deliverUntaggedPush(msg *JsonrpcMessage) {
	delivered := false
	for _, sub := range h.clientSubs {
		if sub.untagged {
			sub.deliver(msg)
			delivered = true
		}
	}
	if !delivered {
		utils.FormatTrace("Dropping a push that names no subscription, with no untagged subscription to take it",
			utils.LogAttr("frameBytes", len(msg.frame)),
		)
	}
}

// tendermintEventIDSuffix is what older Tendermint appends to a subscribe request's id in the
// frames it sends on that subscription ("1#event").
const tendermintEventIDSuffix = "#event"

// subscriptionOpenedBy returns the live subscription whose subscribe request had id, or nil.
// It also reads older Tendermint's "<id>#event", a JSON string whatever the request id's type.
func (h *handler) subscriptionOpenedBy(id json.RawMessage) *ClientSubscription {
	if sub := h.subsByRequestID[string(id)]; sub != nil {
		return sub
	}
	var s string
	if json.Unmarshal(id, &s) != nil {
		return nil
	}
	base, ok := strings.CutSuffix(s, tendermintEventIDSuffix)
	if !ok {
		return nil
	}
	if sub := h.subsByRequestID[base]; sub != nil { // a numeric request id: 1 → "1#event"
		return sub
	}
	quoted, err := json.Marshal(base) // a string request id: "abc" → "abc#event"
	if err != nil {
		return nil
	}
	return h.subsByRequestID[string(quoted)]
}

// handleCallMsg executes a call message and returns the answer.
func (h *handler) handleCallMsg(ctx *callProc, msg *JsonrpcMessage) *JsonrpcMessage {
	start := time.Now()
	servedStr := "Served "
	switch {
	case msg.isEthereumNotification(), msg.isTendermintNotification():
		h.handleCall(ctx, msg)
		h.log.Debug(servedStr+msg.Method, "duration", time.Since(start))
		return nil
	case msg.isCall():
		resp := h.handleCall(ctx, msg)
		var ctx []interface{}
		ctx = append(ctx, "reqid", idForLog{msg.ID}, "duration", time.Since(start))
		if resp.Error != nil {
			ctx = append(ctx, "err", resp.Error.Message)
			if resp.Error.Data != nil {
				ctx = append(ctx, "errdata", resp.Error.Data)
			}
			h.log.Warn(servedStr+msg.Method, ctx...)
		} else {
			h.log.Debug(servedStr+msg.Method, ctx...)
		}
		return resp
	case msg.hasValidID():
		return msg.errorResponse(&invalidRequestError{"invalid request"})
	default:
		return errorMessage(&invalidRequestError{"invalid request"})
	}
}

// handleCall processes method calls.
func (h *handler) handleCall(cp *callProc, msg *JsonrpcMessage) *JsonrpcMessage {
	if msg.isSubscribe() {
		return h.handleSubscribe(cp, msg)
	}
	var callb *callback
	if msg.isUnsubscribe() {
		callb = h.unsubscribeCb
	} else {
		callb = h.reg.callback(msg.Method)
	}
	if callb == nil {
		return msg.errorResponse(&methodNotFoundError{method: msg.Method})
	}
	args, err := parsePositionalArguments(msg.Params, callb.argTypes)
	if err != nil {
		return msg.errorResponse(&invalidParamsError{err.Error()})
	}
	start := time.Now()
	answer := h.runMethod(cp.ctx, msg, callb, args)

	// Collect the statistics for RPC calls if metrics is enabled.
	// We only care about pure rpc call. Filter out subscription.
	if callb != h.unsubscribeCb {
		rpcRequestGauge.Inc(1)
		if answer.Error != nil {
			failedRequestGauge.Inc(1)
		} else {
			successfulRequestGauge.Inc(1)
		}
		rpcServingTimer.UpdateSince(start)
		newRPCServingTimer(msg.Method, answer.Error == nil).UpdateSince(start)
	}
	return answer
}

// handleSubscribe processes *_subscribe method calls.
func (h *handler) handleSubscribe(cp *callProc, msg *JsonrpcMessage) *JsonrpcMessage {
	if !h.allowSubscribe {
		return msg.errorResponse(ErrNotificationsUnsupported)
	}

	// Subscription method name is first argument.
	name, err := parseSubscriptionName(msg.Params)
	if err != nil {
		return msg.errorResponse(&invalidParamsError{err.Error()})
	}
	namespace := msg.namespace()
	callb := h.reg.subscription(namespace, name)
	if callb == nil {
		return msg.errorResponse(&subscriptionNotFoundError{namespace, name})
	}

	// Parse subscription name arg too, but remove it before calling the callback.
	argTypes := append([]reflect.Type{stringType}, callb.argTypes...)
	args, err := parsePositionalArguments(msg.Params, argTypes)
	if err != nil {
		return msg.errorResponse(&invalidParamsError{err.Error()})
	}
	args = args[1:]

	// Install notifier in context so the subscription handler can find it.
	n := &Notifier{h: h, namespace: namespace}
	cp.notifiers = append(cp.notifiers, n)
	ctx := context.WithValue(cp.ctx, notifierKey{}, n)

	return h.runMethod(ctx, msg, callb, args)
}

// runMethod runs the Go callback for an RPC method.
func (h *handler) runMethod(ctx context.Context, msg *JsonrpcMessage, callb *callback, args []reflect.Value) *JsonrpcMessage {
	result, err := callb.call(ctx, msg.Method, args)
	if err != nil {
		return msg.errorResponse(err)
	}
	return msg.response(result)
}

// forgetClientSub drops sub from the dispatch table once its forwarding loop has been
// told to quit. Runs on the dispatch goroutine, which is the only owner of clientSubs.
// A push for the id that still arrives then reaches deliverSubscriptionPush as an
// unmatched frame: without a request id it is dropped, the fate it met while the entry
// existed; with one it goes to the call path, which answers the node with a JSON-RPC
// error where the entry used to swallow it.
func (h *handler) forgetClientSub(sub *ClientSubscription) {
	if sub == nil {
		return
	}
	if current, ok := h.clientSubs[sub.subid]; ok && current == sub {
		delete(h.clientSubs, sub.subid)
		// Its owner ended it, and pushes that trail the end are routine: none of them has the
		// node told a second time.
		if !sub.untagged {
			h.markAsked(sub.subid)
		}
	}
	if current, ok := h.subsByRequestID[sub.requestID]; ok && current == sub {
		delete(h.subsByRequestID, sub.requestID)
	}
	// A subscription whose caller gave up as its reply came (endUnclaimedSubscription) is ended
	// on the node here, on dispatch, where the other holders of its key are known. Only over the
	// connection it lived on.
	if end := sub.endOnNode; end != nil && end.conn == h.conn {
		h.endOnce(sub.subid, end.method, end.params, false)
	}
}

// unsubscribe is the callback function for all *_unsubscribe calls.
func (h *handler) unsubscribe(ctx context.Context, id ID) (bool, error) {
	h.subLock.Lock()
	defer h.subLock.Unlock()

	s := h.serverSubs[id]
	if s == nil {
		return false, ErrSubscriptionNotFound
	}
	close(s.err)
	delete(h.serverSubs, id)
	return true, nil
}

type idForLog struct{ json.RawMessage }

func (id idForLog) String() string {
	if s, err := strconv.Unquote(string(id.RawMessage)); err == nil {
		return s
	}
	return string(id.RawMessage)
}
