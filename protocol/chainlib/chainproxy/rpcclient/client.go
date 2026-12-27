// Copyright 2016 The go-ethereum Authors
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
	"errors"
	"fmt"
	"net/url"
	"reflect"
	"strconv"
	"strings"
	"sync/atomic"
	"time"
	"unicode"

	"github.com/goccy/go-json"

	"github.com/ethereum/go-ethereum/log"
	"github.com/magma-Devs/smart-router/utils"
)

var (
	ErrClientQuit                = errors.New("client is closed")
	ErrSubscriptionQueueOverflow = errors.New("subscription queue overflow")

	// ErrClientReconnected ends the subscriptions of a socket this client has already
	// replaced with a working one of its own: a write failed, the client redialed, and the
	// old read loop was still alive, so the subscriptions on it are closed with this.
	//
	// Exported because it says something a caller cannot read from anywhere else — the
	// connection is healthy, and a caller that treats every subscription error as a dead
	// socket would retire a client that has just recovered (MAG-4396).
	ErrClientReconnected = errors.New("client reconnected")

	errDead = errors.New("connection lost")
)

const (
	// Timeouts
	defaultDialTimeout = 10 * time.Second // used if context has no deadline
)

const (
	// Subscriptions are removed when the subscriber cannot keep up.
	//
	// This can be worked around by supplying a channel with sufficiently sized buffer,
	// but this can be inconvenient and hard to explain in the docs. Another issue with
	// buffered channels is that the buffer is static even though it might not be needed
	// most of the time.
	//
	// The approach taken here is to maintain a per-subscription linked list buffer
	// shrinks on demand. If the buffer reaches the size below, the subscription is
	// dropped.
	maxClientSubscriptionBuffer = 20000
)

// BatchElem is an element in a batch request.
type BatchElemWithId struct {
	Method string
	args   interface{}
	// The result is unmarshaled into this field. Result must be set to a
	// non-nil pointer value of the desired type, otherwise the response will be
	// discarded.
	Result interface{}
	// Error is set if the server returns an error for this request, or if
	// unmarshaling into Result fails. It is not set for I/O errors.
	Error error
	ID    json.RawMessage // added an ID field because we build our messages with built in ID, this is optional and can be set to nil
}

func NewBatchElementWithId(method string, args interface{}, result interface{}, iD json.RawMessage) (BatchElemWithId, error) {
	_, ok := args.([]interface{})
	_, ok2 := args.(map[string]interface{})
	if !ok && !ok2 && args != nil {
		return BatchElemWithId{}, fmt.Errorf("invalid args supported types are []interface{} or map[string]interface{}")
	}
	return BatchElemWithId{
		Method: method,
		args:   args,
		Result: result,
		ID:     iD,
	}, nil
}

// Client represents a connection to an RPC server.
type Client struct {
	idgen    func() ID // for subscriptions
	isHTTP   bool      // connection type: http, ws or ipc
	services *serviceRegistry

	idCounter uint32

	// This function, if non-nil, is called when the connection is lost.
	reconnectFunc reconnectFunc

	// writeConn is used for writing to the connection on the caller's goroutine. It should
	// only be accessed outside of dispatch, with the write lock held. The write lock is
	// taken by sending on reqInit and released by sending on reqSent.
	writeConn jsonWriter

	// for dispatch
	close       chan struct{}
	closing     chan struct{}            // closed when client is quitting
	didClose    chan struct{}            // closed when client quits
	reconnected chan ServerCodec         // where write/reconnect sends the new connection
	readOp      chan readOp              // read messages
	readErr     chan error               // errors from read
	reqInit     chan *requestOp          // register response IDs, takes write lock
	reqSent     chan error               // signals write completion, releases write lock
	reqTimeout  chan *requestOp          // removes response IDs when call timeout expires
	subDone     chan *ClientSubscription // drops a subscription's dispatch entry after Unsubscribe

	// nodeUnsubs counts the unsubscribes for subscriptions nobody holds that are still waiting
	// on the node (startNodeUnsubscribe).
	nodeUnsubs atomic.Int32
}

type reconnectFunc func(ctx context.Context) (ServerCodec, error)

type clientContextKey struct{}

type clientConn struct {
	codec   ServerCodec
	handler *handler
}

func (c *Client) newClientConn(conn ServerCodec) *clientConn {
	ctx := context.Background()
	ctx = context.WithValue(ctx, clientContextKey{}, c)
	ctx = context.WithValue(ctx, peerInfoContextKey{}, conn.peerInfo())
	handler := newHandler(ctx, conn, c.idgen, c.services)
	handler.endOnNode = func(method string, params interface{}) bool {
		return c.startNodeUnsubscribe(conn, method, params)
	}
	return &clientConn{conn, handler}
}

func (cc *clientConn) close(err error, inflightReq *requestOp) {
	cc.handler.close(err, inflightReq)
	cc.codec.close()
}

type readOp struct {
	msgs  []*JsonrpcMessage
	batch bool
}

type requestOp struct {
	ids   []json.RawMessage
	err   error
	resp  chan *JsonrpcMessage // receives up to len(ids) responses
	sub   *ClientSubscription  // only set for EthSubscribe requests
	subId string               // this is only set for tendermint subscription
	// flat marks a request sent in rippled's WebSocket convention (CallContextFlat,
	// SubscribeFlat): its error reply is read with rippledError.
	flat bool
	// nodeUnsub is how the node is told to end the subscription this op opens, for when its
	// caller gives up (Subscribe sets it; see nodeUnsubscribe).
	nodeUnsub nodeUnsubscribe
	// conn is the connection the op was last registered on (addRequestOp), the one a
	// subscription it opened lives on.
	conn jsonWriter
}

// newRequestOp returns the op for a request whose replies carry ids. Its resp holds one reply
// per id, and dispatch sends each reply at most once (handleResponse drops the id first), so
// dispatch's send never waits on the caller. A caller whose context ended as its reply arrived
// receives nothing; an unbuffered send would stop dispatch, and every call on the connection
// and Close with it, for good (MAG-6043).
func newRequestOp(ids []json.RawMessage) *requestOp {
	return &requestOp{ids: ids, resp: make(chan *JsonrpcMessage, len(ids))}
}

func (op *requestOp) wait(ctx context.Context, c *Client) (*JsonrpcMessage, error) {
	select {
	case <-ctx.Done():
		// Send the timeout to dispatch so it can remove the request IDs.
		if !c.isHTTP {
			select {
			case c.reqTimeout <- op:
			case <-c.closing:
			}
		}
		op.endUnclaimedSubscription(c)
		return nil, ctx.Err()
	case resp := <-op.resp:
		return resp, op.err
	}
}

// endUnclaimedSubscription ends the subscription a subscribe's reply started after its caller
// gave up. It runs once dispatch has taken the op's timeout, or has quit: no reply for the op
// can arrive after that, so a reply in resp is the only one there will be. Its subscription is
// running and registered, and nobody holds it. Unsubscribe stops its forwarding and has dispatch
// drop its entry (forgetClientSub), which then tells the node, through unsubscribeOnNode on a
// goroutine of its own, unless another subscription on the connection holds its key.
func (op *requestOp) endUnclaimedSubscription(c *Client) {
	if op.sub == nil {
		return
	}
	select {
	case msg, ok := <-op.resp:
		if ok && msg != nil && op.err == nil {
			if params, known := op.nodeUnsub.params(msg); known && op.nodeUnsub.method != "" {
				op.sub.endOnNode = &pendingNodeEnd{method: op.nodeUnsub.method, params: params, conn: op.conn}
			}
			op.sub.Unsubscribe()
		}
	default:
	}
}

// pendingNodeEnd is the unsubscribe a subscription nobody holds still owes the node: method with
// params, over conn.
type pendingNodeEnd struct {
	method string
	params interface{}
	conn   jsonWriter
}

const (
	// nodeUnsubscribeTimeout bounds the unsubscribe a client sends for a subscription nobody
	// holds (unsubscribeOnNode).
	nodeUnsubscribeTimeout = 5 * time.Second
	// nodeUnsubscribeLimit bounds those unsubscribes in flight on one client.
	nodeUnsubscribeLimit = 64
)

// nodeUnsubscribe is how the node is told to end one subscription: method, sent with the
// Tendermint query the subscription was opened with, or else with the subscription id the
// node's reply carried, as the node sent it (a number stays a number). An empty method means
// the client has none for this subscription, and the node is told nothing.
type nodeUnsubscribe struct {
	method string
	query  string
	// subscribeMethod is the method the subscription was opened with, and named reports that
	// its caller named method (SubscribeWithUnsubscribe) rather than leaving it derived.
	subscribeMethod string
	named           bool
}

// newNodeUnsubscribe returns how the node is told to end a subscription opened with
// subscribeMethod (and query, for Tendermint). A caller that names the unsubscribe method
// (SubscribeWithUnsubscribe) is taken at its word, an empty one included. For a caller that
// names none (Subscribe), the method is derived where the name allows it:
//
//	subscribe method                   sent with              unsubscribe sent
//	subscribe                          {"query": q}           unsubscribe {"query": q}
//	<ns>_subscribe                     any other params       <ns>_unsubscribe [<id>]
//	<x>Subscribe (Solana)                                     <x>Unsubscribe [<id>]
//	<ns>_subscribe<X> (Substrate)                             <ns>_unsubscribe<X> [<id>]
//	author_submitAndWatchExtrinsic                            author_unwatchExtrinsic [<id>]
//
// Any other subscribe gets no method.
func newNodeUnsubscribe(subscribeMethod, query string, named bool, unsubscribeMethod string) nodeUnsubscribe {
	if named {
		return nodeUnsubscribe{method: unsubscribeMethod, query: query, subscribeMethod: subscribeMethod, named: true}
	}
	return nodeUnsubscribe{method: derivedNodeUnsubscribeMethod(subscribeMethod, query != ""), query: query, subscribeMethod: subscribeMethod}
}

// substrateExtrinsicWatch is the one Substrate subscribe whose unsubscribe no token
// replacement reaches.
const substrateExtrinsicWatch = "author_submitAndWatchExtrinsic"

func derivedNodeUnsubscribeMethod(subscribeMethod string, tendermint bool) string {
	if tendermint {
		if subscribeMethod == "subscribe" {
			return "unsubscribe"
		}
		return ""
	}
	switch {
	case subscribeMethod == substrateExtrinsicWatch:
		return "author_unwatchExtrinsic"
	case strings.HasSuffix(subscribeMethod, subscribeMethodSuffix) && len(subscribeMethod) > len(subscribeMethodSuffix):
		return strings.TrimSuffix(subscribeMethod, subscribeMethodSuffix) + unsubscribeMethodSuffix
	case strings.HasSuffix(subscribeMethod, "Subscribe") && len(subscribeMethod) > len("Subscribe"):
		return strings.TrimSuffix(subscribeMethod, "Subscribe") + "Unsubscribe"
	}
	if i := strings.Index(subscribeMethod, subscribeMethodSuffix); i > 0 {
		rest := subscribeMethod[i+len(subscribeMethodSuffix):]
		if rest != "" && unicode.IsUpper(rune(rest[0])) {
			return subscribeMethod[:i] + unsubscribeMethodSuffix + rest
		}
	}
	return ""
}

// params returns what the node is sent to end the subscription reply opened. known is false
// when there is no method, or when the reply names no subscription: an id must be a JSON
// string or number.
func (u nodeUnsubscribe) params(reply *JsonrpcMessage) (params interface{}, known bool) {
	if u.method == "" || reply == nil || reply.Error != nil {
		return nil, false
	}
	if u.query != "" {
		return map[string]interface{}{"query": u.query}, true
	}
	if !isScalarID(reply.Result) {
		return nil, false
	}
	return []interface{}{reply.Result}, true
}

// subscriptionKey returns the key a subscription opened by reply is registered under in the
// handler's clientSubs: the Tendermint query, or the id the reply carried, decoded.
func (u nodeUnsubscribe) subscriptionKey(reply *JsonrpcMessage) string {
	if u.query != "" {
		return u.query
	}
	var id string
	if json.Unmarshal(reply.Result, &id) == nil {
		return id
	}
	return string(bytes.TrimSpace(reply.Result))
}

// isScalarID reports whether raw is a JSON string or number, the two shapes a node's
// subscription id comes in.
func isScalarID(raw json.RawMessage) bool {
	raw = bytes.TrimSpace(raw)
	if len(raw) == 0 {
		return false
	}
	switch b := raw[0]; {
	case b == '"', b == '-', b >= '0' && b <= '9':
		return json.Valid(raw)
	}
	return false
}

// startNodeUnsubscribe sends the node method with params over conn on a goroutine of its own
// (unsubscribeOnNode) and reports whether it did: with nodeUnsubscribeLimit already in flight,
// it sends nothing.
func (c *Client) startNodeUnsubscribe(conn jsonWriter, method string, params interface{}) bool {
	if c.nodeUnsubs.Add(1) > nodeUnsubscribeLimit {
		c.nodeUnsubs.Add(-1)
		return false
	}
	go func() {
		defer c.nodeUnsubs.Add(-1)
		c.unsubscribeOnNode(conn, method, params)
	}()
	return true
}

// unsubscribeOnNode sends the node method with params over conn and waits up to
// nodeUnsubscribeTimeout for its reply, which it drops. It writes on no other connection and
// never redials: a connection that is gone took the node's subscription with it, and the
// subscription's id can name another one on the connection that replaced it. It runs on its own
// goroutine, so neither dispatch nor the caller that gave up waits on it, and Client.Close ends
// it.
func (c *Client) unsubscribeOnNode(conn jsonWriter, method string, params interface{}) {
	ctx, cancel := context.WithTimeout(context.Background(), nodeUnsubscribeTimeout)
	defer cancel()
	msg, err := c.newMessageArrayWithID(method, nil, params)
	if err != nil {
		return
	}
	op := newRequestOp([]json.RawMessage{msg.ID})
	err = c.inWriteTurn(ctx, op, func() error {
		if c.writeConn == nil || conn == nil || c.writeConn != conn {
			return errDead
		}
		err := c.writeConn.writeJSON(ctx, msg)
		if err != nil {
			c.writeConn = nil
		}
		return err
	})
	if err != nil {
		utils.FormatTrace("rpcclient: the node was not told to end a subscription whose caller gave up",
			utils.LogAttr("method", method),
			utils.LogAttr("err", err),
		)
		return
	}
	_, _ = op.wait(ctx, c)
}

// DialContext creates a new RPC client, just like Dial.
//
// The context is used to cancel or time out the initial connection establishment. It does
// not affect subsequent interactions with the client.
func DialContext(ctx context.Context, rawurl string, wsHeaders map[string]string) (*Client, error) {
	u, err := url.Parse(rawurl)
	if err != nil {
		return nil, err
	}
	switch u.Scheme {
	case "http", "https":
		return DialHTTP(rawurl)
	case "ws", "wss":
		return DialWebsocket(ctx, rawurl, wsHeaders)
	case "stdio":
		return DialStdIO(ctx)
	case "":
		return DialIPC(ctx, rawurl)
	default:
		return nil, fmt.Errorf("no known transport for URL scheme %q", u.Scheme)
	}
}

func newClient(initctx context.Context, connect reconnectFunc) (*Client, error) {
	conn, err := connect(initctx)
	if err != nil {
		return nil, err
	}
	c := initClient(conn, randomIDGenerator(), new(serviceRegistry))
	c.reconnectFunc = connect
	return c, nil
}

func initClient(conn ServerCodec, idgen func() ID, services *serviceRegistry) *Client {
	_, isHTTP := conn.(*httpConn)
	c := &Client{
		isHTTP:      isHTTP,
		idgen:       idgen,
		services:    services,
		writeConn:   conn,
		close:       make(chan struct{}),
		closing:     make(chan struct{}),
		didClose:    make(chan struct{}),
		reconnected: make(chan ServerCodec),
		readOp:      make(chan readOp),
		readErr:     make(chan error),
		reqInit:     make(chan *requestOp),
		reqSent:     make(chan error, 1),
		reqTimeout:  make(chan *requestOp),
		subDone:     make(chan *ClientSubscription),
	}
	if !isHTTP {
		go c.dispatch(conn)
	}
	return c
}

// RegisterName creates a service for the given receiver type under the given name. When no
// methods on the given receiver match the criteria to be either a RPC method or a
// subscription an error is returned. Otherwise a new service is created and added to the
// service collection this client provides to the server.
func (c *Client) RegisterName(name string, receiver interface{}) error {
	return c.services.registerName(name, receiver)
}

func (c *Client) nextID() json.RawMessage {
	id := atomic.AddUint32(&c.idCounter, 1)
	return strconv.AppendUint(nil, uint64(id), 10)
}

// Close closes the client, aborting any in-flight requests.
func (c *Client) Close() {
	if c.isHTTP {
		return
	}
	select {
	case c.close <- struct{}{}:
		<-c.didClose
	case <-c.didClose:
	}
}

// SetHeader adds a custom HTTP header to the client's requests.
// This method only works for clients using HTTP, it doesn't have
// any effect for clients using another transport.
func (c *Client) SetHeader(key, value string) {
	if !c.isHTTP {
		return
	}
	conn, ok := c.writeConn.(*httpConn)
	if !ok {
		panic("SetHeader - c.writeConn.(*httpConn) - type assertion failed")
	}
	conn.mu.Lock()
	conn.headers.Set(key, value)
	conn.mu.Unlock()
}

// DelHeader deletes a HTTP header to the client's requests.
// This method only works for clients using HTTP, it doesn't have
// any effect for clients using another transport.
func (c *Client) DelHeader(key string) {
	if !c.isHTTP {
		return
	}
	conn, ok := c.writeConn.(*httpConn)
	if !ok {
		panic("DelHeader - c.writeConn.(*httpConn) - type assertion failed")
	}
	conn.mu.Lock()
	conn.headers.Del(key)
	conn.mu.Unlock()
}

// CallContext performs a JSON-RPC call with the given arguments. If the context is
// canceled before the call has successfully returned, CallContext returns immediately.
//
// The result must be a pointer so that package json can unmarshal into it. You
// can also pass nil, in which case the result is ignored.
func (c *Client) CallContext(ctx context.Context, id json.RawMessage, method string, params interface{}, isJsonRPC bool, strict bool) (*JsonrpcMessage, error) {
	var msg *JsonrpcMessage
	var err error
	switch p := params.(type) {
	case []interface{}, string:
		msg, err = c.newMessageArrayWithID(method, id, p)
	case map[string]interface{}:
		msg, err = c.newMessageMapWithID(method, id, p)
	case nil:
		msg, err = c.newMessageArrayWithID(method, id, nil) // pass nil to let omitempty tag handle field omission
	default:
		return nil, fmt.Errorf("%s unknown parameters type %s", p, reflect.TypeOf(p))
	}

	if err != nil {
		return nil, err
	}

	// A socket matches a reply to its request by id alone, so the call travels
	// under an id the client owns and the caller's id comes back on the reply.
	// The caller's may be null, which not every server echoes (XRPL's Clio omits
	// it), or the same as another call's in flight. HTTP sends the id as given.
	callerID := msg.ID
	if !c.isHTTP && id != nil {
		msg.ID = c.nextID()
	}

	op := newRequestOp([]json.RawMessage{msg.ID})

	if c.isHTTP {
		err = c.sendHTTP(ctx, op, msg, isJsonRPC, strict)
	} else {
		err = c.send(ctx, op, msg)
	}
	if err != nil {
		return nil, err
	}

	// dispatch has accepted the request and will close the channel when it quits.

	resp, err := op.wait(ctx, c)
	if err != nil {
		return nil, err
	}
	if c.isHTTP {
		return resp, nil
	}

	// The caller gets a copy carrying its id: dispatch still reads the reply it
	// handed over.
	out := *resp
	out.ID = callerID
	return &out, nil
}

// CallContextFlat is CallContext for a server that reads a request's arguments from its own
// top-level fields instead of a nested "params" — rippled's WebSocket API convention (MAG-5452).
// fields are merged into the outgoing message beside "id" and "command"; "params" is never sent.
// The same convention puts an error at the reply's top level as a name, which the reply's Error
// carries as rippledError reads it. WebSocket-only: nothing needs this shape over HTTP today.
func (c *Client) CallContextFlat(ctx context.Context, id json.RawMessage, method string, fields map[string]interface{}) (*JsonrpcMessage, error) {
	if c.isHTTP {
		return nil, fmt.Errorf("CallContextFlat is WebSocket-only, got an HTTP client")
	}

	// Mirrors CallContext: the wire id is always the client's own monotonic id, so concurrent
	// calls on one socket cannot collide; the caller's id (or the wire id, if none given) comes
	// back on the reply.
	callerID := id
	wireID := c.nextID()
	if callerID == nil {
		callerID = wireID
	}

	op := newRequestOp([]json.RawMessage{wireID})
	op.flat = true
	if err := c.send(ctx, op, flatMessage(wireID, method, fields)); err != nil {
		return nil, err
	}

	resp, err := op.wait(ctx, c)
	if err != nil {
		return nil, err
	}
	out := *resp
	out.ID = callerID
	return &out, nil
}

// flatMessage builds a request in rippled's WebSocket convention: fields at the top level,
// beside "id" and "command".
func flatMessage(wireID json.RawMessage, method string, fields map[string]interface{}) map[string]interface{} {
	msg := make(map[string]interface{}, len(fields)+2)
	for k, v := range fields {
		msg[k] = v
	}
	msg["id"] = wireID
	delete(msg, "method")
	msg["command"] = method
	return msg
}

// BatchCall sends all given requests as a single batch and waits for the server
// to return a response for all of them.
//
// In contrast to Call, an error the server answers a request with is not returned:
// it is reported through the Error field of the corresponding BatchElem. BatchCall
// returns the errors BatchCallContext returns, with a context that has no deadline.
//
// Note that batch calls may not be executed atomically on the server side.
func (c *Client) BatchCall(b []BatchElemWithId, strict bool) error {
	ctx := context.Background()
	return c.BatchCallContext(ctx, b, strict)
}

// BatchCallContext sends all given requests as a single batch and waits for the server
// to return a response for all of them. The wait duration is bounded by the
// context's deadline.
//
// In contrast to CallContext, an error the server answers a request with is not
// returned: it is reported through the Error field of the corresponding BatchElem.
// BatchCallContext returns an error when:
//   - a request cannot be built, the batch cannot be sent, or, over HTTP, the reply
//     cannot be read;
//   - over HTTP, the reply, read in full, has no answer for some of the requests. The
//     error is "batch reply has no answer for N of M elements", and each element with
//     no answer carries the same error in its Error field;
//   - the context ends, or the connection closes, before every answer has come. When
//     some answers came, the error is "partial batches response" and wraps the cause;
//     when none came, it is the cause. The elements with no answer are left unchanged.
//
// Note that batch calls may not be executed atomically on the server side.
func (c *Client) BatchCallContext(ctx context.Context, b []BatchElemWithId, strict bool) error {
	var (
		msgs = make([]*JsonrpcMessage, len(b))
		byID = make(map[string]int, len(b))
		// taken holds each id sent by JSON value (batchIDKey), which a reply is matched by: two
		// elements whose ids differ only in their encoding ("a" and "\u0061") are one id there.
		taken = make(map[string]struct{}, len(b))
	)
	op := newRequestOp(make([]json.RawMessage, len(b)))
	for i, elem := range b {
		// As in CallContext: over HTTP the element goes out under the id its
		// caller gave it, on a socket under one the client draws.
		id := elem.ID
		if !c.isHTTP {
			id = nil
		}
		var msg *JsonrpcMessage
		var err error
		switch args := elem.args.(type) {
		case []interface{}:
			msg, err = c.newMessageArray(elem.Method, args...)
		case map[string]interface{}:
			msg, err = c.newMessageMapWithID(elem.Method, id, args)
		case nil:
			msg, err = c.newMessageArrayWithID(elem.Method, id, nil)
		default:
			return fmt.Errorf("invalid args type in message %t", args)
		}

		if err != nil {
			return err
		}
		if id != nil {
			msg.ID = id
		}
		_, exists := taken[batchIDKey(msg.ID)]
		if exists {
			nextID := c.nextID()
			for _, exists := taken[batchIDKey(nextID)]; exists; _, exists = taken[batchIDKey(nextID)] {
				nextID = c.nextID() // in case the user specified something nextID also tries to send
			}
			msg.ID = nextID
		}
		taken[batchIDKey(msg.ID)] = struct{}{}
		byID[string(msg.ID)] = i
		msgs[i] = msg
		op.ids[i] = msg.ID
	}
	timeToSend := time.Duration(0)
	deadline, ok := ctx.Deadline()
	if ok {
		timeToSend = time.Until(deadline)
	}
	var err error
	// Over HTTP the reply is read in full before sendBatchHTTP returns. When it lacks answers,
	// the ones it has are already on op.resp: the loop below takes those only.
	var missing *batchMissingAnswersError
	expected := len(b)
	if c.isHTTP {
		err = c.sendBatchHTTP(ctx, op, msgs, strict)
		if errors.As(err, &missing) {
			err = nil
			expected -= missing.missing
		}
	} else {
		err = c.send(ctx, op, msgs)
	}

	// Wait for all responses to come back.
	answered := make([]bool, len(b))
	n := 0
	for ; n < expected && err == nil; n++ {
		var resp *JsonrpcMessage
		resp, err = op.wait(ctx, c)
		if err != nil {
			break
		}
		// Find the element corresponding to this response.
		// The element is guaranteed to be present because dispatch
		// only sends valid IDs to our channel.
		byOrder, found := byID[string(resp.ID)]
		if !found {
			utils.FormatError("invalid ID returned", nil, utils.LogAttr("id", string(resp.ID)))
		}
		elem := &b[byOrder]
		answered[byOrder] = true
		if resp.Error != nil {
			elem.Error = resp.Error
		} else {
			elem.Error = json.Unmarshal(resp.Result, elem.Result)
		}
		// Release resp's Result immediately after use to allow GC of a large payload
		resp.Result = nil
	}
	// Each element the reply did not answer carries the error, and so does the call.
	if missing != nil && err == nil {
		for i := range b {
			if !answered[i] {
				b[i].Error = missing
			}
		}
		return missing
	}
	// when timing out, return extra data on partial ids support
	if err != nil && n > 0 && n < len(b) {
		validIds := []json.RawMessage{}
		missingIds := []json.RawMessage{}
		for _, elem := range b {
			if elem.Error == nil && elem.Result == nil {
				missingIds = append(missingIds, elem.ID)
			} else {
				validIds = append(validIds, elem.ID)
			}
		}
		return utils.FormatError("partial batches response", err, utils.LogAttr("timeToProcess", timeToSend), utils.LogAttr("supported", n), utils.LogAttr("valid_ids", validIds), utils.LogAttr("missing_ids", missingIds))
	}
	return err
}

// Notify sends a notification, i.e. a method call that doesn't expect a response.
func (c *Client) Notify(ctx context.Context, method string, args ...interface{}) error {
	op := new(requestOp)
	msg, err := c.newMessageArray(method, args...)
	if err != nil {
		return err
	}
	msg.ID = nil

	if c.isHTTP {
		return c.sendHTTP(ctx, op, msg, true, false)
	}
	return c.send(ctx, op, msg)
}

// Subscribe calls the "<namespace>_subscribe" method with the given arguments,
// registering a subscription. Server notifications for the subscription are
// sent to the given channel. The element type of the channel must match the
// expected type of content returned by the subscription.
//
// The context argument cancels the RPC request that sets up the subscription but has no
// effect on the subscription after Subscribe has returned.
//
// Slow subscribers will be dropped eventually. Client buffers up to 20000 notifications
// before considering the subscriber dead. The subscription Err channel will receive
// ErrSubscriptionQueueOverflow. Use a sufficiently large buffer on the channel or ensure
// that the channel usually has at least one reader to prevent this issue.
//
// A subscription whose caller gives up before it receives the reply is ended on the node with
// the method newNodeUnsubscribe derives from method.
func (c *Client) Subscribe(ctx context.Context, id json.RawMessage, method string, channel, params interface{}) (*ClientSubscription, *JsonrpcMessage, error) {
	return c.subscribe(ctx, id, method, channel, params, false, "")
}

// SubscribeWithUnsubscribe is Subscribe for a caller that knows the method the node ends this
// subscription with (the router resolves it from the chain's spec). A subscription whose caller
// gives up is ended on the node with unsubscribeMethod; an empty one tells the node nothing.
func (c *Client) SubscribeWithUnsubscribe(ctx context.Context, id json.RawMessage, method, unsubscribeMethod string, channel, params interface{}) (*ClientSubscription, *JsonrpcMessage, error) {
	return c.subscribe(ctx, id, method, channel, params, true, unsubscribeMethod)
}

func (c *Client) subscribe(ctx context.Context, id json.RawMessage, method string, channel, params interface{}, named bool, unsubscribeMethod string) (*ClientSubscription, *JsonrpcMessage, error) {
	chanVal := subscriptionChannel(channel)
	if c.isHTTP {
		return nil, nil, ErrNotificationsUnsupported
	}
	var msg *JsonrpcMessage
	var err error
	var subId string
	var ok bool
	switch p := params.(type) {
	case []interface{}:
		msg, err = c.newMessageArrayWithID(method, id, p)
	case map[string]interface{}:
		msg, err = c.newMessageMapWithID(method, id, p)
		subId, ok = p["query"].(string)
		if !ok {
			return nil, nil, notSentError{fmt.Errorf("Subscribe - p['query'].(string) - type assertion failed")}
		}
	case nil:
		// Subscriptions whose request omits "params" (e.g. Solana slotSubscribe /
		// rootSubscribe, which take no parameters) arrive here as nil. Mirror
		// CallContext: build an empty-array message and let the omitempty tag drop
		// the field. Without this, nil falls through to the default below and the
		// subscription is rejected with "unknown parameters type".
		msg, err = c.newMessageArrayWithID(method, id, nil)
	default:
		return nil, nil, notSentError{fmt.Errorf("%s unknown parameters type %s", p, reflect.TypeOf(p))}
	}
	if err != nil {
		return nil, nil, notSentError{err}
	}

	op := newRequestOp([]json.RawMessage{msg.ID})
	op.sub = newClientSubscription(c, method, chanVal)
	op.subId = subId
	op.nodeUnsub = newNodeUnsubscribe(method, subId, named, unsubscribeMethod)

	// Send the subscription request.
	// The arrival and validity of the response is signaled on sub.quit.
	if err := c.send(ctx, op, msg); err != nil {
		return nil, nil, err
	}
	resp, err := op.wait(ctx, c)
	// In the case of response containing the error message, we want to return it to the user as-is
	if err != nil && resp != nil && resp.Error != nil {
		return nil, resp, nil //nolint:nilerr // MAG-2685: the node's JSON-RPC error object is the caller's answer, returned as resp with a nil err
	}

	if err != nil {
		return nil, nil, err
	}

	return op.sub, resp, nil
}

// SubscribeFlat is Subscribe for a server that follows rippled's WebSocket API convention, as
// CallContextFlat calls one: fields go at the request's top level, and an error comes back at the
// reply's top level as a name, read with rippledError. A node's error is returned as resp with a
// nil subscription and a nil error, as Subscribe returns one.
//
// The same convention opens a subscription the node names nowhere. rippled answers the subscribe
// with a result that carries no subscription id ({} for most streams), then pushes frames that
// carry no JSON-RPC members at all, such as {"type":"ledgerClosed","ledger_index":86043,...}. The
// subscription receives every such push on this connection, each as a message whose Frame is the
// push as it arrived. Nothing in a push says which subscription it is for, so a connection carrying
// two of these delivers every push to both: a caller that needs them apart opens each on a
// connection of its own.
func (c *Client) SubscribeFlat(ctx context.Context, method string, channel interface{}, fields map[string]interface{}) (*ClientSubscription, *JsonrpcMessage, error) {
	chanVal := subscriptionChannel(channel)
	if c.isHTTP {
		return nil, nil, ErrNotificationsUnsupported
	}

	wireID := c.nextID()
	sub := newClientSubscription(c, method, chanVal)
	sub.untagged = true
	op := newRequestOp([]json.RawMessage{wireID})
	op.sub = sub
	op.flat = true
	if err := c.send(ctx, op, flatMessage(wireID, method, fields)); err != nil {
		return nil, nil, err
	}
	resp, err := op.wait(ctx, c)
	if err != nil && resp != nil && resp.Error != nil {
		return nil, resp, nil //nolint:nilerr // as in Subscribe: the node's error is the caller's answer, returned as resp with a nil err
	}
	if err != nil {
		return nil, nil, err
	}
	return op.sub, resp, nil
}

// subscriptionChannel checks the channel a subscription delivers to: it must be a writable
// channel, and not nil.
func subscriptionChannel(channel interface{}) reflect.Value {
	chanVal := reflect.ValueOf(channel)
	if chanVal.Kind() != reflect.Chan || chanVal.Type().ChanDir()&reflect.SendDir == 0 {
		panic(fmt.Sprintf("channel argument of Subscribe has type %T, need writable channel", channel))
	}
	if chanVal.IsNil() {
		panic("channel given to Subscribe must not be nil")
	}
	return chanVal
}

// The three constructors below differ only in the static type of their params, and so in what
// "no params" means: a nil interface, a nil variadic slice, a nil map. Each decides that against
// its own type, because a nil slice or map converted to interface{} is no longer nil.

func (c *Client) newMessageArrayWithID(method string, id json.RawMessage, paramsIn interface{}) (*JsonrpcMessage, error) {
	return c.newMessage(method, id, paramsIn, paramsIn != nil)
}

func (c *Client) newMessageArray(method string, paramsIn ...interface{}) (*JsonrpcMessage, error) {
	return c.newMessage(method, nil, paramsIn, paramsIn != nil)
}

func (c *Client) newMessageMapWithID(method string, id json.RawMessage, paramsIn map[string]interface{}) (*JsonrpcMessage, error) {
	return c.newMessage(method, id, paramsIn, paramsIn != nil)
}

// newMessage builds a request with id, or with the client's next id when id is nil. Without
// params the request carries no "params" member rather than "params":null.
func (c *Client) newMessage(method string, id json.RawMessage, paramsIn interface{}, hasParams bool) (*JsonrpcMessage, error) {
	if id == nil {
		id = c.nextID()
	}
	msg := &JsonrpcMessage{Version: Vsn, ID: id, Method: method}
	if hasParams {
		var err error
		if msg.Params, err = json.Marshal(paramsIn); err != nil {
			return nil, err
		}
	}
	return msg, nil
}

// send registers op with the dispatch loop, then sends msg on the connection.
// if sending fails, op is deregistered.
func (c *Client) send(ctx context.Context, op *requestOp, msg interface{}) error {
	return c.inWriteTurn(ctx, op, func() error { return c.write(ctx, msg, false) })
}

// inWriteTurn registers op with the dispatch loop, which lets one request write at a time, then runs
// write. When write fails, op is deregistered.
//
// write does not run once ctx has ended. A write under a past deadline fails, and a failed write
// breaks the connection for every call and subscription on it (MAG-4037). ctx is read again once the
// turn is taken: the turn can come after ctx ends, and select picks at random between the two.
func (c *Client) inWriteTurn(ctx context.Context, op *requestOp, write func() error) error {
	select {
	case c.reqInit <- op:
		err := ctx.Err()
		if err == nil {
			err = write()
		}
		c.reqSent <- err
		return err
	case <-ctx.Done():
		// This can happen if the client is overloaded or unable to keep up with
		// subscription notifications.
		return ctx.Err()
	case <-c.closing:
		return ErrClientQuit
	}
}

func (c *Client) write(ctx context.Context, msg interface{}, retry bool) error {
	if c.writeConn == nil {
		// The previous write failed. Try to establish a new connection.
		if err := c.reconnect(ctx); err != nil {
			return err
		}
	}
	err := c.writeConn.writeJSON(ctx, msg)
	if err != nil {
		c.writeConn = nil
		if !retry {
			return c.write(ctx, msg, true)
		}
	}
	return err
}

func (c *Client) reconnect(ctx context.Context) error {
	if c.reconnectFunc == nil {
		return errDead
	}

	if _, ok := ctx.Deadline(); !ok {
		var cancel func()
		ctx, cancel = context.WithTimeout(ctx, defaultDialTimeout)
		defer cancel()
	}
	newconn, err := c.reconnectFunc(ctx)
	if err != nil {
		log.Trace("RPC client reconnect failed", "err", err)
		return err
	}
	select {
	case c.reconnected <- newconn:
		c.writeConn = newconn
		return nil
	case <-c.didClose:
		newconn.close()
		return ErrClientQuit
	}
}

// dispatch is the main loop of the client.
// It sends read messages to waiting calls to Call and BatchCall
// and subscription notifications to registered subscriptions.
func (c *Client) dispatch(codec ServerCodec) {
	var (
		lastOp         *requestOp  // tracks last send operation
		reqInitLock    = c.reqInit // nil while the send lock is held
		conn           = c.newClientConn(codec)
		reading        = true
		connReadErr    error
		pendingReadErr error
	)
	failPreservedRequest := func() {
		if lastOp != nil && pendingReadErr != nil {
			conn.handler.removeRequestOp(lastOp)
			lastOp.err = pendingReadErr
			close(lastOp.resp)
			pendingReadErr = nil
		}
	}
	defer func() {
		close(c.closing)
		if reading {
			conn.close(ErrClientQuit, nil)
			c.drainRead()
		} else {
			failPreservedRequest()
		}
		close(c.didClose)
	}()

	// Spawn the initial read loop.
	go c.read(codec)

	for {
		select {
		case <-c.close:
			return

		// Read path:
		case op := <-c.readOp:
			if op.batch {
				conn.handler.handleBatch(op.msgs)
			} else {
				conn.handler.handleMsg(op.msgs[0])
			}

		case err := <-c.readErr:
			conn.handler.log.Debug("RPC connection read error", "err", err)
			connReadErr = err
			// close preserves a pending write for a possible reconnect. If the
			// write succeeds instead, its waiter must receive this read error.
			if lastOp != nil {
				for _, id := range lastOp.ids {
					if conn.handler.respWait[string(id)] == lastOp {
						pendingReadErr = err
						break
					}
				}
			}
			conn.close(err, lastOp)
			reading = false

		// Reconnect:
		case newcodec := <-c.reconnected:
			log.Debug("RPC client reconnected", "reading", reading, "conn", newcodec.remoteAddr())
			if reading {
				// Wait for the previous read loop to exit. This is a rare case which
				// happens if this loop isn't notified in time after the connection breaks.
				// In those cases the caller will notice first and reconnect. Closing the
				// handler terminates all waiting requests (closing op.resp) except for
				// lastOp, which will be transferred to the new handler.
				conn.close(ErrClientReconnected, lastOp)
				c.drainRead()
			}
			go c.read(newcodec)
			reading = true
			connReadErr, pendingReadErr = nil, nil
			conn = c.newClientConn(newcodec)
			// Re-register the in-flight request on the new handler
			// because that's where it will be sent.
			conn.handler.addRequestOp(lastOp)

		// Send path:
		case op := <-reqInitLock:
			// Stop listening for further requests until the current one has been sent.
			reqInitLock = nil
			lastOp = op
			if len(op.ids) > 0 {
				pendingReadErr = connReadErr
			}
			conn.handler.addRequestOp(op)

		case err := <-c.reqSent:
			if err != nil {
				// Remove response handlers for the last send. When the read loop
				// goes down, it will signal all other current operations.
				conn.handler.removeRequestOp(lastOp)
			} else {
				failPreservedRequest()
			}
			// Let the next request in.
			reqInitLock = c.reqInit
			lastOp = nil
			pendingReadErr = nil

		case op := <-c.reqTimeout:
			conn.handler.giveUpRequestOp(op)

		case sub := <-c.subDone:
			conn.handler.forgetClientSub(sub)
		}
	}
}

// forgetSubscription asks the dispatch loop to drop the handler's entry for sub. Until
// now that entry lived until the connection closed, one per subscription ever torn
// down on a pooled connection (MAG-3722). It runs on its own goroutine because
// dispatch may be busy delivering to another subscription whose consumer is waiting
// on a lock the Unsubscribe caller holds.
func (c *Client) forgetSubscription(sub *ClientSubscription) {
	if c == nil || c.isHTTP {
		return
	}
	go func() {
		select {
		case c.subDone <- sub:
		case <-c.closing:
		}
	}()
}

// drainRead drops read messages until an error occurs.
func (c *Client) drainRead() {
	for {
		select {
		case <-c.readOp:
		case <-c.readErr:
			return
		}
	}
}

// read decodes RPC messages from a codec, feeding them into dispatch.
func (c *Client) read(codec ServerCodec) {
	for {
		msgs, batch, err := codec.readBatch()
		if _, ok := err.(*json.SyntaxError); ok {
			codec.writeJSON(context.Background(), errorMessage(&parseError{err.Error()}))
		}
		if err != nil {
			c.readErr <- err
			return
		}
		c.readOp <- readOp{msgs, batch}
	}
}
