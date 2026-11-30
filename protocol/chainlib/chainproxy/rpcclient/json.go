// Copyright 2015 The go-ethereum Authors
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
	"io"
	"reflect"
	"strconv"
	"strings"
	"sync"
	"time"

	"github.com/goccy/go-json"

	"github.com/magma-Devs/smart-router/utils"
)

const (
	Vsn                              = "2.0"
	serviceMethodSeparator           = "_"
	subscribeMethodSuffix            = "_subscribe"
	unsubscribeMethodSuffix          = "_unsubscribe"
	ethereumNotificationMethodSuffix = "_subscription"
	solanaNotificationMethodSuffix   = "Notification"

	defaultWriteTimeout = 10 * time.Second // used if context has no deadline
)

var null = json.RawMessage("null")

type ethereumSubscriptionResult struct {
	ID     string          `json:"subscription"`
	Result json.RawMessage `json:"result,omitempty"`
}

type integerIdSubscriptionResult struct {
	ID     int             `json:"subscription"`
	Result json.RawMessage `json:"result,omitempty"`
}

type tendermintSubscriptionResult struct {
	Query string `json:"query"`
}

// A value of this type can a JSON-RPC request, notification, successful response or
// error response. Which one it is depends on the fields.
type JsonrpcMessage struct {
	Version string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Error   *JsonError      `json:"error,omitempty"`
	Result  json.RawMessage `json:"result,omitempty"`

	// frame is the message as it arrived, kept by parseMessage only where the members above
	// cannot carry it. See Frame.
	frame json.RawMessage
}

// Frame returns the message as it arrived when its JSON-RPC members could not carry it, and nil
// for every other message. That is the case for two shapes rippled's WebSocket API sends (see
// SubscribeFlat):
//   - a push that has none of the members, such as a stream frame:
//     {"type":"ledgerClosed","ledger_index":86043,...};
//   - an error member that is not a JSON-RPC error object: {"error":"malformedStream",...}. It
//     decodes as an empty Error.
func (msg *JsonrpcMessage) Frame() json.RawMessage {
	return msg.frame
}

// keepFrameIfUnread keeps raw on msg when msg's members cannot carry it (see Frame). It is a copy,
// because raw belongs to the codec. Other messages keep nothing, so a frame costs memory only on
// the two shapes that need it.
func (msg *JsonrpcMessage) keepFrameIfUnread(raw json.RawMessage) {
	if msg == nil {
		return
	}
	if msg.namesNothing() || msg.Error.isUnread() {
		msg.frame = append(json.RawMessage(nil), raw...)
	}
}

// namesNothing reports whether a message has none of the members a JSON-RPC message is read by:
// no id, no method, no params, no result and no error.
func (msg *JsonrpcMessage) namesNothing() bool {
	return len(msg.ID) == 0 && msg.Method == "" && msg.Params == nil && msg.Result == nil && msg.Error == nil
}

// BTCResponse represents a unified Bitcoin RPC response structure
type BTCResponse struct {
	Version string          `json:"jsonrpc,omitempty"`
	ID      json.RawMessage `json:"id,omitempty"`
	Method  string          `json:"method,omitempty"`
	Params  json.RawMessage `json:"params,omitempty"`
	Error   interface{}     `json:"error"`  // Can be *JsonError or string
	Result  interface{}     `json:"result"` // Can be json.RawMessage or string
}

type tendermintSubscribeReply struct {
	Query string `json:"query"`
}

func (msg *JsonrpcMessage) isStarkNetPathfinderNotification() bool {
	return msg.ID == nil && msg.Method != "" && msg.Result != nil
}

func (msg *JsonrpcMessage) isEthereumNotification() bool {
	// Ethereum-style subscription notifications have method ending in _subscription
	// and params containing {subscription, result}. Per JSON-RPC 2.0 spec they
	// should not have ID, but some implementations add one. Identify by method
	// suffix + params rather than relying on absent ID.
	return msg.Method != "" && msg.Params != nil &&
		strings.HasSuffix(msg.Method, ethereumNotificationMethodSuffix)
}

// CanonicalSubscriptionID renders a raw JSON subscription id in the decimal-string form
// the client dispatcher keys subscriptions under, and reports whether raw named one at all.
//
// A string id is used verbatim. A numbered id is rendered with strconv, matching how
// handleResponse registers one: a node that answers subscribe with a number lands in the
// integer fallback there and is stored under strconv.Itoa of it. Keying both shapes the
// same way is what lets one lookup serve every chain — and why this is exported: the
// router canonicalises upstream ids with it too, and a divergence between the two would
// silently drop every push.
//
// Solana is the only supported chain that numbers its subscriptions (MAG-3359).
func CanonicalSubscriptionID(raw json.RawMessage) (string, bool) {
	if len(raw) == 0 {
		return "", false
	}
	var asString string
	if err := json.Unmarshal(raw, &asString); err == nil {
		return asString, asString != ""
	}
	var asNumber int64
	if err := json.Unmarshal(raw, &asNumber); err == nil {
		return strconv.FormatInt(asNumber, 10), true
	}
	return "", false
}

// subscriptionIDFromParams returns the subscription named by a push frame's params
// envelope, canonicalised for the clientSubs lookup.
func subscriptionIDFromParams(params json.RawMessage) (string, bool) {
	if params == nil {
		return "", false
	}
	var envelope struct {
		Subscription json.RawMessage `json:"subscription"`
	}
	if err := json.Unmarshal(params, &envelope); err != nil {
		return "", false
	}
	return CanonicalSubscriptionID(envelope.Subscription)
}

func (msg *JsonrpcMessage) isTendermintNotification() bool {
	var result tendermintSubscribeReply
	err := json.Unmarshal(msg.Result, &result)
	if err == nil && result.Query != "" {
		return true
	}
	return false
}

func (msg *JsonrpcMessage) isCall() bool {
	return msg.hasValidID() && msg.Method != ""
}

func (msg *JsonrpcMessage) isResponse() bool {
	return msg.hasValidID() && msg.Method == "" && msg.Params == nil && (msg.Result != nil || msg.Error != nil)
}

func (msg *JsonrpcMessage) hasValidID() bool {
	return len(msg.ID) > 0 && msg.ID[0] != '{' && msg.ID[0] != '['
}

func (msg *JsonrpcMessage) isSubscribe() bool {
	return strings.HasSuffix(msg.Method, subscribeMethodSuffix)
}

func (msg *JsonrpcMessage) isUnsubscribe() bool {
	return strings.HasSuffix(msg.Method, unsubscribeMethodSuffix)
}

func (msg *JsonrpcMessage) namespace() string {
	elem := strings.SplitN(msg.Method, serviceMethodSeparator, 2)
	return elem[0]
}

func (msg *JsonrpcMessage) String() string {
	b, _ := json.Marshal(msg)
	return string(b)
}

func (msg *JsonrpcMessage) errorResponse(err error) *JsonrpcMessage {
	resp := errorMessage(err)
	resp.ID = msg.ID
	return resp
}

func (msg *JsonrpcMessage) response(result interface{}) *JsonrpcMessage {
	enc, err := json.Marshal(result)
	if err != nil {
		// TODO: wrap with 'internal server error'
		return msg.errorResponse(err)
	}
	return &JsonrpcMessage{Version: Vsn, ID: msg.ID, Result: enc}
}

func errorMessage(err error) *JsonrpcMessage {
	msg := &JsonrpcMessage{Version: Vsn, ID: null, Error: &JsonError{
		Code:    defaultErrorCode,
		Message: err.Error(),
	}}
	ec, ok := err.(Error)
	if ok {
		msg.Error.Code = ec.ErrorCode()
	}
	de, ok := err.(DataError)
	if ok {
		msg.Error.Data = de.ErrorData()
	}
	return msg
}

type JsonError struct {
	Code    int         `json:"code"`
	Message string      `json:"message"`
	Data    interface{} `json:"data,omitempty"`
	Name    interface{} `json:"name,omitempty"`
	Cause   interface{} `json:"cause,omitempty"`
}

// isUnread reports whether err is the empty error an error member decodes to when it is not a
// JSON-RPC error object, such as rippled's "error":"<name>".
func (err *JsonError) isUnread() bool {
	return err != nil && err.Code == 0 && err.Message == "" && err.Data == nil && err.Name == nil && err.Cause == nil
}

// ReadRippledError returns msg with the error rippled's WebSocket API put at the reply's top level
// read into its Error (rippledError), when msg's error member could not carry it: a call that went
// out with JSON-RPC params, such as an XRP Ledger command that takes no arguments, still gets
// rippled's answer. Any other message is returned as it is. The caller decides that the connection
// talks to an XRP Ledger node.
func ReadRippledError(msg *JsonrpcMessage) *JsonrpcMessage {
	if msg == nil || !msg.Error.isUnread() {
		return msg
	}
	nodeError := rippledError(msg.frame)
	if nodeError == nil {
		return msg
	}
	read := *msg
	read.Error = nodeError
	return &read
}

// rippledError reads the error rippled's WebSocket API puts at a reply's top level:
//
//	{"error":"malformedStream","error_code":71,"error_message":"Stream malformed.","status":"error",...}
//
// The message is the name, then the detail, as rpcInterfaceMessages.CheckXRPLResponseError writes
// an error rippled reports inside an HTTP result; the registry's XRP rows read that name. The code
// stays 0: error_code is rippled's own numbering, not a JSON-RPC code, and read as one it would
// match rows written for other chains' codes. It returns nil when frame names no such error.
func rippledError(frame json.RawMessage) *JsonError {
	var reply struct {
		Error          string `json:"error"`
		ErrorMessage   string `json:"error_message"`
		ErrorException string `json:"error_exception"`
	}
	// A frame that does not decode, or whose error member is not a name, leaves Error empty.
	_ = json.Unmarshal(frame, &reply)
	if reply.Error == "" {
		return nil
	}
	detail := reply.ErrorMessage
	if detail == "" {
		detail = reply.ErrorException // invalidTransaction carries its reason here, beside error_message:null
	}
	if detail == "" {
		return &JsonError{Message: reply.Error}
	}
	return &JsonError{Message: reply.Error + ": " + detail}
}

func (err *JsonError) Error() string {
	if err.Message == "" {
		return fmt.Sprintf("json-rpc error %d", err.Code)
	}
	return err.Message
}

func (err *JsonError) ErrorCode() int {
	return err.Code
}

func (err *JsonError) ErrorData() interface{} {
	return err.Data
}

func (err *JsonError) ToMap() map[string]interface{} {
	if err == nil {
		return nil
	}

	return map[string]interface{}{
		"code":    err.Code,
		"message": err.Message,
		"data":    err.Data,
		"name":    err.Name,
		"cause":   err.Cause,
	}
}

// Conn is a subset of the methods of net.Conn which are sufficient for ServerCodec.
type Conn interface {
	io.ReadWriteCloser
	SetWriteDeadline(time.Time) error
}

type deadlineCloser interface {
	io.Closer
	SetWriteDeadline(time.Time) error
}

// ConnRemoteAddr wraps the RemoteAddr operation, which returns a description
// of the peer address of a connection. If a Conn also implements ConnRemoteAddr, this
// description is used in log messages.
type ConnRemoteAddr interface {
	RemoteAddr() string
}

// jsonCodec reads and writes JSON-RPC messages to the underlying connection. It also has
// support for parsing arguments and serializing (result) objects.
type jsonCodec struct {
	remote  string
	closer  sync.Once                 // close closed channel once
	closeCh chan interface{}          // closed on Close
	decode  func(v interface{}) error // decoder to allow multiple transports
	encMu   utils.Mutex               // guards the encoder
	encode  func(v interface{}) error // encoder to allow multiple transports
	conn    deadlineCloser
}

// NewFuncCodec creates a codec which uses the given functions to read and write. If conn
// implements ConnRemoteAddr, log messages will use it to include the remote address of
// the connection.
func NewFuncCodec(conn deadlineCloser, encode, decode func(v interface{}) error) ServerCodec {
	codec := &jsonCodec{
		closeCh: make(chan interface{}),
		encode:  encode,
		decode:  decode,
		conn:    conn,
	}
	if ra, ok := conn.(ConnRemoteAddr); ok {
		codec.remote = ra.RemoteAddr()
	}
	return codec
}

// NewCodec creates a codec on the given connection. If conn implements ConnRemoteAddr, log
// messages will use it to include the remote address of the connection.
func NewCodec(conn Conn) ServerCodec {
	enc := json.NewEncoder(conn)
	dec := json.NewDecoder(conn)
	dec.UseNumber()
	return NewFuncCodec(conn, enc.Encode, dec.Decode)
}

func (c *jsonCodec) peerInfo() PeerInfo {
	// This returns "ipc" because all other built-in transports have a separate codec type.
	return PeerInfo{Transport: "ipc", RemoteAddr: c.remote}
}

func (c *jsonCodec) remoteAddr() string {
	return c.remote
}

func (c *jsonCodec) readBatch() (messages []*JsonrpcMessage, batch bool, err error) {
	// Decode the next JSON object in the input stream.
	// This verifies basic syntax, etc.
	var rawmsg json.RawMessage
	if err := c.decode(&rawmsg); err != nil {
		return nil, false, err
	}
	messages, batch = parseMessage(rawmsg)
	for i, msg := range messages {
		if msg == nil {
			// Message is JSON 'null'. Replace with zero value so it
			// will be treated like any other invalid message.
			messages[i] = new(JsonrpcMessage)
		}
	}
	return messages, batch, nil
}

func (c *jsonCodec) writeJSON(ctx context.Context, v interface{}) error {
	c.encMu.Lock()
	defer c.encMu.Unlock()

	deadline, ok := ctx.Deadline()
	if !ok {
		deadline = time.Now().Add(defaultWriteTimeout)
	}
	c.conn.SetWriteDeadline(deadline)
	return c.encode(v)
}

func (c *jsonCodec) close() {
	c.closer.Do(func() {
		close(c.closeCh)
		c.conn.Close()
	})
}

// Closed returns a channel which will be closed when Close is called
func (c *jsonCodec) closed() <-chan interface{} {
	return c.closeCh
}

// parseMessage parses raw bytes as a (batch of) JSON-RPC message(s). There are no error
// checks in this function because the raw message has already been syntax-checked when it
// is called. Any non-JSON-RPC messages in the input return the zero value of
// jsonrpcMessage.
func parseMessage(raw json.RawMessage) ([]*JsonrpcMessage, bool) {
	if !isBatch(raw) {
		msgs := []*JsonrpcMessage{{}}
		json.Unmarshal(raw, &msgs[0])
		msgs[0].keepFrameIfUnread(raw)
		return msgs, false
	}
	dec := json.NewDecoder(bytes.NewReader(raw))
	dec.Token() // skip '['
	var msgs []*JsonrpcMessage
	for dec.More() {
		msgs = append(msgs, new(JsonrpcMessage))
		dec.Decode(&msgs[len(msgs)-1])
	}
	return msgs, true
}

// isBatch returns true when the first non-whitespace characters is '['
func isBatch(raw json.RawMessage) bool {
	for _, c := range raw {
		// skip insignificant whitespace (http://www.ietf.org/rfc/rfc4627.txt)
		if c == 0x20 || c == 0x09 || c == 0x0a || c == 0x0d {
			continue
		}
		return c == '['
	}
	return false
}

// parsePositionalArguments tries to parse the given args to an array of values with the
// given types. It returns the parsed values or an error when the args could not be
// parsed. Missing optional arguments are returned as reflect.Zero values.
func parsePositionalArguments(rawArgs json.RawMessage, types []reflect.Type) ([]reflect.Value, error) {
	dec := json.NewDecoder(bytes.NewReader(rawArgs))
	var args []reflect.Value
	tok, err := dec.Token()
	switch {
	case err == io.EOF || tok == nil && err == nil:
		// "params" is optional and may be empty. Also allow "params":null even though it's
		// not in the spec because our own client used to send it.
	case err != nil:
		return nil, err
	case tok == json.Delim('['):
		// Read argument array.
		if args, err = parseArgumentArray(dec, types); err != nil {
			return nil, err
		}
	default:
		return nil, errors.New("non-array args")
	}
	// Set any missing args to nil.
	for i := len(args); i < len(types); i++ {
		if types[i].Kind() != reflect.Pointer {
			return nil, fmt.Errorf("missing value for required argument %d", i)
		}
		args = append(args, reflect.Zero(types[i]))
	}
	return args, nil
}

func parseArgumentArray(dec *json.Decoder, types []reflect.Type) ([]reflect.Value, error) {
	args := make([]reflect.Value, 0, len(types))
	for i := 0; dec.More(); i++ {
		if i >= len(types) {
			return args, fmt.Errorf("too many arguments, want at most %d", len(types))
		}
		argval := reflect.New(types[i])
		if err := dec.Decode(argval.Interface()); err != nil {
			return args, fmt.Errorf("invalid argument %d: %v", i, err)
		}
		if argval.IsNil() && types[i].Kind() != reflect.Pointer {
			return args, fmt.Errorf("missing value for required argument %d", i)
		}
		args = append(args, argval.Elem())
	}
	// Read end of args array.
	_, err := dec.Token()
	return args, err
}

// parseSubscriptionName extracts the subscription name from an encoded argument array.
func parseSubscriptionName(rawArgs json.RawMessage) (string, error) {
	dec := json.NewDecoder(bytes.NewReader(rawArgs))
	if tok, _ := dec.Token(); tok != json.Delim('[') {
		return "", errors.New("non-array args")
	}
	v, _ := dec.Token()
	method, ok := v.(string)
	if !ok {
		return "", errors.New("expected subscription name as first argument")
	}
	return method, nil
}
