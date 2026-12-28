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
	"fmt"
	"io"
	"net/http"
	"net/url"
	"strconv"
	"sync"
	"time"

	"github.com/goccy/go-json"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/utils"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

type httpConn struct {
	client    *http.Client
	url       string
	closeOnce sync.Once
	closeCh   chan interface{}
	mu        utils.Mutex // protects headers
	headers   http.Header
}

// httpConn implements ServerCodec, but it is treated specially by Client
// and some methods don't work. The panic() stubs here exist to ensure
// this special treatment is correct.

func (hc *httpConn) writeJSON(context.Context, interface{}) error {
	panic("writeJSON called on httpConn")
}

func (hc *httpConn) peerInfo() PeerInfo {
	panic("peerInfo called on httpConn")
}

func (hc *httpConn) remoteAddr() string {
	return hc.url
}

func (hc *httpConn) readBatch() ([]*JsonrpcMessage, bool, error) {
	<-hc.closeCh
	return nil, false, io.EOF
}

func (hc *httpConn) close() {
	hc.closeOnce.Do(func() { close(hc.closeCh) })
}

func (hc *httpConn) closed() <-chan interface{} {
	return hc.closeCh
}

// DialHTTPWithClient creates a new RPC client that connects to an RPC server over HTTP
// using the provided HTTP Client.
func DialHTTPWithClient(endpoint string, client *http.Client) (*Client, error) {
	// Sanity check URL so we don't end up with a client that will fail every request.
	_, err := url.Parse(endpoint)
	if err != nil {
		return nil, err
	}

	initctx := context.Background()
	headers := make(http.Header, 2)
	headers.Set("accept", common.JSONContentType)
	headers.Set("content-type", common.JSONContentType)
	return newClient(initctx, func(context.Context) (ServerCodec, error) {
		hc := &httpConn{
			client:  client,
			headers: headers,
			url:     endpoint,
			closeCh: make(chan interface{}),
		}
		return hc, nil
	})
}

// DialHTTP creates a new RPC client that connects to an RPC server over HTTP.
// Uses a shared HTTP transport to maximize connection reuse and TLS session caching.
func DialHTTP(endpoint string) (*Client, error) {
	optimizedClient := &http.Client{
		Timeout:   common.DefaultHTTPTimeout, // 5 minute timeout for entire request/response cycle
		Transport: common.SharedHttpTransport(),
		// The JSON-RPC and Tendermint RPC proxies send the router's checks through this client. They
		// follow no redirect, as the url's relays do not (MAG-5248 item 7): the redirect comes back as
		// the reply, which doRequest returns as an HTTPError on either proxy, whatever its body.
		CheckRedirect: func(*http.Request, []*http.Request) error { return http.ErrUseLastResponse },
	}
	return DialHTTPWithClient(endpoint, optimizedClient)
}

func (c *Client) sendHTTP(ctx context.Context, op *requestOp, msg interface{}, isJsonRPC bool, strict bool) error {
	hc, ok := c.writeConn.(*httpConn)
	if !ok {
		return fmt.Errorf("sendHTTP - c.writeConn.(*httpConn) - type assertion failed %s", c.writeConn)
	}
	respBody, err := hc.doRequest(ctx, msg, isJsonRPC, strict)
	if err != nil {
		return err
	}
	defer respBody.Close()

	var respmsg JsonrpcMessage
	if err := json.NewDecoder(respBody).Decode(&respmsg); err != nil {
		return err
	}
	op.resp <- &respmsg
	return nil
}

func (c *Client) sendBatchHTTP(ctx context.Context, op *requestOp, msgs []*JsonrpcMessage, strict bool) error {
	hc, ok := c.writeConn.(*httpConn)
	if !ok {
		return fmt.Errorf("sendBatchHTTP - c.writeConn.(*httpConn) - type assertion failed, type: %s", c.writeConn)
	}
	respBody, err := hc.doRequest(ctx, msgs, true, strict)
	if err != nil {
		return err
	}
	defer respBody.Close()

	dec := json.NewDecoder(respBody)

	// Read start of array '['
	t, err := dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := t.(json.Delim); !ok || delim != '[' {
		return fmt.Errorf("expected start of array, got %v", t)
	}

	// op.resp holds one answer per id the batch sent. An element under an id the batch did not
	// send, or under one already answered, is dropped, so each id fills its slot at most once
	// and delivery never waits on the caller (MAG-6044). Ids match by JSON value, and a
	// delivered answer carries the id as sent, which BatchCallContext looks it up by.
	unanswered := make(map[string]json.RawMessage, len(op.ids))
	for _, id := range op.ids {
		unanswered[batchIDKey(id)] = id
	}
	dropped := 0
	var firstDropped *JsonrpcMessage
	// Stream decode each message one by one to avoid buffering entire array in memory
	for dec.More() {
		var respmsg JsonrpcMessage
		if err := dec.Decode(&respmsg); err != nil {
			return err
		}
		key := batchIDKey(respmsg.ID)
		sentID, ok := unanswered[key]
		if !ok {
			if firstDropped == nil {
				firstDropped = &respmsg
			}
			dropped++
			continue
		}
		delete(unanswered, key)
		respmsg.ID = sentID
		op.resp <- &respmsg
	}
	// A batch of one has one answer to take: when its id got none, the reply's first element
	// under another id is that answer. A node answers a request it cannot read with a null id.
	if len(op.ids) == 1 && len(unanswered) == 1 && firstDropped != nil {
		firstDropped.ID = op.ids[0]
		op.resp <- firstDropped
		clear(unanswered)
		dropped--
	}
	if dropped > 0 {
		utils.FormatDebug("batch reply elements dropped: id not sent or already answered",
			utils.LogAttr("dropped", dropped), utils.LogAttr("sent", len(op.ids)))
	}

	// Read end of array ']'
	t, err = dec.Token()
	if err != nil {
		return err
	}
	if delim, ok := t.(json.Delim); !ok || delim != ']' {
		return fmt.Errorf("expected end of array, got %v", t)
	}
	// The whole reply is read, so an id with no answer gets none: say so now rather than
	// leave the caller waiting on op.resp for its context (MAG-6044).
	if len(unanswered) > 0 {
		return &batchMissingAnswersError{missing: len(unanswered), sent: len(op.ids)}
	}
	return nil
}

// batchMissingAnswersError is a batch reply read in full that answers only some of the ids the
// batch sent. sendBatchHTTP delivers the answers it has before returning it. Its text names the
// counts only: never the reply's content or the node's url.
type batchMissingAnswersError struct {
	missing int
	sent    int
}

func (e *batchMissingAnswersError) Error() string {
	return fmt.Sprintf("batch reply has no answer for %d of %d elements", e.missing, e.sent)
}

// batchIDKey is an id's JSON value in one encoding: "a<b" and its escaped form give one key,
// 1 and "1" stay apart, and a number keeps its text. An id that does not parse keys as its bytes.
func batchIDKey(id json.RawMessage) string {
	dec := json.NewDecoder(bytes.NewReader(id))
	dec.UseNumber()
	var v interface{}
	if err := dec.Decode(&v); err != nil {
		return string(id)
	}
	key, err := json.Marshal(v)
	if err != nil {
		return string(id)
	}
	return string(key)
}

func (hc *httpConn) doRequest(ctx context.Context, msg interface{}, isJsonRPC bool, strict bool) (io.ReadCloser, error) {
	body, err := json.Marshal(msg)
	if err != nil {
		return nil, err
	}
	req, err := http.NewRequestWithContext(ctx, "POST", hc.url, io.NopCloser(bytes.NewReader(body)))
	if err != nil {
		return nil, err
	}
	req.ContentLength = int64(len(body))
	req.GetBody = func() (io.ReadCloser, error) { return io.NopCloser(bytes.NewReader(body)), nil }

	// set headers
	hc.mu.Lock()
	req.Header = hc.headers.Clone()
	hc.mu.Unlock()
	common.SetDefaultUserAgent(req.Header)

	// do request
	resp, err := hc.client.Do(req)
	if resp != nil {
		// resp can be non nil on error
		metadata.AppendToOutgoingContext(ctx, common.StatusCodeMetadataKey, strconv.Itoa(resp.StatusCode))
		trailer := metadata.Pairs(common.StatusCodeMetadataKey, strconv.Itoa(resp.StatusCode))
		grpc.SetTrailer(ctx, trailer) // we ignore this error here since this code can be triggered not from grpc
	}
	if err != nil {
		return nil, err
	}
	common.BoundInflatedReply(resp)

	err = ValidateStatusCodes(resp.StatusCode, strict)
	if err != nil {
		// Attach the upstream's Retry-After while the response is still in scope. Passes
		// through untouched for anything that is not a rate-limit.
		return nil, common.WithRetryAfter(err, resp.Header, time.Now())
	}

	// A JSON-RPC call ends on any status outside 2xx. A Tendermint RPC call (isJsonRPC false) reads a
	// 4xx or 5xx body as the node's reply, as before, but ends on a 1xx or a 3xx too: no redirect is
	// followed (CheckRedirect above), and a redirect is never the answer, whatever its body (rulebook
	// R-A; MAG-5248 round 3). Without this a Tendermint check took a redirect's JSON body for the
	// url's answer.
	if (isJsonRPC && (resp.StatusCode < 200 || resp.StatusCode >= 300)) || redirectOrInformational(resp.StatusCode) {
		var buf bytes.Buffer
		var body []byte
		if _, err := buf.ReadFrom(resp.Body); err == nil {
			body = buf.Bytes()
		}

		return nil, HTTPError{
			Status:     resp.Status,
			StatusCode: resp.StatusCode,
			Body:       body,
		}
	}
	return resp.Body, nil
}

// redirectOrInformational reports whether an HTTP status is a 1xx or a 3xx: no answer to a request
// (routersession.RedirectOrInformational, which this package cannot import).
func redirectOrInformational(status int) bool {
	return (status >= 100 && status < 200) || (status >= 300 && status < 400)
}

func ValidateStatusCodes(statusCode int, strict bool) error {
	if statusCode == http.StatusGatewayTimeout {
		return common.StatusCodeError504
	} else if statusCode == http.StatusTooManyRequests {
		return common.StatusCodeError429
	}
	if strict {
		if (statusCode != 0 && statusCode < 200) || statusCode > 300 {
			return common.StatusCodeErrorStrict
		}
	}
	return nil
}
