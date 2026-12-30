package rpcsmartrouter

import (
	"bufio"
	"bytes"
	"io"
	"net"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/tidwall/gjson"
)

// The router sends each JSON-RPC request upstream under an id it assigns and reads a reply under any
// other id as the provider's fault (MAG-5279 item 2). A real node echoes the id it is sent. Many fake
// upstreams here answer a fixed body written for the caller's id instead, so they echo the request's
// ids onto it the way a node would (echoRequestIDs): the body each fake answers is still the answer it
// was written to give.

// echoRequestIDs is reply with the ids of request written onto it, as a node echoes them: a single
// reply gets the request's id, and a batch reply's objects get the ids of the batch's requests that
// have one, in order. Anything else, and a reply that already names the request's ids, goes as it is.
func echoRequestIDs(request, reply []byte) []byte {
	parsedRequest, parsedReply := gjson.ParseBytes(bytes.TrimSpace(request)), gjson.ParseBytes(bytes.TrimSpace(reply))
	trimmed, offset := trimmedJSON(reply)
	switch {
	case parsedRequest.IsObject() && parsedReply.IsObject():
		requestID, _, _, hasID := objectID(parsedRequest)
		_, start, end, replyHasID := objectID(gjson.ParseBytes(trimmed))
		if !hasID || !replyHasID {
			return reply
		}
		return applySplices(reply, []splice{{offset + start, offset + end, []byte(requestID.Raw)}})
	case parsedRequest.IsArray() && parsedReply.IsArray():
		var ids [][]byte
		for _, member := range arrayMembers(parsedRequest) {
			if id, _, _, found := objectID(member); found {
				ids = append(ids, []byte(id.Raw))
			}
		}
		var splices []splice
		for i, member := range arrayMembers(gjson.ParseBytes(trimmed)) {
			if i >= len(ids) {
				break
			}
			if _, start, end, found := objectID(member); found {
				splices = append(splices, splice{offset + start, offset + end, ids[i]})
			}
		}
		return applySplices(reply, splices)
	default:
		return reply
	}
}

// keepIDsHeader, set on a reply by a fake upstream's handler, sends the reply with the ids the handler
// wrote: a node that answers under an id it was not sent.
const keepIDsHeader = "X-Test-Keep-Ids"

// idEchoingWriter buffers a handler's reply so its ids can be echoed before it is sent. A handler
// that takes the connection over (to cut it) gets it, and nothing buffered is sent.
type idEchoingWriter struct {
	header   http.Header
	status   int
	body     bytes.Buffer
	under    http.ResponseWriter
	hijacked bool
}

func (w *idEchoingWriter) Hijack() (net.Conn, *bufio.ReadWriter, error) {
	hijacker, ok := w.under.(http.Hijacker)
	if !ok {
		return nil, nil, http.ErrNotSupported
	}
	w.hijacked = true
	return hijacker.Hijack()
}

func (w *idEchoingWriter) Header() http.Header { return w.header }
func (w *idEchoingWriter) Write(b []byte) (int, error) {
	if w.status == 0 {
		w.status = http.StatusOK
	}
	return w.body.Write(b)
}

func (w *idEchoingWriter) WriteHeader(status int) {
	if w.status == 0 {
		w.status = status
	}
}

// echoingRequestIDs wraps a fake upstream's handler so its replies to JSON-RPC POSTs carry the
// request's ids (echoRequestIDs). A WebSocket upgrade and any other request go to the handler as they
// are.
func echoingRequestIDs(handler http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost || r.Header.Get("Upgrade") != "" {
			handler.ServeHTTP(w, r)
			return
		}
		request, err := io.ReadAll(r.Body)
		if err != nil {
			handler.ServeHTTP(w, r)
			return
		}
		r.Body = io.NopCloser(bytes.NewReader(request))
		buffered := &idEchoingWriter{header: w.Header(), under: w}
		handler.ServeHTTP(buffered, r)
		if buffered.hijacked {
			return
		}
		if buffered.status == 0 {
			buffered.status = http.StatusOK
		}
		reply := buffered.body.Bytes()
		if w.Header().Get(keepIDsHeader) == "" {
			reply = echoRequestIDs(request, reply)
		}
		w.Header().Del(keepIDsHeader)
		w.WriteHeader(buffered.status)
		_, _ = w.Write(reply)
	})
}

// newIDEchoingServer is httptest.NewServer for a fake upstream whose replies echo the request's ids
// (echoingRequestIDs).
func newIDEchoingServer(handler http.Handler) *httptest.Server {
	return httptest.NewServer(echoingRequestIDs(handler))
}

// nodeAnswering answers every request with a 200 and a JSON body. Served through newIDEchoingServer,
// the body goes under the ids the request carried; with underItsIDs it goes under the ids it names
// (keepIDsHeader): a node that answers under null, or under an id it was not sent.
func nodeAnswering(body string, underItsIDs bool) http.HandlerFunc {
	return func(w http.ResponseWriter, _ *http.Request) {
		if underItsIDs {
			w.Header().Set(keepIDsHeader, "true")
		}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(body))
	}
}

// upstreamAnswering is the address of a fake upstream that answers as nodeAnswering does.
func upstreamAnswering(t *testing.T, body string, underItsIDs bool) string {
	t.Helper()
	upstream := newIDEchoingServer(nodeAnswering(body, underItsIDs))
	t.Cleanup(upstream.Close)
	return upstream.URL
}
