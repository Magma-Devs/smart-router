package rpcclient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

// batchReplyNode is an HTTP node that answers every batch with reply, whatever the batch
// holds. It records the ids each batch was sent with.
func batchReplyNode(t *testing.T, reply string) (*httptest.Server, *[][]string) {
	t.Helper()
	var sent [][]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body, err := io.ReadAll(r.Body)
		if err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		var reqs []struct {
			ID json.RawMessage `json:"id"`
		}
		if err := json.Unmarshal(body, &reqs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ids := make([]string, 0, len(reqs))
		for _, req := range reqs {
			ids = append(ids, string(req.ID))
		}
		sent = append(sent, ids)
		w.Header().Set("content-type", "application/json")
		_, _ = io.WriteString(w, reply)
	}))
	t.Cleanup(srv.Close)
	return srv, &sent
}

// batchWithin runs call and fails the test when it has not returned within limit.
func batchWithin(t *testing.T, limit time.Duration, call func() error) error {
	t.Helper()
	done := make(chan error, 1)
	go func() { done <- call() }()
	select {
	case err := <-done:
		return err
	case <-time.After(limit):
		t.Fatalf("the batch call did not return within %s", limit)
		return nil
	}
}

func twoElementBatch() ([]BatchElemWithId, *string, *string) {
	var first, second string
	return []BatchElemWithId{
		{Method: "eth_blockNumber", Result: &first, ID: json.RawMessage(`1`)},
		{Method: "eth_chainId", Result: &second, ID: json.RawMessage(`2`)},
	}, &first, &second
}

// TestBatchHTTP_AnElementTheRequestDidNotSendIsDropped is MAG-6044's regression. A node
// answers a 2-element batch with 3 elements: one under an id the batch never sent, or a
// second answer to an id already answered. The client drops that element and the caller
// gets both answers: the first answer to an id is the one kept. The extra element comes
// before the batch's last answer, so a client that stops reading after as many elements
// as it sent loses that answer.
//
// BatchCall waits under a background context, so the extra element used to block its
// delivery, and the call, for good; BatchCallContext waited out its deadline and failed
// with every answer in hand.
func TestBatchHTTP_AnElementTheRequestDidNotSendIsDropped(t *testing.T) {
	const limit = 3 * time.Second
	for _, tc := range []struct {
		name  string
		reply string
	}{
		{"unknown id", `[{"jsonrpc":"2.0","id":1,"result":"0xa"},{"jsonrpc":"2.0","id":99,"result":"0xbad"},{"jsonrpc":"2.0","id":2,"result":"0xb"}]`},
		{"duplicate id", `[{"jsonrpc":"2.0","id":1,"result":"0xa"},{"jsonrpc":"2.0","id":1,"result":"0xbad"},{"jsonrpc":"2.0","id":2,"result":"0xb"}]`},
		{"unknown id last", `[{"jsonrpc":"2.0","id":1,"result":"0xa"},{"jsonrpc":"2.0","id":2,"result":"0xb"},{"jsonrpc":"2.0","id":3,"result":"0xbad"}]`},
		{"null id", `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"bad"}},{"jsonrpc":"2.0","id":2,"result":"0xb"},{"jsonrpc":"2.0","id":1,"result":"0xa"}]`},
	} {
		for _, via := range []struct {
			name string
			call func(c *Client, b []BatchElemWithId) error
		}{
			{"BatchCall", func(c *Client, b []BatchElemWithId) error { return c.BatchCall(b, false) }},
			{"BatchCallContext", func(c *Client, b []BatchElemWithId) error {
				ctx, cancel := context.WithTimeout(context.Background(), limit/2)
				defer cancel()
				return c.BatchCallContext(ctx, b, false)
			}},
		} {
			t.Run(tc.name+"/"+via.name, func(t *testing.T) {
				srv, sent := batchReplyNode(t, tc.reply)
				client, err := DialHTTP(srv.URL)
				require.NoError(t, err)
				defer client.Close()

				batch, first, second := twoElementBatch()
				err = batchWithin(t, limit, func() error { return via.call(client, batch) })
				require.NoError(t, err)
				require.Equal(t, [][]string{{"1", "2"}}, *sent)
				require.NoError(t, batch[0].Error)
				require.NoError(t, batch[1].Error)
				require.Equal(t, "0xa", *first)
				require.Equal(t, "0xb", *second)
			})
		}
	}
}

// batchCalls runs a batch through BatchCall and through BatchCallContext. The context's
// deadline is far past any test bound, so a call that waits for it fails the bound.
var batchCalls = []struct {
	name string
	call func(c *Client, b []BatchElemWithId) error
}{
	{"BatchCall", func(c *Client, b []BatchElemWithId) error { return c.BatchCall(b, false) }},
	{"BatchCallContext", func(c *Client, b []BatchElemWithId) error {
		ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
		defer cancel()
		return c.BatchCallContext(ctx, b, false)
	}},
}

// requireMissingAnswerError checks the error a batch with missing answers fails with: it
// names the counts, and carries neither the node's url nor anything from its reply.
func requireMissingAnswerError(t *testing.T, err error, text, url string) {
	t.Helper()
	require.EqualError(t, err, text)
	require.NotErrorIs(t, err, context.DeadlineExceeded)
	require.NotContains(t, err.Error(), url)
	require.NotContains(t, err.Error(), "0x")
}

// TestBatchHTTP_AMissingAnswerFailsAtOnce: a node answers a 3-element batch for 2 of its ids.
// The whole reply is in hand, so the call returns at once: the 2 answers fill their elements,
// the unanswered element carries the error, and the call returns it. BatchCall used to wait
// for good and BatchCallContext until its deadline (MAG-6044).
func TestBatchHTTP_AMissingAnswerFailsAtOnce(t *testing.T) {
	for _, via := range batchCalls {
		t.Run(via.name, func(t *testing.T) {
			srv, sent := batchReplyNode(t, `[{"jsonrpc":"2.0","id":3,"result":"0xc"},{"jsonrpc":"2.0","id":1,"result":"0xa"}]`)
			client, err := DialHTTP(srv.URL)
			require.NoError(t, err)
			defer client.Close()

			var first, second, third string
			batch := []BatchElemWithId{
				{Method: "eth_blockNumber", Result: &first, ID: json.RawMessage(`1`)},
				{Method: "eth_chainId", Result: &second, ID: json.RawMessage(`2`)},
				{Method: "eth_gasPrice", Result: &third, ID: json.RawMessage(`3`)},
			}
			err = batchWithin(t, 2*time.Second, func() error { return via.call(client, batch) })
			requireMissingAnswerError(t, err, "batch reply has no answer for 1 of 3 elements", srv.URL)
			require.Equal(t, [][]string{{"1", "2", "3"}}, *sent)
			require.NoError(t, batch[0].Error)
			require.Equal(t, "0xa", first)
			require.NoError(t, batch[2].Error)
			require.Equal(t, "0xc", third)
			require.EqualError(t, batch[1].Error, "batch reply has no answer for 1 of 3 elements")
			var nodeErr *JsonError
			require.NotErrorAs(t, batch[1].Error, &nodeErr, "a missing answer is not the node's error")
			require.Empty(t, second)
		})
	}
}

// TestBatchHTTP_ADuplicateInPlaceOfAnAnswerLeavesItMissing pins the other half: a node that
// answers one id twice and the other never has left an answer missing. The batch fails at once
// as a batch with a missing answer does, with the answer it did get kept; the duplicate never
// stands in for the missing answer. A reply with no element for any id sent fails the same way.
func TestBatchHTTP_ADuplicateInPlaceOfAnAnswerLeavesItMissing(t *testing.T) {
	for _, tc := range []struct {
		name, reply, wantErr string
		wantFirst            string
	}{
		{"duplicate", `[{"jsonrpc":"2.0","id":1,"result":"0xa"},{"jsonrpc":"2.0","id":1,"result":"0xbad"}]`, "batch reply has no answer for 1 of 2 elements", "0xa"},
		{"no id sent", `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"bad"}}]`, "batch reply has no answer for 2 of 2 elements", ""},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := batchReplyNode(t, tc.reply)
			client, err := DialHTTP(srv.URL)
			require.NoError(t, err)
			defer client.Close()

			batch, first, second := twoElementBatch()
			err = batchWithin(t, 2*time.Second, func() error { return batchCalls[1].call(client, batch) })
			requireMissingAnswerError(t, err, tc.wantErr, srv.URL)
			require.Equal(t, tc.wantFirst, *first)
			require.Empty(t, *second)
			require.EqualError(t, batch[1].Error, tc.wantErr)
		})
	}
}

// escapedID is "a<b&c" as the wire escapes it (\x5c is a backslash).
const escapedID = "\"a\x5cu003cb\x5cu0026c\""

// TestBatchHTTP_IdsMatchByValue pins id matching by JSON value. An id holding <, > or & goes
// out escaped, so a node that echoes the bytes it read answers under the escaped form; a
// caller's id may come escaped and be answered unescaped. The number 1 and the string "1"
// stay two ids. Each answer reaches its element, which keeps the id its caller gave it.
func TestBatchHTTP_IdsMatchByValue(t *testing.T) {
	for _, tc := range []struct {
		name, sentID, replyID string
	}{
		{"answered escaped", `"a<b&c"`, escapedID},
		{"sent escaped", escapedID, `"a<b&c"`},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := batchReplyNode(t, `[{"jsonrpc":"2.0","id":"1","result":"0xbad"},`+
				`{"jsonrpc":"2.0","id":1,"result":"0xa"},{"jsonrpc":"2.0","id":`+tc.replyID+`,"result":"0xb"}]`)
			client, err := DialHTTP(srv.URL)
			require.NoError(t, err)
			defer client.Close()

			var first, second string
			batch := []BatchElemWithId{
				{Method: "eth_blockNumber", Result: &first, ID: json.RawMessage(`1`)},
				{Method: "eth_chainId", Result: &second, ID: json.RawMessage(tc.sentID)},
			}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			err = batchWithin(t, 3*time.Second, func() error { return client.BatchCallContext(ctx, batch, false) })
			require.NoError(t, err)
			require.Equal(t, "0xa", first)
			require.Equal(t, "0xb", second)
			require.Equal(t, tc.sentID, string(batch[1].ID))
		})
	}
}

// TestBatchHTTP_ABatchOfOneTakesTheReplysOnlyElement pins the batch of one: its one element
// under another id is the answer to the id it sent, delivered at once. A node replies to a
// request it cannot read with a null-id error.
func TestBatchHTTP_ABatchOfOneTakesTheReplysOnlyElement(t *testing.T) {
	for _, tc := range []struct {
		name, id, reply string
		wantResult      string
		wantErr         string
	}{
		{"null-id error", `7`, `[{"jsonrpc":"2.0","id":null,"error":{"code":-32600,"message":"invalid request"}}]`, "", "invalid request"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			srv, _ := batchReplyNode(t, tc.reply)
			client, err := DialHTTP(srv.URL)
			require.NoError(t, err)
			defer client.Close()

			var result string
			batch := []BatchElemWithId{{Method: "eth_blockNumber", Result: &result, ID: json.RawMessage(tc.id)}}
			ctx, cancel := context.WithTimeout(context.Background(), 2*time.Second)
			defer cancel()
			start := time.Now()
			err = batchWithin(t, 3*time.Second, func() error { return client.BatchCallContext(ctx, batch, false) })
			require.NoError(t, err)
			require.Less(t, time.Since(start), time.Second)
			if tc.wantErr != "" {
				require.ErrorContains(t, batch[0].Error, tc.wantErr)
			} else {
				require.NoError(t, batch[0].Error)
			}
			require.Equal(t, tc.wantResult, result)
		})
	}
}

// echoBatchNode answers each request of a batch with its method as the result, under the id
// the request carried, and records the ids it received.
func echoBatchNode(t *testing.T) (*httptest.Server, *[][]string) {
	t.Helper()
	var sent [][]string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var reqs []struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		if err := json.NewDecoder(r.Body).Decode(&reqs); err != nil {
			http.Error(w, err.Error(), http.StatusBadRequest)
			return
		}
		ids := make([]string, 0, len(reqs))
		answers := make([]json.RawMessage, 0, len(reqs))
		for _, req := range reqs {
			ids = append(ids, string(req.ID))
			answers = append(answers, json.RawMessage(`{"jsonrpc":"2.0","id":`+string(req.ID)+`,"result":"`+req.Method+`"}`))
		}
		sent = append(sent, ids)
		w.Header().Set("content-type", "application/json")
		_ = json.NewEncoder(w).Encode(answers)
	}))
	t.Cleanup(srv.Close)
	return srv, &sent
}

// TestBatchHTTP_IdsEqualByValueGoOutAsTwo: a caller gives two elements ids that differ only in
// their encoding, "a" and "\u0061". Replies match ids by value, so the second element goes out
// under an id of its own, as a repeated id does, and each element gets its own answer at once.
// Sent as they came, the two ids took one answer between them: it filled the second element,
// and the call waited for an answer that could not come.
func TestBatchHTTP_IdsEqualByValueGoOutAsTwo(t *testing.T) {
	for _, via := range batchCalls {
		t.Run(via.name, func(t *testing.T) {
			srv, sent := echoBatchNode(t)
			client, err := DialHTTP(srv.URL)
			require.NoError(t, err)
			defer client.Close()

			var first, second string
			batch := []BatchElemWithId{
				{Method: "m_first", Result: &first, ID: json.RawMessage(`"a"`)},
				{Method: "m_second", Result: &second, ID: json.RawMessage(`"\u0061"`)},
			}
			err = batchWithin(t, 2*time.Second, func() error { return via.call(client, batch) })
			require.NoError(t, err)
			require.Equal(t, "m_first", first)
			require.Equal(t, "m_second", second)
			require.Len(t, *sent, 1)
			require.Len(t, (*sent)[0], 2)
			require.Equal(t, `"a"`, (*sent)[0][0])
			require.NotEqual(t, batchIDKey(json.RawMessage((*sent)[0][0])), batchIDKey(json.RawMessage((*sent)[0][1])))
			require.Equal(t, `"\u0061"`, string(batch[1].ID), "the caller's element keeps its id")
		})
	}
}
