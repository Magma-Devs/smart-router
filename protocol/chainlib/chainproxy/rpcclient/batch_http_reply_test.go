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

// TestBatchHTTP_ADuplicateInPlaceOfAnAnswerLeavesItMissing pins the other half: a node that
// answers one id twice and the other never has left an answer missing. The batch fails as a
// batch with a missing answer does, once its context ends, with the answer it did get kept;
// the duplicate never stands in for the missing answer.
func TestBatchHTTP_ADuplicateInPlaceOfAnAnswerLeavesItMissing(t *testing.T) {
	srv, _ := batchReplyNode(t, `[{"jsonrpc":"2.0","id":1,"result":"0xa"},{"jsonrpc":"2.0","id":1,"result":"0xbad"}]`)
	client, err := DialHTTP(srv.URL)
	require.NoError(t, err)
	defer client.Close()

	batch, first, second := twoElementBatch()
	err = batchWithin(t, 3*time.Second, func() error {
		ctx, cancel := context.WithTimeout(context.Background(), 300*time.Millisecond)
		defer cancel()
		return client.BatchCallContext(ctx, batch, false)
	})
	require.ErrorContains(t, err, "partial batches response")
	require.ErrorIs(t, err, context.DeadlineExceeded)
	require.Equal(t, "0xa", *first)
	require.Empty(t, *second)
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
