package rpcclient

import (
	"context"
	"io"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"testing/iotest"
	"time"

	"github.com/goccy/go-json"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

type responseBodyTransport struct {
	status int
	body   *trackedResponseBody
}

func (rt responseBodyTransport) RoundTrip(*http.Request) (*http.Response, error) {
	return &http.Response{
		StatusCode: rt.status,
		Status:     http.StatusText(rt.status),
		Header:     http.Header{"Retry-After": {"120"}},
		Body:       rt.body,
	}, nil
}

type trackedResponseBody struct {
	io.Reader
	closes int
}

func (b *trackedResponseBody) Close() error {
	b.closes++
	return nil
}

func TestHTTPRequestClosesRejectedResponseBody(t *testing.T) {
	for _, tc := range []struct {
		name        string
		status      int
		strict      bool
		want        error
		readFailure bool
	}{
		{"rate limited", http.StatusTooManyRequests, false, common.StatusCodeError429, false},
		{"gateway timeout", http.StatusGatewayTimeout, false, common.StatusCodeError504, false},
		{"strict status", http.StatusBadGateway, true, common.StatusCodeErrorStrict, false},
		{"JSON-RPC status", http.StatusBadGateway, false, nil, false},
		{"JSON-RPC status with unreadable body", http.StatusBadGateway, false, nil, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			body := &trackedResponseBody{Reader: strings.NewReader("upstream unavailable")}
			if tc.readFailure {
				body.Reader = iotest.ErrReader(io.ErrUnexpectedEOF)
			}
			hc := &httpConn{
				url: "http://upstream.example",
				client: &http.Client{Transport: responseBodyTransport{
					status: tc.status,
					body:   body,
				}},
			}
			result, err := hc.doRequest(context.Background(), nil, true, tc.strict)
			require.Nil(t, result)
			require.Error(t, err)
			if tc.want != nil {
				require.ErrorIs(t, err, tc.want)
			} else {
				var httpErr HTTPError
				require.ErrorAs(t, err, &httpErr)
				require.Equal(t, tc.status, httpErr.StatusCode)
				if tc.readFailure {
					require.Empty(t, httpErr.Body)
				} else {
					require.Equal(t, "upstream unavailable", string(httpErr.Body))
				}
			}
			if tc.status == http.StatusTooManyRequests {
				delay, ok := common.RetryAfterFrom(err)
				require.True(t, ok)
				require.Equal(t, 2*time.Minute, delay)
			}
			require.Equal(t, 1, body.closes, "the error returns no body, so the caller cannot release it")
		})
	}
}

func TestHTTPRequestHandsAcceptedBodyToCaller(t *testing.T) {
	for _, status := range []int{http.StatusOK, http.StatusBadGateway} {
		t.Run(http.StatusText(status), func(t *testing.T) {
			body := &trackedResponseBody{Reader: strings.NewReader("upstream response")}
			hc := &httpConn{
				url: "http://upstream.example",
				client: &http.Client{Transport: responseBodyTransport{
					status: status,
					body:   body,
				}},
			}
			result, err := hc.doRequest(context.Background(), nil, false, false)
			require.NoError(t, err)
			require.Zero(t, body.closes, "the caller still needs to consume the body")
			got, err := io.ReadAll(result)
			require.NoError(t, err)
			require.Equal(t, "upstream response", string(got))
			require.NoError(t, result.Close())
			require.Equal(t, 1, body.closes)
		})
	}
}

// A rejected body left open occupies the transport's only connection slot. The next
// healthy reply must still be reachable through the same RPC client after a 429.
func TestHTTPRateLimitDoesNotOccupyConnectionSlot(t *testing.T) {
	for _, mode := range []string{"single", "batch"} {
		t.Run(mode, func(t *testing.T) {
			var requests atomic.Int32
			server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if requests.Add(1) == 1 {
					w.Header().Set("Retry-After", "120")
					w.Header().Set("Content-Length", "100")
					w.WriteHeader(http.StatusTooManyRequests)
					_, _ = io.WriteString(w, "rate limited")
					w.(http.Flusher).Flush()
					// A refusal must release the slot without waiting for the rest of
					// a slow upstream body. Closing it also disconnects this request.
					<-r.Context().Done()
					return
				}
				reply := `{"jsonrpc":"2.0","id":1,"result":"0x10"}`
				if mode == "batch" {
					reply = "[" + reply + "]"
				}
				_, _ = io.WriteString(w, reply)
			}))
			t.Cleanup(server.Close)
			transport := &http.Transport{MaxConnsPerHost: 1}
			t.Cleanup(transport.CloseIdleConnections)
			client, err := DialHTTPWithClient(server.URL, &http.Client{Transport: transport})
			require.NoError(t, err)
			t.Cleanup(client.Close)
			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()
			id := json.RawMessage(`1`)
			call := func() (json.RawMessage, error) {
				if mode == "batch" {
					var result json.RawMessage
					batch := []BatchElemWithId{{Method: "eth_blockNumber", ID: id, Result: &result}}
					if err := client.BatchCallContext(ctx, batch, false); err != nil {
						return nil, err
					}
					return result, batch[0].Error
				}
				result, err := client.CallContext(ctx, id, "eth_blockNumber", []interface{}{}, true, false)
				if err != nil {
					return nil, err
				}
				return result.Result, nil
			}
			_, err = call()
			require.ErrorIs(t, err, common.StatusCodeError429)
			_, ok := common.RetryAfterFrom(err)
			require.True(t, ok)
			result, err := call()
			require.NoError(t, err, "an abandoned rate-limit body must not block a later request")
			require.Equal(t, json.RawMessage(`"0x10"`), result)
			require.Equal(t, int32(2), requests.Load())
		})
	}
}
