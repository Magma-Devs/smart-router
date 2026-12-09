package routersession

import (
	"context"
	"errors"
	"net"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// closedAddress is a 127.0.0.1 address nothing listens on: a dial to it is refused.
func closedAddress(t *testing.T) string {
	t.Helper()
	listener, err := net.Listen("tcp", "127.0.0.1:0")
	require.NoError(t, err)
	address := listener.Addr().String()
	require.NoError(t, listener.Close())
	return address
}

// A request a server received and answered with a redirect, whose next hop's dial was refused, ends
// with an error marked ErrFailedAfterRedirect: the refused dial was the redirect's, so a server had
// the request (MAG-5256). A request whose own dial was refused is not marked, a url with a password
// included (Go writes it as "***" in its error), and a redirect to a server that answers is no error.
func TestHTTPDirectRPCConnection_AFailureAfterARedirectIsMarked(t *testing.T) {
	dead := "http://" + closedAddress(t) + "/moved"
	answering := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0x1"}`))
	}))
	t.Cleanup(answering.Close)
	redirecting := func(status int, location string) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", location)
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	send := func(t *testing.T, nodeURL string) error {
		t.Helper()
		connection, err := NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: nodeURL}, 1, "jsonrpc")
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		_, err = connection.SendRequest(context.Background(), []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x01"]}`), nil)
		return err
	}

	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusSeeOther, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status)+" then a refused dial", func(t *testing.T) {
			err := send(t, redirecting(status, dead))
			require.Error(t, err)
			require.ErrorIs(t, err, ErrFailedAfterRedirect)
			var opErr *net.OpError
			require.ErrorAs(t, err, &opErr, "the hop's own error is still in the chain")
			require.Equal(t, "dial", opErr.Op)
		})
	}
	t.Run("a refused dial of the request itself", func(t *testing.T) {
		err := send(t, dead)
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrFailedAfterRedirect)
	})
	t.Run("a refused dial of a url with a password", func(t *testing.T) {
		err := send(t, "http://user:secret@"+strings.TrimPrefix(dead, "http://"))
		require.Error(t, err)
		require.NotErrorIs(t, err, ErrFailedAfterRedirect)
		require.NotContains(t, err.Error(), "secret")
	})
	t.Run("a redirect to a server that answers", func(t *testing.T) {
		require.NoError(t, send(t, redirecting(http.StatusTemporaryRedirect, answering.URL)))
	})
	require.False(t, errors.Is(nil, ErrFailedAfterRedirect))
}

// A write's answer from a later hop of a redirect is the write's own only when every hop on the way
// was a 307 or a 308, after which Go's client sends the same method and body on (MAG-5256, MAG-5254:
// a write follows a same-site 307 or 308, Avi 2026-12-08). After a 301, 302 or 303 on the way the next
// hop got a GET without the body, so its answer says nothing of the transaction: the send ends with
// ErrFailedAfterRedirect. A read takes any hop's answer, as before.
func TestHTTPDirectRPCConnection_AWritesAnswerAfterARedirect(t *testing.T) {
	const write = `{"jsonrpc":"2.0","id":1,"method":"eth_sendRawTransaction","params":["0x01"]}`
	type arrival struct{ method, body string }
	arrivals := make(chan arrival, 8)
	answering := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		body := make([]byte, 512)
		n, _ := r.Body.Read(body)
		arrivals <- arrival{r.Method, string(body[:n])}
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":"0xabc"}`))
	}))
	t.Cleanup(answering.Close)
	redirecting := func(status int, location string) string {
		server := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", location)
			w.WriteHeader(status)
		}))
		t.Cleanup(server.Close)
		return server.URL
	}
	send := func(t *testing.T, ctx context.Context, nodeURL string) (*DirectRPCResponse, error) {
		t.Helper()
		connection, err := NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: nodeURL}, 1, "jsonrpc")
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		return connection.SendRequest(ctx, []byte(write), nil)
	}
	drain := func() {
		for len(arrivals) > 0 {
			<-arrivals
		}
	}

	for _, c := range []struct {
		name string
		hops []int // the redirects on the way to the answering server, first hop first
		kept bool  // every hop kept the request: the answer is the write's own
	}{
		{"307", []int{http.StatusTemporaryRedirect}, true},
		{"308", []int{http.StatusPermanentRedirect}, true},
		{"308 then 307", []int{http.StatusPermanentRedirect, http.StatusTemporaryRedirect}, true},
		{"301", []int{http.StatusMovedPermanently}, false},
		{"302", []int{http.StatusFound}, false},
		{"303", []int{http.StatusSeeOther}, false},
		{"307 then 303", []int{http.StatusTemporaryRedirect, http.StatusSeeOther}, false},
		{"303 then 307", []int{http.StatusSeeOther, http.StatusTemporaryRedirect}, false},
	} {
		t.Run(c.name, func(t *testing.T) {
			target := answering.URL
			for i := len(c.hops) - 1; i >= 0; i-- {
				target = redirecting(c.hops[i], target)
			}
			drain()
			reply, err := send(t, WithWriteRequest(context.Background()), target)
			got := <-arrivals
			if c.kept {
				require.NoError(t, err)
				require.Equal(t, http.StatusOK, reply.StatusCode)
				require.Equal(t, http.MethodPost, got.method, "the same method went on")
				require.Equal(t, write, got.body, "the same body went on")
				return
			}
			require.ErrorIs(t, err, ErrFailedAfterRedirect, "the answer is a later hop's, about another request")
			require.Equal(t, http.MethodGet, got.method, "Go turned the POST into a GET")

			// A read takes the later hop's answer, as before.
			drain()
			reply, err = send(t, context.Background(), target)
			<-arrivals
			require.NoError(t, err)
			require.Equal(t, http.StatusOK, reply.StatusCode)
		})
	}
}
