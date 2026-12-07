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
