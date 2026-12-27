package rpcclient

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestDialHTTP_ARedirectIsNeverTheAnswer_MAG5248 sends a call through the client the JSON-RPC and
// Tendermint RPC proxies send the router's checks with, to a url that answers a redirect whose body is
// a well-formed JSON-RPC reply. The redirect is not followed, and the call ends on it as an HTTPError,
// on either proxy: a Tendermint call (isJsonRPC false) used to read the redirect's body as the url's
// answer, since only a JSON-RPC call ended on a status outside 2xx (rulebook R-A; MAG-5248 round 3).
func TestDialHTTP_ARedirectIsNeverTheAnswer_MAG5248(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"from":"target"}}`))
	}))
	t.Cleanup(target.Close)

	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
			w.Header().Set("Location", target.URL)
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(status)
			_, _ = w.Write([]byte(`{"jsonrpc":"2.0","id":1,"result":{"from":"redirect"}}`))
		}))
		t.Cleanup(origin.Close)
		client, err := DialHTTP(origin.URL)
		require.NoError(t, err)
		t.Cleanup(client.Close)

		for _, isJsonRPC := range []bool{true, false} {
			reply, err := client.CallContext(context.Background(), []byte("1"), "status", []interface{}{}, isJsonRPC, false)
			require.Nil(t, reply, "status %d, isJsonRPC %v: a redirect is never the answer", status, isJsonRPC)
			var httpErr HTTPError
			require.True(t, errors.As(err, &httpErr), "status %d, isJsonRPC %v: %v", status, isJsonRPC, err)
			require.Equal(t, status, httpErr.StatusCode)
		}
	}
	require.Zero(t, targetHits.Load(), "no redirect is followed")
}
