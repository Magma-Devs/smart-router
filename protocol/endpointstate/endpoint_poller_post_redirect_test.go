package endpointstate

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"sync"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// Tron's REST collection is POST-typed, so its block poll (GET_BLOCKNUM, POST /wallet/getnowblock) is
// a read sent by POST. Behind a 307 or 308 to the url's own site it is followed, sent again with its
// method and body, as a relay's POST read is; behind a 302 it is not, and the poll fails as that
// relay gets no answer (routersession.RedirectsSameSite, MAG-5254). On main Go followed both.
func TestEndpointPoller_TronsPOSTPollFollowsASameSite307_MAG5254(t *testing.T) {
	var mu sync.Mutex
	var hits int
	var method, body string
	node := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		read, _ := io.ReadAll(r.Body)
		mu.Lock()
		hits++
		method, body = r.Method, string(read)
		mu.Unlock()
		_, _ = w.Write([]byte(`{"blockID":"0000000004a6f1c0","block_header":{"raw_data":{"number":77000000}}}`))
	}))
	t.Cleanup(node.Close)
	received := func() (int, string, string) {
		mu.Lock()
		defer mu.Unlock()
		return hits, method, body
	}
	// poller polls a url that answers every request with status to the node, on the same hostname.
	poller := func(t *testing.T, status int) *EndpointPoller {
		t.Helper()
		origin := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			http.Redirect(w, r, node.URL+r.URL.Path, status)
		}))
		t.Cleanup(origin.Close)
		connection, err := routersession.NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: origin.URL}, 1, spectypes.APIInterfaceRest)
		require.NoError(t, err)
		t.Cleanup(func() { _ = connection.Close() })
		return NewEndpointPoller(
			&routersession.Endpoint{NetworkAddress: origin.URL, Enabled: true},
			connection,
			newRealChainParser(t, "TRX", spectypes.APIInterfaceRest, "../chainlib/testdata"),
			"TRX",
			spectypes.APIInterfaceRest,
		)
	}

	for _, status := range []int{http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status)+" to the url's own site is followed", func(t *testing.T) {
			before, _, _ := received()
			block, err := poller(t, status).FetchLatestBlockNum(context.Background())
			require.NoError(t, err)
			require.Equal(t, int64(77000000), block)
			hits, method, body := received()
			require.Equal(t, before+1, hits)
			require.Equal(t, http.MethodPost, method)
			require.JSONEq(t, `{}`, body, "the hop carries the poll's body")
		})
	}

	t.Run("Found is not followed and fails the poll", func(t *testing.T) {
		before, _, _ := received()
		_, err := poller(t, http.StatusFound).FetchLatestBlockNum(context.Background())
		require.Error(t, err)
		var statusErr *routersession.HTTPStatusError
		require.True(t, errors.As(err, &statusErr), "the redirect is the upstream's status: %v", err)
		require.Equal(t, http.StatusFound, statusErr.StatusCode)
		hits, _, _ := received()
		require.Equal(t, before, hits, "the place the redirect points to is never asked")
	})
}
