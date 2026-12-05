package routersession

import (
	"context"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// A request marked NoRedirects gets the node url's redirect as its reply, and the place it points to
// is never asked (rulebook Part V row 11, MAG-5254 item 8): the REST sender marks every request. Any
// other request follows a redirect, as Go's client does by default.
func TestDoHTTPRequest_NoRedirectsGetsTheRedirectItself(t *testing.T) {
	var targetHits atomic.Int32
	target := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, _ *http.Request) {
		targetHits.Add(1)
		_, _ = w.Write([]byte(`{"moved":true}`))
	}))
	t.Cleanup(target.Close)
	redirecting := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		http.Redirect(w, r, target.URL+"/elsewhere", http.StatusFound)
	}))
	t.Cleanup(redirecting.Close)

	connection, err := NewDirectRPCConnection(context.Background(), common.NodeUrl{Url: redirecting.URL}, 1, "rest")
	require.NoError(t, err)
	t.Cleanup(func() { _ = connection.Close() })
	doer, ok := connection.(HTTPDirectRPCDoer)
	require.True(t, ok)

	response, err := doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodGet, URL: redirecting.URL + "/blocks/1", NoRedirects: true})
	require.NoError(t, err)
	require.Equal(t, http.StatusFound, response.StatusCode, "the redirect is the reply")
	require.Equal(t, target.URL+"/elsewhere", http.Header(response.Headers).Get("Location"))
	require.Zero(t, targetHits.Load(), "the place it points to is never asked")

	response, err = doer.DoHTTPRequest(context.Background(), HTTPRequestParams{Method: http.MethodGet, URL: redirecting.URL + "/blocks/1"})
	require.NoError(t, err)
	require.Equal(t, http.StatusOK, response.StatusCode, "an unmarked request follows it")
	require.EqualValues(t, 1, targetHits.Load())
}
