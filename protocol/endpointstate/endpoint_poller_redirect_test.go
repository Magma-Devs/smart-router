package endpointstate

import (
	"context"
	"errors"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// A REST poll follows a redirect as a relay's read does, to the configured url's own site only
// (routersession.RedirectsSameSite, MAG-5254), and a redirect it did not follow fails the poll: a url
// whose relays get no answer for one must not pass its polls and flap back into rotation.
func TestEndpointPoller_RESTPollFollowsRedirectsAsARelayRead(t *testing.T) {
	t.Run("every REST poll follows redirects as a read does", func(t *testing.T) {
		conn := &recordingConnection{
			url:      "https://vendor.example/api/v3",
			respBody: []byte(`{"last":{"workchain":-1,"seqno":88713185,"root_hash":"xfHBPEGmJ6HXvCkYgqBxUdn+MGi9ijSkoh/8pKoVnqY="}}`),
		}
		block, err := newTONTPoller(t, conn, "/v3").FetchLatestBlockNum(context.Background())
		require.NoError(t, err)
		require.Equal(t, int64(88713185), block)
		require.Len(t, conn.httpCalls, 1)
		require.Equal(t, routersession.RedirectsSameSite, conn.httpCalls[0].Redirects)
	})

	for _, status := range []int{http.StatusMovedPermanently, http.StatusFound, http.StatusTemporaryRedirect, http.StatusPermanentRedirect} {
		t.Run(http.StatusText(status)+" not followed fails the poll", func(t *testing.T) {
			conn := &recordingConnection{
				url:        "https://vendor.example/api/v3",
				statusCode: status,
				respBody:   []byte(`{"last":{"workchain":-1,"seqno":88713185}}`),
			}
			_, err := newTONTPoller(t, conn, "/v3").FetchLatestBlockNum(context.Background())
			require.Error(t, err, "a redirect is no answer, whatever its body")
			var statusErr *routersession.HTTPStatusError
			require.True(t, errors.As(err, &statusErr), "the redirect is the upstream's status: %v", err)
			require.Equal(t, status, statusErr.StatusCode)
		})
	}
}
