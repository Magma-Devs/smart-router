package chainlib

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// MAG-4524. A DELETE used to get 204 and an empty body from the shared listener setup, before any
// route ran: the caller was told it was done when nothing ran. It is now refused with 405 at every
// path, and nothing is relayed:
//   - JSON-RPC answers it, and a PUT and a PATCH, the way it answers a GET without a WebSocket
//     upgrade: Allow: POST, the only method it serves outside the upgrade (rulebook Part IV,
//     section 1). A PUT and a PATCH used to get fiber's Allow of every routed method.
//   - Tendermint RPC answers it the way fiber answers a PUT: an Allow of the methods it serves.
//
// No Allow advertises DELETE. OPTIONS, the CORS preflight, keeps its 204. The body of each 405 is
// the router's own JSON-RPC error (MAG-5247): REQUEST_REFUSED, id null (the body is not read), and the
// guid Router-Guid carries; fiber's plain text "Method Not Allowed" is gone.
func TestListeners_ADeleteIsRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()

	send := func(t *testing.T, method, url string) (status int, allow, body string) {
		t.Helper()
		req, err := http.NewRequestWithContext(ctx, method, url, strings.NewReader(`{}`))
		require.NoError(t, err)
		req.Header.Set("Content-Type", "application/json")
		resp, err := http.DefaultClient.Do(req)
		require.NoError(t, err)
		raw, err := io.ReadAll(resp.Body)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())
		if resp.StatusCode == http.StatusMethodNotAllowed {
			requireJSONRPCRouterRefusal(t, resp.Header, raw, method)
		}
		return resp.StatusCode, resp.Header.Get("Allow"), string(raw)
	}
	paths := []string{"/", "/some/other/path", "/status", "/ws", "/websocket", common.DEFAULT_HEALTH_PATH}

	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
		relay := &recordingRelaySender{send: answeringWith(nil, nil)}
		addr := serveGoldenListener(t, ctx, apiInterface, relay)
		for _, path := range paths {
			t.Run(apiInterface+" "+path, func(t *testing.T) {
				status, allow, body := send(t, http.MethodDelete, "http://"+addr+path)
				putStatus, putAllow, putBody := send(t, http.MethodPut, "http://"+addr+path)
				patchStatus, patchAllow, patchBody := send(t, http.MethodPatch, "http://"+addr+path)

				require.Equal(t, http.StatusMethodNotAllowed, status, "a DELETE is refused, not answered done")
				require.Equal(t, http.StatusMethodNotAllowed, putStatus, "a PUT is still refused")
				require.Equal(t, http.StatusMethodNotAllowed, patchStatus, "a PATCH is still refused")
				require.NotContains(t, putAllow, http.MethodDelete, "a PUT's Allow does not advertise DELETE")
				require.NotContains(t, patchAllow, http.MethodDelete, "a PATCH's Allow does not advertise DELETE")
				require.NotContains(t, allow, http.MethodDelete)
				switch apiInterface {
				case spectypes.APIInterfaceJsonRPC:
					for method, reply := range map[string][2]string{
						http.MethodDelete: {allow, body},
						http.MethodPut:    {putAllow, putBody},
						http.MethodPatch:  {patchAllow, patchBody},
					} {
						require.Equal(t, fiber.MethodPost, reply[0], "%s: the only method served outside the upgrade", method)
						require.Equal(t, "This endpoint does not serve HTTP "+method+".", gjson.Get(reply[1], "error.message").String(), method)
					}
				case spectypes.APIInterfaceTendermintRPC:
					require.Equal(t, putAllow, allow, "refused as a PUT is")
					require.Equal(t, "GET, HEAD, POST", allow, "the methods the listener serves")
					require.Equal(t, gjson.Get(putBody, "error.code").Raw, gjson.Get(body, "error.code").Raw)
				}

				calls := len(relay.sends())
				require.Zero(t, calls, "nothing is relayed")

				optionsStatus, _, _ := send(t, http.MethodOptions, "http://"+addr+path)
				require.Equal(t, http.StatusNoContent, optionsStatus, "the CORS preflight keeps its 204")
			})
		}
	}
}

// requireJSONRPCRouterRefusal asserts body is the router's own refusal of the request as a whole
// (MAG-5247): a JSON-RPC error object with REQUEST_REFUSED's code, id null, router_error in
// error.data, and the guid that Router-Guid carries.
func requireJSONRPCRouterRefusal(t *testing.T, header http.Header, body []byte, msgAndArgs ...any) {
	t.Helper()
	require.True(t, gjson.ValidBytes(body), "%s: %v", body, msgAndArgs)
	require.Equal(t, "2.0", gjson.GetBytes(body, "jsonrpc").String(), msgAndArgs...)
	require.Equal(t, "null", gjson.GetBytes(body, "id").Raw, msgAndArgs...)
	require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(body, "error.code").Int(), msgAndArgs...)
	require.Equal(t, RouterReplyRequestRefused.Name, gjson.GetBytes(body, "error.data.router_error").String(), msgAndArgs...)
	guid := header.Get(common.GUID_HEADER_NAME)
	require.NotEmpty(t, guid, msgAndArgs...)
	require.Equal(t, guid, gjson.GetBytes(body, "error.data.guid").String(), msgAndArgs...)
}

// requireJSONRPCRouterReply asserts body is one router reply on JSON-RPC or Tendermint RPC (MAG-5247):
// a JSON-RPC 2.0 error object under id wantID with code's code, router_error in error.data, and the
// guid that Router-Guid carries, and nothing else in error.data. It returns the sentence.
func requireJSONRPCRouterReply(t *testing.T, header http.Header, body []byte, wantID string, code RouterReplyCode) string {
	t.Helper()
	require.True(t, gjson.ValidBytes(body), "%s", body)
	require.Equal(t, "2.0", gjson.GetBytes(body, "jsonrpc").String(), "%s", body)
	require.Equal(t, wantID, gjson.GetBytes(body, "id").Raw, "%s", body)
	require.Equal(t, int64(code.Code), gjson.GetBytes(body, "error.code").Int(), "%s", body)
	guid := header.Get(common.GUID_HEADER_NAME)
	require.NotEmpty(t, guid, "%s", body)
	require.JSONEq(t, `{"router_error":"`+code.Name+`","guid":"`+guid+`"}`, gjson.GetBytes(body, "error.data").Raw, "%s", body)
	return gjson.GetBytes(body, "error.message").String()
}
