package chainlib

import (
	"context"
	"io"
	"net/http"
	"strings"
	"testing"

	"github.com/gofiber/fiber/v2"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/chainlibtest/fixture"
	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
	"github.com/tidwall/gjson"
)

// pathOnlyCollections is Avalanche's JSON-RPC shape: a root collection the spec switches off and every
// served collection on an internal path, one of them with an add-on beside it.
func pathOnlyCollections() []*spectypes.ApiCollection {
	collection := func(path, addon string, enabled bool, names ...string) *spectypes.ApiCollection {
		apis := make([]*spectypes.Api, 0, len(names))
		for _, name := range names {
			apis = append(apis, &spectypes.Api{Name: name, Enabled: true})
		}
		return &spectypes.ApiCollection{
			Enabled:        enabled,
			CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceJsonRPC, InternalPath: path, Type: http.MethodPost, AddOn: addon},
			Apis:           apis,
		}
	}
	return []*spectypes.ApiCollection{
		collection("", "", false, "eth_blockNumber"),
		collection("/C/rpc", "", true, "eth_blockNumber"),
		collection("/C/rpc", "debug", true, "debug_traceTransaction"),
		collection("/P", "", true, "platform.getHeight"),
	}
}

func jsonRPCRequestFor(method string) []byte {
	return []byte(`{"jsonrpc":"2.0","id":7,"method":"` + method + `","params":[]}`)
}

// MAG-5247, Part I section 1 "Unknown methods" and R-C: a method the spec does not list is relayed as
// a read on every path a collection serves, as on main, and a method the spec lists goes to the path
// that lists it. Sent on no path of a spec whose collections all sit on internal paths, an unlisted
// method matches no single one: refused before any provider is asked, with 400 and REQUEST_REFUSED's
// code (never main's 200 / -32601), the paths named. A spec with one internal path sends it there.
func TestJSONRPCParser_AnUnlistedMethodIsRelayedOnEveryServedPath(t *testing.T) {
	parser := parserFor(t, spectypes.APIInterfaceJsonRPC, pathOnlyCollections())
	unlisted := jsonRPCRequestFor("zz_not_in_the_spec")

	for _, path := range []string{"/C/rpc", "/P"} {
		msg, err := parser.ParseMsg(path, unlisted, http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err, "an unlisted method on %s is relayed", path)
		require.Equal(t, DefaultApiName+"zz_not_in_the_spec", msg.GetApi().Name, "as a Default- api: a read")
		require.Equal(t, path, msg.GetApiCollection().CollectionData.InternalPath, "on the path it was sent to")
	}

	for _, path := range []string{"/", "/elsewhere"} {
		t.Run(path, func(t *testing.T) {
			msg, err := parser.ParseMsg(path, jsonRPCRequestFor("platform.getHeight"), http.MethodPost, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err, "a method the spec lists is relayed")
			require.Equal(t, "/P", msg.GetApiCollection().CollectionData.InternalPath, "on the path that lists it")

			_, err = parser.ParseMsg(path, unlisted, http.MethodPost, nil, extensionslib.ExtensionInfo{})
			var notServed *JSONRPCPathNotServedError
			require.ErrorAs(t, err, &notServed, "an unlisted method on %s matches no single path", path)
			require.ErrorIs(t, err, common.APINotSupportedError)
			require.Equal(t, []string{"/C/rpc", "/P"}, notServed.Served, "the base collections' paths, the switched-off root and the add-on left out")

			reply := jsonRPCFailedRelayReply(nil, err, "42", unlisted, false, nil)
			require.Equal(t, http.StatusBadRequest, reply.status, "%s", reply.body)
			require.Equal(t, int64(RouterReplyRequestRefused.Code), gjson.GetBytes(reply.body, "error.code").Int(), "%s", reply.body)
			require.Equal(t, "This path is not served: send the request to one of /C/rpc, /P.", gjson.GetBytes(reply.body, "error.message").String())
			require.Equal(t, "REQUEST_REFUSED", gjson.GetBytes(reply.body, "error.data.router_error").String())
			require.Equal(t, "7", gjson.GetBytes(reply.body, "id").Raw)
			require.Equal(t, http.StatusBadRequest, JSONRPCFailedRelayStatus(nil, err), "relay_end records the same status")
		})
	}

	t.Run("a spec with a root collection relays an unlisted method on any path", func(t *testing.T) {
		collections := pathOnlyCollections()
		collections[0].Enabled = true
		rooted := parserFor(t, spectypes.APIInterfaceJsonRPC, collections)
		for _, path := range []string{"/", "/elsewhere"} {
			msg, err := rooted.ParseMsg(path, unlisted, http.MethodPost, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err, path)
			require.Equal(t, DefaultApiName+"zz_not_in_the_spec", msg.GetApi().Name)
			require.Empty(t, msg.GetApiCollection().CollectionData.InternalPath, "on the root collection")
		}
	})

	t.Run("a one-path spec relays an unlisted method on its path", func(t *testing.T) {
		onePath := parserFor(t, spectypes.APIInterfaceJsonRPC, pathOnlyCollections()[3:])
		for _, path := range []string{"/", "/elsewhere", "/P"} {
			for _, method := range []string{"zz_not_in_the_spec", "platform.getHeight"} {
				msg, err := onePath.ParseMsg(path, jsonRPCRequestFor(method), http.MethodPost, nil, extensionslib.ExtensionInfo{})
				require.NoError(t, err, "%s on %s", method, path)
				require.Equal(t, "/P", msg.GetApiCollection().CollectionData.InternalPath, "%s on %s goes to the one path", method, path)
			}
		}
		msg, err := onePath.ParseMsg("/", unlisted, http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		require.Equal(t, DefaultApiName+"zz_not_in_the_spec", msg.GetApi().Name, "as a Default- api: a read")
	})

	t.Run("a spec switched off serves no path", func(t *testing.T) {
		chainParser, err := NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		spec := fixture.CreateMockSpec()
		spec.ApiCollections = pathOnlyCollections()
		spec.Enabled = false
		chainParser.SetSpec(spec)
		_, err = chainParser.ParseMsg("/C/rpc", unlisted, http.MethodPost, nil, extensionslib.ExtensionInfo{})
		var notServed *JSONRPCPathNotServedError
		require.ErrorAs(t, err, &notServed)
		require.Empty(t, notServed.Served)
		reply := jsonRPCFailedRelayReply(nil, err, "42", unlisted, false, nil)
		require.Equal(t, http.StatusBadRequest, reply.status, "%s", reply.body)
		require.Equal(t, "This router serves no JSON-RPC request for this chain.", gjson.GetBytes(reply.body, "error.message").String())
	})
}

// MAG-5247, Part IV J1 and J2: a Tendermint request that names no method is refused before any
// provider is asked, with 400. A GET of the root names no method: REQUEST_REFUSED's code under
// "id": -1. A POST with no body reaches the parser the same way, but an empty body is not JSON: the
// parse error, -32700, under id null.
func TestTendermintRPCListener_ARequestThatNamesNoMethodIsRefused(t *testing.T) {
	if !rand.Initialized() {
		rand.InitRandomSeed()
	}
	tendermintParser := parserFor(t, spectypes.APIInterfaceTendermintRPC, []*spectypes.ApiCollection{{
		Enabled:        true,
		CollectionData: spectypes.CollectionData{ApiInterface: spectypes.APIInterfaceTendermintRPC},
		Apis:           []*spectypes.Api{{Name: "status", Enabled: true}},
	}})
	for _, tc := range []struct {
		name, method, path, body string
		code                     int64
		id, sentence             string
	}{
		{"a GET of the root", http.MethodGet, "/", "", int64(RouterReplyRequestRefused.Code), "-1", "Every request must name a method."},
		{"a GET of the root with a query", http.MethodGet, "/?height=7", "", int64(RouterReplyRequestRefused.Code), "-1", "Every request must name a method."},
		{"a POST with no body", http.MethodPost, "/", "", -32700, "null", "Parse error: the request body is not valid JSON."},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			addr := serveGoldenListener(t, ctx, spectypes.APIInterfaceTendermintRPC, &recordingRelaySender{send: parsingWith(tendermintParser)})
			req, err := http.NewRequestWithContext(ctx, tc.method, "http://"+addr+tc.path, strings.NewReader(tc.body))
			require.NoError(t, err)
			resp, err := http.DefaultClient.Do(req)
			require.NoError(t, err)
			body, err := io.ReadAll(resp.Body)
			require.NoError(t, err)
			require.NoError(t, resp.Body.Close())

			require.Equal(t, http.StatusBadRequest, resp.StatusCode, "%s", body)
			require.Equal(t, fiber.MIMEApplicationJSONCharsetUTF8, resp.Header.Get(fiber.HeaderContentType))
			require.Equal(t, tc.id, gjson.GetBytes(body, "id").Raw, "%s", body)
			require.Equal(t, tc.code, gjson.GetBytes(body, "error.code").Int(), "%s", body)
			require.Equal(t, tc.sentence, gjson.GetBytes(body, "error.message").String(), "%s", body)
			require.Equal(t, "REQUEST_REFUSED", gjson.GetBytes(body, "error.data.router_error").String(), "%s", body)
			require.NotContains(t, string(body), "-32601", "never main's method-not-found")
		})
	}
}
