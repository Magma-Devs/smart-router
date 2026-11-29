package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/stretchr/testify/require"
	"google.golang.org/grpc"
)

// relayBody sends one JSON-RPC body through the listener, as a client would.
func relayBody(t *testing.T, server *RPCSmartRouterServer, body string) *http.Response {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
	defer cancel()
	request, err := http.NewRequestWithContext(ctx, http.MethodPost, "http://"+server.GetListeningAddress()+"/", strings.NewReader(body))
	require.NoError(t, err)
	request.Header.Set("Content-Type", "application/json")
	response, err := http.DefaultClient.Do(request)
	require.NoError(t, err)
	_, err = io.Copy(io.Discard, response.Body)
	require.NoError(t, err)
	require.NoError(t, response.Body.Close())
	require.Equal(t, http.StatusOK, response.StatusCode)
	return response
}

// A url verification could not run a check on, for want of a method definition no provider of the
// chain has given, is held out of rotation (MAG-5134). It still serves, as a route's last url, and
// its reply is never cached: nothing proves the url serves the chain, and a cached reply would
// answer other callers. The control is the same url in rotation, whose reply is cached.
func TestUnverifiedURL_ServesAsTheLastURLAndIsNeverCached(t *testing.T) {
	for _, tc := range []struct {
		name       string
		hold       bool
		wantCached bool
	}{
		{"held: served as the route's last url, never cached", true, false},
		{"control: in rotation, cached", false, true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u := newFakeUpstreams(t)
			cache := &recordingCacheBackend{}
			server := bootETH1Endpoint(t, []*routersession.RPCStaticProviderEndpoint{{
				Name: "primary-1", ChainID: "ETH1", ApiInterface: "jsonrpc",
				NodeUrls: []common.NodeUrl{{Url: u.httpURL("/primary/" + upArchive)}},
			}}, nil, cache)
			endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
			require.Len(t, endpoints, 1)
			if tc.hold {
				endpoints[0].Endpoint.AddStateReason(routersession.EndpointDisableVerificationInconclusive, time.Now(), 0)
				require.False(t, endpoints[0].Endpoint.IsUsable(), "held out of rotation")
				require.Equal(t, 1, server.sessionManager.URLLendRank(endpoints[0].Endpoint.NetworkAddress), "lent only on the last chance")
			}

			block := int64(upLatest - 10)
			body := fmt.Sprintf(`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x%x",false]}`, block)
			// The boot's own relays write too, so only an entry for this request's block counts.
			written := func() bool {
				for _, set := range cache.recorded() {
					if set.RequestedBlock == block {
						return true
					}
				}
				return false
			}
			if tc.wantCached {
				// The tip the router reads at boot settles what a block below it is; until it is
				// known nothing is written, so ask again until it is.
				require.Eventually(t, func() bool {
					response := relayBody(t, server, body)
					require.Equal(t, "primary-1", response.Header.Get(common.PROVIDER_ADDRESS_HEADER_NAME))
					return written()
				}, 10*time.Second, 200*time.Millisecond, "an answer from a url in rotation is cached")
				return
			}
			for range 5 {
				response := relayBody(t, server, body)
				require.Equal(t, "primary-1", response.Header.Get(common.PROVIDER_ADDRESS_HEADER_NAME), "the route's last url serves")
				time.Sleep(200 * time.Millisecond)
			}
			require.Never(t, written, capTestNoWriteWindow, 20*time.Millisecond, "an answer from an unverified url is never cached")
		})
	}
}

// heldSpecFile writes GRPCTEST's spec under the index GRPCHELD, with one check that calls a gRPC
// method, and returns its path. A node that serves no reflection gives no definition of the method.
func heldSpecFile(t *testing.T) string {
	t.Helper()
	raw, err := os.ReadFile("../../specs/grpctest.json")
	require.NoError(t, err)
	var file struct {
		Proposal struct {
			Specs []map[string]any `json:"specs"`
		} `json:"proposal"`
	}
	require.NoError(t, json.Unmarshal(raw, &file))
	require.Len(t, file.Proposal.Specs, 1)
	spec := file.Proposal.Specs[0]
	spec["index"] = "GRPCHELD"
	collections, ok := spec["api_collections"].([]any)
	require.True(t, ok)
	collection, ok := collections[0].(map[string]any)
	require.True(t, ok)
	collection["verifications"] = []any{map[string]any{
		"name": "chain-id",
		"parse_directive": map[string]any{
			"function_template": "", "function_tag": "VERIFICATION", "api_name": "routertest.v1.BlockService/GetLatestBlock",
			"result_parsing": map[string]any{"parser_arg": []any{"0", "chain"}, "parser_func": "PARSE_CANONICAL"},
		},
		"values": []any{map[string]any{"expected_value": "held-1"}},
	}}
	out, err := json.Marshal(file)
	require.NoError(t, err)
	path := filepath.Join(t.TempDir(), "grpcheld.json")
	require.NoError(t, os.WriteFile(path, out, 0o600))
	return path
}

// When no provider of a chain gives a definition of the method a check calls, the check cannot run
// and the url is held out of rotation (MAG-5134): admitted, not refused, its endpoint built with the
// verification-inconclusive state reason, so it is lent only on a route's last chance.
func TestBoot_AURLWhoseCheckCannotRunIsHeldOutOfRotation(t *testing.T) {
	upstream := func() string {
		listener, err := net.Listen("tcp", "127.0.0.1:0")
		require.NoError(t, err)
		server := grpc.NewServer() // no reflection: the node gives no definition of anything
		go func() { _ = server.Serve(listener) }()
		t.Cleanup(server.Stop)
		return listener.Addr().String()
	}
	first, second := upstream(), upstream()
	server := bootEndpoint(t, "GRPCHELD", "grpc", heldSpecFile(t), []*routersession.RPCStaticProviderEndpoint{
		{Name: "primary-1", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{{Url: first}}},
		{Name: "primary-2", ChainID: "GRPCHELD", ApiInterface: "grpc", NodeUrls: []common.NodeUrl{{Url: second}}},
	}, nil, nil)

	endpoints := server.sessionManager.GetAllDirectRPCEndpoints()
	require.Len(t, endpoints, 2, "both urls are admitted: the check decided nothing")
	for _, ep := range endpoints {
		_, held := ep.Endpoint.StateReason(routersession.EndpointDisableVerificationInconclusive)
		require.True(t, held, "%s is held out of rotation", ep.Endpoint.NetworkAddress)
		require.True(t, ep.Endpoint.IsEnabled(), "%s is not switched off", ep.Endpoint.NetworkAddress)
		require.False(t, ep.Endpoint.IsUsable(), "%s is out of rotation", ep.Endpoint.NetworkAddress)
		require.Equal(t, 1, server.sessionManager.URLLendRank(ep.Endpoint.NetworkAddress), "%s is lent only on the last chance", ep.Endpoint.NetworkAddress)
	}
}
