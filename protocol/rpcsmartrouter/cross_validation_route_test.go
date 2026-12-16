package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
)

// MAG-5857: max-participants: primary and all count the providers that can take a request's method on
// its add-on and extensions, the candidates the request-time guard counts for it, and the startup
// prediction judges each add-on and extension the primaries serve.

// routeTestUpstream answers the boot calls, debug_getRawHeader (the debug add-on's own check), eth_call
// and debug_traceBlockByNumber, counting the last two.
func routeTestUpstream(t *testing.T) (*httptest.Server, *atomic.Int64) {
	t.Helper()
	var calls atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		var req struct {
			ID     json.RawMessage `json:"id"`
			Method string          `json:"method"`
		}
		_ = json.NewDecoder(r.Body).Decode(&req)
		var result any = "0x0"
		switch req.Method {
		case "eth_blockNumber":
			result = "0x1312d00"
		case "eth_getBlockByNumber":
			result = map[string]any{"number": "0x1312d00", "hash": "0x" + strings.Repeat("ab", 32)}
		case "eth_getCode":
			result = "0x"
		case "debug_getRawHeader":
			result = "0xf90211"
		case "eth_call":
			calls.Add(1)
			result = "0x" + strings.Repeat("00", 31) + "2a"
		case "debug_traceBlockByNumber":
			calls.Add(1)
			result = []any{map[string]any{"result": map[string]any{"gas": "0x5208"}}}
		}
		w.Header().Set("Content-Type", "application/json")
		_ = json.NewEncoder(w).Encode(map[string]any{"jsonrpc": "2.0", "id": req.ID, "result": result})
	}))
	t.Cleanup(srv.Close)
	return srv, &calls
}

// routeTestPrimary is a primary with a plain url and a url serving addon, whose methods list is methods.
func routeTestPrimary(name, plainURL, addonURL, addon string, methods ...string) *routersession.RPCStaticProviderEndpoint {
	return &routersession.RPCStaticProviderEndpoint{
		Name: name, ChainID: "ETH1", ApiInterface: "jsonrpc",
		NodeUrls: []common.NodeUrl{
			{Url: plainURL, SkipVerifications: []string{"chain-id", "pruning"}},
			{Url: addonURL, Addons: []string{addon}, Methods: methods, SkipVerifications: []string{"chain-id", "pruning"}},
		},
	}
}

// An eth_call at an old block is an archive request. Three primaries each have an archive url, and
// sim-3's archive url lists only eth_getBalance and eth_getCode, so two primaries can take an archive
// eth_call. Under max-participants: primary it gets those two. Counted for the base collection, primary
// was 3 while the guard counted 2 archive candidates, and every archive eth_call was refused, where
// v1.7.2 answered it.
func TestCrossValidationPrimary_AnArchiveRequestCountsTheArchiveUrlsForItsMethod(t *testing.T) {
	plain1, _ := routeTestUpstream(t)
	plain2, _ := routeTestUpstream(t)
	plain3, _ := routeTestUpstream(t)
	archive1, archive1Calls := routeTestUpstream(t)
	archive2, archive2Calls := routeTestUpstream(t)
	archive3, archive3Calls := routeTestUpstream(t)
	server := bootParticipantsTestEndpoint(t, "primary", []*routersession.RPCStaticProviderEndpoint{
		routeTestPrimary("sim-1", plain1.URL, archive1.URL, "archive"),
		routeTestPrimary("sim-2", plain2.URL, archive2.URL, "archive"),
		routeTestPrimary("sim-3", plain3.URL, archive3.URL, "archive", "eth_getBalance", "eth_getCode"),
	}, nil, map[string]any{"method": "eth_call"})

	base, applies := server.crossValidationResolver.Resolve("ETH1", "jsonrpc", "eth_call", common.CrossValidationParams{}, false)
	require.True(t, applies)
	require.Equal(t, 3, base.MaxParticipants, "every primary has a url for a plain eth_call")
	archive, applies := server.crossValidationResolver.ResolveForRequest("ETH1", "jsonrpc", "eth_call", "", []string{"archive"}, common.CrossValidationParams{}, false)
	require.True(t, applies)
	require.Equal(t, 2, archive.MaxParticipants, "sim-3's archive url has no url for eth_call")

	body := `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0x00000000000000000000000000000000000000c1","data":"0x"},"0x10"]}`
	var lastErr error
	// The router reads an old block as archive once it knows the latest block.
	require.Eventually(t, func() bool {
		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		defer cancel()
		_, lastErr = server.SendRelay(ctx, "", body, http.MethodPost, "", "", nil, nil)
		return lastErr == nil && archive1Calls.Load()+archive2Calls.Load() > 0
	}, 10*time.Second, 200*time.Millisecond, "the archive eth_call is answered by the primaries with an archive url for it: %v", lastErr)
	require.Zero(t, archive3Calls.Load(), "sim-3's archive url lists other methods")
}

// The debug add-on: three primaries serve it, and sim-3's debug url lists only debug_getRawHeader, so
// two can take debug_traceBlockByNumber. Under max-participants: primary the request gets those two.
func TestCrossValidationPrimary_AnAddOnRequestCountsTheAddOnUrlsForItsMethod(t *testing.T) {
	plain1, _ := routeTestUpstream(t)
	plain2, _ := routeTestUpstream(t)
	plain3, _ := routeTestUpstream(t)
	debug1, debug1Calls := routeTestUpstream(t)
	debug2, debug2Calls := routeTestUpstream(t)
	debug3, debug3Calls := routeTestUpstream(t)
	server := bootParticipantsTestEndpoint(t, "primary", []*routersession.RPCStaticProviderEndpoint{
		routeTestPrimary("sim-1", plain1.URL, debug1.URL, "debug"),
		routeTestPrimary("sim-2", plain2.URL, debug2.URL, "debug"),
		routeTestPrimary("sim-3", plain3.URL, debug3.URL, "debug", "debug_getRawHeader"),
	}, nil, map[string]any{"method": "debug_traceBlockByNumber"})

	params, applies := server.crossValidationResolver.ResolveForRequest("ETH1", "jsonrpc", "debug_traceBlockByNumber", "debug", nil, common.CrossValidationParams{}, false)
	require.True(t, applies)
	require.Equal(t, 2, params.MaxParticipants)

	ctx, cancel := context.WithTimeout(context.Background(), 15*time.Second)
	defer cancel()
	result, err := server.SendRelay(ctx, "", `{"jsonrpc":"2.0","id":1,"method":"debug_traceBlockByNumber","params":["latest",{}]}`, http.MethodPost, "", "", nil, nil)
	require.NoError(t, err, "sim-1 and sim-2 can take the method and agree")
	require.NotNil(t, result)
	require.Empty(t, result.CrossValidationFailureReason)
	require.Eventually(t, func() bool { return debug1Calls.Load() == 1 && debug2Calls.Load() == 1 }, 5*time.Second, 10*time.Millisecond)
	require.Zero(t, debug3Calls.Load(), "sim-3's debug url lists another method")
}

// ResolveForRequest counts the gaps of the request's route; Resolve is the base collection's.
func TestCrossValidationResolver_PrimaryResolvesPerRoute(t *testing.T) {
	resolver := fleetTestResolver(t, fleetTestPolicy("eth_call", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsPrimary}}))
	resolver.SetParticipantCounts(3, 3)
	resolver.SetMethodGaps(func(method, addon string, extensions []string) (map[string]int, int) {
		if method == "eth_call" && addon == "" && len(extensions) == 1 && extensions[0] == "archive" {
			return map[string]int{common.DefaultProviderGroup: 1}, 0
		}
		return nil, 0
	})
	base, _ := resolver.Resolve("ETH1", "jsonrpc", "eth_call", common.CrossValidationParams{}, false)
	archive, _ := resolver.ResolveForRequest("ETH1", "jsonrpc", "eth_call", "", []string{"archive"}, common.CrossValidationParams{}, false)
	debug, _ := resolver.ResolveForRequest("ETH1", "jsonrpc", "eth_call", "debug", nil, common.CrossValidationParams{}, false)
	require.Equal(t, [3]int{3, 2, 3}, [3]int{base.MaxParticipants, archive.MaxParticipants, debug.MaxParticipants}, "[base, archive, debug]")
}

// The startup prediction judges each add-on and extension the primaries serve, with the policy resolved
// for the route and the guard's own candidates for it. A primary policy is met on archive, where one of
// three primaries has no url for the method. On debug, which one primary serves, both policies fall short
// and are reported with the route.
func TestCrossValidationRouteShortfalls_JudgeEachAddOnAndExtension(t *testing.T) {
	primary := fleetTestPolicy("eth_call", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Participants: participantsPrimary}})
	numeric := fleetTestPolicy("eth_getBalance", CrossValidationPolicy{Enabled: true, MaxParticipants: Bound{Floor: new(3)}})
	groups := fleetTestPolicy("eth_getCode", CrossValidationPolicy{Enabled: true, AgreementThreshold: Bound{Floor: new(2)}, MaxParticipants: Bound{Floor: new(2)}, MinGroups: Bound{Floor: new(2)}})
	resolver := fleetTestResolver(t, primary, numeric, groups)
	resolver.SetParticipantCounts(3, 3)
	isArchive := func(addon string, extensions []string) bool {
		return addon == "" && len(extensions) == 1 && extensions[0] == "archive"
	}
	resolver.SetMethodGaps(func(method, addon string, extensions []string) (map[string]int, int) {
		if method == "eth_call" && isArchive(addon, extensions) {
			return map[string]int{common.DefaultProviderGroup: 1}, 0
		}
		return nil, 0
	})
	collections := []routersession.ServedCollection{{Addon: "debug"}, {Extensions: []string{"archive"}}}
	candidates := func(method, addon string, extensions []string) (map[string]int, int) {
		switch {
		case isArchive(addon, extensions) && method == "eth_call":
			return map[string]int{common.DefaultProviderGroup: 2}, 0
		case isArchive(addon, extensions) && method == "eth_getCode":
			return map[string]int{"a": 3}, 0
		case isArchive(addon, extensions):
			return map[string]int{common.DefaultProviderGroup: 3}, 0
		case addon == "debug":
			return map[string]int{common.DefaultProviderGroup: 1}, 0
		}
		return nil, 0
	}

	shortfalls := crossValidationRouteShortfalls(resolver, "ETH1", "jsonrpc", collections, candidates)
	require.Equal(t, []crossValidationRouteShortfall{
		{method: "eth_call", collection: routersession.ServedCollection{Addon: "debug"}, requiredProviders: 3, available: 1},
		{method: "eth_getBalance", collection: routersession.ServedCollection{Addon: "debug"}, requiredProviders: 3, available: 1},
		{method: "eth_getCode", collection: routersession.ServedCollection{Extensions: []string{"archive"}}, requiredGroups: 2, groups: 1},
		{method: "eth_getCode", collection: routersession.ServedCollection{Addon: "debug"}, requiredProviders: 2, available: 1, requiredGroups: 2, groups: 1},
	}, shortfalls)
}
