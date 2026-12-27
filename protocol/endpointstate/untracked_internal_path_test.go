package endpointstate

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
	"github.com/stretchr/testify/require"
)

// The cases below load lava-specs' AVAX, AVAXT and STRK (protocol/rpcsmartrouter/testdata/specs,
// with ETH1 from the bundled specs). On Avalanche only /C/rpc declares GET_BLOCKNUM: /C/avax, /P
// and /X serve the chain's own avax.*, platform.* and avm.* methods and declare no head. STRK's
// /rpc/pathfinder/v0.1 serves pathfinder_* methods and declares none either.

var internalPathSpecDirs = []string{"../../specs/", "../rpcsmartrouter/testdata/specs"}

func internalPathEndpoint(url, internalPath string) *routersession.Endpoint {
	return &routersession.Endpoint{NetworkAddress: url, InternalPath: internalPath, Enabled: true}
}

// rootServingParser answers ServesRootCollection for the paths it names, to stand in for a path
// whose collection answers every api of the root's.
type rootServingParser struct {
	chainlib.ChainParser
	paths map[string]bool
}

func (p *rootServingParser) ServesRootCollection(internalPath string) bool {
	return p.paths[internalPath] || p.ChainParser.ServesRootCollection(internalPath)
}

// methodNotFoundConnection answers every request as a node that does not serve the method.
type methodNotFoundConnection struct {
	countingConnection
}

func (c *methodNotFoundConnection) SendRequest(context.Context, []byte, map[string]string) (*routersession.DirectRPCResponse, error) {
	c.sent.Add(1)
	return &routersession.DirectRPCResponse{
		Data:       []byte(`{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"the method eth_blockNumber does not exist/is not available"}}`),
		StatusCode: 200,
	}, nil
}

// The spec hands a path with no head of its own the head request of the first collection that
// declares one. That is the request the tracker of Avalanche's atomic url sent, and failed, for
// as long as the url was configured (issue #1038).
func TestInternalPathWithoutItsOwnHead_BorrowsAnotherPathsRequest_MAG6533(t *testing.T) {
	for _, chainID := range []string{"AVAX", "AVAXT"} {
		parser := newRealChainParser(t, chainID, spectypes.APIInterfaceJsonRPC, internalPathSpecDirs...)
		parsing, collection, ok := parser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, nil, "/C/avax", true)
		require.True(t, ok, chainID)
		require.Equal(t, "eth_blockNumber", parsing.ApiName, chainID)
		require.Equal(t, "/C/rpc", collection.CollectionData.InternalPath, chainID)
	}
}

// A url on an internal path whose collections declare no head, while another path's do, gets no
// tracker and is sent no head poll: the request it would borrow is a method of the other path. A
// path with a head of its own, its own copy of the root's included, keeps its tracker.
func TestUntrackedByDesign_InternalPathWithoutItsOwnHead_MAG6533(t *testing.T) {
	cases := []struct {
		chainID      string
		internalPath string
		rootServing  bool
		tracked      bool
	}{
		{chainID: "AVAX", internalPath: "/C/rpc", tracked: true},
		{chainID: "AVAX", internalPath: "/C/avax"},
		{chainID: "AVAX", internalPath: "/P"},
		{chainID: "AVAX", internalPath: "/X"},
		{chainID: "AVAXT", internalPath: "/C/rpc", tracked: true},
		{chainID: "AVAXT", internalPath: "/C/avax"},
		{chainID: "STRK", internalPath: "", tracked: true},
		{chainID: "STRK", internalPath: "/rpc/v0_8", tracked: true},
		{chainID: "STRK", internalPath: "/ws/rpc/v0_8", tracked: true},
		{chainID: "STRK", internalPath: "/rpc/pathfinder/v0.1"},
		// A path that answers every root api answers the root's head request too.
		{chainID: "AVAX", internalPath: "/C/avax", rootServing: true, tracked: true},
	}
	for _, c := range cases {
		name := c.chainID + " " + c.internalPath
		if c.rootServing {
			name += " serving every root api"
		}
		t.Run(name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			parser := newRealChainParser(t, c.chainID, spectypes.APIInterfaceJsonRPC, internalPathSpecDirs...)
			if c.rootServing {
				parser = &rootServingParser{ChainParser: parser, paths: map[string]bool{c.internalPath: true}}
			}
			m := newETHMonitor(t, ctx, parser, c.chainID)

			url := "https://node.example/ext/bc" + c.internalPath
			conn := &countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: url}}
			endpoint := internalPathEndpoint(url, c.internalPath)

			tracker, err := m.GetOrCreateTracker("avax-provider", endpoint, conn)
			require.NoError(t, err)
			state, lastErr, exists := m.GetTrackerState(url)
			if c.tracked {
				require.NotNil(t, tracker, "a path with a head of its own keeps its tracker")
				require.False(t, m.IsUntrackedByDesign(url))
				require.True(t, exists)
				require.NotEqual(t, EndpointChainTrackerNotTrackedByDesign, state)
				require.Eventually(t, func() bool { return conn.sent.Load() > 0 }, 5*time.Second, 10*time.Millisecond,
					"its tracker polls it")
				return
			}

			require.Nil(t, tracker, "no tracker for a path whose head request would be another path's")
			require.True(t, m.IsUntrackedByDesign(url), "the probe loop reads this to leave the url out of its provider's sample")
			require.True(t, m.IsSettledUntracked(endpoint))
			require.False(t, exists)
			require.Equal(t, EndpointChainTrackerNotTrackedByDesign, state)
			require.Empty(t, lastErr, "by design is not an error")
			_, hasGeneration := m.ObservationGeneration(url)
			require.False(t, hasGeneration)

			again, err := m.GetOrCreateTracker("avax-provider", endpoint, conn)
			require.NoError(t, err)
			require.Nil(t, again)

			// A tracker would have sent its first poll well within this.
			time.Sleep(300 * time.Millisecond)
			require.Zero(t, conn.sent.Load(), "no head poll reaches the url")
		})
	}
}

// The EVM url and the atomic url of one provider entry: the EVM head is still measured on /C/rpc,
// and the atomic url's untracked state is not read as the provider having no head.
func TestUntrackedByDesign_AvalancheProviderKeepsItsEVMHead_MAG6533(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newETHMonitor(t, ctx, newRealChainParser(t, "AVAX", spectypes.APIInterfaceJsonRPC, internalPathSpecDirs...), "AVAX")

	evmURL, atomicURL := "https://node.example/ext/bc/C/rpc", "https://node.example/ext/bc/C/avax"
	evm, atomic := internalPathEndpoint(evmURL, "/C/rpc"), internalPathEndpoint(atomicURL, "/C/avax")
	routersession.LinkProviderSiblings([]*routersession.Endpoint{evm, atomic})
	evmConn := &countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: evmURL}}
	atomicConn := &countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: atomicURL}}

	// The atomic url first: the order a reconcile pass may walk them in.
	tracker, err := m.GetOrCreateTracker("avax-provider", atomic, atomicConn)
	require.NoError(t, err)
	require.Nil(t, tracker)
	tracker, err = m.GetOrCreateTracker("avax-provider", evm, evmConn)
	require.NoError(t, err)
	require.NotNil(t, tracker)

	require.Eventually(t, func() bool { return m.GetLatestBlockNum(evmURL) == 0x100 }, 5*time.Second, 10*time.Millisecond,
		"the EVM url's head is read on /C/rpc")
	require.ElementsMatch(t, []string{evmURL, atomicURL}, m.GetAllEndpoints())
	require.Equal(t, 1, m.GetEndpointCount())
	require.True(t, m.IsUntrackedByDesign(atomicURL))
	require.Zero(t, atomicConn.sent.Load(), "no head poll reaches the atomic url")
}

// What stays a fault: a spec where no collection declares a head, and a url whose internal path
// the spec does not list. Both keep their tracker, whose start fails and is retried, logged and
// shown in its state, as for any url whose head cannot be read.
func TestUntrackedByDesign_HeadFaultsKeepTheirTracker_MAG6533(t *testing.T) {
	t.Run("no collection of the spec declares a head", func(t *testing.T) {
		spec, err := specutils.GetSpecFromLocalDirs(internalPathSpecDirs, "AVAX")
		require.NoError(t, err)
		for _, collection := range spec.ApiCollections {
			kept := collection.ParseDirectives[:0]
			for _, directive := range collection.ParseDirectives {
				if directive.FunctionTag != spectypes.FUNCTION_TAG_GET_BLOCKNUM {
					kept = append(kept, directive)
				}
			}
			collection.ParseDirectives = kept
		}
		parser, err := chainlib.NewChainParser(spectypes.APIInterfaceJsonRPC)
		require.NoError(t, err)
		parser.SetSpec(spec)
		_, _, ok := parser.GetParsingByTagForCollection(spectypes.FUNCTION_TAG_GET_BLOCKNUM, nil, "/C/avax", true)
		require.False(t, ok, "precondition: no head request anywhere")

		for _, internalPath := range []string{"/C/rpc", "/C/avax"} {
			t.Run(internalPath, func(t *testing.T) {
				ctx, cancel := context.WithCancel(context.Background())
				defer cancel()
				m := newETHMonitor(t, ctx, parser, "AVAX")
				url := "https://node.example/ext/bc" + internalPath
				tracker, err := m.GetOrCreateTracker("", internalPathEndpoint(url, internalPath), &mockDirectRPCConnection{url: url})
				require.NoError(t, err)
				require.NotNil(t, tracker, "a spec with no head request is broken, not a design")
				require.False(t, m.IsUntrackedByDesign(url))
				requireStartFails(t, m, url, "GET_BLOCKNUM")
			})
		}
	})

	t.Run("an internal path the spec does not list", func(t *testing.T) {
		ctx, cancel := context.WithCancel(context.Background())
		defer cancel()
		parser := newRealChainParser(t, "AVAX", spectypes.APIInterfaceJsonRPC, internalPathSpecDirs...)
		require.False(t, parser.IsInternalPathEnabled("/C/rcp", spectypes.APIInterfaceJsonRPC, ""), "precondition: not a path of the spec")
		m := newETHMonitor(t, ctx, parser, "AVAX")

		url := "https://node.example/ext/bc/C/rcp"
		conn := &methodNotFoundConnection{countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: url}}}
		tracker, err := m.GetOrCreateTracker("", internalPathEndpoint(url, "/C/rcp"), conn)
		require.NoError(t, err)
		require.NotNil(t, tracker, "a misconfigured path is a fault, not a design")
		require.False(t, m.IsUntrackedByDesign(url))
		requireStartFails(t, m, url, "eth_blockNumber")
		require.Positive(t, conn.sent.Load(), "the url is polled, and its failure shows")
	})
}

// requireStartFails waits for the url's tracker to fail its start, and checks the error it shows.
func requireStartFails(t *testing.T, m *EndpointMonitor, url, errorNames string) {
	t.Helper()
	require.Eventually(t, func() bool {
		state, _, _ := m.GetTrackerState(url)
		return state == EndpointChainTrackerRetryingStart
	}, 10*time.Second, 10*time.Millisecond, "the tracker's start fails")
	_, lastErr, tracked := m.GetTrackerState(url)
	require.True(t, tracked)
	require.Contains(t, lastErr, errorNames)
}
