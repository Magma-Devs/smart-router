package endpointstate

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// Solana's WS-ONLY ingredient is inherited by its enabled root collection. A
// provider may expose only that ingredient over WSS, with no unary head method.
func TestUntrackedByDesign_SolanaSubscriptionOnlyConnection(t *testing.T) {
	for _, chainID := range []string{"SOLANA", "SOLANAT"} {
		t.Run(chainID, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			parser := newRealChainParser(t, chainID, spectypes.APIInterfaceJsonRPC)
			_, _, supportsSubscriptions := parser.GetParsingByTag(spectypes.FUNCTION_TAG_SUBSCRIBE)
			require.True(t, supportsSubscriptions, "use the real inherited subscription surface")
			m := newETHMonitor(t, ctx, parser, chainID)
			const url = "wss://subscription-only.example/rpc"
			endpoint := &routersession.Endpoint{NetworkAddress: url, Enabled: true, InternalPath: "WS-ONLY"}
			conn := &countingConnection{mockDirectRPCConnection: mockDirectRPCConnection{url: url}}

			for i := 0; i < 20; i++ {
				tracker, err := m.GetOrCreateTracker("subscription-provider", endpoint, conn)
				require.NoError(t, err)
				require.Nil(t, tracker, "a subscription-only transport cannot poll getLatestBlockhash")
			}
			require.True(t, m.IsUntrackedByDesign(url))
			require.True(t, m.IsSettledUntracked(endpoint))
			state, lastErr, tracked := m.GetTrackerState(url)
			require.Equal(t, EndpointChainTrackerNotTrackedByDesign, state)
			require.Empty(t, lastErr)
			require.False(t, tracked)
			time.Sleep(150 * time.Millisecond)
			require.Zero(t, conn.sent.Load(), "no failed unary poll or startup retry reaches WSS")
			require.True(t, endpoint.Enabled, "the lack of a unary head must not disable subscriptions")
		})
	}
}

type subscriptionHeadParser struct{ chainlib.ChainParser }

func (p subscriptionHeadParser) IsTagInCollection(tag spectypes.FUNCTION_TAG, key chainlib.CollectionKey) bool {
	if tag == spectypes.FUNCTION_TAG_GET_BLOCKNUM && key.InternalPath == "WS-ONLY" {
		return true
	}
	return p.ChainParser.IsTagInCollection(tag, key)
}

func TestUntrackedByDesign_SolanaSubscriptionOptOutIsNarrow(t *testing.T) {
	parser := newRealChainParser(t, "SOLANA", spectypes.APIInterfaceJsonRPC)
	cases := []struct {
		name   string
		url    string
		path   string
		parser chainlib.ChainParser
	}{
		{"ordinary HTTP", "https://solana.example/rpc", "", parser},
		{"general-purpose WSS", "wss://solana.example/rpc", "", parser},
		{"HTTP with a WS-only marker is a configuration fault", "https://solana.example/rpc", "WS-ONLY", parser},
		{"another internal path", "wss://solana.example/rpc", "/rpc", parser},
		{"WS-only collection explicitly declares the head", "wss://solana.example/rpc", "WS-ONLY", subscriptionHeadParser{parser}},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			m := newETHMonitor(t, ctx, tc.parser, "SOLANA")
			require.False(t, m.hasNoHeadByDesign(&routersession.Endpoint{
				NetworkAddress: tc.url, InternalPath: tc.path, Enabled: true,
			}), "ordinary RPC and declared head failures must remain tracked")
		})
	}
}

func TestUntrackedByDesign_SolanaSharedURLCanRegainItsTracker(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	defer cancel()
	m := newETHMonitor(t, ctx, newRealChainParser(t, "SOLANA", spectypes.APIInterfaceJsonRPC), "SOLANA")
	const url = "wss://shared-solana.example/rpc"
	conn := &mockDirectRPCConnection{url: url, responses: map[string][]byte{
		svmLatestBlockRequest: []byte(`{"jsonrpc":"2.0","id":1,"result":{"context":{"slot":123456789},"value":{"blockhash":"hash"}}}`),
	}}
	onlySubscriptions := &routersession.Endpoint{NetworkAddress: url, InternalPath: "WS-ONLY", Enabled: true}
	tracker, err := m.GetOrCreateTracker("subscriptions", onlySubscriptions, conn)
	require.NoError(t, err)
	require.Nil(t, tracker)
	require.True(t, m.IsUntrackedByDesign(url))

	tracker, err = m.GetOrCreateTracker("general-rpc", &routersession.Endpoint{NetworkAddress: url, Enabled: true}, conn)
	require.NoError(t, err)
	require.NotNil(t, tracker, "a full RPC endpoint at the same URL restores real head tracking")
	require.False(t, m.IsUntrackedByDesign(url))
	require.False(t, m.IsSettledUntracked(onlySubscriptions))
	require.Eventually(t, func() bool {
		o, ok := m.GetObservation(url)
		return ok && o.LatestBlock == 123456789
	}, 5*time.Second, 20*time.Millisecond)
}
