package rpcsmartrouter

import (
	"context"
	"encoding/json"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils/rand"
)

// sendOnceSpecJSONRPC is a Tempo-shaped testnet spec: tempo_fundAddress is the faucet, which mints
// on every call, so the spec marks it send_once (MAG-5975). eth_sendRawTransaction is an ordinary
// write and eth_blockNumber a read, the two controls. Every api's window is 200 ms, so a provider
// slower than that would be hedged on a read.
const sendOnceSpecJSONRPC = `{
  "index": "TEMPOT", "name": "send-once test", "enabled": true, "average_block_time": 1000,
  "api_collections": [{
    "enabled": true,
    "collection_data": {"api_interface": "jsonrpc", "internal_path": "", "type": "POST", "add_on": ""},
    "apis": [
      {"name": "tempo_fundAddress", "enabled": true, "compute_units": 10, "timeout_ms": 200,
       "block_parsing": {"parser_arg": [""], "parser_func": "EMPTY"},
       "category": {"deterministic": false, "stateful": 1, "send_once": true}},
      {"name": "eth_sendRawTransaction", "enabled": true, "compute_units": 10, "timeout_ms": 200,
       "block_parsing": {"parser_arg": [""], "parser_func": "EMPTY"},
       "category": {"deterministic": false, "stateful": 1}},
      {"name": "eth_blockNumber", "enabled": true, "compute_units": 10, "timeout_ms": 200,
       "block_parsing": {"parser_arg": [""], "parser_func": "EMPTY"},
       "category": {"deterministic": false, "stateful": 0}}
    ]
  }]
}`

func sendOnceJSONRPCParser(t *testing.T) chainlib.ChainParser {
	t.Helper()
	var spec spectypes.Spec
	require.NoError(t, json.Unmarshal([]byte(sendOnceSpecJSONRPC), &spec))
	parser, err := chainlib.NewJrpcChainParser()
	require.NoError(t, err)
	parser.SetSpec(spec)
	return parser
}

// sendOnceWriteParser is a one-collection spec on apiInterface whose one api, named name, is a write,
// send-once when sendOnce is set.
func sendOnceWriteParser(apiInterface, connectionType, name string, sendOnce bool) func(t *testing.T) chainlib.ChainParser {
	return func(t *testing.T) chainlib.ChainParser {
		t.Helper()
		var (
			parser chainlib.ChainParser
			err    error
		)
		switch apiInterface {
		case spectypes.APIInterfaceRest:
			parser, err = chainlib.NewRestChainParser()
		case spectypes.APIInterfaceTendermintRPC:
			parser, err = chainlib.NewTendermintRpcChainParser()
		case spectypes.APIInterfaceGraphQL:
			parser, err = chainlib.NewGraphQLChainParser()
		default:
			t.Fatalf("setup: no parser for %s", apiInterface)
		}
		require.NoError(t, err)
		parser.SetSpec(spectypes.Spec{
			Index: "SENDONCE", Enabled: true, AverageBlockTime: 1000,
			ApiCollections: []*spectypes.ApiCollection{{
				Enabled:        true,
				CollectionData: spectypes.CollectionData{ApiInterface: apiInterface, Type: connectionType},
				Apis: []*spectypes.Api{{
					Name: name, Enabled: true, ComputeUnits: 10, TimeoutMs: 200,
					Category:     spectypes.SpecCategory{Stateful: common.CONSISTENCY_SELECT_ALL_PROVIDERS, SendOnce: sendOnce},
					BlockParsing: spectypes.BlockParser{ParserArg: []string{""}, ParserFunc: spectypes.PARSER_FUNC_EMPTY},
				}},
			}},
		})
		return parser
	}
}

func sendOnceFaucetCase() writeInterfaceCase {
	return writeInterfaceCase{
		name: "jsonrpc", chainID: "TEMPOT", apiInterface: spectypes.APIInterfaceJsonRPC, parser: sendOnceJSONRPCParser,
		method: http.MethodPost, body: `{"jsonrpc":"2.0","method":"tempo_fundAddress","params":["0x0000000000000000000000000000000000000001"],"id":1}`,
		success: `{"jsonrpc":"2.0","id":1,"result":["0xabc"]}`,
	}
}

// withBody is tc sending body instead.
func withBody(tc writeInterfaceCase, body string) writeInterfaceCase {
	tc.body = body
	return tc
}

const (
	sendOnceOrdinaryWrite = `{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x01"],"id":1}`
	sendOnceRead          = `{"jsonrpc":"2.0","method":"eth_blockNumber","params":[],"id":1}`
)

// sendRequest sends tc's request, write or read, through SendParsedRelay.
func sendRequest(t *testing.T, tc writeInterfaceCase, chainParser chainlib.ChainParser, server *RPCSmartRouterServer) (*common.RelayResult, error) {
	t.Helper()
	ctx := context.Background()
	chainMessage, err := chainParser.ParseMsg(tc.path, []byte(tc.body), tc.method, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	relayData := relayprotocol.NewRelayData(ctx, tc.method, tc.path, []byte(tc.body), 0, spectypes.NOT_APPLICABLE, tc.apiInterface,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4")
	callCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	return server.SendParsedRelay(callCtx, nil, protocolMessage)
}

func totalHits(hits []int64) int64 {
	var total int64
	for i := range hits {
		total += atomic.LoadInt64(&hits[i])
	}
	return total
}

// requireOneExecution asserts that exactly one upstream received the request, and that no second
// copy follows: not a hedge after the attempt window, not a retry, not the broadcast's sibling.
// It watches for several attempt windows, and longer than the 200 ms window plus a slow
// upstream's delay.
func requireOneExecution(t *testing.T, hits []int64) {
	t.Helper()
	require.Eventually(t, func() bool { return totalHits(hits) >= 1 }, 2*time.Second, 5*time.Millisecond, "no upstream received the request")
	require.Never(t, func() bool { return totalHits(hits) > 1 }, 1500*time.Millisecond, 10*time.Millisecond,
		"a second upstream execution followed: the send-once method was delivered twice")
	require.Equal(t, int64(1), totalHits(hits))
}

// The faucet case of the ticket. An ordinary write is sent to both primaries at once, so a faucet
// left stateful 1 mints once per provider; the same call marked send_once reaches one.
func TestSendOnceWrite_ReachesOneProvider(t *testing.T) {
	rand.InitRandomSeed()
	tc := sendOnceFaucetCase()
	healthy := func(name string) writeUpstream {
		return writeUpstream{name: name, status: http.StatusOK, body: tc.success}
	}

	t.Run("control: an ordinary write reaches both primaries", func(t *testing.T) {
		chainParser := tc.parser(t)
		hits, server := newTwoPrimaryWriteServer(t, tc, chainParser, [2]writeUpstream{healthy("a-" + t.Name()), healthy("b-" + t.Name())})
		_, err := sendWrite(t, withBody(tc, sendOnceOrdinaryWrite), chainParser, server)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return totalHits(hits[:]) == 2 }, statefulDeliveryLinger, 10*time.Millisecond,
			"setup: an ordinary write must reach both primaries, or this test measures nothing")
	})

	t.Run("a send-once write reaches one", func(t *testing.T) {
		chainParser := tc.parser(t)
		hits, server := newTwoPrimaryWriteServer(t, tc, chainParser, [2]writeUpstream{healthy("a-" + t.Name()), healthy("b-" + t.Name())})
		result, err := sendWrite(t, tc, chainParser, server)
		require.NoError(t, err)
		require.NotNil(t, result)
		require.Equal(t, http.StatusOK, result.StatusCode)
		require.JSONEq(t, tc.success, string(result.Reply.Data))
		requireOneExecution(t, hits[:])
	})
}

// A slow provider. The measured case on the ticket: stateful 0 with a 25 s first reply ran the faucet
// twice, because the router hedged to the second provider. The read control shows the delay here is
// past the hedge window; the send-once write still reaches one provider and gets its reply.
func TestSendOnceWrite_ASlowProviderIsNotHedged(t *testing.T) {
	rand.InitRandomSeed()
	tc := sendOnceFaucetCase()
	const delay = 700 * time.Millisecond // the window is 200 ms
	slow := func(name, body string) writeUpstream {
		return writeUpstream{name: name, status: http.StatusOK, body: body, delay: delay}
	}

	t.Run("control: a read is hedged past its window", func(t *testing.T) {
		chainParser := tc.parser(t)
		read := withBody(tc, sendOnceRead)
		answer := `{"jsonrpc":"2.0","id":1,"result":"0x10"}`
		hits, server := newTwoPrimaryWriteServer(t, read, chainParser, [2]writeUpstream{slow("a-"+t.Name(), answer), slow("b-"+t.Name(), answer)})
		_, err := sendRequest(t, read, chainParser, server)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return totalHits(hits[:]) == 2 }, 2*time.Second, 10*time.Millisecond,
			"setup: a read this slow must be hedged, or the delay is inside the window and this test measures nothing")
	})

	t.Run("a send-once write is not", func(t *testing.T) {
		chainParser := tc.parser(t)
		hits, server := newTwoPrimaryWriteServer(t, tc, chainParser, [2]writeUpstream{slow("a-"+t.Name(), tc.success), slow("b-"+t.Name(), tc.success)})
		started := time.Now()
		result, err := sendWrite(t, tc, chainParser, server)
		require.NoError(t, err, "the one provider answered within the write budget")
		require.GreaterOrEqual(t, time.Since(started), delay, "the reply came from the slow provider")
		require.JSONEq(t, tc.success, string(result.Reply.Data))
		requireOneExecution(t, hits[:])
	})
}

// A provider that closes the connection without a reply. On the ticket a stateful 0 faucet was then
// retried on the second provider and ran twice. A send-once write is not sent again: the client gets
// the router's unknown-outcome reply, since the node received the call and may have run it.
func TestSendOnceWrite_AProviderThatHangsUpIsNotRetried(t *testing.T) {
	rand.InitRandomSeed()
	tc := sendOnceFaucetCase()
	hangsUp := func(name string) writeUpstream { return writeUpstream{name: name, hangUp: true} }

	t.Run("control: a read is retried on the other provider", func(t *testing.T) {
		chainParser := tc.parser(t)
		read := withBody(tc, sendOnceRead)
		hits, server := newTwoPrimaryWriteServer(t, read, chainParser, [2]writeUpstream{hangsUp("a-" + t.Name()), hangsUp("b-" + t.Name())})
		_, _ = sendRequest(t, read, chainParser, server)
		require.Eventually(t, func() bool { return totalHits(hits[:]) == 2 }, 2*time.Second, 10*time.Millisecond,
			"setup: a read whose provider hangs up must be retried, or this test measures nothing")
	})

	t.Run("a send-once write is not", func(t *testing.T) {
		chainParser := tc.parser(t)
		hits, server := newTwoPrimaryWriteServer(t, tc, chainParser, [2]writeUpstream{hangsUp("a-" + t.Name()), hangsUp("b-" + t.Name())})
		result, err := sendWrite(t, tc, chainParser, server)
		require.Error(t, err)
		require.NotNil(t, result)
		requireUnknownWriteResult(t, result)
		requireOneExecution(t, hits[:])
	})
}

// --stateful-to-backup widens every write's broadcast to the backups, and a write whose primaries
// are all ejected goes to every backup and every ejected primary (R-Q step 6). Neither applies to a
// send-once write: it is placed as a read is, one copy.
func TestSendOnceWrite_NoBackupBroadcast(t *testing.T) {
	rand.InitRandomSeed()
	tc := sendOnceFaucetCase()
	healthy := func(name string) writeUpstream {
		return writeUpstream{name: name, status: http.StatusOK, body: tc.success}
	}

	t.Run("--stateful-to-backup", func(t *testing.T) {
		chainParser := tc.parser(t)
		hits := make([]int64, 3)
		server := newWriteServer(t, tc, chainParser,
			[]writeUpstream{healthy("p1-" + t.Name()), healthy("p2-" + t.Name())}, []writeUpstream{healthy("b1-" + t.Name())}, hits)
		server.sessionManager.SetStatefulToBackup(true)

		_, err := sendWrite(t, withBody(tc, sendOnceOrdinaryWrite), chainParser, server)
		require.NoError(t, err)
		require.Eventually(t, func() bool { return totalHits(hits) == 3 }, statefulDeliveryLinger, 10*time.Millisecond,
			"setup: under the flag an ordinary write reaches the backup too, or this measures nothing")

		for i := range hits {
			atomic.StoreInt64(&hits[i], 0)
		}
		_, err = sendWrite(t, tc, chainParser, server)
		require.NoError(t, err)
		requireOneExecution(t, hits)
		require.Zero(t, atomic.LoadInt64(&hits[2]), "the backup received the send-once write")
	})

	t.Run("every primary ejected", func(t *testing.T) {
		chainParser := tc.parser(t)
		ejected := func(name string) writeUpstream {
			upstream := healthy(name)
			upstream.disabled = true
			return upstream
		}
		hits := make([]int64, 4)
		server := newWriteServer(t, tc, chainParser,
			[]writeUpstream{ejected("p1-" + t.Name()), ejected("p2-" + t.Name())},
			[]writeUpstream{healthy("b1-" + t.Name()), healthy("b2-" + t.Name())}, hits)

		_, err := sendWrite(t, tc, chainParser, server)
		require.NoError(t, err)
		requireOneExecution(t, hits)
	})
}

// Send-once changes how many providers a write reaches, not that it is a write: the method keeps
// the write's cache exclusion and copy budget, and the relay state machine selects Stateful for it,
// whose policy stops after the one attempt (relaypolicy.Decide).
func TestSendOnceWrite_StaysAWrite(t *testing.T) {
	tc := sendOnceFaucetCase()
	chainParser := tc.parser(t)
	chainMessage, err := chainParser.ParseMsg(tc.path, []byte(tc.body), tc.method, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	require.True(t, chainlib.SendsOnce(chainMessage))
	require.Equal(t, uint32(common.CONSISTENCY_SELECT_ALL_PROVIDERS), chainlib.GetStateful(chainMessage))

	relayData := relayprotocol.NewRelayData(context.Background(), tc.method, tc.path, []byte(tc.body), 0, spectypes.NOT_APPLICABLE, tc.apiInterface,
		chainMessage.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMessage), common.GetExtensionNames(chainMessage.GetExtensions()))
	protocolMessage := chainlib.NewProtocolMessage(chainMessage, nil, relayData, "dapp", "1.2.3.4")
	require.Equal(t, "stateful", cacheExclusionReason(protocolMessage), "a send-once write is never cached")

	ordinary, err := chainParser.ParseMsg(tc.path, []byte(sendOnceOrdinaryWrite), tc.method, nil, extensionslib.ExtensionInfo{LatestBlock: 0})
	require.NoError(t, err)
	require.False(t, chainlib.SendsOnce(ordinary), "an ordinary write still broadcasts")

	server := &RPCSmartRouterServer{chainParser: chainParser}
	_, sendOnceBudget := server.attemptClocks(chainMessage)
	_, ordinaryBudget := server.attemptClocks(ordinary)
	require.Equal(t, ordinaryBudget, sendOnceBudget, "a send-once write keeps the write's copy budget")
}

// Every interface: a write its spec marks send_once reaches one of two primaries, where the same
// write unmarked reaches both.
func TestSendOnceWrite_EveryInterface(t *testing.T) {
	rand.InitRandomSeed()
	type interfaceCase struct {
		tc             writeInterfaceCase
		connectionType string
		api            string
	}
	cases := []interfaceCase{
		{tc: writeInterfaceCase{name: "jsonrpc", chainID: "TEMPOT", apiInterface: spectypes.APIInterfaceJsonRPC}},
		{
			tc: writeInterfaceCase{
				name: "rest", chainID: "SENDONCE", apiInterface: spectypes.APIInterfaceRest,
				method: http.MethodPost, path: "/faucet", body: `{"address":"a1"}`, success: `{"tx":"ABC"}`,
			},
			connectionType: http.MethodPost, api: "/faucet",
		},
		{
			tc: writeInterfaceCase{
				name: "graphql", chainID: "SENDONCE", apiInterface: spectypes.APIInterfaceGraphQL,
				method: http.MethodPost, nodeURLPath: "/graphql",
				body:    `{"query":"mutation { requestFunds(address: \"a1\") { digest } }"}`,
				success: `{"data":{"requestFunds":{"digest":"D1"}}}`,
			},
			connectionType: http.MethodPost, api: "requestFunds",
		},
		{
			tc: writeInterfaceCase{
				name: "tendermintrpc", chainID: "SENDONCE", apiInterface: spectypes.APIInterfaceTendermintRPC,
				body:    `{"jsonrpc":"2.0","method":"broadcast_tx_sync","params":{"tx":"dHg="},"id":1}`,
				success: `{"jsonrpc":"2.0","id":1,"result":{"code":0,"data":"","log":"","codespace":"","hash":"ABC"}}`,
			},
			api: "broadcast_tx_sync",
		},
	}
	faucet := sendOnceFaucetCase()
	cases[0].tc = faucet
	for _, c := range cases {
		for _, sendOnce := range []bool{false, true} {
			name := c.tc.name + "/ordinary write reaches both"
			if sendOnce {
				name = c.tc.name + "/send-once write reaches one"
			}
			t.Run(name, func(t *testing.T) {
				tc := c.tc
				if tc.apiInterface == spectypes.APIInterfaceJsonRPC {
					if !sendOnce {
						tc = withBody(tc, sendOnceOrdinaryWrite)
					}
				} else {
					tc.parser = sendOnceWriteParser(tc.apiInterface, c.connectionType, c.api, sendOnce)
				}
				chainParser := tc.parser(t)
				upstream := func(name string) writeUpstream {
					return writeUpstream{name: name, status: http.StatusOK, body: tc.success}
				}
				hits, server := newTwoPrimaryWriteServer(t, tc, chainParser, [2]writeUpstream{upstream("a-" + t.Name()), upstream("b-" + t.Name())})
				_, err := sendWrite(t, tc, chainParser, server)
				require.NoError(t, err)
				if sendOnce {
					requireOneExecution(t, hits[:])
					return
				}
				require.Eventually(t, func() bool { return totalHits(hits[:]) == 2 }, statefulDeliveryLinger, 10*time.Millisecond)
			})
		}
	}
}
