package chainlib

import (
	"encoding/json"
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
)

// The parser records each request of a batch as it reads it: whether the spec makes it a write, the
// add-on its method needs, and its id as the client wrote it, in the batch's order, so the router
// reads a request of the batch without parsing it again. A single request records none, and the
// record is reachable through the protocol message the router relays. A batch with a null member is
// relayed, the member as the caller wrote it (rulebook Part I R-A): it is recorded as an element with
// no id that is no write, as an element that names no method is.
func TestBatchElements_TheParserRecordsEachRequestOfABatch(t *testing.T) {
	parserFor := func(t *testing.T, chainID, apiInterface string) ChainParser {
		t.Helper()
		spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, chainID)
		require.NoError(t, err)
		parser, err := NewChainParser(apiInterface)
		require.NoError(t, err)
		parser.SetSpec(spec)
		return parser
	}
	parse := func(t *testing.T, parser ChainParser, body string) ChainMessage {
		t.Helper()
		connectionType := http.MethodPost
		if _, tendermint := parser.(*TendermintChainParser); tendermint {
			connectionType = "" // the Tendermint listener's POST
		}
		message, err := parser.ParseMsg("", []byte(body), connectionType, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		return message
	}

	t.Run("jsonrpc", func(t *testing.T) {
		parser := parserFor(t, "ETH1", spectypes.APIInterfaceJsonRPC)
		message := parse(t, parser, `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},`+
			`{"jsonrpc":"2.0","id":"w2","method":"eth_sendRawTransaction","params":["0x01"]},`+
			`{"jsonrpc":"2.0","id":3,"method":"debug_traceTransaction","params":["0x5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6"]},`+
			`{"jsonrpc":"2.0","method":"eth_sendRawTransaction","params":["0x01"]},`+
			`{"jsonrpc":"2.0","id":null,"method":"eth_chainId","params":[]},`+
			`{"jsonrpc":"2.0","id":7,"method":"eth_noSuchMethod","params":[]}]`)
		elements, ok := BatchElements(message)
		require.True(t, ok)
		require.Len(t, elements, 6, "one for each member")
		require.Equal(t, BatchElement{Write: false, AddOn: "", ID: json.RawMessage(`1`)}, elements[0])
		require.Equal(t, BatchElement{Write: true, AddOn: "", ID: json.RawMessage(`"w2"`)}, elements[1], "the id as the client wrote it")
		require.Equal(t, BatchElement{Write: false, AddOn: "debug", ID: json.RawMessage(`3`)}, elements[2])
		require.True(t, elements[3].Write)
		require.Nil(t, elements[3].ID, "a notification has no id")
		require.Equal(t, json.RawMessage(`null`), elements[4].ID, "an id written null is an id")
		require.Equal(t, BatchElement{Write: false, AddOn: "", ID: json.RawMessage(`7`)}, elements[5], "a method the spec does not declare is no write")

		withNoRequest, ok := BatchElements(parse(t, parser, `[{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]},null,{"jsonrpc":"2.0","id":2}]`))
		require.True(t, ok)
		require.Equal(t, []BatchElement{{ID: json.RawMessage(`1`)}, {}, {ID: json.RawMessage(`2`)}}, withNoRequest,
			"a null member has no id, and neither it nor an element that names no method is a write")

		protocolMessage := NewProtocolMessage(message, nil, nil, "", "")
		throughProtocolMessage, ok := BatchElements(protocolMessage)
		require.True(t, ok)
		require.Equal(t, elements, throughProtocolMessage)

		_, ok = BatchElements(parse(t, parser, `{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction","params":["0x01"]}`))
		require.False(t, ok, "a single request is no batch")
		_, ok = BatchElements(parse(t, parser, `[{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction","params":["0x01"]}]`))
		require.True(t, ok, "a batch of one is a batch")
	})

	t.Run("tendermintrpc", func(t *testing.T) {
		parser := parserFor(t, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC)
		message := parse(t, parser, `[{"jsonrpc":"2.0","id":1,"method":"status","params":{}},{"jsonrpc":"2.0","id":2,"method":"broadcast_tx_sync","params":{"tx":"dHg="}}]`)
		elements, ok := BatchElements(message)
		require.True(t, ok)
		require.Equal(t, []BatchElement{{Write: false, ID: json.RawMessage(`1`)}, {Write: true, ID: json.RawMessage(`2`)}}, elements)
	})
}

// A batch carries no parse directive of its own, so each element records whether its method is a
// subscribe or an unsubscribe: its spec entry's SUBSCRIBE, UNSUBSCRIBE or UNSUBSCRIBE_ALL directive.
// The success rate leaves out a batch of nothing else (MAG-5250).
func TestBatchElements_EachRecordsWhetherItIsASubscription(t *testing.T) {
	for _, tc := range []struct {
		chainID, apiInterface, connectionType, body string
		want                                        []bool
	}{
		{
			"ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost,
			`[{"jsonrpc":"2.0","id":1,"method":"eth_subscribe","params":["newHeads"]},{"jsonrpc":"2.0","id":2,"method":"eth_unsubscribe","params":["0x1"]},{"jsonrpc":"2.0","id":3,"method":"eth_blockNumber","params":[]}]`,
			[]bool{true, true, false},
		},
		{
			"COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "",
			`[{"jsonrpc":"2.0","id":1,"method":"subscribe","params":{"query":"tm.event='NewBlock'"}},{"jsonrpc":"2.0","id":2,"method":"unsubscribe_all","params":{}},{"jsonrpc":"2.0","id":3,"method":"status","params":{}}]`,
			[]bool{true, true, false},
		},
	} {
		t.Run(tc.chainID, func(t *testing.T) {
			spec, err := specutils.GetSpecFromLocalDirs([]string{"../../specs/"}, tc.chainID)
			require.NoError(t, err)
			parser, err := NewChainParser(tc.apiInterface)
			require.NoError(t, err)
			parser.SetSpec(spec)
			message, err := parser.ParseMsg("", []byte(tc.body), tc.connectionType, nil, extensionslib.ExtensionInfo{})
			require.NoError(t, err)
			elements, ok := BatchElements(message)
			require.True(t, ok)
			got := make([]bool, 0, len(elements))
			for _, element := range elements {
				got = append(got, element.Subscription)
			}
			require.Equal(t, tc.want, got)
			require.False(t, IsSubscriptionMethod(message), "the batch itself carries no subscription directive")
		})
	}
}
