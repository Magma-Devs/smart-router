package chainlib

import (
	"net/http"
	"testing"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	specutils "github.com/magma-Devs/smart-router/utils/keeper"
)

// The parser records each request of a batch as it reads it: whether the spec makes it a write and
// the add-on its method needs, in the batch's order, a null member included, so the router reads a
// request of the batch without parsing it again. A single request records none, and the record is
// reachable through the protocol message the router relays.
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
			`{"jsonrpc":"2.0","id":2,"method":"eth_sendRawTransaction","params":["0x01"]},`+
			`{"jsonrpc":"2.0","id":3,"method":"debug_traceTransaction","params":["0x5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6b8d2d4fb3e2f69c2b6b0f4f5f2bb6"]},`+
			`null]`)
		elements, ok := BatchElements(message)
		require.True(t, ok)
		require.Len(t, elements, 4, "one for each member, the null one included")
		require.Equal(t, BatchElement{Write: false, AddOn: ""}, elements[0])
		require.Equal(t, BatchElement{Write: true, AddOn: ""}, elements[1])
		require.Equal(t, BatchElement{Write: false, AddOn: "debug"}, elements[2])
		require.False(t, elements[3].Write, "a null member is no write")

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
		require.Equal(t, []BatchElement{{Write: false}, {Write: true}}, elements)
	})
}
