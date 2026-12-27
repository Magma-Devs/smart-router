package chainlib

import (
	"context"
	"net/http"
	"runtime"
	"strings"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/chainlib/extensionslib"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

func ethJSONRPCParser(t *testing.T) ChainParser {
	t.Helper()
	chainParser, _, _, closeServer, _, err := CreateChainLibMocks(context.Background(), "ETH1", spectypes.APIInterfaceJsonRPC, http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}), nil, "../../", nil)
	if closeServer != nil {
		t.Cleanup(closeServer)
	}
	require.NoError(t, err)
	return chainParser
}

func batchOf(methods ...string) []byte {
	elements := make([]string, len(methods))
	for i, method := range methods {
		elements[i] = `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":[]}`
	}
	return []byte("[" + strings.Join(elements, ",") + "]")
}

// A batch's api is named after its elements, in their order, joined by SEP, whatever their number,
// and the spec's own api keeps its name.
func TestBatchName_JoinsTheElementsNames(t *testing.T) {
	parser := ethJSONRPCParser(t)
	for _, methods := range [][]string{
		{"eth_chainId"},
		{"eth_chainId", "eth_blockNumber"},
		{"eth_chainId", "eth_blockNumber", "eth_chainId", "eth_gasPrice"},
	} {
		message, err := parser.ParseMsg("", batchOf(methods...), http.MethodPost, nil, extensionslib.ExtensionInfo{})
		require.NoError(t, err)
		require.Equal(t, strings.Join(methods, SEP), message.GetApi().GetName())
	}
	single, err := parser.ParseMsg("", []byte(`{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`), http.MethodPost, nil, extensionslib.ExtensionInfo{})
	require.NoError(t, err)
	require.Equal(t, "eth_chainId", single.GetApi().GetName())
}

// Eight times the elements must cost about eight times the memory. A name rebuilt for every element
// costs sixty times.
func TestBatchParse_MemoryGrowsWithTheBatch(t *testing.T) {
	parser := ethJSONRPCParser(t)
	allocated := func(elements int) uint64 {
		body := batchOf(strings.Split(strings.Repeat("eth_blockNumber,", elements-1)+"eth_blockNumber", ",")...)
		var before, after runtime.MemStats
		runtime.ReadMemStats(&before)
		_, err := parser.ParseMsg("", body, http.MethodPost, nil, extensionslib.ExtensionInfo{})
		runtime.ReadMemStats(&after)
		require.NoError(t, err)
		return after.TotalAlloc - before.TotalAlloc
	}
	allocated(1000) // whatever the first parse sets up
	small, large := allocated(1000), allocated(8000)
	require.Less(t, large, 16*small, "1,000 elements allocated %d bytes, 8,000 allocated %d", small, large)
}
