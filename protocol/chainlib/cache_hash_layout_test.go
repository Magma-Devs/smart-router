package chainlib

import (
	"encoding/hex"
	"net/http"
	"testing"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// layoutKey is the cache key of body sent as a POST on apiInterface. The request must come
// back from hashing with the bytes it went in with: they are what the router sends a node.
func layoutKey(t *testing.T, apiInterface, body string) string {
	t.Helper()
	relayData := &pairingtypes.RelayPrivateData{
		ConnectionType: http.MethodPost,
		Data:           []byte(body),
		RequestBlock:   100,
		ApiInterface:   apiInterface,
		Metadata:       []pairingtypes.Metadata{},
	}
	hash, _, err := HashCacheRequest(relayData, "ETH1")
	require.NoError(t, err)
	require.Equal(t, body, string(relayData.Data), "hashing must hand the request back as the caller wrote it")
	return hex.EncodeToString(hash)
}

// TestHashCacheRequest_OneKeyForEveryLayoutOfACall guards the key against how a client lays
// out its JSON. Client libraries order the four members of a call differently and some indent,
// so the same call from two clients had two keys and the second paid a node for an answer the
// cache held. The layouts below are one call; the calls after them are other calls.
func TestHashCacheRequest_OneKeyForEveryLayoutOfACall(t *testing.T) {
	for _, apiInterface := range []string{spectypes.APIInterfaceJsonRPC, spectypes.APIInterfaceTendermintRPC} {
		t.Run(apiInterface, func(t *testing.T) {
			layouts := []string{
				`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",false]}`,
				`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false],"id":2}`,
				`{"method":"eth_getBlockByNumber","params":["0x64",false],"id":"abc","jsonrpc":"2.0"}`,
				`{"id":4,"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false]}`,
				`{"jsonrpc": "2.0", "id": 5, "method": "eth_getBlockByNumber", "params": ["0x64", false]}`,
				"{\n  \"jsonrpc\": \"2.0\",\n  \"id\": 6,\n  \"method\": \"eth_getBlockByNumber\",\n  \"params\": [\n    \"0x64\",\n    false\n  ]\n}\n",
				// No id at all: the id formatter adds its own, as it does without the layout.
				`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false]}`,
			}
			want := layoutKey(t, apiInterface, layouts[0])
			for _, layout := range layouts[1:] {
				require.Equal(t, want, layoutKey(t, apiInterface, layout), "one call, one key: %s", layout)
			}

			// Sensitivity control: the key still reads every token of the call.
			for name, other := range map[string]string{
				"another block":             `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x65",false]}`,
				"the block in other case":   `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0X64",false]}`,
				"another flag":              `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",true]}`,
				"the params in other order": `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":[false,"0x64"]}`,
				"another method":            `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByHash","params":["0x64",false]}`,
				"another protocol version":  `{"jsonrpc":"1.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",false]}`,
				"one more member":           `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",false],"extra":1}`,
			} {
				require.NotEqual(t, want, layoutKey(t, apiInterface, other), "%s is another call", name)
			}
		})
	}
}

// A batch is one request: its calls keep their order in the key, and each call's own layout
// does not count.
func TestHashCacheRequest_ABatchKeepsItsOrderAndNotItsLayout(t *testing.T) {
	const (
		block    = `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",false]}`
		receipts = `{"jsonrpc":"2.0","id":2,"method":"eth_getBlockReceipts","params":["0x64"]}`
	)
	want := layoutKey(t, spectypes.APIInterfaceJsonRPC, "["+block+","+receipts+"]")
	require.Equal(t, want, layoutKey(t, spectypes.APIInterfaceJsonRPC,
		`[ {"method":"eth_getBlockByNumber","params":["0x64", false],"id":7,"jsonrpc":"2.0"}, {"params":["0x64"],"method":"eth_getBlockReceipts","jsonrpc":"2.0","id":8} ]`),
		"the same batch laid out another way")
	require.NotEqual(t, want, layoutKey(t, spectypes.APIInterfaceJsonRPC, "["+receipts+","+block+"]"),
		"the same calls in another order are another batch")
}

// An object inside the params is laid out too: a call's transaction object is where client
// libraries differ most.
func TestHashCacheRequest_MembersInsideTheParams(t *testing.T) {
	want := layoutKey(t, spectypes.APIInterfaceJsonRPC,
		`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0xdAC17F958D2ee523a2206206994597C13D831ec7","data":"0x70a08231"},"0x64"]}`)
	require.Equal(t, want, layoutKey(t, spectypes.APIInterfaceJsonRPC,
		`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"data":"0x70a08231","to":"0xdAC17F958D2ee523a2206206994597C13D831ec7"},"0x64"]}`))
	require.NotEqual(t, want, layoutKey(t, spectypes.APIInterfaceJsonRPC,
		`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"data":"0x70a08231","to":"0xdac17f958d2ee523a2206206994597c13d831ec7"},"0x64"]}`),
		"an address in other case is other bytes: the key does not decide what a node reads as equal")
}

// A request the layout will not reorder keeps a key of its own bytes, so two such requests
// that differ only in member order stay apart: a reader that keeps the last of two members it
// takes for one reads them as two requests.
func TestHashCacheRequest_ARequestThatIsNotReorderedKeepsItsBytes(t *testing.T) {
	for name, pair := range map[string][2]string{
		"a repeated name": {
			`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"data":"0x01","data":"0x02"},"0x64"]}`,
			`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"data":"0x02","data":"0x01"},"0x64"]}`,
		},
		"names equal but for case": {
			`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"Data":"0x01","data":"0x02"},"0x64"]}`,
			`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"data":"0x02","Data":"0x01"},"0x64"]}`,
		},
		"two methods": {
			`{"jsonrpc":"2.0","id":1,"Method":"eth_chainId","method":"eth_getBlockByNumber","params":["0x64",false]}`,
			`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","Method":"eth_chainId","params":["0x64",false]}`,
		},
	} {
		require.NotEqual(t, layoutKey(t, spectypes.APIInterfaceJsonRPC, pair[0]), layoutKey(t, spectypes.APIInterfaceJsonRPC, pair[1]), name)
	}
}

// The other interfaces keep the key of their bytes. A REST body is read as its Content-Type
// says, which the key holds beside it, and a gRPC body is not JSON.
func TestHashCacheRequest_OtherInterfacesKeepTheKeyOfTheirBytes(t *testing.T) {
	for _, apiInterface := range []string{spectypes.APIInterfaceRest, spectypes.APIInterfaceGrpc, spectypes.APIInterfaceGraphQL} {
		require.NotEqual(t,
			layoutKey(t, apiInterface, `{"block_num_or_id":"1000","detail":true}`),
			layoutKey(t, apiInterface, `{"detail":true,"block_num_or_id":"1000"}`),
			"%s: two layouts are two keys", apiInterface)
	}
}

// TestHashCacheRequest_ARequestInTheCanonicalLayoutKeepsItsKey pins one key as a constant: the
// key of a call a client already sends in the canonical layout. It is the key a router gave
// that call before the layout was read, so an entry such a router wrote is still found. A
// change that moves this constant moves every key of the interface, and every stored entry of
// the interface with them.
func TestHashCacheRequest_ARequestInTheCanonicalLayoutKeepsItsKey(t *testing.T) {
	require.Equal(t, canonicalCallKey, layoutKey(t, spectypes.APIInterfaceJsonRPC,
		`{"id":1,"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false]}`))
}

const canonicalCallKey = "b828d9f3bfd75222578d2498cf4b5da31436818b2f91e248a84719441ad16149"
