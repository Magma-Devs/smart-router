package rpcsmartrouter

import (
	"bytes"
	"context"
	"encoding/hex"
	"math"
	"net/http"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/chainlib/cacheformat"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/relayprotocol"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	zerolog "github.com/rs/zerolog"
	"github.com/stretchr/testify/require"
)

// The spelling count, read through the real chain parsers and the real key: it finds what it
// names, it gives the key the request would have written the plain way, and it moves no key.

// spellingRequest is one request as a listener hands it over. On REST, url is the path, a "?"
// and the query as the client wrote it.
type spellingRequest struct {
	name, chainID, apiInterface, connectionType, url, body string
	directive                                              string // the router-extension header, "" for none
}

// spellingParsers builds each chain's real parser once for a test.
type spellingParsers map[string]chainlib.ChainParser

func (p spellingParsers) message(t *testing.T, r spellingRequest) chainlib.ProtocolMessage {
	t.Helper()
	id := r.chainID + "/" + r.apiInterface
	if p[id] == nil {
		p[id] = relayEndSpecParser(t, r.chainID, r.apiInterface)
	}
	// The parser is told what the header asks for, as the router tells it: the key holds the
	// extensions the parser kept (MAG-6687).
	directives := map[string]string{}
	if r.directive != "" {
		directives[common.EXTENSION_OVERRIDE_HEADER_NAME] = r.directive
	}
	extensions := (&RPCSmartRouterServer{chainParser: p[id]}).getExtensionsFromDirectiveHeaders(directives)
	chainMsg, err := p[id].ParseMsg(r.url, []byte(r.body), r.connectionType, nil, extensions)
	require.NoError(t, err, "%s %s", r.url, r.body)
	reqBlock, _ := chainMsg.RequestedBlock()
	relayData := relayprotocol.NewRelayData(context.Background(), r.connectionType, r.url, []byte(r.body), 0, reqBlock, r.apiInterface, chainMsg.GetRPCMessage().GetHeaders(), chainlib.GetAddon(chainMsg), common.GetExtensionNames(chainMsg.GetExtensions()))
	return chainlib.NewProtocolMessage(chainMsg, directives, relayData, "test-dapp", "127.0.0.1")
}

func (p spellingParsers) key(t *testing.T, r spellingRequest) string {
	t.Helper()
	key, _, err := p.message(t, r).HashCacheRequest(r.chainID)
	require.NoError(t, err)
	return hex.EncodeToString(key)
}

const (
	spellingWETH      = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"
	spellingWETHLower = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
	spellingTx        = "0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"
	spellingTxUpper   = "0x5C504ED432CB51138BCF09AA5E8A410DD4A1E204EF84BFED1BE16DFBA1B22060"
	spellingQuery     = "/cosmos/staking/v1beta1/validators?"
)

func ethSpelling(name, body, directive string) spellingRequest {
	return spellingRequest{name, "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, "", body, directive}
}

// spellingGolden holds, for each request, the cache key it has on the branch this count is
// built on, printed there by HashCacheRequest before any of this file's code existed. found is
// what the count reads in it, and plain names the request whose key is its key written the
// plain way: "" when it is written the plain way already, "-" for a key no request here has.
var spellingGolden = []struct {
	request spellingRequest
	key     string
	found   cacheformat.Spelling
	plain   string
}{
	{ethSpelling("eth single, checksummed address", `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["`+spellingWETH+`","0x112a880"]}`, ""), "7555a545c9851f3de951d151f24d989fbe5b5afe6fcf7a135804b386c628ccef", cacheformat.SpellingEVMHexCase, "eth single, lower-case address"},
	{ethSpelling("eth single, lower-case address", `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["`+spellingWETHLower+`","0x112a880"]}`, ""), "f34b3b704ae9d64598b29e46ead76a5c122d89dd03b9c2a525c5273030fc8345", 0, ""},
	{ethSpelling("eth single, empty params, spaced", `{ "method":"eth_chainId", "params": [], "id":"a", "jsonrpc":"2.0" }`, ""), "738f68d242c779c3c6f9f085f99398f6996ad8e9b37b0326b59f1bd46d218dd1", cacheformat.SpellingJSONRPCEmptyParams, "eth single, no params"},
	{ethSpelling("eth single, no params", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`, ""), "eb54acc027bee97c4739df8702b079f6d8cfae904ac66dfef3b0f440a5e56723", 0, ""},
	{ethSpelling("eth single, null params", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":null}`, ""), "b8711447484a6db99496e434a82dffb274b8136dafecfda689523d2c26e9c77f", cacheformat.SpellingJSONRPCNullParams, ""},
	{ethSpelling("eth single, 0X prefix", `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0X112A880",false]}`, ""), "199af6f4202e156d407c5bb419e9432b728ac94fb85104bb71b48421ae2f00b9", cacheformat.SpellingEVMHexPrefix, ""},
	{ethSpelling("eth single, leading zero", `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x0112a880",false]}`, ""), "09d78cdad1e337bda8348f3605ca54ed201a7b34a86fd5a594a1b075e26aafaf", cacheformat.SpellingEVMHexLeadingZero, ""},
	{ethSpelling("eth single, escaped string", `{"jsonrpc":"2.0","id":1,"method":"eth_getCode","params":["0x\u0041B","0x112a880"]}`, ""), "6d0dbc69106d5e1bd72730a579cf52d023a8ef87edcbb1316c9f09c1471b1b74", cacheformat.SpellingJSONStringEscape, ""},
	{ethSpelling("eth batch, mixed case", `[{"jsonrpc":"2.0","id":1,"method":"eth_getTransactionReceipt","params":["0xABCDEF0000000000000000000000000000000000000000000000000000000001"]},{"jsonrpc":"2.0","id":2,"method":"eth_blockNumber","params":[]}]`, ""), "c465c0855838c283269ca3d4f266f13bc4d6936bfb9001703ac2f0b93139aee9", cacheformat.SpellingEVMHexCase | cacheformat.SpellingJSONRPCEmptyParams, "-"},
	{ethSpelling("eth layout refused (repeated name)", `{"jsonrpc":"2.0","id":1,"method":"eth_getCode","params":["0xAB","0x10"],"params":["`+spellingWETH+`","0x112A880"]}`, ""), "cca3c9c230be79e9a60a5cd7caf72afa0639d3af9f015043c2bb50e6fba556bb", 0, ""},
	{ethSpelling("eth single, checksummed address, archive directive", `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["`+spellingWETH+`","0x112a880"]}`, "Archive"), "63ba888f3b3f5a8eb5cd58db4563df0e5572d2eb83192834745180a2877d6ff7", cacheformat.SpellingEVMHexCase, "eth single, lower-case address, archive directive"},
	{ethSpelling("eth single, lower-case address, archive directive", `{"jsonrpc":"2.0","id":7,"method":"eth_getBalance","params":["`+spellingWETHLower+`","0x112a880"]}`, "archive"), "ad630ed6582c3dd4acf8b6b487ae5a3e73c5f3bc12298c84cd577308127af0b4", 0, ""},
	{spellingRequest{"solana getBalance", "SOLANA", spectypes.APIInterfaceJsonRPC, http.MethodPost, "", `{"jsonrpc":"2.0","id":1,"method":"getBalance","params":["0xABCDEF"]}`, ""}, "4fbc364714e4a8bd5dc56b5f19e707250f42fe701d52773b0292c1ebfcf15d73", 0, ""},
	{spellingRequest{"solana getHealth, empty params", "SOLANA", spectypes.APIInterfaceJsonRPC, http.MethodPost, "", `{"jsonrpc":"2.0","id":1,"method":"getHealth","params":[]}`, ""}, "fc411a80317ab4969f9643e1aeee4d8c8855e77b7918157fde9b69c15374c69e", cacheformat.SpellingJSONRPCEmptyParams, "-"},
	{spellingRequest{"tendermint status, empty params", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", "", `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`, ""}, "67e725daa99e769413f0d4b9e5b2512d2a724cc4b9fa8ed46abfe17846ca892c", cacheformat.SpellingJSONRPCEmptyParams, "tendermint status, no params"},
	{spellingRequest{"tendermint status, no params", "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", "", `{"jsonrpc":"2.0","id":1,"method":"status"}`, ""}, "df8d7d6c288a266fc313c18c6f47ade74f2ae8d542c8f8dd1d8a76ec622d1f42", 0, ""},
	{spellingRequest{"rest with a query", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodGet, spellingQuery + "status=BOND_STATUS_BONDED&pagination.limit=2&pagination.key=AQ%3d%3d", "", ""}, "28436111b463e9057d3b26342618ba5466aa3852c7f2a3f1fac63a66815e7bf0", cacheformat.SpellingRESTQuery, "rest with a query, in the order of its names"},
	{spellingRequest{"rest with a query, in the order of its names", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodGet, spellingQuery + "pagination.key=AQ%3D%3D&pagination.limit=2&status=BOND_STATUS_BONDED", "", ""}, "4f99ccaef39d4c83a1eb4a3b1bd32ee475cdd675fbbc4422ed35c0081ece8b09", 0, ""},
	{spellingRequest{"rest with no query", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodGet, "/cosmos/base/tendermint/v1beta1/blocks/latest?", "", ""}, "b5bf32a538a513c858bb992482bb5c59b40d023d564668d53fdaf5e1c0f2461f", 0, ""},
}

// TestCacheSpelling_EveryKeyIsTheKeyWithoutTheCount holds each golden request to the key it
// has without the count, whether its spelling is read before the key is asked for, after it,
// or never, and holds the key the count gives to the key of the request written the plain way.
func TestCacheSpelling_EveryKeyIsTheKeyWithoutTheCount(t *testing.T) {
	parsers := spellingParsers{}
	golden := map[string]string{}
	for _, g := range spellingGolden {
		golden[g.request.name] = g.key
	}
	require.Len(t, golden, len(spellingGolden))
	for _, g := range spellingGolden {
		t.Run(g.request.name, func(t *testing.T) {
			r := g.request
			require.Equal(t, g.key, parsers.key(t, r), "never read")

			readFirst := parsers.message(t, r)
			found, plainKey := chainlib.CacheKeySpelling(readFirst, r.chainID)
			key, _, err := readFirst.HashCacheRequest(r.chainID)
			require.NoError(t, err)
			require.Equal(t, g.key, hex.EncodeToString(key), "read before the key")

			readAfter := parsers.message(t, r)
			key, _, err = readAfter.HashCacheRequest(r.chainID)
			require.NoError(t, err)
			foundAfter, plainKeyAfter := chainlib.CacheKeySpelling(readAfter, r.chainID)
			again, _, err := readAfter.HashCacheRequest(r.chainID)
			require.NoError(t, err)
			require.Equal(t, g.key, hex.EncodeToString(key), "read after the key")
			require.Equal(t, key, again)
			require.Equal(t, found, foundAfter)
			require.Equal(t, plainKey, plainKeyAfter)

			require.Equal(t, g.found, found)
			switch g.plain {
			case "":
				require.Nil(t, plainKey, "written the plain way: the count gives no other key")
				require.Zero(t, found&cacheformat.SpellingCandidates)
			case "-":
				require.Len(t, plainKey, len(key))
				require.NotEqual(t, g.key, hex.EncodeToString(plainKey))
			default:
				require.Equal(t, golden[g.plain], hex.EncodeToString(plainKey), "the key of %q", g.plain)
			}
			// Asked again, a message answers from what it kept: the same bytes, not a second read.
			// Another chain id is answered for that chain and is not kept.
			otherFound, otherKey := chainlib.CacheKeySpelling(readFirst, r.chainID+"-other")
			require.Equal(t, found, otherFound)
			foundAgain, plainKeyAgain := chainlib.CacheKeySpelling(readFirst, r.chainID)
			require.Equal(t, found, foundAgain)
			require.Equal(t, plainKey, plainKeyAgain)
			if plainKey != nil {
				require.Same(t, &plainKey[0], &plainKeyAgain[0])
				require.NotEqual(t, plainKey, otherKey, "the chain is part of the key")
			}
		})
	}
}

type spellingPair struct {
	name, chainID, apiInterface, connectionType string
	a, b                                        string // bodies, or urls on REST
}

func (p spellingPair) request(spelling string) spellingRequest {
	if p.apiInterface == spectypes.APIInterfaceRest {
		return spellingRequest{p.name, p.chainID, p.apiInterface, p.connectionType, spelling, "", ""}
	}
	return spellingRequest{p.name, p.chainID, p.apiInterface, p.connectionType, "", spelling, ""}
}

func rpcCall(id, method, params string) string {
	return `{"jsonrpc":"2.0","id":` + id + `,"method":"` + method + `","params":` + params + `}`
}

var (
	ethPair = func(name, a, b string) spellingPair {
		return spellingPair{name, "ETH1", spectypes.APIInterfaceJsonRPC, http.MethodPost, a, b}
	}
	solanaPair = func(name, a, b string) spellingPair {
		return spellingPair{name, "SOLANA", spectypes.APIInterfaceJsonRPC, http.MethodPost, a, b}
	}
	tendermintPair = func(name, a, b string) spellingPair {
		return spellingPair{name, "COSMOSHUB", spectypes.APIInterfaceTendermintRPC, "", a, b}
	}
	restPair = func(name, a, b string) spellingPair {
		return spellingPair{name, "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodGet, a, b}
	}

	// spellingJoined are pairs with two keys, where b is a written the plain way.
	spellingJoined = []spellingPair{
		ethPair("getBalance: checksummed and lower address", rpcCall("1", "eth_getBalance", `["`+spellingWETH+`","0x112a880"]`), rpcCall("2", "eth_getBalance", `["`+spellingWETHLower+`","0x112a880"]`)),
		ethPair("getBalance: block number case", rpcCall("1", "eth_getBalance", `["`+spellingWETHLower+`","0x112A880"]`), rpcCall("1", "eth_getBalance", `["`+spellingWETHLower+`","0x112a880"]`)),
		ethPair("eth_call: to", rpcCall("1", "eth_call", `[{"to":"`+spellingWETH+`","data":"0x18160ddd"},"0x112a880"]`), rpcCall("1", "eth_call", `[{"to":"`+spellingWETHLower+`","data":"0x18160ddd"},"0x112a880"]`)),
		ethPair("eth_call: call data, and another layout", `{ "params":[ {"data":"0x18160DDD", "to":"`+spellingWETHLower+`"}, "0x112a880" ], "method":"eth_call", "id":"x", "jsonrpc":"2.0" }`, rpcCall("1", "eth_call", `[{"to":"`+spellingWETHLower+`","data":"0x18160ddd"},"0x112a880"]`)),
		ethPair("getLogs: address", rpcCall("1", "eth_getLogs", `[{"fromBlock":"0x112a880","toBlock":"0x112a880","address":"`+spellingWETH+`"}]`), rpcCall("1", "eth_getLogs", `[{"fromBlock":"0x112a880","toBlock":"0x112a880","address":"`+spellingWETHLower+`"}]`)),
		ethPair("getTransactionReceipt: hash", rpcCall("1", "eth_getTransactionReceipt", `["`+spellingTxUpper+`"]`), rpcCall("1", "eth_getTransactionReceipt", `["`+spellingTx+`"]`)),
		ethPair("batch: each call by its method", `[`+rpcCall("1", "eth_getBalance", `["`+spellingWETH+`","0x112a880"]`)+`,`+rpcCall("2", "eth_chainId", `[]`)+`]`, `[`+rpcCall("1", "eth_getBalance", `["`+spellingWETHLower+`","0x112a880"]`)+`,{"jsonrpc":"2.0","id":2,"method":"eth_chainId"}]`),
		ethPair("eth_chainId: empty params and none", rpcCall("1", "eth_chainId", `[]`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`),
		solanaPair("getHealth: empty params and none", rpcCall("1", "getHealth", `[]`), `{"jsonrpc":"2.0","id":1,"method":"getHealth"}`),
		tendermintPair("status: empty params and none", rpcCall("1", "status", `[]`), `{"jsonrpc":"2.0","id":1,"method":"status"}`),
		restPair("two orders", spellingQuery+"status=BOND_STATUS_BONDED&pagination.limit=2", spellingQuery+"pagination.limit=2&status=BOND_STATUS_BONDED"),
		restPair("escape case", spellingQuery+"pagination.key=AQ%3d%3d", spellingQuery+"pagination.key=AQ%3D%3D"),
	}

	// spellingApart are pairs with two keys that stay two requests written the plain way.
	spellingApart = []spellingPair{
		ethPair("0X prefix", rpcCall("1", "eth_getBlockByNumber", `["0X64",false]`), rpcCall("1", "eth_getBlockByNumber", `["0x64",false]`)),
		ethPair("leading zero", rpcCall("1", "eth_getBlockByNumber", `["0x064",false]`), rpcCall("1", "eth_getBlockByNumber", `["0x64",false]`)),
		solanaPair("Solana getBalance: no eth_ prefix", rpcCall("1", "getBalance", `["0xABCDEF"]`), rpcCall("1", "getBalance", `["0xabcdef"]`)),
		ethPair("state override: a name that is an address", rpcCall("1", "eth_call", `[{"to":"`+spellingWETHLower+`","data":"0x18160ddd"},"0x112a880",{"`+spellingWETH+`":{"balance":"0x1"}}]`), rpcCall("1", "eth_call", `[{"to":"`+spellingWETHLower+`","data":"0x18160ddd"},"0x112a880",{"`+spellingWETHLower+`":{"balance":"0x1"}}]`)),
		ethPair("string with an escape", rpcCall("1", "eth_getCode", `["0x\u0041B","0x112a880"]`), rpcCall("1", "eth_getCode", `["0x\u0061b","0x112a880"]`)),
		ethPair("batch: a call with another method", `[`+rpcCall("1", "eth_chainId", `[]`)+`,`+rpcCall("2", "net_version", `["0xAB"]`)+`]`, `[`+rpcCall("1", "eth_chainId", `[]`)+`,`+rpcCall("2", "net_version", `["0xab"]`)+`]`),
		ethPair("params null", rpcCall("1", "eth_chainId", `null`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`),
		ethPair("params null and empty list", rpcCall("1", "eth_chainId", `null`), rpcCall("1", "eth_chainId", `[]`)),
		tendermintPair("params empty object", rpcCall("1", "status", `{}`), `{"jsonrpc":"2.0","id":1,"method":"status"}`),
		tendermintPair("params empty object and empty list", rpcCall("1", "status", `{}`), rpcCall("1", "status", `[]`)),
		tendermintPair("Tendermint RPC: hex case is not read", rpcCall("1", "block_by_hash", `["0xABCDEF"]`), rpcCall("1", "block_by_hash", `["0xabcdef"]`)),
		restPair("repeated name order", spellingQuery+"status=BOND_STATUS_BONDED&status=BOND_STATUS_UNBONDED", spellingQuery+"status=BOND_STATUS_UNBONDED&status=BOND_STATUS_BONDED"),
		restPair("plus and %20", spellingQuery+"q=a+b", spellingQuery+"q=a%20b"),
		restPair("trailing slash", "/cosmos/staking/v1beta1/validators?pagination.limit=2", "/cosmos/staking/v1beta1/validators/?pagination.limit=2"),
		restPair("escape in the path", "/cosmos/bank/v1beta1/supply/by_denom/ibc%2fAB?", "/cosmos/bank/v1beta1/supply/by_denom/ibc%2FAB?"),
		restPair("trailing ampersand", spellingQuery+"pagination.limit=2", spellingQuery+"pagination.limit=2&"),
	}
)

// TestCacheSpelling_PairsThroughTheRealKey reads each pair through the real parsers and the
// real HashCacheRequest. Every pair has two keys, read or not. For a pair one rule would join,
// the count gives the first spelling the key of the second; for a pair that must stay apart,
// the keys the two would have written the plain way are still two.
func TestCacheSpelling_PairsThroughTheRealKey(t *testing.T) {
	parsers := spellingParsers{}
	// read returns a request's key, and the key it would have written the plain way.
	read := func(r spellingRequest) (key, plain string, found cacheformat.Spelling) {
		before := parsers.key(t, r)
		msg := parsers.message(t, r)
		found, plainKey := chainlib.CacheKeySpelling(msg, r.chainID)
		own, _, err := msg.HashCacheRequest(r.chainID)
		require.NoError(t, err)
		require.Equal(t, before, hex.EncodeToString(own), "the count moves no key: %s", r.name)
		if plainKey == nil {
			require.Zero(t, found&cacheformat.SpellingCandidates, r.name)
			return before, before, found
		}
		require.NotZero(t, found&cacheformat.SpellingCandidates, r.name)
		require.NotEqual(t, before, hex.EncodeToString(plainKey), r.name)
		return before, hex.EncodeToString(plainKey), found
	}
	for _, p := range spellingJoined {
		t.Run("joined/"+p.name, func(t *testing.T) {
			keyA, plainA, foundA := read(p.request(p.a))
			keyB, plainB, foundB := read(p.request(p.b))
			require.NotEqual(t, keyA, keyB, "two keys")
			require.Equal(t, keyB, plainA, "the first, written the plain way, has the second's key")
			require.Equal(t, keyB, plainB, "the second is written the plain way")
			require.NotZero(t, foundA&cacheformat.SpellingCandidates)
			require.Zero(t, foundB)
		})
	}
	for _, p := range spellingApart {
		t.Run("apart/"+p.name, func(t *testing.T) {
			keyA, plainA, _ := read(p.request(p.a))
			keyB, plainB, _ := read(p.request(p.b))
			require.NotEqual(t, keyA, keyB, "two keys")
			require.NotEqual(t, plainA, plainB, "two keys written the plain way")
		})
	}
}

// TestCacheSpelling_NeverWritesTheRequest reads the spelling of requests the plain way would
// change and holds the request a node is sent, its bytes and its url, to what the caller wrote.
func TestCacheSpelling_NeverWritesTheRequest(t *testing.T) {
	parsers := spellingParsers{}
	body := `{ "params":[ {"data":"0x18160DDD", "to":"` + spellingWETH + `"}, "0x112A880" ], "method":"eth_call", "id":"x", "jsonrpc":"2.0" }`
	msg := parsers.message(t, ethSpelling("eth_call", body, ""))
	found, plainKey := chainlib.CacheKeySpelling(msg, "ETH1")
	require.Equal(t, cacheformat.SpellingEVMHexCase, found)
	require.NotNil(t, plainKey)
	require.Equal(t, body, string(msg.RelayPrivateData().Data))

	empty := `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`
	msg = parsers.message(t, ethSpelling("eth_chainId", empty, ""))
	found, _ = chainlib.CacheKeySpelling(msg, "ETH1")
	require.Equal(t, cacheformat.SpellingJSONRPCEmptyParams, found)
	require.Equal(t, empty, string(msg.RelayPrivateData().Data))

	url := spellingQuery + "status=BOND_STATUS_BONDED&pagination.key=AQ%3d%3d"
	restMsg := parsers.message(t, spellingRequest{"rest", "COSMOSHUB", spectypes.APIInterfaceRest, http.MethodGet, url, "", ""})
	found, plainKey = chainlib.CacheKeySpelling(restMsg, "COSMOSHUB")
	require.Equal(t, cacheformat.SpellingRESTQuery, found)
	require.NotNil(t, plainKey)
	require.Equal(t, url, restMsg.RelayPrivateData().ApiUrl)
}

// Attempts of one request that ask at once get one answer: the read is kept without a lock.
func TestCacheSpelling_AskedAtOnce(t *testing.T) {
	msg := spellingParsers{}.message(t, ethSpelling("eth_getBalance", spellingBalanceChecksummed, ""))
	const askers = 16
	keys := make([][]byte, askers)
	var wait sync.WaitGroup
	for i := range askers {
		wait.Go(func() {
			found, key := chainlib.CacheKeySpelling(msg, "ETH1")
			if found == cacheformat.SpellingEVMHexCase {
				keys[i] = key
			}
		})
	}
	wait.Wait()
	for _, key := range keys {
		require.NotNil(t, key)
		require.Equal(t, keys[0], key)
	}
	_, kept := chainlib.CacheKeySpelling(msg, "ETH1")
	_, again := chainlib.CacheKeySpelling(msg, "ETH1")
	require.Same(t, &kept[0], &again[0])
}

// A lookup whose hash is too short for a fingerprint has no key on relay_end, so its request's
// spelling is not read: a spelling is counted beside a key, never alone.
func TestNotePrimaryLookup_NoKeyNoSpelling(t *testing.T) {
	parser := ethJsonRPCParser(t)
	server := ethDecisionServer(parser)
	read := additionalCacheMetricsOf(server)
	reads := &atomic.Int32{}
	msg := spellingCounter{ethProtocolMessage(t, parser, spellingBalanceChecksummed, decisionTip), reads}
	hash, _, err := msg.HashCacheRequest("ETH1")
	require.NoError(t, err)

	var report common.CacheLookupReport
	server.notePrimaryLookup(&report, msg, hash[:7], 100, common.CacheLookupNotFound, 0)
	require.False(t, report.HasKey)
	require.False(t, report.HasSpellingKey)
	require.Zero(t, reads.Load())
	require.Empty(t, read(t, "smartrouter_cache_lookup_spellings_total", nil))

	server.notePrimaryLookup(&report, msg, hash, 100, common.CacheLookupNotFound, 0)
	require.True(t, report.HasKey)
	require.True(t, report.HasSpellingKey)
	require.Equal(t, int32(1), reads.Load())
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"spelling": "evm_hex_case"}))
}

// A message that is no chainlib.CacheKeySpeller reads as written the plain way.
func TestCacheSpelling_AMessageThatCannotSay(t *testing.T) {
	msg := spellingParsers{}.message(t, ethSpelling("eth_chainId", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`, ""))
	found, plainKey := chainlib.CacheKeySpelling(messageOverride{ProtocolMessage: msg}, "ETH1")
	require.Zero(t, found)
	require.Nil(t, plainKey)
}

// Each spelling the reader finds is counted under one label, and the labels are the enum's.
func TestCacheSpellings_OneLabelForEachSpelling(t *testing.T) {
	var labels []string
	var all cacheformat.Spelling
	for _, spelling := range cacheSpellings {
		require.Zero(t, spelling.found&(spelling.found-1), "%s stands for one spelling", spelling.label)
		require.Zero(t, all&spelling.found, "%s is listed once", spelling.label)
		all |= spelling.found
		labels = append(labels, spelling.label)
	}
	require.Equal(t, common.CacheSpellings, labels)
	require.Equal(t, cacheformat.Spelling(1<<len(common.CacheSpellings)-1), all, "every spelling the reader can find")
	require.Equal(t, cacheformat.SpellingEVMHexCase|cacheformat.SpellingJSONRPCEmptyParams|cacheformat.SpellingRESTQuery, cacheformat.SpellingCandidates)
}

// spellingCounter wraps a parsed request and counts how often its spelling is read.
type spellingCounter struct {
	chainlib.ProtocolMessage
	reads *atomic.Int32
}

func (c spellingCounter) CacheKeySpelling(chainId string) (cacheformat.Spelling, []byte) {
	c.reads.Add(1)
	return chainlib.CacheKeySpelling(c.ProtocolMessage, chainId)
}

// sendCounted sends body as SendRelay does, parse and then relay, with the parsed request
// wrapped so that every read of its spelling is counted.
func sendCounted(t *testing.T, server *RPCSmartRouterServer, guid uint64, body string, reads *atomic.Int32) *common.RelayResult {
	t.Helper()
	ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
	defer cancel()
	msg, err := server.ParseRelay(ctx, "", body, http.MethodPost, relayEndNoCustomerID, "", nil)
	require.NoError(t, err)
	_, isSpeller := msg.(chainlib.CacheKeySpeller)
	require.True(t, isSpeller, "a request the router parses can say how it is spelled")
	result, err := server.SendParsedRelay(ctx, nil, spellingCounter{msg, reads})
	require.NoError(t, err)
	return result
}

const (
	spellingBalanceChecksummed = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["` + spellingWETH + `","0x64"]}`
	spellingBalanceLower       = `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["` + spellingWETHLower + `","0x64"]}`
)

// A router run without --additional-cache-metrics never reads how a request is spelled, and
// one run with it reads it once for each lookup. Both look up, miss and send the same.
func TestCacheSpelling_ReadOnlyWithTheFlag(t *testing.T) {
	rand.InitRandomSeed()
	for _, on := range []bool{false, true} {
		t.Run(flagged(on, "with the flag", "without the flag"), func(t *testing.T) {
			cache, valkey := valkeyCacheForTest(t)
			taken := &atomic.Int32{}
			server := newCacheRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 0, taken)}}, nil)
			read := metricsOf(server)
			if on {
				read = additionalCacheMetricsOf(server)
			}
			events := captureRelayEnds(t)
			reads := &atomic.Int32{}

			for i, body := range []string{spellingBalanceChecksummed, spellingBalanceLower, ethRequest("eth_chainId", `[]`), spellingBalanceChecksummed} {
				result := sendCounted(t, server, uint64(7600+i), body, reads)
				require.Equal(t, on, result.CacheLookup.HasKey)
				require.Equal(t, on && i != 1, result.CacheLookup.HasSpellingKey, "request %d", i)
			}
			require.Eventually(t, func() bool { return storedEntries(valkey) == 3 }, 3*time.Second, 10*time.Millisecond)
			require.Equal(t, int32(3), taken.Load(), "three requests, three keys, and the fourth a hit: as without the count")
			require.Equal(t, 4.0, counterSum(t, read, "smartrouter_cache_requests_total", map[string]string{"cache_tier": "primary"}), "four lookups either way")
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_success_total", map[string]string{"cache_tier": "primary"}))

			if !on {
				require.Zero(t, reads.Load(), "no spelling is read without the flag")
				require.Empty(t, read(t, "smartrouter_cache_lookup_spellings_total", nil))
				for i := range 4 {
					require.Nil(t, cacheObjectOf(t, events(), uint64(7600+i)))
				}
				return
			}
			require.Equal(t, int32(4), reads.Load(), "once for each lookup")
			require.Equal(t, 2.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"method": "eth_getBalance", "spelling": "evm_hex_case"}))
			require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"method": "eth_chainId", "spelling": "jsonrpc_empty_params"}))
			require.Equal(t, 3.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", nil))
		})
	}
}

// Whole requests through a router run with --additional-cache-metrics: each spelling is counted
// under its label, and relay_end carries the key the request would have written the plain way,
// which is the key the plain request has. The lookups, the misses and the calls to the node
// are those of a router that counts nothing.
func TestCacheSpelling_CountedAndOnRelayEnd(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	node := ethNode(map[string]string{"eth_getBlockByNumber": decisionBlock}, 0, taken)
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", node}}, nil)
	events := captureRelayEnds(t)

	block := func(number string) string { return ethRequest("eth_getBlockByNumber", `["`+number+`",false]`) }
	steps := []struct {
		name      string
		body      string
		lookup    string
		spellings []string
		plain     string // the step whose key this request has written the plain way
		entries   int
	}{
		{"a checksummed address", spellingBalanceChecksummed, "not_found", []string{"evm_hex_case"}, "a lower-case address", 1},
		{"a lower-case address", spellingBalanceLower, "not_found", nil, "", 2},
		{"a checksummed address again", spellingBalanceChecksummed, "hit", []string{"evm_hex_case"}, "a lower-case address", 2},
		{"a block", block("0x64"), "not_found", nil, "", 3},
		{"a block, 0X", block("0X64"), "not_found", []string{"evm_hex_prefix"}, "", 4},
		{"a block, leading zero", block("0x064"), "not_found", []string{"evm_hex_leading_zero"}, "", 5},
		{"a block, upper case and a leading zero", block("0x06A"), "not_found", []string{"evm_hex_case", "evm_hex_leading_zero"}, "-", 6},
		{"no params", `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`, "not_found", nil, "", 7},
		{"empty params", ethRequest("eth_chainId", `[]`), "not_found", []string{"jsonrpc_empty_params"}, "no params", 8},
		{"null params", ethRequest("eth_chainId", `null`), "not_found", []string{"jsonrpc_null_params"}, "", 9},
		{"a string with an escape", ethRequest("eth_getBalance", `["`+spellingWETHLower+`","0x6\u0034"]`), "not_found", []string{"json_string_escape"}, "", 10},
	}
	keys := map[string]string{}
	plainKeys := map[string]string{}
	wantCounts := map[string]float64{}
	for i, step := range steps {
		guid := uint64(7620 + i)
		_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", step.body)
		require.NoError(t, err, step.name)
		require.Eventually(t, func() bool { return storedEntries(valkey) == step.entries }, 3*time.Second, 10*time.Millisecond, step.name)

		object := cacheObjectOf(t, events(), guid)
		require.Equal(t, step.lookup, object["lookup"], step.name)
		key, _ := object["key"].(string)
		require.Len(t, key, 16, step.name)
		keys[step.name] = key
		plainKey, hasPlain := object["spelling_key"].(string)
		require.Equal(t, step.plain != "", hasPlain, "%s: %v", step.name, object)
		if hasPlain {
			require.Len(t, plainKey, 16, step.name)
			require.NotEqual(t, key, plainKey, step.name)
			plainKeys[step.name] = plainKey
		}
		for _, spelling := range step.spellings {
			wantCounts[spelling]++
		}
	}
	require.Equal(t, int32(len(steps)-1), taken.Load(), "every request but the hit reached the node: no two spellings share an entry")
	for _, step := range steps {
		if step.plain != "" && step.plain != "-" {
			require.Equal(t, keys[step.plain], plainKeys[step.name], "%s has the key of %q written the plain way", step.name, step.plain)
		}
		for _, other := range steps {
			if other.body != step.body {
				require.NotEqual(t, keys[step.name], keys[other.name], "%s and %s", step.name, other.name)
			}
		}
	}
	require.Equal(t, keys["a checksummed address"], keys["a checksummed address again"])

	total := 0.0
	for _, spelling := range common.CacheSpellings {
		require.Equal(t, wantCounts[spelling], counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"spelling": spelling}), spelling)
		total += wantCounts[spelling]
	}
	require.Equal(t, total, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", nil))
	require.Equal(t, 2.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"spec": "ETH1", "apiInterface": "jsonrpc", "method": "eth_getBalance", "spelling": "evm_hex_case"}))
	require.Equal(t, float64(len(steps)), counterSum(t, read, "smartrouter_cache_lookup_results_total", nil), "one lookup for each request, as without the count")
}

// The count reads the request, not the store's answer: on the gRPC cache server, whose lookup says
// only that it missed, a spelling is counted and its plain key written on relay_end as on the RESP
// backend.
func TestCacheSpelling_OnTheGRPCCacheServer(t *testing.T) {
	rand.InitRandomSeed()
	cache, _ := startCacheServerForTest(t)
	taken := &atomic.Int32{}
	server, read := newCacheDecisionRouter(t, cache, []relayEndNode{{"node-a", ethNode(nil, 0, taken)}}, nil)
	events := captureRelayEnds(t)
	send := func(guid uint64, body string) map[string]any {
		_, err := sendRelayEnd(t, server, guid, relayEndShortWait, "", body)
		require.NoError(t, err)
		return cacheObjectOf(t, events(), guid)
	}
	checksummed, lower := send(7670, spellingBalanceChecksummed), send(7671, spellingBalanceLower)
	require.Equal(t, common.CacheLookupMiss, checksummed["lookup"])
	require.Equal(t, common.CacheLookupMiss, lower["lookup"], "two keys: the second spelling is not served the first's entry")
	require.Equal(t, int32(2), taken.Load())
	require.Equal(t, lower["key"], checksummed["spelling_key"])
	require.NotEqual(t, lower["key"], checksummed["key"])
	require.NotContains(t, lower, "spelling_key")
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"spelling": "evm_hex_case"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", nil))
}

// A REST request whose query is written in another order is counted, and its relay_end carries
// the key of the request with its pairs in the order of their names.
func TestCacheSpelling_RESTQueryThroughARelay(t *testing.T) {
	rand.InitRandomSeed()
	cache, valkey := valkeyCacheForTest(t)
	taken := &atomic.Int32{}
	reply := func(w http.ResponseWriter, r *http.Request) {
		taken.Add(1)
		relayEndReply(http.StatusOK, `{"validators":[],"pagination":{"next_key":null,"total":"0"}}`, 0)(w, r)
	}
	server, _ := newRelayEndServerWithBackups(t, "COSMOSHUB", spectypes.APIInterfaceRest, relayEndSpecParser(t, "COSMOSHUB", spectypes.APIInterfaceRest), []relayEndNode{{"node-a", reply}}, nil)
	server.cache = cache
	server.chainState = freshTip("COSMOSHUB", decisionTip)
	read := additionalCacheMetricsOf(server)
	events := captureRelayEnds(t)

	send := func(guid uint64, url string) map[string]any {
		ctx, cancel := context.WithTimeout(utils.WithUniqueIdentifier(context.Background(), guid), relayEndShortWait)
		defer cancel()
		_, err := server.SendRelay(ctx, url, "", http.MethodGet, relayEndNoCustomerID, "", nil, nil)
		require.NoError(t, err)
		return cacheObjectOf(t, events(), guid)
	}
	unordered := send(7660, spellingQuery+"status=BOND_STATUS_BONDED&pagination.limit=2")
	require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 10*time.Millisecond)
	ordered := send(7661, spellingQuery+"pagination.limit=2&status=BOND_STATUS_BONDED")

	require.Equal(t, "not_found", ordered["lookup"], "two keys: the second spelling is not served the first's entry")
	require.Equal(t, int32(2), taken.Load())
	require.NotContains(t, ordered, "spelling_key")
	require.Equal(t, ordered["key"], unordered["spelling_key"])
	require.NotEqual(t, ordered["key"], unordered["key"])
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", map[string]string{"spec": "COSMOSHUB", "apiInterface": "rest", "spelling": "rest_query"}))
	require.Equal(t, 1.0, counterSum(t, read, "smartrouter_cache_lookup_spellings_total", nil))
}

// relay_end writes spelling_key beside the key it stands in for, and never without one.
func TestRelayEndCacheOf_SpellingKey(t *testing.T) {
	report := common.CacheLookupReport{PrimaryResult: common.CacheLookupNotFound, KeyKind: common.CacheKeyFinalBlock, KeyFingerprint: 0xff, HasKey: true, SpellingKeyFingerprint: 0x1e, HasSpellingKey: true}
	require.Equal(t,
		&relayEndCache{lookup: common.CacheLookupNotFound, key: "00000000000000ff", keyKind: common.CacheKeyFinalBlock, spellingKey: "000000000000001e"},
		relayEndCacheOf(&common.RelayResult{CacheLookup: report}))

	report.HasSpellingKey = false
	require.Empty(t, relayEndCacheOf(&common.RelayResult{CacheLookup: report}).spellingKey)

	report.HasSpellingKey, report.HasKey = true, false
	require.Empty(t, relayEndCacheOf(&common.RelayResult{CacheLookup: report}).spellingKey, "no key, no key written the plain way")
}

// The most the cache object adds to a relay_end line, over every value its fields take: the number
// docs/RELAY-END-EVENT.md and the flag's help give.
func TestRelayEndCache_TheLongestObject(t *testing.T) {
	writes := []relayEndCache{{write: common.CacheStoreFinalized}, {write: common.CacheStoreNonFinalized}}
	for _, reason := range common.CacheWriteSkipReasons {
		writes = append(writes, relayEndCache{write: relayEndCacheWriteSkipped, writeSkip: reason})
	}
	longest := 0
	size := func(cache relayEndCache) int {
		var line bytes.Buffer
		logger := zerolog.New(&line)
		logger.Log().Object("cache", &cache).Send()
		return line.Len() - len(`{}`+"\n") + len(`,`)
	}
	for _, lookup := range common.CacheLookupResults {
		for _, keyKind := range common.CacheKeyKinds {
			for _, write := range writes {
				cache := relayEndCache{
					lookup: lookup, key: cacheKeyHex(1), keyKind: keyKind, spellingKey: cacheKeyHex(2),
					inFlight: true, write: write.write, writeSkip: write.writeSkip,
				}
				longest = max(longest, size(cache))
			}
		}
	}
	// A hit says its age, and carries no write and no other request in flight: with the longest age
	// there is, it is still the shorter line.
	for _, keyKind := range common.CacheKeyKinds {
		hit := relayEndCache{lookup: common.CacheLookupHit, key: cacheKeyHex(1), keyKind: keyKind, spellingKey: cacheKeyHex(2), age: math.MaxInt64, hasAge: true}
		require.Less(t, size(hit), longest)
	}
	require.Equal(t, 191, longest, "the bytes of ,\"cache\":{...} at its longest")
}
