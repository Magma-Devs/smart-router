package cacheformat

import (
	"bytes"
	"encoding/json"
	"fmt"
	"math/rand"
	"regexp"
	"slices"
	"strings"
	"testing"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

const (
	jsonRPC    = spectypes.APIInterfaceJsonRPC
	tendermint = spectypes.APIInterfaceTendermintRPC
	rest       = spectypes.APIInterfaceRest
)

// spellingOf reads a request body and returns what was found and the bytes the key would be
// computed over written the plain way, having checked that the body was not written to.
func spellingOf(t testing.TB, apiInterface, body string) (Spelling, string) {
	t.Helper()
	data := []byte(body)
	found, plain, url := ReadSpelling(apiInterface, data, "")
	require.Equal(t, body, string(data), "the request is never written to")
	require.Empty(t, url)
	return found, string(plain)
}

// plainOf is the bytes the key would be computed over with the request written the plain way.
func plainOf(t testing.TB, apiInterface, body string) string {
	t.Helper()
	_, plain := spellingOf(t, apiInterface, body)
	return plain
}

// layoutOf is the bytes the key is computed over.
func layoutOf(apiInterface, body string) string {
	return string(RequestForKey(apiInterface, []byte(body)))
}

// plainURL is a REST url with its query written the plain way.
func plainURL(url string) string {
	_, _, plain := ReadSpelling(rest, nil, url)
	return plain
}

func call(method, params string) string {
	return `{"jsonrpc":"2.0","id":1,"method":"` + method + `","params":` + params + `}`
}

const (
	wethChecksummed = "0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"
	wethLower       = "0xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2"
	wethUpper       = "0xC02AAA39B223FE8D0A0E5C4F27EAD9083C756CC2"
	txLower         = "0x5c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"
	txUpper         = "0x5C504ED432CB51138BCF09AA5E8A410DD4A1E204EF84BFED1BE16DFBA1B22060"
	transferLower   = "0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef"
	transferUpper   = "0xDDF252AD1BE2C89B69C2B068FC378DAA952BA7F163C4A11628F55A4DF523B3EF"
)

type spellingPair struct {
	name, apiInterface, a, b string
}

// hexCaseJoined are pairs every EVM node reads as one request: they differ only in the letter
// case of hex digits in a string value of the params. b is the plain way of writing a.
var hexCaseJoined = []spellingPair{
	{"getBalance, checksummed and lower address", jsonRPC, call("eth_getBalance", `["`+wethChecksummed+`","0x112a880"]`), call("eth_getBalance", `["`+wethLower+`","0x112a880"]`)},
	{"getBalance, all-upper digits", jsonRPC, call("eth_getBalance", `["`+wethUpper+`","0x112a880"]`), call("eth_getBalance", `["`+wethLower+`","0x112a880"]`)},
	{"getBalance, block number case", jsonRPC, call("eth_getBalance", `["`+wethLower+`","0x112A880"]`), call("eth_getBalance", `["`+wethLower+`","0x112a880"]`)},
	{"eth_call, to", jsonRPC, call("eth_call", `[{"to":"`+wethChecksummed+`","data":"0x18160ddd"},"0x112a880"]`), call("eth_call", `[{"to":"`+wethLower+`","data":"0x18160ddd"},"0x112a880"]`)},
	{"eth_call, call data", jsonRPC, call("eth_call", `[{"to":"`+wethLower+`","data":"0x18160DDD"},"latest"]`), call("eth_call", `[{"to":"`+wethLower+`","data":"0x18160ddd"},"latest"]`)},
	{"eth_call, another layout too", jsonRPC, `{ "params":[ {"data":"0x18160DDD", "to":"` + wethChecksummed + `"}, "latest" ], "method":"eth_call", "id":1, "jsonrpc":"2.0" }`, call("eth_call", `[{"to":"`+wethLower+`","data":"0x18160ddd"},"latest"]`)},
	{"getLogs, address", jsonRPC, call("eth_getLogs", `[{"fromBlock":"0x112a880","toBlock":"0x112a880","address":"`+wethChecksummed+`"}]`), call("eth_getLogs", `[{"fromBlock":"0x112a880","toBlock":"0x112a880","address":"`+wethLower+`"}]`)},
	{"getLogs, address list and nested topics", jsonRPC, call("eth_getLogs", `[{"address":["`+wethChecksummed+`"],"topics":["`+transferUpper+`",null,["`+txUpper+`"]]}]`), call("eth_getLogs", `[{"address":["`+wethLower+`"],"topics":["`+transferLower+`",null,["`+txLower+`"]]}]`)},
	{"getTransactionReceipt, hash", jsonRPC, call("eth_getTransactionReceipt", `["`+txUpper+`"]`), call("eth_getTransactionReceipt", `["`+txLower+`"]`)},
	{"debug_traceTransaction", jsonRPC, call("debug_traceTransaction", `["`+txUpper+`",{"tracer":"callTracer"}]`), call("debug_traceTransaction", `["`+txLower+`",{"tracer":"callTracer"}]`)},
	{"trace_block", jsonRPC, call("trace_block", `["0x112A880"]`), call("trace_block", `["0x112a880"]`)},
	{"state override, a value under an address name", jsonRPC, call("eth_call", `[{"to":"`+wethLower+`"},"latest",{"`+wethChecksummed+`":{"balance":"0xDE0B6B3A7640000"}}]`), call("eth_call", `[{"to":"`+wethLower+`"},"latest",{"`+wethChecksummed+`":{"balance":"0xde0b6b3a7640000"}}]`)},
	{"batch, each call by its own method", jsonRPC, `[` + call("eth_getBalance", `["`+wethChecksummed+`","latest"]`) + `,` + call("eth_getCode", `["`+wethUpper+`","latest"]`) + `]`, `[` + call("eth_getBalance", `["`+wethLower+`","latest"]`) + `,` + call("eth_getCode", `["`+wethLower+`","latest"]`) + `]`},
}

// hexCaseApart are pairs a node may read as two requests. Written the plain way they are two
// requests still, and neither holds the hex-case spelling.
var hexCaseApart = []spellingPair{
	{"0X prefix", jsonRPC, call("eth_getBlockByNumber", `["0X64",false]`), call("eth_getBlockByNumber", `["0x64",false]`)},
	{"0X prefix, letters after it", jsonRPC, call("eth_getBalance", `["0XC02AAA39B223FE8D0A0E5C4F27EAD9083C756CC2","latest"]`), call("eth_getBalance", `["0Xc02aaa39b223fe8d0a0e5c4f27ead9083c756cc2","latest"]`)},
	{"leading zero", jsonRPC, call("eth_getBlockByNumber", `["0x064",false]`), call("eth_getBlockByNumber", `["0x64",false]`)},
	{"no eth_ prefix (Solana getBalance)", jsonRPC, call("getBalance", `["0xABCDEF"]`), call("getBalance", `["0xabcdef"]`)},
	{"another family (web3_)", jsonRPC, call("web3_sha3", `["0xAB"]`), call("web3_sha3", `["0xab"]`)},
	{"method in another case", jsonRPC, call("ETH_getBalance", `["0xAB","latest"]`), call("ETH_getBalance", `["0xab","latest"]`)},
	{"method that only contains eth_", jsonRPC, call("xeth_getBalance", `["0xAB"]`), call("xeth_getBalance", `["0xab"]`)},
	{"method is not a string", jsonRPC, `{"method":["eth_call"],"params":["0xAB"]}`, `{"method":["eth_call"],"params":["0xab"]}`},
	{"no method", jsonRPC, `{"id":1,"params":["0xAB"]}`, `{"id":1,"params":["0xab"]}`},
	{"member named Method", jsonRPC, `{"Method":"eth_getBalance","params":["0xAB"]}`, `{"Method":"eth_getBalance","params":["0xab"]}`},
	{"member named Params", jsonRPC, `{"method":"eth_getBalance","Params":["0xAB"]}`, `{"method":"eth_getBalance","Params":["0xab"]}`},
	{"member name that is an address (state override)", jsonRPC, call("eth_call", `[{"to":"`+wethLower+`"},"latest",{"`+wethChecksummed+`":{"balance":"0x1"}}]`), call("eth_call", `[{"to":"`+wethLower+`"},"latest",{"`+wethLower+`":{"balance":"0x1"}}]`)},
	{"member name that is a slot (stateDiff)", jsonRPC, call("eth_call", `[{},"latest",{"`+wethLower+`":{"stateDiff":{"0xAB":"0x1"}}}]`), call("eth_call", `[{},"latest",{"`+wethLower+`":{"stateDiff":{"0xab":"0x1"}}}]`)},
	{"string with an escape that decodes to hex", jsonRPC, call("eth_getCode", `["0x\u0041B","latest"]`), call("eth_getCode", `["0x\u0061b","latest"]`)},
	{"string with an escape, against the plain spelling", jsonRPC, call("eth_getCode", `["0x\u0041B","latest"]`), call("eth_getCode", `["0xab","latest"]`)},
	{"string with an escaped quote", jsonRPC, call("eth_getCode", `["0xAB\"","latest"]`), call("eth_getCode", `["0xab\"","latest"]`)},
	{"another character after the digits", jsonRPC, call("eth_getCode", `["0xABg"]`), call("eth_getCode", `["0xabg"]`)},
	{"a space after the digits", jsonRPC, call("eth_getCode", `["0xAB "]`), call("eth_getCode", `["0xab "]`)},
	{"a space before the prefix", jsonRPC, call("eth_getCode", `[" 0xAB"]`), call("eth_getCode", `[" 0xab"]`)},
	{"another digit before the x", jsonRPC, call("eth_getCode", `["1xAB"]`), call("eth_getCode", `["1xab"]`)},
	{"no prefix", jsonRPC, call("eth_getCode", `["AB"]`), call("eth_getCode", `["ab"]`)},
	{"text with hex inside (a tracer)", jsonRPC, call("debug_traceCall", `[{},"latest",{"tracer":"{result: function() { return '0xAB' }}"}]`), call("debug_traceCall", `[{},"latest",{"tracer":"{result: function() { return '0xab' }}"}]`)},
	{"a member of the call outside params", jsonRPC, `{"method":"eth_getCode","params":["0x1"],"extra":"0xAB"}`, `{"method":"eth_getCode","params":["0x1"],"extra":"0xab"}`},
	{"a nested method does not name the call", jsonRPC, call("getBalance", `[{"method":"eth_call","params":["0xAB"]}]`), call("getBalance", `[{"method":"eth_call","params":["0xab"]}]`)},
	{"number exponent case", jsonRPC, call("eth_feeHistory", `[1E1,"latest",[]]`), call("eth_feeHistory", `[1e1,"latest",[]]`)},
	{"batch element with another method", jsonRPC, `[` + call("eth_getCode", `["0x1"]`) + `,` + call("getBalance", `["0xAB"]`) + `]`, `[` + call("eth_getCode", `["0x1"]`) + `,` + call("getBalance", `["0xab"]`) + `]`},
	{"batch with an element that is not an object", jsonRPC, `[` + call("eth_getCode", `["0xAB"]`) + `,1]`, `[` + call("eth_getCode", `["0xab"]`) + `,1]`},
	{"batch inside a batch", jsonRPC, `[[` + call("eth_getCode", `["0xAB"]`) + `]]`, `[[` + call("eth_getCode", `["0xab"]`) + `]]`},
	{"Tendermint RPC interface", tendermint, call("eth_getCode", `["0xAB"]`), call("eth_getCode", `["0xab"]`)},
	{"REST interface", rest, call("eth_getCode", `["0xAB"]`), call("eth_getCode", `["0xab"]`)},
	{"layout refused: repeated name", jsonRPC, `{"method":"eth_getCode","params":["0xAB"],"params":["0xAB"]}`, `{"method":"eth_getCode","params":["0xab"],"params":["0xab"]}`},
	{"layout refused: names equal but for case", jsonRPC, call("eth_call", `[{"to":"0xAB","To":"0xAB"}]`), call("eth_call", `[{"to":"0xab","To":"0xab"}]`)},
	{"layout refused: escaped name", jsonRPC, call("eth_call", `[{"t\u006f":"0xAB"}]`), call("eth_call", `[{"t\u006f":"0xab"}]`)},
	{"layout refused: too deep", jsonRPC, call("eth_call", nested(canonicalMaxDepth, `"0xAB"`)), call("eth_call", nested(canonicalMaxDepth, `"0xab"`))},
	{"not JSON", jsonRPC, `{"method":"eth_getCode","params":["0xAB"]`, `{"method":"eth_getCode","params":["0xab"]`},
}

// emptyParamsJoined are pairs that differ only in an empty params list being written or not.
var emptyParamsJoined = []spellingPair{
	{"eth_chainId", jsonRPC, `{"jsonrpc":"2.0","id":1,"method":"eth_chainId","params":[]}`, `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"spaced", jsonRPC, `{ "params" : [ ] , "method":"eth_blockNumber", "id":1, "jsonrpc":"2.0" }`, `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber"}`},
	{"Solana getHealth", jsonRPC, `{"jsonrpc":"2.0","id":1,"method":"getHealth","params":[]}`, `{"jsonrpc":"2.0","id":1,"method":"getHealth"}`},
	{"Tendermint status", tendermint, `{"jsonrpc":"2.0","id":1,"method":"status","params":[]}`, `{"jsonrpc":"2.0","id":1,"method":"status"}`},
	{"params is not the last member", jsonRPC, `{"method":"m","params":[],"z":1}`, `{"method":"m","z":1}`},
	{"params is the first member", jsonRPC, `{"params":[],"z":1}`, `{"z":1}`},
	{"params is the only member", jsonRPC, `{"params":[]}`, `{}`},
	{"batch, each call", jsonRPC, `[{"id":1,"method":"eth_chainId","params":[]},{"id":2,"method":"eth_blockNumber"},{"id":3,"method":"eth_gasPrice","params":[]}]`, `[{"id":1,"method":"eth_chainId"},{"id":2,"method":"eth_blockNumber","params":[]},{"id":3,"method":"eth_gasPrice"}]`},
}

// emptyParamsApart are pairs that are two requests written the plain way too.
var emptyParamsApart = []spellingPair{
	{"null", jsonRPC, call("eth_chainId", `null`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"null and empty list", jsonRPC, call("eth_chainId", `null`), call("eth_chainId", `[]`)},
	{"empty object", jsonRPC, call("eth_chainId", `{}`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"empty object and empty list", tendermint, call("status", `{}`), call("status", `[]`)},
	{"list of null", jsonRPC, call("eth_chainId", `[null]`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"list of an empty list", jsonRPC, call("eth_chainId", `[[]]`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"empty string", jsonRPC, call("eth_chainId", `""`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"zero", jsonRPC, call("eth_chainId", `0`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
	{"member named Params", jsonRPC, `{"method":"eth_chainId","Params":[]}`, `{"method":"eth_chainId"}`},
	{"params inside params", jsonRPC, call("m", `[{"params":[]}]`), call("m", `[{}]`)},
	{"an empty list under another name", jsonRPC, `{"method":"m","args":[]}`, `{"method":"m"}`},
	{"batch with an element that is not an object", jsonRPC, `[{"method":"m","params":[]},1]`, `[{"method":"m"},1]`},
	{"a batch element missing", jsonRPC, `[{"method":"m","params":[]},{"method":"m","params":[]}]`, `[{"method":"m","params":[]}]`},
	{"REST interface", rest, `{"method":"m","params":[]}`, `{"method":"m"}`},
	{"layout refused: repeated name", jsonRPC, `{"method":"m","params":[],"params":[]}`, `{"method":"m","params":[]}`},
	{"layout refused, against the call with no params", jsonRPC, `{"method":"m","params":[],"x":1,"X":1}`, `{"method":"m","x":1,"X":1}`},
}

func TestReadSpelling_EVMHexCase(t *testing.T) {
	for _, pair := range hexCaseJoined {
		t.Run("joined/"+pair.name, func(t *testing.T) {
			require.NotEqual(t, layoutOf(pair.apiInterface, pair.a), layoutOf(pair.apiInterface, pair.b), "two keys as written")
			foundA, plainA := spellingOf(t, pair.apiInterface, pair.a)
			foundB, plainB := spellingOf(t, pair.apiInterface, pair.b)
			require.Equal(t, plainA, plainB, "one key written the plain way")
			require.Equal(t, layoutOf(pair.apiInterface, pair.b), plainA, "the lower-case spelling is the plain one")
			require.Equal(t, SpellingEVMHexCase, foundA)
			require.Zero(t, foundB)
		})
	}
	for _, pair := range hexCaseApart {
		t.Run("apart/"+pair.name, func(t *testing.T) {
			require.NotEqual(t, pair.a, pair.b)
			for _, body := range []string{pair.a, pair.b} {
				found, plain := spellingOf(t, pair.apiInterface, body)
				require.Zero(t, found&SpellingCandidates, "%q", body)
				require.Equal(t, layoutOf(pair.apiInterface, body), plain, "left as the layout alone leaves it")
			}
			require.NotEqual(t, plainOf(t, pair.apiInterface, pair.a), plainOf(t, pair.apiInterface, pair.b))
		})
	}
}

// TestReadSpelling_WritesOnlyTheEligibleDigits reads the bytes of one request that holds every
// kind of string at once.
func TestReadSpelling_WritesOnlyTheEligibleDigits(t *testing.T) {
	in := `[{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0xAbC","data":"0XAB","Value":"0x0DE","0xFACE":{"0xBEEF":"0xBEEF","note":"0xBE EF"}},"0x\u0041B","LATEST",12E3,true,null],"extra":"0xAB"},` +
		`{"jsonrpc":"2.0","id":2,"method":"getBalance","params":["0xAbC"]},` +
		`{"jsonrpc":"2.0","id":3,"method":"debug_traceCall","params":["0xAbC"]}]`
	want := `[{"extra":"0xAB","id":1,"jsonrpc":"2.0","method":"eth_call","params":[{"0xFACE":{"0xBEEF":"0xbeef","note":"0xBE EF"},"data":"0XAB","to":"0xabc","Value":"0x0de"},"0x\u0041B","LATEST",12E3,true,null]},` +
		`{"id":2,"jsonrpc":"2.0","method":"getBalance","params":["0xAbC"]},` +
		`{"id":3,"jsonrpc":"2.0","method":"debug_traceCall","params":["0xabc"]}]`
	found, plain := spellingOf(t, jsonRPC, in)
	require.Equal(t, want, plain)
	require.Equal(t, SpellingEVMHexCase|SpellingEVMHexPrefix|SpellingEVMHexLeadingZero|SpellingJSONStringEscape, found)
}

func TestReadSpelling_EmptyParams(t *testing.T) {
	for _, pair := range emptyParamsJoined {
		t.Run("joined/"+pair.name, func(t *testing.T) {
			require.NotEqual(t, layoutOf(pair.apiInterface, pair.a), layoutOf(pair.apiInterface, pair.b), "two keys as written")
			foundA, plainA := spellingOf(t, pair.apiInterface, pair.a)
			require.Equal(t, plainA, plainOf(t, pair.apiInterface, pair.b), "one key written the plain way")
			require.Equal(t, SpellingJSONRPCEmptyParams, foundA)
			require.True(t, json.Valid([]byte(plainA)))
		})
	}
	for _, pair := range emptyParamsApart {
		t.Run("apart/"+pair.name, func(t *testing.T) {
			require.NotEqual(t, plainOf(t, pair.apiInterface, pair.a), plainOf(t, pair.apiInterface, pair.b))
		})
	}
	require.Equal(t, `[{"id":1,"method":"a"},{"method":"b","z":[]},{}]`,
		plainOf(t, jsonRPC, `[{"params":[],"method":"a","id":1},{"z":[],"params":[],"method":"b"},{"params":[]}]`))
}

// TestReadSpelling_CountedSpellings reads, case by case, the four spellings that are counted
// and joined with nothing: what holds each one, and the nearest request that does not. None of
// them changes the bytes.
func TestReadSpelling_CountedSpellings(t *testing.T) {
	const address0 = "0x0000000000000000000000000000000000000001"
	cases := []struct {
		name, apiInterface, body string
		want                     Spelling
	}{
		{"0X prefix", jsonRPC, call("eth_getBlockByNumber", `["0X64",false]`), SpellingEVMHexPrefix},
		{"0X prefix on an address", jsonRPC, call("eth_getBalance", `["0XC02AAA39B223FE8D0A0E5C4F27EAD9083C756CC2","latest"]`), SpellingEVMHexPrefix},
		{"0X prefix and a leading zero", jsonRPC, call("eth_getBlockByNumber", `["0X064",false]`), SpellingEVMHexPrefix | SpellingEVMHexLeadingZero},
		{"0X with no digit", jsonRPC, call("eth_getBlockByNumber", `["0X",false]`), 0},
		{"0X with another character", jsonRPC, call("eth_getBlockByNumber", `["0X6g",false]`), 0},
		{"0X in a member name", jsonRPC, call("eth_call", `[{},"latest",{"0X64":{"balance":"0x1"}}]`), 0},
		{"0X outside params", jsonRPC, `{"method":"eth_getCode","params":["0x1"],"extra":"0X64"}`, 0},
		{"0X on another family", jsonRPC, call("getBalance", `["0X64"]`), 0},
		{"0X on Tendermint RPC", tendermint, call("eth_getBlockByNumber", `["0X64",false]`), 0},
		{"0X in a batch, by each call's method", jsonRPC, `[` + call("getBalance", `["0X64"]`) + `,` + call("trace_block", `["0X64"]`) + `]`, SpellingEVMHexPrefix},

		{"a leading zero", jsonRPC, call("eth_getBlockByNumber", `["0x064",false]`), SpellingEVMHexLeadingZero},
		{"zero written with two digits", jsonRPC, call("eth_getBlockByNumber", `["0x00",false]`), SpellingEVMHexLeadingZero},
		{"a leading zero and upper case", jsonRPC, call("eth_getBlockByNumber", `["0x0AB",false]`), SpellingEVMHexLeadingZero | SpellingEVMHexCase},
		{"a leading zero on debug_", jsonRPC, call("debug_traceBlockByNumber", `["0x064"]`), SpellingEVMHexLeadingZero},
		{"sixteen digits, the longest quantity", jsonRPC, call("eth_getBlockByNumber", `["0x0123456789abcdef",false]`), SpellingEVMHexLeadingZero},
		{"a selector that starts with a zero: bytes this short are taken in", jsonRPC, call("eth_call", `[{"to":"`+wethLower+`","data":"0x06fdde03"},"latest"]`), SpellingEVMHexLeadingZero},
		{"zero itself", jsonRPC, call("eth_getBlockByNumber", `["0x0",false]`), 0},
		{"no leading zero", jsonRPC, call("eth_getBlockByNumber", `["0x640",false]`), 0},
		{"seventeen digits", jsonRPC, call("eth_getStorageAt", `["`+wethLower+`","0x00123456789abcdef","latest"]`), 0},
		{"an address that starts with a zero", jsonRPC, call("eth_getBalance", `["`+address0+`","latest"]`), 0},
		{"a hash that starts with a zero", jsonRPC, call("eth_getTransactionReceipt", `["0x0c504ed432cb51138bcf09aa5e8a410dd4a1e204ef84bfed1be16dfba1b22060"]`), 0},
		{"a leading zero in a member name", jsonRPC, call("eth_call", `[{},"latest",{"`+wethLower+`":{"stateDiff":{"0x01":"0x1"}}}]`), 0},
		{"a leading zero on another family", jsonRPC, call("getBlock", `["0x064"]`), 0},
		{"a leading zero on Tendermint RPC", tendermint, call("eth_getBlockByNumber", `["0x064",false]`), 0},

		{"params null", jsonRPC, call("eth_chainId", `null`), SpellingJSONRPCNullParams},
		{"params null on Tendermint RPC", tendermint, call("status", `null`), SpellingJSONRPCNullParams},
		{"params null in a batch", jsonRPC, `[` + call("eth_chainId", `null`) + `,` + call("eth_blockNumber", `[]`) + `]`, SpellingJSONRPCNullParams | SpellingJSONRPCEmptyParams},
		{"a list of null", jsonRPC, call("eth_chainId", `[null]`), 0},
		{"null under Params", jsonRPC, `{"method":"eth_chainId","Params":null}`, 0},
		{"null under another name", jsonRPC, `{"method":"eth_chainId","id":null}`, 0},
		{"params null inside params", jsonRPC, call("m", `[{"params":null}]`), 0},
		{"params null in a batch with an element that is not an object", jsonRPC, `[` + call("eth_chainId", `null`) + `,1]`, 0},
		{"params null on REST", rest, call("eth_chainId", `null`), 0},
		{"the string null", jsonRPC, call("eth_chainId", `"null"`), 0},

		{"an escape for a letter", jsonRPC, call("eth_getCode", `["0x\u0041B","latest"]`), SpellingJSONStringEscape},
		{"an escaped slash", jsonRPC, call("getAccountInfo", `["a\/b"]`), SpellingJSONStringEscape},
		{"an escape on Tendermint RPC", tendermint, call("abci_query", `["\u002fstore"]`), SpellingJSONStringEscape},
		{"an escape in the method", jsonRPC, `{"method":"eth_\u0063hainId","id":1}`, SpellingJSONStringEscape},
		{"an escaped quote and backslash", jsonRPC, call("getAccountInfo", `["a\"b\\c"]`), 0},
		{"the short forms", jsonRPC, call("getAccountInfo", `["\b\f\n\r\t"]`), 0},
		{"a control character with no short form", jsonRPC, call("getAccountInfo", `["\u0000\u001f"]`), 0},
		{"an escape on REST", rest, `{"a":"\u0041"}`, 0},
		{"an escape in a member name refuses the layout", jsonRPC, call("eth_call", `[{"t\u006f":"0x1"}]`), 0},
	}
	for _, c := range cases {
		t.Run(c.name, func(t *testing.T) {
			found, plain := spellingOf(t, c.apiInterface, c.body)
			require.Equal(t, c.want, found)
			if found&SpellingCandidates == 0 {
				require.Equal(t, layoutOf(c.apiInterface, c.body), plain, "a counted spelling changes no byte")
			}
		})
	}
	for _, apart := range []spellingPair{
		{"0X and 0x", jsonRPC, call("eth_getBlockByNumber", `["0X64",false]`), call("eth_getBlockByNumber", `["0x64",false]`)},
		{"0X in two letter cases", jsonRPC, call("eth_getBlockByNumber", `["0XAB",false]`), call("eth_getBlockByNumber", `["0Xab",false]`)},
		{"a leading zero and none", jsonRPC, call("eth_getBlockByNumber", `["0x064",false]`), call("eth_getBlockByNumber", `["0x64",false]`)},
		{"null and no params", jsonRPC, call("eth_chainId", `null`), `{"jsonrpc":"2.0","id":1,"method":"eth_chainId"}`},
		{"null and an empty list", jsonRPC, call("eth_chainId", `null`), call("eth_chainId", `[]`)},
		{"an escape and the letter", jsonRPC, call("getAccountInfo", `["\u0041"]`), call("getAccountInfo", `["A"]`)},
	} {
		require.NotEqual(t, plainOf(t, apart.apiInterface, apart.a), plainOf(t, apart.apiInterface, apart.b), apart.name)
	}
}

// plainEscape is the one way a JSON writer has to write a character of a string: an escape
// where the grammar asks for one, in its short form where there is one, and the character
// itself otherwise.
func plainEscape(r rune) string {
	switch r {
	case '"':
		return `\"`
	case '\\':
		return `\\`
	case '\b':
		return `\b`
	case '\f':
		return `\f`
	case '\n':
		return `\n`
	case '\r':
		return `\r`
	case '\t':
		return `\t`
	}
	if r < 0x20 {
		return fmt.Sprintf(`\u%04x`, r)
	}
	return string(r)
}

// TestNeedlessEscape_EveryCharacterOneWay writes each character below U+0100, and a few past
// it, every way JSON allows, and holds needlessEscape to the one plain way.
func TestNeedlessEscape_EveryCharacterOneWay(t *testing.T) {
	text := func(written string) []byte { return []byte(`{"params":["a` + written + `z"]}`) }
	// Every character one \u escape can write: the surrogates are halves of a character.
	var runes []rune
	for r := rune(0); r < 0x10000; r++ {
		if r < 0xd800 || r > 0xdfff {
			runes = append(runes, r)
		}
	}
	for _, r := range runes {
		plain := plainEscape(r)
		require.True(t, json.Valid(text(plain)), "%U", r)
		require.False(t, needlessEscape(text(plain)), "%U written %s", r, plain)
		for _, written := range []string{fmt.Sprintf(`\u%04x`, r), fmt.Sprintf(`\u%04X`, r)} {
			require.True(t, json.Valid(text(written)))
			require.Equal(t, written != plain, needlessEscape(text(written)), "%U written %s", r, written)
		}
	}
	require.True(t, needlessEscape(text(`\/`)))
	require.True(t, needlessEscape(text(`\ud83d\ude00`)), "a pair of surrogates")
	require.True(t, needlessEscape(text(`\\\u0041`)), "an escape after an escaped backslash")
	require.False(t, needlessEscape(text(`\\u0041`)), "an escaped backslash before a u")
	require.False(t, needlessEscape(text(`\\\\/`)))
	require.False(t, needlessEscape([]byte(`{"a":"plain","b":["0xAB",1,null]}`)))
}

// TestReadSpelling_ABatchKeepsTheEscapesItsIDStripWrites feeds requests through the id strip,
// as the key does. A batch comes out of it with <, >, & and the two line separators escaped,
// whatever the caller wrote, so in a batch those escapes are not the caller's spelling.
func TestReadSpelling_ABatchKeepsTheEscapesItsIDStripWrites(t *testing.T) {
	read := func(body string) Spelling {
		strip, _ := FormatterForRelayRequestAndResponse(jsonRPC)
		found, _, _ := ReadSpelling(jsonRPC, strip([]byte(body)), "")
		return found
	}
	tracer := func(code string) string {
		return `{"jsonrpc":"2.0","id":7,"method":"debug_traceCall","params":[{},"latest",{"tracer":"` + code + `"}]}`
	}
	const written = "a<b && c>d \u2028 \u2029"
	strip, _ := FormatterForRelayRequestAndResponse(jsonRPC)
	require.Contains(t, string(strip([]byte(`[`+tracer(written)+`]`))), `a\u003cb \u0026\u0026 c\u003ed \u2028 \u2029`, "the id strip escapes them in a batch")
	require.Contains(t, string(strip([]byte(tracer(written)))), written, "and leaves them in a single call")

	require.Zero(t, read(tracer(written)), "a single call, written as it is keyed")
	require.Zero(t, read(`[`+tracer(written)+`]`), "a batch: the escapes are the id strip's")
	require.Zero(t, read(`[`+tracer(`a\u003cb`)+`]`), "a batch: the caller's escape is the one the id strip writes")
	require.Equal(t, SpellingJSONStringEscape, read(tracer(`a\u003cb`)), "a single call: the escape is the caller's")
	require.Equal(t, SpellingJSONStringEscape, read(`[`+tracer(`a\u003Cb`)+`]`), "a batch: upper-case digits are the caller's")
	require.Equal(t, SpellingJSONStringEscape, read(`[`+tracer(`\u0041`)+`]`), "a batch: any other escape is the caller's")
}

type urlCase struct {
	name, in, want string
}

// restQueryCases give the url the key would be computed over. A want equal to in is a url
// that is left as written.
var restQueryCases = []urlCase{
	{"two pairs sorted by name", "/cosmos/staking/v1beta1/validators?status=BOND_STATUS_BONDED&pagination.limit=2", "/cosmos/staking/v1beta1/validators?pagination.limit=2&status=BOND_STATUS_BONDED"},
	{"already sorted", "/v?a=1&b=2", "/v?a=1&b=2"},
	{"no query", "/cosmos/base/tendermint/v1beta1/blocks/latest?", "/cosmos/base/tendermint/v1beta1/blocks/latest?"},
	{"no question mark", "/cosmos/base/tendermint/v1beta1/blocks/latest", "/cosmos/base/tendermint/v1beta1/blocks/latest"},
	{"one pair", "/v?height=5", "/v?height=5"},
	{"escape in a value", "/v?denom=ibc%2f27394fb0", "/v?denom=ibc%2F27394fb0"},
	{"escape and order", "/v?z=%3a&a=%e2%82%ac", "/v?a=%E2%82%AC&z=%3A"},
	{"repeated name keeps its order", "/v?b=1&a=2&a=1", "/v?a=2&a=1&b=1"},
	{"a pair with no equals sign is its own name", "/v?b&a=&a", "/v?a=&a&b"},
	{"a value holding an equals sign", "/v?b=x=y&a=1", "/v?a=1&b=x=y"},
	{"a second question mark is part of the query", "/v?b=1?&a=1", "/v?a=1&b=1?"},
	{"names equal but for case keep their order", "/v?b=0&a=1&A=2", "/v?a=1&A=2&b=0"},
	{"names equal but for case keep their order, reversed", "/v?b=0&A=2&a=1", "/v?A=2&a=1&b=0"},
	{"an empty name", "/v?b=1&=2", "/v?=2&b=1"},
	{"the path is left alone", "/V/ibc%2fabc/?b=%2f&a=1", "/V/ibc%2fabc/?a=1&b=%2F"},
	{"a plus is left alone", "/v?q=a+b&p=a%20b", "/v?p=a%20b&q=a+b"},
	{"an invalid escape is left alone", "/v?b=%zz%2&a=%2f%g1%", "/v?a=%2F%g1%&b=%zz%2"},
	{"an invalid escape with a hex letter is left alone", "/v?b=%az%fg&a=%g", "/v?a=%g&b=%az%fg"},
	{"an escaped percent", "/v?a=%252f%%2f", "/v?a=%252f%%2F"},
	{"trailing ampersand: left as written", "/v?b=%2f&a=1&", "/v?b=%2f&a=1&"},
	{"empty pair inside: left as written", "/v?b=%2f&&a=1", "/v?b=%2f&&a=1"},
	{"leading ampersand: left as written", "/v?&b=%2f&a=1", "/v?&b=%2f&a=1"},
	{"a hash: left as written", "/v?b=%2f&a=1#x", "/v?b=%2f&a=1#x"},
	{"a semicolon: left as written", "/v?b=0&a=1;b=%2f", "/v?b=0&a=1;b=%2f"},
	{"an escaped name: escapes spelled, order kept", "/v?a=1&%61=%2f", "/v?a=1&%61=%2F"},
	{"an escaped name, reversed", "/v?%61=%2f&a=1", "/v?%61=%2F&a=1"},
	{"a plus and its escaped twin in names: order kept", "/v?b=1&a+b=1&a%20b=2", "/v?b=1&a+b=1&a%20b=2"},
	{"a plus in a name is a character of it", "/v?b=1&a+b=1", "/v?a+b=1&b=1"},
	{"a byte outside ASCII in a name: order kept", "/v?\xc3\xa9=1&b=1", "/v?\xc3\xa9=1&b=1"},
	{"a space in a name: order kept", "/v?b=1&a b=1", "/v?b=1&a b=1"},
	{"a DEL in a name: order kept", "/v?b\x7f=1&a=1", "/v?b\x7f=1&a=1"},
	{"a tilde in a name is a character of it", "/v?b~=1&a=1", "/v?a=1&b~=1"},
	{"a repeated name whose value holds an equals sign keeps its order", "/v?a=b=2&a=1", "/v?a=b=2&a=1"},
}

// restQueryApart are urls a node may read as two requests.
var restQueryApart = [][2]string{
	{"/v?a=1&a=2", "/v?a=2&a=1"},
	{"/v?q=a+b", "/v?q=a%20b"},
	{"/v?a=1", "/v/?a=1"},
	{"/v?a=1", "/V?a=1"},
	{"/v/ibc%2fabc?a=1", "/v/ibc%2Fabc?a=1"},
	{"/v?a=1&A=2", "/v?A=2&a=1"},
	{"/v?a=1&%61=2", "/v?%61=2&a=1"},
	{"/v?a+b=1&a%20b=2", "/v?a%20b=2&a+b=1"},
	{"/v?b=0&a=1;b=2", "/v?a=1;b=2&b=0"},
	{"/v?a", "/v?a="},
	{"/v?a=1&b=2", "/v?a=1&b=2&"},
	{"/v?a=1&b=2", "/v?a=1&&b=2"},
	{"/v?a=1", "/v?a=1#x"},
	{"/v?a=%41", "/v?a=A"},
	{"/v?a=B", "/v?a=b"},
	{"/v?a=%zz", "/v?a=%ZZ"},
	{"/v?a=1&b=2", "/v?a=2&b=1"},
}

func TestReadSpelling_RESTQuery(t *testing.T) {
	body := []byte(`{"a":"0xAB","params":[]}`)
	for _, c := range restQueryCases {
		t.Run(c.name, func(t *testing.T) {
			found, data, url := ReadSpelling(rest, body, c.in)
			require.Equal(t, c.want, url)
			require.Equal(t, string(body), string(data), "a REST body keeps its bytes")
			if c.want == c.in {
				require.Zero(t, found)
			} else {
				require.Equal(t, SpellingRESTQuery, found)
			}
			require.Equal(t, c.want, plainURL(c.want), "the plain way is its own plain way")
			for _, other := range []string{jsonRPC, tendermint, spectypes.APIInterfaceGrpc} {
				found, _, url := ReadSpelling(other, nil, c.in)
				require.Equal(t, c.in, url, "only a REST url is read")
				require.Zero(t, found)
			}
		})
	}
	// Joined: the orders and escape spellings of one query.
	for _, same := range [][]string{
		{"/v?status=BONDED&pagination.limit=2", "/v?pagination.limit=2&status=BONDED"},
		{"/v?denom=ibc%2fAB", "/v?denom=ibc%2FAB"},
		{"/v?c=3&a=%3d&b=2", "/v?a=%3D&b=2&c=3", "/v?b=2&c=3&a=%3d", "/v?c=3&b=2&a=%3D"},
		{"/v?a=1&x=9&a=2", "/v?x=9&a=1&a=2", "/v?a=1&a=2&x=9"},
	} {
		for _, url := range same[1:] {
			require.Equal(t, plainURL(same[0]), plainURL(url), "%q and %q", same[0], url)
		}
	}
	for _, apart := range restQueryApart {
		require.NotEqual(t, plainURL(apart[0]), plainURL(apart[1]), "%q and %q", apart[0], apart[1])
	}
}

// TestReadSpelling_RESTQueryKeepsARepeatedNameInOrderAmongManyPairs sorts a query long enough
// that a sort which is not stable moves equal names past each other.
func TestReadSpelling_RESTQueryKeepsARepeatedNameInOrderAmongManyPairs(t *testing.T) {
	var pairs, wantEvents []string
	for i := range 60 {
		event := "events=e" + string(rune('A'+i%26)) + string(rune('0'+i%7))
		other := string(rune('z'-i%20)) + "k=" + string(rune('0'+i%10))
		pairs = append(pairs, other, event)
		wantEvents = append(wantEvents, event)
	}
	got := plainURL("/txs?" + strings.Join(pairs, "&"))
	var gotEvents []string
	for _, pair := range strings.Split(strings.TrimPrefix(got, "/txs?"), "&") {
		if strings.HasPrefix(pair, "events=") {
			gotEvents = append(gotEvents, pair)
		}
	}
	require.Equal(t, wantEvents, gotEvents)
	require.Equal(t, queryPairsByName(strings.Join(pairs, "&")), queryPairsByName(strings.TrimPrefix(got, "/txs?")))
	require.NotEqual(t, "/txs?"+strings.Join(pairs, "&"), got)
}

// spellingCorpus is every request of the pair tables, with its interface.
func spellingCorpus() []spellingPair {
	return slices.Concat(hexCaseJoined, hexCaseApart, emptyParamsJoined, emptyParamsApart)
}

// TestReadSpelling_PlainIsTheLayoutWhereNothingIsFound holds the bytes of a request with none
// of the candidate spellings to RequestForKey's, the bytes its key is computed over, and reads
// every plain result again: it is its own plain way.
func TestReadSpelling_PlainIsTheLayoutWhereNothingIsFound(t *testing.T) {
	for _, pair := range spellingCorpus() {
		for _, body := range []string{pair.a, pair.b} {
			found, plain := spellingOf(t, pair.apiInterface, body)
			if found&SpellingCandidates == 0 {
				require.Equal(t, layoutOf(pair.apiInterface, body), plain, "%q", body)
			} else {
				require.NotEqual(t, layoutOf(pair.apiInterface, body), plain, "%q", body)
			}
			again, twice := spellingOf(t, pair.apiInterface, plain)
			require.Equal(t, plain, twice, "%q", body)
			require.Zero(t, again&SpellingCandidates, "%q", body)
		}
	}
	for _, c := range restQueryCases {
		found, _, url := ReadSpelling(rest, nil, plainURL(c.in))
		require.Equal(t, plainURL(c.in), url)
		require.Zero(t, found)
	}
}

// --- a property test over generated requests ---

var (
	// ruleStrings never decode to a hex string unless they are written as one: every string
	// with an escape also holds a character no hex string has.
	ruleStrings = []string{
		`"0xAB"`, `"0xab"`, `"0xAbCdEf0123456789"`, `"0xC02aaA39b223FE8D0A0e5C4F27eAD9083C756Cc2"`, `"0x0"`, `"0x00aB"`, `"0xF"`,
		`"0X64"`, `"0XAB"`, `"0X0ab"`, `"0x"`, `"0X"`, `"0xABg"`, `"0xAB "`, `" 0xAB"`, `"AB"`, `"x0AB"`, `"00xAB"`, `"0x-AB"`, `"0xAB.0"`,
		`"0x0123456789abcdef"`, `"0x00123456789abcdef"`, `"0x0000000000000000000000000000000000000001"`,
		`"0x~\u0041B"`, `"~0x\u0041"`, `"a\"~b"`, `"~\\"`, `"latest"`, `"LATEST"`, `""`, `"é0xAB"`, `"0xABé"`,
	}
	ruleScalars = []string{`0`, `-1`, `1.0`, `1E+2`, `1e+2`, `12345678901234567890`, `true`, `false`, `null`}
	// No two of these are equal once case is ignored.
	ruleNames   = []string{"to", "data", "address", "topics", "0xAbCd01", "0xEF02aa", "0X064", "method", "params", "blockHash", "Value", "x", "0x1"}
	ruleMethods = []string{
		`"eth_getBalance"`, `"eth_call"`, `"eth_getLogs"`, `"debug_traceCall"`, `"trace_block"`, `"eth_"`,
		`"getBalance"`, `"net_version"`, `"ETH_call"`, `"Eth_call"`, `"eth"`, `"xeth_call"`, `"status"`, `"debug"`, `"trace-block"`,
		`"0xAB"`, `null`, `1`, `["eth_call"]`,
	}
	hexShaped        = regexp.MustCompile(`^0x[0-9a-fA-F]+$`)
	hexUpperShaped   = regexp.MustCompile(`^0x[0-9a-fA-F]*[A-F][0-9a-fA-F]*$`)
	hexPrefixShaped  = regexp.MustCompile(`^0X[0-9a-fA-F]+$`)
	leadingZeroShape = regexp.MustCompile(`^0[xX]0[0-9a-fA-F]{1,15}$`)
)

func ruleValue(rng *rand.Rand, depth int) genValue {
	switch kind := rng.Intn(10); {
	case depth < 4 && kind < 2:
		v := genValue{object: true}
		for _, i := range rng.Perm(len(ruleNames))[:rng.Intn(5)] {
			v.members = append(v.members, genMember{ruleNames[i], ruleValue(rng, depth+1)})
		}
		return v
	case depth < 4 && kind < 4:
		v := genValue{array: true}
		for range rng.Intn(4) {
			v.items = append(v.items, ruleValue(rng, depth+1))
		}
		return v
	case kind < 9:
		if rng.Intn(3) == 0 {
			return genValue{token: ruleStrings[rng.Intn(10)]} // one the hex readers take
		}
		return genValue{token: ruleStrings[rng.Intn(len(ruleStrings))]}
	default:
		return genValue{token: ruleScalars[rng.Intn(len(ruleScalars))]}
	}
}

// ruleCall generates one call object: usually a method and params under their own names,
// sometimes neither, sometimes under names in another case, sometimes with another member.
func ruleCall(rng *rand.Rand) genValue {
	v := genValue{object: true}
	v.members = append(v.members, genMember{"jsonrpc", genValue{token: `"2.0"`}}, genMember{"id", genValue{token: `1`}})
	if rng.Intn(12) > 0 {
		name := "method"
		if rng.Intn(15) == 0 {
			name = "Method"
		}
		method := ruleMethods[rng.Intn(len(ruleMethods))]
		if rng.Intn(2) == 0 {
			method = ruleMethods[rng.Intn(5)] // one of the EVM families
		}
		v.members = append(v.members, genMember{name, genValue{token: method}})
	}
	if rng.Intn(8) > 0 {
		name := "params"
		if rng.Intn(15) == 0 {
			name = "Params"
		}
		var params genValue
		switch rng.Intn(8) {
		case 0:
			params = genValue{array: true}
		case 1:
			params = genValue{token: `null`}
		case 2:
			params = genValue{object: true}
		default:
			params = ruleValue(rng, 0)
		}
		v.members = append(v.members, genMember{name, params})
	}
	if rng.Intn(6) == 0 {
		v.members = append(v.members, genMember{"extra", ruleValue(rng, 2)})
	}
	return v
}

func ruleRequest(rng *rand.Rand) genValue {
	switch rng.Intn(10) {
	case 0:
		return ruleValue(rng, 0) // anything at all
	case 1, 2, 3:
		v := genValue{array: true}
		for range rng.Intn(5) {
			if rng.Intn(12) == 0 {
				v.items = append(v.items, ruleValue(rng, 2))
			} else {
				v.items = append(v.items, ruleCall(rng))
			}
		}
		return v
	default:
		return ruleCall(rng)
	}
}

// callsOf returns the call objects of a decoded request: the object itself, or the elements
// of a batch whose elements are all objects. Nil for anything else.
func callsOf(decoded any) []map[string]any {
	switch v := decoded.(type) {
	case map[string]any:
		return []map[string]any{v}
	case []any:
		calls := make([]map[string]any, 0, len(v))
		for _, element := range v {
			call, isObject := element.(map[string]any)
			if !isObject {
				return nil
			}
			calls = append(calls, call)
		}
		return calls
	}
	return nil
}

func isEVMCall(call map[string]any) bool {
	method, _ := call["method"].(string)
	return strings.HasPrefix(method, "eth_") || strings.HasPrefix(method, "debug_") || strings.HasPrefix(method, "trace_")
}

// expectedValue is what the plain way promises, stated on decoded values: the request's own
// value with the eligible hex strings of each EVM call's params in lower case and each call's
// empty params list gone. It shares no code with the reader.
func expectedValue(decoded any, hexCase, emptyParams bool) any {
	lowerHex := func(v any) any { return v }
	lowerHex = func(v any) any {
		switch v := v.(type) {
		case string:
			if hexShaped.MatchString(v) {
				return strings.ToLower(v)
			}
		case []any:
			out := make([]any, len(v))
			for i := range v {
				out[i] = lowerHex(v[i])
			}
			return out
		case map[string]any:
			out := make(map[string]any, len(v))
			for name, member := range v {
				out[name] = lowerHex(member)
			}
			return out
		}
		return v
	}
	oneCall := func(call map[string]any) map[string]any {
		out := make(map[string]any, len(call))
		for name, member := range call {
			out[name] = member
		}
		params, hasParams := call["params"]
		if list, isList := params.([]any); emptyParams && hasParams && isList && len(list) == 0 {
			delete(out, "params")
			return out
		}
		if hexCase && hasParams && isEVMCall(call) {
			out["params"] = lowerHex(params)
		}
		return out
	}
	calls := callsOf(decoded)
	if len(calls) == 0 {
		return decoded // not a call, an empty batch, or a batch with an element that is not a call
	}
	if _, isObject := decoded.(map[string]any); isObject {
		return oneCall(calls[0])
	}
	out := make([]any, len(calls))
	for i := range calls {
		out[i] = oneCall(calls[i])
	}
	return out
}

// expectedSpelling is what a decoded request holds of every spelling but the string escape,
// which only the written text shows. Exact for a request with no escape in a string: it reads
// decoded strings, and it shares no code with the reader.
func expectedSpelling(decoded any, evm bool) Spelling {
	var found Spelling
	var hexValues func(v any)
	hexValues = func(v any) {
		switch v := v.(type) {
		case string:
			if hexUpperShaped.MatchString(v) {
				found |= SpellingEVMHexCase
			}
			if hexPrefixShaped.MatchString(v) {
				found |= SpellingEVMHexPrefix
			}
			if leadingZeroShape.MatchString(v) {
				found |= SpellingEVMHexLeadingZero
			}
		case []any:
			for _, item := range v {
				hexValues(item)
			}
		case map[string]any:
			for _, member := range v {
				hexValues(member)
			}
		}
	}
	for _, call := range callsOf(decoded) {
		params, hasParams := call["params"]
		list, isList := params.([]any)
		switch {
		case !hasParams:
		case isList && len(list) == 0:
			found |= SpellingJSONRPCEmptyParams
		case params == nil:
			found |= SpellingJSONRPCNullParams
		case evm && isEVMCall(call):
			hexValues(params)
		}
	}
	return found
}

// TestReadSpelling_ChangesNothingElse generates requests and holds what is read to the
// expected spellings, and the plain bytes to the expected value: valid JSON that decodes to
// the request's value with the promised changes and no other, in the canonical layout.
func TestReadSpelling_ChangesNothingElse(t *testing.T) {
	rng := rand.New(rand.NewSource(6667))
	seen := map[Spelling]int{}
	for range 20000 {
		var text strings.Builder
		layOut(rng, ruleRequest(rng), &text)
		input := text.String()
		decoded := decodeKeepingNumbers(t, []byte(input))
		for _, apiInterface := range []string{jsonRPC, tendermint} {
			evm := apiInterface == jsonRPC
			found, plain := spellingOf(t, apiInterface, input)
			got := []byte(plain)
			require.True(t, json.Valid(got), "from %q", input)
			require.Equal(t, expectedValue(decoded, evm, true), decodeKeepingNumbers(t, got), "%s: %q gave %q", apiInterface, input, got)
			layout, ok := CanonicalJSON(got)
			require.True(t, ok)
			require.Equal(t, string(layout), plain, "the plain bytes are in the canonical layout")

			want := expectedSpelling(decoded, evm)
			if strings.Contains(input, `\u0041`) {
				want |= SpellingJSONStringEscape
			}
			require.Equal(t, want, found, "%s: %q", apiInterface, input)
			require.Equal(t, found&SpellingCandidates != 0, plain != layoutOf(apiInterface, input), "a candidate spelling, and no other, changes the bytes: %q", input)

			again, twice := spellingOf(t, apiInterface, plain)
			require.Equal(t, plain, twice, "the plain way is its own plain way")
			require.Equal(t, found&^SpellingCandidates, again, "and holds the counted spellings it held")
			for bit := Spelling(1); bit != 0; bit <<= 1 {
				if found&bit != 0 {
					seen[bit]++
				}
			}
		}
	}
	for _, spelling := range []Spelling{
		SpellingEVMHexCase, SpellingJSONRPCEmptyParams, SpellingEVMHexPrefix, SpellingEVMHexLeadingZero,
		SpellingJSONRPCNullParams, SpellingJSONStringEscape,
	} {
		require.Greater(t, seen[spelling], 500, "the generator makes requests that hold spelling %b", spelling)
	}
	require.Zero(t, seen[SpellingRESTQuery])
}

// TestReadSpelling_LeavesARefusedLayoutAlone takes requests that hold a spelling, makes each
// one a text the canonical layout refuses, and holds it to its own bytes with nothing found.
func TestReadSpelling_LeavesARefusedLayoutAlone(t *testing.T) {
	refusals := []func(call string) string{
		func(call string) string { return call[:len(call)-1] + `,"dup":"0xAB","dup":[]}` },   // a repeated name
		func(call string) string { return call[:len(call)-1] + `,"fold":"0xAB","FOLD":[]}` }, // names equal but for case
		func(call string) string { return call[:len(call)-1] + `,"n\u0061me":1}` },           // an escaped name
		func(call string) string { return call[:len(call)-1] + `,"né":1}` },                  // a name outside ASCII
		func(call string) string {
			return call[:len(call)-1] + `,"deep":` + nested(canonicalMaxDepth, `1`) + `}`
		}, // too deep
		func(call string) string { return call[:len(call)-1] }, // not JSON
	}
	counted := []string{
		call("eth_getBlockByNumber", `["0X064",false]`), call("eth_chainId", `null`), call("eth_getCode", `["0x\u0041B","latest"]`),
	}
	checked := 0
	for _, pair := range slices.Concat(hexCaseJoined, emptyParamsJoined) {
		for _, body := range slices.Concat([]string{pair.a, pair.b}, counted) {
			if body[0] != '{' || body[len(body)-1] != '}' || len(body) == 2 {
				continue
			}
			for i, refuse := range refusals {
				for _, refused := range []string{refuse(body), "[" + refuse(body) + "]"} {
					_, ok := CanonicalJSON([]byte(refused))
					require.False(t, ok, "refusal %d of %q", i, refused)
					found, plain := spellingOf(t, pair.apiInterface, refused)
					require.Zero(t, found, "%q", refused)
					require.Equal(t, refused, plain)
					checked++
				}
			}
		}
	}
	require.Greater(t, checked, 500)
}

// --- fuzz ---

func fuzzSeeds(f *testing.F) {
	for _, pair := range spellingCorpus() {
		f.Add([]byte(pair.a), pair.apiInterface == tendermint)
		f.Add([]byte(pair.b), pair.apiInterface == tendermint)
	}
	for _, seed := range []string{
		``, ` `, `1`, `[]`, `{}`, `[{}]`, `[[]]`, `{"params":[]}`, `[{"params":[]},{"params":[]}]`, `{"method":"eth_","params":"0xAB"}`,
		`{"method":"eth_a","params":["0X064","0x00","0x0"]}`, `{"params":null}`, `[{"params":null},{"params":[]}]`,
		`{"method":"a\/b","params":["\u0041\u001f\u001F\\\""]}`,
	} {
		f.Add([]byte(seed), false)
	}
}

func fuzzInterface(isTendermint bool) string {
	if isTendermint {
		return tendermint
	}
	return jsonRPC
}

// lowerStrings lower-cases every string value of a decoded text, so that two values compare
// equal when they differ in the letter case of string values alone.
func lowerStrings(v any) any {
	switch v := v.(type) {
	case string:
		return strings.ToLower(v)
	case []any:
		out := make([]any, len(v))
		for i := range v {
			out[i] = lowerStrings(v[i])
		}
		return out
	case map[string]any:
		out := make(map[string]any, len(v))
		for name, member := range v {
			out[name] = lowerStrings(member)
		}
		return out
	}
	return v
}

// FuzzReadSpelling holds the reader to its promise on any input. A text the layout refuses
// comes back untouched with nothing found. Any other comes back in the canonical layout, as
// its own plain way, with empty params lists cut and nothing else changed but the letter case
// of hex digits, and with no hex digit changed on Tendermint RPC. A text with no escape decodes
// to the expected value and holds the expected spellings.
func FuzzReadSpelling(f *testing.F) {
	fuzzSeeds(f)
	f.Fuzz(func(t *testing.T, text []byte, isTendermint bool) {
		apiInterface := fuzzInterface(isTendermint)
		input := bytes.Clone(text)
		found, got, _ := ReadSpelling(apiInterface, text, "")
		require.Equal(t, input, text, "the input is never written to")
		layout, ok := CanonicalJSON(input)
		if !ok {
			require.Equal(t, input, got)
			require.Zero(t, found)
			return
		}
		layout = bytes.Clone(layout)
		require.True(t, json.Valid(got), "%q", got)
		again, ok := CanonicalJSON(got)
		require.True(t, ok)
		require.Equal(t, again, got, "the plain bytes are in the canonical layout")
		foundAgain, twice, _ := ReadSpelling(apiInterface, bytes.Clone(got), "")
		require.Equal(t, got, twice, "the plain way is its own plain way")
		require.Equal(t, found&^SpellingCandidates, foundAgain)
		require.Equal(t, found&SpellingCandidates != 0, !bytes.Equal(layout, got), "a candidate spelling, and no other, changes the bytes")
		require.Zero(t, found&SpellingRESTQuery)

		if found&SpellingJSONRPCEmptyParams == 0 {
			require.Len(t, got, len(layout))
			for i := range got {
				if got[i] != layout[i] {
					require.False(t, isTendermint, "no hex digit is read on Tendermint RPC")
					require.True(t, 'A' <= layout[i] && layout[i] <= 'F' && got[i] == layout[i]+'a'-'A', "byte %d of %q became %q", i, layout, got)
				}
			}
		} else {
			require.Less(t, len(got), len(layout))
		}
		decoded := decodeKeepingNumbers(t, input)
		require.Equal(t, lowerStrings(expectedValue(decoded, false, true)), lowerStrings(decodeKeepingNumbers(t, got)), "but for letter case, only empty params lists are cut")
		if bytes.IndexByte(input, '\\') < 0 {
			// With no escape a decoded string is the written one, so the expectations are exact.
			require.Equal(t, expectedValue(decoded, !isTendermint, true), decodeKeepingNumbers(t, got))
			require.Equal(t, expectedSpelling(decoded, !isTendermint), found)
		}
	})
}

// queryPairsByName returns, for each name without regard to case, the pairs under it in the
// order they are written, with escapes upper-cased by a function of its own.
func queryPairsByName(query string) map[string][]string {
	spell := regexp.MustCompile(`%[0-9a-fA-F]{2}`)
	byName := map[string][]string{}
	for _, pair := range strings.Split(query, "&") {
		pair = spell.ReplaceAllStringFunc(pair, strings.ToUpper)
		name, _, _ := strings.Cut(pair, "=")
		byName[strings.ToLower(name)] = append(byName[strings.ToLower(name)], pair)
	}
	return byName
}

// FuzzReadSpellingRESTQuery holds the REST reader to its promise on any url: the path is
// untouched, a query it cannot split one way is untouched, and any other query keeps every
// pair, with each name's pairs in the order they came in and only escapes re-spelled.
func FuzzReadSpellingRESTQuery(f *testing.F) {
	for _, c := range restQueryCases {
		f.Add(c.in)
	}
	for _, apart := range restQueryApart {
		f.Add(apart[0])
		f.Add(apart[1])
	}
	f.Fuzz(func(t *testing.T, url string) {
		found, _, got := ReadSpelling(rest, nil, url)
		require.Equal(t, got != url, found == SpellingRESTQuery)
		require.Zero(t, found&^SpellingRESTQuery)
		require.Equal(t, got, plainURL(got), "the plain way is its own plain way")
		require.Len(t, got, len(url))
		path, query, hasQuery := strings.Cut(url, "?")
		gotPath, gotQuery, _ := strings.Cut(got, "?")
		require.Equal(t, path, gotPath, "the path is left alone")
		if !hasQuery || strings.ContainsAny(query, "#;") || query == "" || strings.HasPrefix(query, "&") || strings.HasSuffix(query, "&") || strings.Contains(query, "&&") {
			require.Equal(t, url, got)
			return
		}
		require.Equal(t, queryPairsByName(query), queryPairsByName(gotQuery))
		for _, pair := range strings.Split(query, "&") {
			name, _, _ := strings.Cut(pair, "=")
			if strings.ContainsFunc(name, func(r rune) bool { return r == '%' || r <= 0x20 || r > 0x7e }) {
				require.Equal(t, strings.ToUpper(query), strings.ToUpper(gotQuery), "a name with an escape, a space or a byte outside ASCII keeps every pair in place")
			}
		}
	})
}

// --- benchmarks ---

// BenchmarkReadSpelling reads requests beside RequestForKey, the layout the key is computed
// over, which ReadSpelling runs again before it reads.
func BenchmarkReadSpelling(b *testing.B) {
	blockRead := `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x112a880",false]}`
	logs := `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x112A880","toBlock":"0x112A8E4","address":["0xdAC17F958D2ee523a2206206994597C13D831ec7","0xA0b86991c6218b36c1d19D4e2eB0cE3606eB48"],"topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",null,["0x000000000000000000000000a9d1e08c7793af67e9d92fe308d5697fb81d3e43"]]}]}`
	batch := make([]string, 100)
	for i := range batch {
		batch[i] = blockRead
	}
	for _, input := range []struct{ name, text string }{
		{"block read, plain", blockRead},
		{"balance, checksummed address", `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["0xdAC17F958D2ee523a2206206994597C13D831ec7","0x112a880"]}`},
		{"block number, empty params", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`},
		{"logs filter, mixed case", logs},
		{"call of 4 KiB, mixed case", `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0xdAC17F958D2ee523a2206206994597C13D831ec7","data":"0x` + strings.Repeat("aB", 4096) + `"},"latest"]}`},
		{"batch of 100, plain", "[" + strings.Join(batch, ",") + "]"},
		{"Solana getBlock, plain", `{"jsonrpc":"2.0","id":1,"method":"getBlock","params":[300000000,{"encoding":"json","transactionDetails":"full","rewards":false,"maxSupportedTransactionVersion":0}]}`},
	} {
		data := []byte(input.text)
		b.Run(fmt.Sprintf("%s (%d B)/layout alone", input.name, len(data)), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				RequestForKey(jsonRPC, data)
			}
		})
		b.Run(fmt.Sprintf("%s (%d B)/read", input.name, len(data)), func(b *testing.B) {
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				ReadSpelling(jsonRPC, data, "")
			}
		})
	}
	for _, input := range []struct{ name, url string }{
		{"no query", "/cosmos/base/tendermint/v1beta1/blocks/latest?"},
		{"one pair", "/cosmos/bank/v1beta1/balances/cosmos1clpqr4nrk4khgkxj78fcwwh6dl3uw4epasmvnj?pagination.limit=100"},
		{"two pairs, sorted", "/cosmos/staking/v1beta1/validators?pagination.limit=2&status=BOND_STATUS_BONDED"},
		{"two pairs, unsorted", "/cosmos/staking/v1beta1/validators?status=BOND_STATUS_BONDED&pagination.limit=2"},
		{"six pairs, unsorted, escapes", "/cosmos/tx/v1beta1/txs?query=message.sender%3d%27cosmos1clpqr4nrk4khgkxj78fcwwh6dl3uw4epasmvnj%27&pagination.limit=50&pagination.offset=100&order_by=ORDER_BY_DESC&pagination.count_total=true&pagination.reverse=false"},
	} {
		b.Run(fmt.Sprintf("REST %s (%d B)/read", input.name, len(input.url)), func(b *testing.B) {
			b.SetBytes(int64(len(input.url)))
			b.ReportAllocs()
			for b.Loop() {
				ReadSpelling(rest, nil, input.url)
			}
		})
	}
}
