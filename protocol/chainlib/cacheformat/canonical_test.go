package cacheformat

import (
	"bytes"
	"cmp"
	"encoding/json"
	"math/rand"
	"slices"
	"strings"
	"testing"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// nested wraps inner in levels arrays.
func nested(levels int, inner string) string {
	return strings.Repeat("[", levels) + inner + strings.Repeat("]", levels)
}

// TestCanonicalJSON_OneLayoutForTheSameTokens pins what the canonical layout joins: texts
// that differ in the whitespace between tokens or in the order of an object's members, at any
// depth, and nothing else.
func TestCanonicalJSON_OneLayoutForTheSameTokens(t *testing.T) {
	groups := []struct {
		name    string
		want    string
		layouts []string
	}{
		{
			name: "a call",
			want: `{"id":1,"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false]}`,
			layouts: []string{
				`{"id":1,"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false]}`,
				`{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x64",false]}`,
				`{"jsonrpc":"2.0","method":"eth_getBlockByNumber","params":["0x64",false],"id":1}`,
				`{"method":"eth_getBlockByNumber","params":["0x64",false],"id":1,"jsonrpc":"2.0"}`,
				`{"jsonrpc": "2.0", "method": "eth_getBlockByNumber", "params": ["0x64", false], "id": 1}`,
				"{\n\t\"jsonrpc\": \"2.0\",\r\n\t\"id\": 1,\n\t\"method\": \"eth_getBlockByNumber\",\n\t\"params\": [\n\t\t\"0x64\",\n\t\tfalse\n\t]\n}\n",
				`  {"params" :[ "0x64" , false ] , "method" : "eth_getBlockByNumber" , "jsonrpc":"2.0" , "id" : 1 }  `,
			},
		},
		{
			name: "an object inside the params",
			want: `{"id":1,"jsonrpc":"2.0","method":"eth_call","params":[{"data":"0x70a08231","from":"0xAb","to":"0xCd"},"latest",{"0xCd":{"stateDiff":{"0x00":"0x01","0x02":"0x03"}}}]}`,
			layouts: []string{
				`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"from":"0xAb","to":"0xCd","data":"0x70a08231"},"latest",{"0xCd":{"stateDiff":{"0x00":"0x01","0x02":"0x03"}}}]}`,
				`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0xCd","data":"0x70a08231","from":"0xAb"},"latest",{"0xCd":{"stateDiff":{"0x02":"0x03","0x00":"0x01"}}}]}`,
				`{"method":"eth_call","params":[ { "data" : "0x70a08231", "to" : "0xCd", "from" : "0xAb" }, "latest", { "0xCd" : { "stateDiff" : { "0x02" : "0x03", "0x00" : "0x01" } } } ],"id":1,"jsonrpc":"2.0"}`,
			},
		},
		{
			name: "a batch keeps the order of its calls",
			want: `[{"id":1,"jsonrpc":"2.0","method":"a","params":[]},{"id":1,"jsonrpc":"2.0","method":"b","params":{"x":1,"y":2}}]`,
			layouts: []string{
				`[{"jsonrpc":"2.0","id":1,"method":"a","params":[]},{"jsonrpc":"2.0","id":1,"method":"b","params":{"x":1,"y":2}}]`,
				`[ {"method":"a","params":[ ],"id":1,"jsonrpc":"2.0"} , {"params":{"y":2,"x":1},"method":"b","jsonrpc":"2.0","id":1} ]`,
			},
		},
		{
			name: "names are ordered without regard to case, and a shorter name comes first",
			want: `{"":0,"a":1,"ab":2,"B":3,"b c":4,"C":5}`,
			layouts: []string{
				`{"C":5,"b c":4,"B":3,"ab":2,"a":1,"":0}`,
				`{"B":3,"":0,"C":5,"a":1,"b c":4,"ab":2}`,
			},
		},
		{
			name:    "every token is written as it came",
			want:    `{"a":[1,1.0,1e0,1E+2,-0,12345678901234567890],"b":["0xAB","0X64","\u0061","a\"b","{[ , ]}: "," "],"c":[true,false,null]}`,
			layouts: []string{`{ "c" : [ true , false , null ] , "b" : [ "0xAB" , "0X64" , "\u0061" , "a\"b" , "{[ , ]}: " , " " ] , "a" : [ 1 , 1.0 , 1e0 , 1E+2 , -0 , 12345678901234567890 ] }`},
		},
		{
			name:    "empty containers",
			want:    `{"a":[],"b":{}}`,
			layouts: []string{`{"a":[],"b":{}}`, ` { "b" : { } , "a" : [ ] } `},
		},
		{
			name:    "a text that is one token",
			want:    `"a b"`,
			layouts: []string{`"a b"`, " \"a b\"\n"},
		},
		{
			name:    "the deepest nesting that is laid out",
			want:    nested(canonicalMaxDepth-1, `{"a":1,"b":2}`),
			layouts: []string{nested(canonicalMaxDepth-1, `{"b":2,"a":1}`), nested(canonicalMaxDepth-1, `{ "a" : 1 , "b" : 2 }`)},
		},
	}
	for _, group := range groups {
		t.Run(group.name, func(t *testing.T) {
			for _, layout := range group.layouts {
				got, ok := CanonicalJSON([]byte(layout))
				require.True(t, ok, "laid out: %s", layout)
				require.Equal(t, group.want, string(got), "from: %s", layout)
			}
			again, ok := CanonicalJSON([]byte(group.want))
			require.True(t, ok)
			require.Equal(t, group.want, string(again), "the canonical layout is its own canonical layout")
		})
	}
}

// TestCanonicalJSON_DifferentRequestsStayApart is the list of pairs that must never get one
// layout: two requests that share a layout share a cache key, and one caller is then served
// the other's answer.
func TestCanonicalJSON_DifferentRequestsStayApart(t *testing.T) {
	pairs := []struct{ name, a, b string }{
		{"the order of an array", `{"params":[1,2]}`, `{"params":[2,1]}`},
		{"the order of a batch", `[{"id":1,"method":"a"},{"id":1,"method":"b"}]`, `[{"id":1,"method":"b"},{"id":1,"method":"a"}]`},
		{"an array of arrays", `[[1],[2]]`, `[[2],[1]]`},
		{"1 and 1.0", `[1]`, `[1.0]`},
		{"1 and 1e0", `[1]`, `[1e0]`},
		{"100 and 1e2", `[100]`, `[1e2]`},
		{"0 and -0", `[0]`, `[-0]`},
		{"two integers a float64 cannot tell apart", `[9007199254740993]`, `[9007199254740992]`},
		{"the case of hex digits", `["0xAB"]`, `["0xab"]`},
		{"the case of a hex prefix", `["0X64"]`, `["0x64"]`},
		{"a leading zero", `["0x064"]`, `["0x64"]`},
		{"an escape and the letter it stands for", `["\u0061"]`, `["a"]`},
		{"a string and a number", `["1"]`, `[1]`},
		{"a string and a literal", `["true"]`, `[true]`},
		{"null and a missing member", `{"a":null}`, `{}`},
		{"an empty array and an empty object", `{"a":[]}`, `{"a":{}}`},
		{"whitespace inside a string", `["a b"]`, `["ab"]`},
		{"how much whitespace inside a string", `["a  b"]`, `["a b"]`},
		{"a comma inside a string", `["a,b"]`, `["a","b"]`},
		{"a member written inside a string", `{"a":"1\",\"b\":\"2"}`, `{"a":"1","b":"2"}`},
		{"a member one level up", `{"a":{"b":1}}`, `{"a":{},"b":1}`},
		{"a name and its value swapped", `{"a":"b"}`, `{"b":"a"}`},
		{"the case of a name", `{"A":1}`, `{"a":1}`},
		{"whitespace inside a name", `{"a b":1}`, `{"ab":1}`},
		{"which value each name has", `{"a":1,"b":2}`, `{"a":2,"b":1}`},
		// From here on, each side is a text CanonicalJSON will not reorder. A reader that keeps
		// the last of two members it takes for the same one reads two different requests.
		{"a repeated name", `{"a":1,"a":2}`, `{"a":2,"a":1}`},
		{"a repeated name with a member between", `{"a":1,"b":0,"a":2}`, `{"a":2,"b":0,"a":1}`},
		{"names equal but for case", `{"To":1,"to":2}`, `{"to":2,"To":1}`},
		{"names equal but for case, among others", `{"to":2,"from":0,"To":1}`, `{"To":1,"from":0,"to":2}`},
		{"names equal but for case, inside the params", `{"method":"m","params":[{"Data":"0x1","data":"0x2"}]}`, `{"method":"m","params":[{"data":"0x2","Data":"0x1"}]}`},
		{"top-level names equal but for case", `{"Method":"a","method":"b"}`, `{"method":"b","Method":"a"}`},
		{"an escaped name", `{"\u0061":1,"b":2}`, `{"b":2,"\u0061":1}`},
		{"an escaped name and the name it stands for", `{"\u0061":1,"a":2}`, `{"a":2,"\u0061":1}`},
		{"a name outside ASCII", `{"é":1,"b":2}`, `{"b":2,"é":1}`},
		{"two names of bytes that are not UTF-8", "{\"\xff\":1,\"\xfe\":2}", "{\"\xfe\":2,\"\xff\":1}"},
		{"nesting past the limit", nested(canonicalMaxDepth, `{"a":1,"b":2}`), nested(canonicalMaxDepth, `{"b":2,"a":1}`)},
		{"a text that is not JSON", `{"a":1,"b":2,}`, `{"b":2,"a":1,}`},
	}
	for _, pair := range pairs {
		t.Run(pair.name, func(t *testing.T) {
			a, _ := CanonicalJSON([]byte(pair.a))
			b, _ := CanonicalJSON([]byte(pair.b))
			require.NotEqual(t, string(a), string(b))
		})
	}
}

// TestCanonicalJSON_LeavesAloneWhatItWillNotReorder pins the texts that keep their bytes,
// and with them the key they have without a canonical layout.
func TestCanonicalJSON_LeavesAloneWhatItWillNotReorder(t *testing.T) {
	texts := map[string]string{
		"empty":                               ``,
		"only whitespace":                     "  \n",
		"a trailing comma":                    `{"a":1,}`,
		"single quotes":                       `{'a':1}`,
		"two values":                          `{"a":1} {"b":2}`,
		"a missing comma":                     `[1 2]`,
		"an open string":                      `{"a":"b}`,
		"a bare word":                         `{"a":nul}`,
		"a URI query":                         `height=5&prove=true`,
		"a repeated name":                     `{"b":1,"a":1,"a":2}`,
		"names equal but for case":            `{"b":1,"To":1,"to":2}`,
		"names equal but for case, far apart": `{"to":1,"a":0,"b":0,"c":0,"d":0,"e":0,"f":0,"g":0,"h":0,"TO":2}`,
		"an escape in a name":                 `{"b":1,"\u0061":1}`,
		"an escaped quote in a name":          `{"b":1,"a\"":1}`,
		"a name outside ASCII":                `{"b":1,"é":1}`,
		"a name of bytes that are not UTF-8":  "{\"b\":1,\"\xff\":1}",
		"a bad name deep inside":              `{"b":[1,{"c":{"\u0061":1}}],"a":2}`,
		"one level too deep":                  nested(canonicalMaxDepth, `{"b":2,"a":1}`),
		"arrays one level too deep":           nested(canonicalMaxDepth+1, `1`),
	}
	for name, text := range texts {
		t.Run(name, func(t *testing.T) {
			got, ok := CanonicalJSON([]byte(text))
			require.False(t, ok)
			require.Equal(t, text, string(got))
		})
	}
}

// TestRequestForKey_OnlyTheJSONInterfaces pins the scope: a JSON-RPC and a Tendermint RPC
// request are JSON by protocol. A REST body is read as its Content-Type says, and the other
// interfaces carry no JSON, so their bytes are the key's bytes.
func TestRequestForKey_OnlyTheJSONInterfaces(t *testing.T) {
	const written = `{"method":"m", "id":1}`
	const canonical = `{"id":1,"method":"m"}`
	for apiInterface, want := range map[string]string{
		spectypes.APIInterfaceJsonRPC:       canonical,
		spectypes.APIInterfaceTendermintRPC: canonical,
		spectypes.APIInterfaceRest:          written,
		spectypes.APIInterfaceGrpc:          written,
		spectypes.APIInterfaceGraphQL:       written,
		"":                                  written,
	} {
		require.Equal(t, want, string(RequestForKey(apiInterface, []byte(written))), "interface %q", apiInterface)
	}
	const notJSON = `{"method":"m", "id":1,}`
	require.Equal(t, notJSON, string(RequestForKey(spectypes.APIInterfaceJsonRPC, []byte(notJSON))),
		"a request with no canonical layout keeps its bytes")
}

// A generated JSON value: an object, an array, or one raw token.
type genValue struct {
	token   string
	members []genMember
	items   []genValue
	object  bool
	array   bool
}

type genMember struct {
	name  string
	value genValue
}

var (
	genTokens = []string{
		`0`, `-1`, `1`, `1.0`, `1e0`, `1E+2`, `-0`, `12345678901234567890`, `0.1`,
		`"0xAB"`, `"0xab"`, `"0X64"`, `"a b"`, `"\u0061"`, `"a\"b"`, `"{[ , ]}: "`, `""`, `" "`, `"\\"`, `"é"`,
		`true`, `false`, `null`,
	}
	// No two of these are equal once case is ignored.
	genNames = []string{"", "a", "B", "ab", "a b", "id", "jsonrpc", "method", "params", "To", "from", "data", "a!", "Z", "_x", "0", "0xAB", "{", ",", ":"}
	genSpace = []string{"", "", " ", "\t", "\n", "\r\n", "  "}
)

func generate(rng *rand.Rand, depth int) genValue {
	switch kind := rng.Intn(10); {
	case depth < 5 && kind < 3:
		v := genValue{object: true}
		for _, i := range rng.Perm(len(genNames))[:rng.Intn(6)] {
			v.members = append(v.members, genMember{genNames[i], generate(rng, depth+1)})
		}
		return v
	case depth < 5 && kind < 5:
		v := genValue{array: true}
		for range rng.Intn(4) {
			v.items = append(v.items, generate(rng, depth+1))
		}
		return v
	default:
		return genValue{token: genTokens[rng.Intn(len(genTokens))]}
	}
}

// reference writes the canonical layout from the tree: the definition, with no scanning.
func reference(v genValue, out *strings.Builder) {
	switch {
	case v.object:
		members := slices.Clone(v.members)
		slices.SortFunc(members, func(a, b genMember) int {
			return cmp.Compare(strings.ToLower(a.name), strings.ToLower(b.name))
		})
		out.WriteByte('{')
		for i, m := range members {
			if i > 0 {
				out.WriteByte(',')
			}
			out.WriteString(`"` + m.name + `":`)
			reference(m.value, out)
		}
		out.WriteByte('}')
	case v.array:
		out.WriteByte('[')
		for i, item := range v.items {
			if i > 0 {
				out.WriteByte(',')
			}
			reference(item, out)
		}
		out.WriteByte(']')
	default:
		out.WriteString(v.token)
	}
}

// layOut writes the tree with its members in a random order and random whitespace between
// its tokens.
func layOut(rng *rand.Rand, v genValue, out *strings.Builder) {
	space := func() { out.WriteString(genSpace[rng.Intn(len(genSpace))]) }
	space()
	switch {
	case v.object:
		out.WriteByte('{')
		space()
		for i, at := range rng.Perm(len(v.members)) {
			if i > 0 {
				out.WriteByte(',')
			}
			space()
			out.WriteString(`"` + v.members[at].name + `"`)
			space()
			out.WriteByte(':')
			layOut(rng, v.members[at].value, out)
		}
		out.WriteByte('}')
	case v.array:
		out.WriteByte('[')
		space()
		for i, item := range v.items {
			if i > 0 {
				out.WriteByte(',')
			}
			layOut(rng, item, out)
		}
		out.WriteByte(']')
	default:
		out.WriteString(v.token)
	}
	space()
}

// TestCanonicalJSON_EveryLayoutOfAValueGivesTheReference generates values and, for each,
// several layouts. Each must come out as the reference layout written from the tree. The
// reference keeps every token and every array's order, so two different trees have two
// different references: the test proves the joining and the keeping apart together.
func TestCanonicalJSON_EveryLayoutOfAValueGivesTheReference(t *testing.T) {
	rng := rand.New(rand.NewSource(6667))
	seen := map[string]struct{}{}
	for range 3000 {
		value := generate(rng, 0)
		var want strings.Builder
		reference(value, &want)
		seen[want.String()] = struct{}{}
		for range 4 {
			var text strings.Builder
			layOut(rng, value, &text)
			got, ok := CanonicalJSON([]byte(text.String()))
			require.True(t, ok, "laid out: %q", text.String())
			require.Equal(t, want.String(), string(got), "from: %q", text.String())
		}
	}
	require.Greater(t, len(seen), 1000, "the generator makes many different values")
}

// tokenBytes returns the bytes of text that are not whitespace between tokens, sorted. It
// tells a string from the rest with a state of its own and shares nothing with the scanner
// under test.
func tokenBytes(text []byte) []byte {
	var kept []byte
	inString, escaped := false, false
	for _, b := range text {
		switch {
		case inString:
			kept = append(kept, b)
			switch {
			case escaped:
				escaped = false
			case b == '\\':
				escaped = true
			case b == '"':
				inString = false
			}
		case b == ' ' || b == '\t' || b == '\n' || b == '\r':
		default:
			kept = append(kept, b)
			inString = b == '"'
		}
	}
	slices.Sort(kept)
	return kept
}

func decodeKeepingNumbers(t *testing.T, text []byte) any {
	t.Helper()
	decoder := json.NewDecoder(bytes.NewReader(text))
	decoder.UseNumber()
	var value any
	require.NoError(t, decoder.Decode(&value))
	return value
}

// FuzzCanonicalJSON holds the layout to what it promises on any input: bytes it will not
// reorder come back untouched, and a layout is valid JSON, is its own layout, decodes to the
// value the input decodes to, and is made of the input's token bytes and nothing else.
func FuzzCanonicalJSON(f *testing.F) {
	for _, seed := range []string{
		``, ` `, `1`, `"a"`, `[]`, `{}`, `[1, 2]`, `{"b": 1, "a": [true, null, {"d": "x", "c": 1.5e3}]}`,
		`{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0xCd","data":"0x70a08231"},"latest"]}`,
		`[{"jsonrpc":"2.0","id":1,"method":"a"},{"jsonrpc":"2.0","id":2,"method":"b"}]`,
		`{"a":1,"a":2}`, `{"To":1,"to":2}`, `{"\u0061":1}`, `{"é":1}`, `{"a":"\"}"}`, `{"a":"\\"}`, `{"a":1,}`,
		nested(canonicalMaxDepth+1, `{"b":1,"a":2}`), "{\"a\":\"\xff\",\"b\":\"\\ud800\"}",
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, text []byte) {
		input := bytes.Clone(text)
		layout, ok := CanonicalJSON(text)
		require.Equal(t, input, text, "the input is never written to")
		if !ok {
			require.Equal(t, input, layout)
			return
		}
		require.True(t, json.Valid(layout))
		again, ok := CanonicalJSON(layout)
		require.True(t, ok)
		require.Equal(t, layout, again)
		require.Equal(t, tokenBytes(input), tokenBytes(layout))
		require.Len(t, layout, len(tokenBytes(input)), "no whitespace is left between tokens")
		require.Equal(t, decodeKeepingNumbers(t, input), decodeKeepingNumbers(t, layout))
	})
}

func BenchmarkCanonicalJSON(b *testing.B) {
	logs := `{"jsonrpc":"2.0","id":1,"method":"eth_getLogs","params":[{"fromBlock":"0x112a880","toBlock":"0x112a8e4","address":["0xdac17f958d2ee523a2206206994597c13d831ec7","0xa0b86991c6218b36c1d19d4e2eb0ce3606eb48"],"topics":["0xddf252ad1be2c89b69c2b068fc378daa952ba7f163c4a11628f55a4df523b3ef",null,["0x000000000000000000000000a9d1e08c7793af67e9d92fe308d5697fb81d3e43"]]}]}`
	batch := make([]string, 100)
	for i := range batch {
		batch[i] = `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x112a880",false]}`
	}
	for name, text := range map[string]string{
		"block read":      `{"jsonrpc":"2.0","id":1,"method":"eth_getBlockByNumber","params":["0x112a880",false]}`,
		"logs filter":     logs,
		"call of 4 KiB":   `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"0xdac17f958d2ee523a2206206994597c13d831ec7","data":"0x` + strings.Repeat("ab", 4096) + `"},"latest"]}`,
		"batch of 100":    "[" + strings.Join(batch, ",") + "]",
		"not JSON, 1 KiB": strings.Repeat("height=5&", 114),
		// The most work a byte can cost: a member of an object is skipped over once for every
		// object around it before it is written.
		"1 MiB inside 15 objects": strings.Repeat(`{"b":0,"a":`, canonicalMaxDepth-1) + `"` + strings.Repeat("x", 1<<20) + `"` + strings.Repeat("}", canonicalMaxDepth-1),
		"1 MiB in one array":      `["` + strings.Repeat("x", 1<<20) + `"]`,
	} {
		b.Run(name, func(b *testing.B) {
			data := []byte(text)
			b.SetBytes(int64(len(data)))
			b.ReportAllocs()
			for b.Loop() {
				CanonicalJSON(data)
			}
		})
	}
}
