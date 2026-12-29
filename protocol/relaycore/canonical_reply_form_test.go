package relaycore

import (
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"encoding/json/jsontext"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// decodedForm is the definition of the canonical form: the reply decoded with its numbers kept as
// written, and marshalled again. The compliance record's digest version 1 names exactly these bytes.
func decodedForm(data []byte) ([]byte, bool) {
	value, ok := decodeSingleJSONValue(data)
	if !ok {
		return nil, false
	}
	form, err := json.Marshal(value)
	return form, err == nil
}

// requireSameForm checks a reply against the definition: canonicalReplyForm writes the decoded form or
// reports false, and the hash is the decoded form's, or the raw bytes' for a reply with none.
func requireSameForm(t *testing.T, reply []byte) (taken bool) {
	t.Helper()
	want, decodes := decodedForm(reply)
	got, taken := canonicalReplyForm(reply)
	if taken {
		require.True(t, decodes, "a form for a reply that does not decode: %q", reply)
		require.Equal(t, string(want), string(got), "reply %q", reply)
	}
	if !decodes {
		want = reply
	}
	require.Equal(t, sha256.Sum256(want), canonicalResponseHash(reply), "reply %q", reply)
	return taken
}

func TestCanonicalReplyForm(t *testing.T) {
	nested := func(depth int) string {
		return strings.Repeat(`{"b":0,"a":`, depth) + "0" + strings.Repeat("}", depth)
	}

	for name, tc := range map[string]struct {
		reply string
		taken bool // false: the reply is decoded, or hashed as raw bytes
	}{
		"block":               {`{"jsonrpc":"2.0","id":1,"result":{"number":"0x10","hash":"0xabc","transactions":[{"to":null,"from":"0x1"}]}}`, true},
		"batch":               {`[{"id":2,"result":true},{"result":false,"id":1}]`, true},
		"whitespace":          {" {\t\"b\" : [ 1 , 2 ] ,\r\n \"a\" : { } } \n", true},
		"html characters":     {`{"a<b>":"<html>&amp;\u003c/html\u003e"}`, true},
		"line separators":     {"{\"a\":\"\u2028\\u2029\"}", true},
		"escapes":             {`{"a":"\u0000\u0008\u000c\u001f\b\f\n\r\t\u007f\/\\\"\u00E9"}`, true},
		"escaped name":        {`{"\u0062":1,"a":2}`, true},
		"escape moves a name": {`{"<":1,"\u003b":2,"=":3}`, true},
		"numbers as written":  {`[1.0,1,1e2,1E+2,100,-0,-0.0,9007199254740993,1e999]`, true},
		"replacement char":    {"{\"a\":\"\uFFFD\"}", true},
		"deepest nesting":     {nested(canonicalReplyFormMaxDepth), true},
		"wide, not deep":      {"[" + strings.Repeat(`{"b":[],"a":{}},`, 100) + "0]", true},
		"brackets in strings": {`{"b":"` + strings.Repeat("[{", 100) + `","a\"` + strings.Repeat("{", 100) + `":1}`, true},

		"too deep":                {nested(canonicalReplyFormMaxDepth + 1), false},
		"too deep in lists":       {strings.Repeat("[", 33) + strings.Repeat("]", 33), false},
		"too deep for the decode": {strings.Repeat("[", 10001) + strings.Repeat("]", 10001), false},
		"name twice":              {`{"a":1,"a":2}`, false},
		"name twice, one escaped": {`{"a":1,"\u0061":2}`, false},
		"invalid utf-8":           {"{\"a\":\"\xff\"}", false},
		"half a surrogate pair":   {`{"a":"\ud800"}`, false},
		// By UTF-8 bytes U+FFEE sorts before U+1F600; by UTF-16 units it sorts after.
		"names that sort apart":   {"{\"\U0001F600\":1,\"\uFFEE\":2}", false},
		"escaped, sort apart":     {`{"\ud83d\ude00":1,"\uffee":2}`, false},
		"last character of utf-8": {"{\"\U0010FFFF\":1,\"\uFFEE\":2}", false},
		"trailing bytes":          {`{"a":1}x`, false},
		"two documents":           {`{"a":1}{"b":2}`, false},
		"cut short":               {`{"a":1`, false},
		"protobuf":                {"\n\x03abc\x10\x01", false},
		"string":                  {`"0x10"`, false},
		"empty":                   {``, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.taken, requireSameForm(t, []byte(tc.reply)))
		})
	}
}

// TestCanonicalResponseHashDigestVersion1 holds the digest the compliance record publishes to forms
// written out by hand, so a Go release that moves both paths together fails here.
func TestCanonicalResponseHashDigestVersion1(t *testing.T) {
	for reply, form := range map[string]string{
		`{"jsonrpc":"2.0","id":1,"result":"0x10"}`:                `{"id":1,"jsonrpc":"2.0","result":"0x10"}`,
		`{ "result": "<a> & b", "id": 1.0 }`:                      `{"id":1.0,"result":"\u003ca\u003e \u0026 b"}`,
		`{"b":{"d":[{"z":1,"y":{}}],"c":[]},"a":null,"a":"last"}`: `{"a":"last","b":{"c":[],"d":[{"y":{},"z":1}]}}`,
		`["\u0008\u000C\u000a\u000D\u0009","\u0000\u001F\u007f"]`: `["\b\f\n\r\t","\u0000\u001f` + "\u007f" + `"]`,
		`["\/\\\u0022","\u00E9\ud83d\ude00"]`:                     `["/\\\"","é😀"]`,
		"[\"\u2028\u2029\"]":                                      `["\u2028\u2029"]`,
		"[\"\xff\",\"\\ud800\"]":                                  "[\"\uFFFD\",\"\uFFFD\"]",
	} {
		want := sha256.Sum256([]byte(form))
		got := canonicalResponseHash([]byte(reply))
		require.Equal(t, hex.EncodeToString(want[:]), hex.EncodeToString(got[:]), reply)
	}
}

func FuzzCanonicalReplyForm(f *testing.F) {
	for _, seed := range []string{
		`{"jsonrpc":"2.0","id":1,"result":{"number":"0x10","list":[1.0,-0,1e2,null,true]}}`,
		`{"a<b>":"\u003c&\u2028","\ud83d\ude00":1,"\uffee":2}`,
		"[{\"a\":1,\"a\":2},\"\xff\",\"\\ud800\"]",
		"\n\x03abc", `{"a":1}x`,
	} {
		f.Add([]byte(seed))
	}
	f.Fuzz(func(t *testing.T, reply []byte) { requireSameForm(t, reply) })
}

// BenchmarkCanonicalReplyFormDepth is where canonicalReplyFormMaxDepth comes from: a 400 KB reply of
// unsorted objects nested to each depth, written as canonicalReplyForm does with no limit, and decoded.
func BenchmarkCanonicalReplyFormDepth(b *testing.B) {
	for _, depth := range []int{8, 32, 64, 1000} {
		level := `{"to":"0x1","input":"` + strings.Repeat("a", 400_000/depth) + `","from":"0x2","calls":`
		reply := []byte(strings.Repeat(level, depth) + "[]" + strings.Repeat("}", depth))
		b.Run(fmt.Sprintf("depth %d/reorder", depth), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				_, err := jsontext.AppendFormat(make([]byte, 0, len(reply)), reply, jsontext.ReorderRawObjects(true))
				if err != nil || nestsDeeperThan(reply, depth+1) {
					b.Fatal(err)
				}
			}
		})
		b.Run(fmt.Sprintf("depth %d/decode", depth), func(b *testing.B) {
			for i := 0; i < b.N; i++ {
				decodedForm(reply)
			}
		})
	}
}
