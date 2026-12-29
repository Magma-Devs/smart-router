package parser

import (
	"encoding/json"
	"encoding/json/jsontext"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// requireSameAsDecoded checks scalarFromResult against the decode it stands in for: a value it reads
// is the value parseCanonicalDecoded returns, and parseCanonical answers as the decode does either way.
func requireSameAsDecoded(t *testing.T, result string, path []string) (read bool) {
	t.Helper()
	input := &MockRPCInput{result: []byte(result)}
	want, wantErr := parseCanonicalDecoded(input, path, PARSE_RESULT)
	value, read := scalarFromResult(input.result, path)
	if read {
		require.NoError(t, wantErr, "read %q at %v of a result the decode refuses: %q", value, path, result)
		require.Equal(t, want, []interface{}{value}, "path %v of %q", path, result)
	}
	got, gotErr := parseCanonical(input, path, PARSE_RESULT)
	require.Equal(t, want, got, "path %v of %q", path, result)
	require.Equal(t, wantErr, gotErr, "path %v of %q", path, result)
	return read
}

func TestScalarFromResult(t *testing.T) {
	const cosmosBlock = `{"block_id":{"hash":"aGFzaA=="},"block":{"header":{"chain_id":"x","height":"19561308"},"data":{"txs":["dHg=","dHg="]}}}`

	for name, tc := range map[string]struct {
		result string
		path   []string
		read   bool // false: the result is decoded
	}{
		"cosmos head":              {cosmosBlock, []string{"0", "block", "header", "height"}, true},
		"cosmos block hash":        {cosmosBlock, []string{"0", "block_id", "hash"}, true},
		"tendermint head":          {`{"node_info":{"network":"x"},"sync_info":{"latest_block_height":"7"}}`, []string{"0", "sync_info", "latest_block_height"}, true},
		"solana slot":              {`{"context":{"apiVersion":"2.0","slot":345678901},"value":{}}`, []string{"0", "context", "slot"}, true},
		"solana version":           {`{"feature-set":1,"solana-core":"2.1.0"}`, []string{"0", "solana-core"}, true},
		"list index":               {`{"a":[{"b":"0"},{"b":"1"}]}`, []string{"0", "a", "1", "b"}, true},
		"index with a leading 0":   {`{"a":["x","y"]}`, []string{"0", "a", "01"}, true},
		"digits as a member name":  {`{"5":"x"}`, []string{"0", "5"}, true},
		"empty string":             {`{"a":""}`, []string{"0", "a"}, true},
		"zero":                     {`{"a":0}`, []string{"0", "a"}, true},
		"negative zero":            {`{"a":-0}`, []string{"0", "a"}, true},
		"fraction":                 {`{"a":1.50}`, []string{"0", "a"}, true},
		"exponent":                 {`{"a":1e21}`, []string{"0", "a"}, true},
		"number over 2^53":         {`{"a":9007199254740993}`, []string{"0", "a"}, true},
		"whitespace":               {" {\n\"a\" : { \"b\" : 5 } } ", []string{"0", "a", "b"}, true},
		"not ascii":                {`{"a":"é😀"}`, []string{"0", "a"}, true},
		"decoy in a string before": {`{"x":"{\"a\":\"no\"}","a":"yes"}`, []string{"0", "a"}, true},
		"decoy deeper before":      {`{"x":{"a":"no"},"a":"yes"}`, []string{"0", "a"}, true},

		"missing member":           {`{"a":1}`, []string{"0", "b"}, false},
		"missing below a scalar":   {`{"a":1}`, []string{"0", "a", "b"}, false},
		"index past the list":      {`{"a":["x"]}`, []string{"0", "a", "1"}, false},
		"name on a list":           {`{"a":["x"]}`, []string{"0", "a", "b"}, false},
		"null":                     {`{"a":null}`, []string{"0", "a"}, false},
		"bool":                     {`{"a":true}`, []string{"0", "a"}, false},
		"object":                   {`{"a":{"b":1}}`, []string{"0", "a"}, false},
		"list":                     {`{"a":[1]}`, []string{"0", "a"}, false},
		"escaped string":           {`{"a":"\u0031\n"}`, []string{"0", "a"}, false},
		"invalid utf-8":            {"{\"a\":\"\xaf\"}", []string{"0", "a"}, false},
		"number out of range":      {`{"a":1e999}`, []string{"0", "a"}, false},
		"whole result":             {`{"a":1}`, []string{"0"}, false},
		"no index first":           {`{"a":1}`, []string{"a"}, false},
		"second element":           {`{"a":1}`, []string{"1", "a"}, false},
		"list result":              {`[{"a":1}]`, []string{"0", "a"}, false},
		"index into a list result": {`[{"a":1}]`, []string{"0", "0", "a"}, false},
		"string result":            {`"{\"a\":1}"`, []string{"0", "a"}, false},
		"null result":              {`null`, []string{"0", "a"}, false},
		"empty result":             {``, []string{"0", "a"}, false},
		"empty name":               {`{"":1}`, []string{"0", ""}, false},
		"dot in a name":            {`{"a.b":1,"a":{"b":2}}`, []string{"0", "a.b"}, false},
		"wildcard name":            {`{"ab":1}`, []string{"0", "a*"}, false},
		"modifier name":            {`{"a":1}`, []string{"0", "@this"}, false},
		"cut after the value":      {`{"block":{"height":"12"}`, []string{"0", "block", "height"}, false},
		"cut in the value":         {`{"height":12`, []string{"0", "height"}, false},
		"corrupt after the value":  {`{"height":"12","x":tru}`, []string{"0", "height"}, false},
		"trailing bytes":           {`{"height":"12"}x`, []string{"0", "height"}, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.read, requireSameAsDecoded(t, tc.result, tc.path))
		})
	}
}

// TestScalarFromResultDiffersFromTheDecode holds the two differences scalarFromResult names, which
// FuzzScalarFromResult skips.
func TestScalarFromResultDiffersFromTheDecode(t *testing.T) {
	for name, tc := range map[string]struct{ result, want, decoded string }{
		"a member twice":                      {`{"a":{"b":"first"},"a":{"b":"last"}}`, "first", "last"},
		"a member twice, the first without b": {`{"a":{"c":1},"a":{"b":"last"}}`, "last", "last"},
		"a number out of range elsewhere":     {`{"a":{"b":"12"},"x":1e999}`, "12", ""},
	} {
		t.Run(name, func(t *testing.T) {
			path := []string{"0", "a", "b"}
			value, read := scalarFromResult([]byte(tc.result), path)
			require.True(t, read)
			require.Equal(t, tc.want, value)

			decoded, err := parseCanonicalDecoded(&MockRPCInput{result: []byte(tc.result)}, path, PARSE_RESULT)
			if tc.decoded == "" {
				require.Error(t, err)
				return
			}
			require.NoError(t, err)
			require.Equal(t, []interface{}{tc.decoded}, decoded)
		})
	}
}

func FuzzScalarFromResult(f *testing.F) {
	f.Add(`{"block":{"header":{"height":"19561308"}}}`, "0/block/header/height")
	f.Add(`{"a":[{"b":-1.5e3},[1,"x"]],"5":null}`, "0/a/1/0")
	f.Add(`{"a":"\u0031","\u0062":"é"}`, "0/b")
	f.Add(`{"a":{"a":tru}}`, "0/a/a")
	f.Fuzz(func(t *testing.T, result, path string) {
		if _, err := jsontext.AppendFormat(nil, result, jsontext.AllowInvalidUTF8(true)); errors.Is(err, jsontext.ErrDuplicateName) {
			t.Skip("a member twice: TestScalarFromResultDiffersFromTheDecode")
		}
		var decoded interface{}
		if json.Valid([]byte(result)) && json.Unmarshal([]byte(result), &decoded) != nil {
			t.Skip("a number out of range: TestScalarFromResultDiffersFromTheDecode")
		}
		requireSameAsDecoded(t, result, strings.Split(path, "/"))
	})
}

// BenchmarkParseCanonicalHead reads the head from a Cosmos block of 200 transactions, as each poll of
// a REST url does.
func BenchmarkParseCanonicalHead(b *testing.B) {
	txs := make([]string, 200)
	for i := range txs {
		txs[i] = fmt.Sprintf(`"%0400d"`, i)
	}
	input := &MockRPCInput{result: []byte(`{"block_id":{"hash":"aGFzaA=="},"block":{"header":{"height":"19561308"},"data":{"txs":[` + strings.Join(txs, ",") + `]}}}`)}
	path := []string{"0", "block", "header", "height"}
	for name, parse := range map[string]func(RPCInput, []string, int) ([]interface{}, error){"path": parseCanonical, "decode": parseCanonicalDecoded} {
		b.Run(name, func(b *testing.B) {
			b.SetBytes(int64(len(input.result)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if value, err := parse(input, path, PARSE_RESULT); err != nil || value[0] != "19561308" {
					b.Fatal(value, err)
				}
			}
		})
	}
}
