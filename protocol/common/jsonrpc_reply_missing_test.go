package common

import (
	"bytes"
	"strconv"
	"strings"
	"testing"

	"github.com/goccy/go-json"
	"github.com/stretchr/testify/require"
)

var replyMissingShapes = []string{
	`{}`, `{ }`, `{"id":1}`, `{"jsonrpc":"2.0","id":7}`,
	`{"result":null}`, `{"error":null}`, `{"result":null,"error":null,"id":1}`,
	`{"jsonrpc":"2.0","id":1,"result":{"a":[1,2,{"result":3}],"error":"x"}}`,
	`{"jsonrpc":"2.0","id":1,"error":{"code":-32601,"message":"no \"result\""}}`,
	`{"a":{"result":1},"b":["error"],"c":"result"}`,
	`{"Result":1,"results":2,"resul":3,"error ":4}`,
	`{"\u0072esult":1}`, `{"err\u006fr":{"code":1}}`, `{"\"result\"":1}`,
	`{"id":1,"id":2,"result":3}`, `{"id":"\ud800","result":1}`, "{\"id\":\"\xff\",\"result\":1}", "{\"\xffresult\":1}",
	`{"":1,"result":2}`, " \t\r\n{ \"id\" : 1 , \"result\" : [ ] } ",
	`{"id":-1.5e+10,"x":true,"y":false,"z":null,"error":{}}`,
}

// JSONRPCReplyMissing stops at the first "result" or "error" and gjson reads the whole reply: the two
// agree on every shape and on every valid reply one edit away from one. The relay asks only of a reply
// that is valid JSON.
func TestHoldsResultOrError_AgreesWithTheWholeRead(t *testing.T) {
	compared := 0
	check := func(edited []byte) {
		object := bytes.TrimSpace(edited)
		if len(object) == 0 || object[0] != '{' || !json.Valid(object) {
			return
		}
		compared++
		require.Equal(t, gjsonHoldsResultOrError(object), holdsResultOrError(object), "%q", object)
	}
	for _, shape := range replyMissingShapes {
		object := []byte(shape)
		check(object)
		for i := range object {
			check(append(bytes.Clone(object[:i]), object[i+1:]...))
			for _, b := range []byte("\"\\{}[],: 0xr\x00\xff") {
				edited := bytes.Clone(object)
				edited[i] = b
				check(edited)
			}
		}
	}
	require.Greater(t, compared, 1000)
}

func FuzzHoldsResultOrError(f *testing.F) {
	for _, shape := range replyMissingShapes {
		f.Add([]byte(shape))
	}
	f.Fuzz(func(t *testing.T, body []byte) {
		object := bytes.TrimSpace(body)
		if len(object) == 0 || object[0] != '{' || !json.Valid(object) {
			return
		}
		if want, got := gjsonHoldsResultOrError(object), holdsResultOrError(object); want != got {
			t.Fatalf("whole read %v, stopped at the name %v: %q", want, got, object)
		}
	})
}

// A reply of megabytes is not read past the name of its result, nor copied.
func TestJSONRPCReplyMissing_DoesNotReadTheResult(t *testing.T) {
	request := []byte(`{"jsonrpc":"2.0","id":1,"method":"getBlock"}`)
	reply := []byte(`{"jsonrpc":"2.0","id":1,"result":"` + strings.Repeat("x", 4<<20) + `"}`)
	allocated := testing.Benchmark(func(b *testing.B) {
		b.ReportAllocs()
		for b.Loop() {
			if JSONRPCReplyMissing(request, reply) {
				b.Fatal("the reply holds a result")
			}
		}
	}).AllocedBytesPerOp()
	require.Less(t, allocated, int64(64<<10))
}

func BenchmarkJSONRPCReplyMissing(b *testing.B) {
	for _, size := range []int{10, 2 << 10, 2 << 20} {
		reply := []byte(`{"jsonrpc":"2.0","id":1,"result":"` + strings.Repeat("x", size) + `"}`)
		for _, read := range []struct {
			name  string
			holds func([]byte) bool
		}{{"whole", gjsonHoldsResultOrError}, {"to_the_name", holdsResultOrError}} {
			b.Run(read.name+"/"+strconv.Itoa(size), func(b *testing.B) {
				b.ReportAllocs()
				for b.Loop() {
					if !read.holds(reply) {
						b.Fatal("the reply holds a result")
					}
				}
			})
		}
	}
}
