package rpcsmartrouter

import (
	"strings"
	"testing"
)

// bigBlockResult is a JSON result of about n bytes, a block's worth of transactions.
func bigBlockResult(n int) string {
	var b strings.Builder
	b.WriteString(`{"transactions":[`)
	for b.Len() < n {
		b.WriteString(`{"hash":"0xabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcdefabcd","n":12345},`)
	}
	b.WriteString(`{"hash":"0x0","n":0}]}`)
	return b.String()
}

// benchmarkRestoreCallerIDs restores a caller's id, longer than the router's, on a reply of about size
// bytes, its id before the result (as go-ethereum writes it) or after it (as Solana's validator does).
// The reply is copied once, its own size, wherever its id sits (applySplices, MAG-5279 round 3).
func benchmarkRestoreCallerIDs(b *testing.B, idFirst bool, size int) {
	request := withWireIDs([]byte(`{"jsonrpc":"2.0","id":"0f8fad5b-d9cb-469f-a165-70867728950e","method":"getBlock","params":[1]}`))
	wire := request.elements[0].wire
	result := bigBlockResult(size)
	reply := []byte(`{"jsonrpc":"2.0","result":` + result + `,"id":` + wire + `}`)
	if idFirst {
		reply = []byte(`{"jsonrpc":"2.0","id":` + wire + `,"result":` + result + `}`)
	}
	b.SetBytes(int64(len(reply)))
	b.ReportAllocs()
	b.ResetTimer()
	for i := 0; i < b.N; i++ {
		if _, err := request.restoreCallerIDs(reply, true); err != nil {
			b.Fatal(err)
		}
	}
}

func BenchmarkRestoreCallerIDs_IDFirst_52MB(b *testing.B) { benchmarkRestoreCallerIDs(b, true, 52<<20) }
func BenchmarkRestoreCallerIDs_IDLast_52MB(b *testing.B)  { benchmarkRestoreCallerIDs(b, false, 52<<20) }
func BenchmarkRestoreCallerIDs_IDFirst_1MB(b *testing.B)  { benchmarkRestoreCallerIDs(b, true, 1<<20) }
func BenchmarkRestoreCallerIDs_IDLast_1MB(b *testing.B)   { benchmarkRestoreCallerIDs(b, false, 1<<20) }
