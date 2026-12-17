package rpcsmartrouter

import (
	"io"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/utils"
	zerolog "github.com/rs/zerolog"
)

// BenchmarkEmitRelayEnd is one relay_end of a read one upstream answered, written to stderr alone
// (a production router), and to stderr, the /debug/logs buffer and the relay_end store (a router
// with --debug-address).
//
//	go test ./protocol/rpcsmartrouter/ -run '^$' -bench EmitRelayEnd -benchmem -count 5 -p 1
func BenchmarkEmitRelayEnd(b *testing.B) {
	end := &relayEnd{
		guid: "7715218933060201188", connection: "", customer: "bench-customer", chain: "ETH1",
		method: "eth_getBlockByNumber", apiInterface: "jsonrpc", selection: "qos", outcome: relayOutcomeOK,
		servedBy: "prov-1 (a1b2c3d4)", status: 200, hasReply: true, latency: 42 * time.Millisecond,
		requestBytes: 96, replyBytes: 1840, requestedBlock: 21000000, seenBlock: 21000001,
		attempts: relayEndAttempts{{upstream: "prov-1 (a1b2c3d4)", outcome: "ok", latency: 41 * time.Millisecond, returnedToClient: true, sent: true, batch: 1}},
	}
	restore := utils.SetStdLogger(zerolog.New(io.Discard))
	b.Cleanup(restore)
	b.Run("stderr", func(b *testing.B) {
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			emitRelayEnd(end)
		}
	})
	b.Run("stderr+debugLogs+store", func(b *testing.B) {
		utils.EnableDebugLogBuffer(5000)
		enableRelayEndStore(5000, relayEndStoreByteBudget)
		b.Cleanup(func() { utils.DisableDebugLogBuffer(); relayEndRecorder.Store(nil) })
		b.ReportAllocs()
		for i := 0; i < b.N; i++ {
			emitRelayEnd(end)
		}
	})
}
