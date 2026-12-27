package rpcsmartrouter

import (
	"bytes"
	"strings"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/utils/rand"
	"github.com/stretchr/testify/require"
)

const (
	wholeBlockTrace = `{"jsonrpc":"2.0","id":1,"result":[{"txHash":"` + txHash + `","result":{"type":"CALL","error":"execution reverted","gasUsed":"0x5208"}},{"txHash":"` + otherHash + `","result":{"type":"CALL","gasUsed":"0x5208"}}]}`
	// The second transaction is one this node could not trace: geth's element carries its error and no result.
	partialBlockTrace = `{"jsonrpc":"2.0","id":1,"result":[{"txHash":"` + txHash + `","result":{"type":"CALL","gasUsed":"0x5208"}},{"txHash":"` + otherHash + `","error":"missing trie node"}]}`
)

func TestBlockTraceIsWhole(t *testing.T) {
	result := func(result string) string { return `{"jsonrpc":"2.0","id":1,"result":` + result + `}` }
	for name, tc := range map[string]struct {
		reply string
		want  bool
	}{
		"every transaction traced, one of them reverted": {wholeBlockTrace, true},
		"one transaction not traced":                     {partialBlockTrace, false},
		"no txHash, as some nodes answer":                {result(`[{"result":{"gas":1}}]`), true},
		"a null error beside the result":                 {result(`[{"result":{"gas":1},"error":null}]`), true},
		"an error beside the result":                     {result(`[{"result":{"gas":1},"error":"timeout"}]`), false},
		"the error first":                                {result(`[{"error":"timeout","result":{"gas":1}}]`), false},
		"an escaped name, which could spell error":       {result(`[{"result":{"gas":1},"\u0065rror":"timeout"}]`), false},
		"a null result in an element":                    {result(`[{"txHash":"0x1","result":null}]`), false},
		"an element that is not an object":               {result(`[{"result":{"gas":1}},"x"]`), false},
		"whitespace between the tokens":                  {" { \"result\" : [ { \"result\" : { } } , { \"result\" : 1 } ] } ", true},
		"an empty block":                                 {result(`[]`), true},
		"an empty block, with whitespace":                {" { \"result\" : [ ] } ", true},
		"a null result":                                  {result(`null`), false},
		"a result that is no list":                       {result(`{"result":{"gas":1}}`), false},
		"a node error":                                   {`{"jsonrpc":"2.0","id":1,"error":{"code":-32603,"message":"storage change set does not exist"}}`, false},
		"a batch":                                        {`[` + wholeBlockTrace + `]`, false},
		"not JSON":                                       {`<html></html>`, false},
		"nothing":                                        {``, false},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, blockTraceIsWhole([]byte(tc.reply)))
		})
	}
	for cut := range len(wholeBlockTrace) - len(`]}`) {
		require.False(t, blockTraceIsWhole([]byte(wholeBlockTrace[:cut])), "a reply cut short at byte %d", cut)
	}
}

// Only a block trace asked for by hash is held. A transaction's trace changes when a reorg moves the
// transaction to another block, and a method that is not listed asks for nothing.
func TestOnlyABlockTraceByHashIsHeld(t *testing.T) {
	require.Equal(t, 2*time.Minute, byHashKeepFor("debug_traceBlockByHash", []byte(wholeBlockTrace)))
	require.Zero(t, byHashKeepFor("debug_traceBlockByHash", []byte(partialBlockTrace)))
	for _, method := range []string{"debug_traceTransaction", "debug_traceBlockByNumber", "trace_block", "eth_getBlockByHash"} {
		require.Zero(t, byHashKeepFor(method, []byte(wholeBlockTrace)), method)
	}

	parser := ethJsonRPCParser(t)
	require.True(t, identityKeyed(ethProtocolMessage(t, parser, ethRequest("debug_traceBlockByHash", `["`+txHash+`",{"tracer":"callTracer"}]`), 100)))
	require.False(t, identityKeyed(ethProtocolMessage(t, parser, ethRequest("debug_traceTransaction", `["`+txHash+`"]`), 100)))
}

// Two readers of one chain trace the same block by its hash, seconds apart and with the tip moved in
// between. The second is served from the cache until the hold ends, and a trace with a transaction
// the node could not trace is kept for the chain's short lifetime alone.
func TestASecondReadersBlockTraceIsServedFromTheCache(t *testing.T) {
	rand.InitRandomSeed()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	parser := ethJsonRPCParser(t)
	request := ethRequest("debug_traceBlockByHash", `["`+txHash+`",{"tracer":"callTracer"}]`)

	for name, tc := range map[string]struct {
		reply        string
		wait         time.Duration
		servedByNode int64
	}{
		"40 seconds later":                   {wholeBlockTrace, 40 * time.Second, 1},
		"after the hold":                     {wholeBlockTrace, byHashHold + time.Second, 2},
		"an empty block, 40 seconds later":   {emptyBlockReply, 40 * time.Second, 1},
		"an empty block, after the hold":     {emptyBlockReply, byHashHold + time.Second, 2},
		"a partial trace, two seconds later": {partialBlockTrace, 2 * time.Second, 2},
		"a partial trace, a moment later":    {partialBlockTrace, 0, 1},
	} {
		t.Run(name, func(t *testing.T) {
			hits, server, _ := newRefusalTestServerForChain(t, "ETH1", parser, logs, refusalReply{200, tc.reply}, refusalReply{200, tc.reply}, "debug")
			cache, valkey := valkeyCacheForTest(t)
			server.cache = cache
			asked := func() int64 { h := loadRefusalHits(hits); return h[0] + h[1] }

			server.chainState = freshTip("ETH1", decisionTip)
			_, err := sendRelayEnd(t, server, 9100, relayEndShortWait, "", request)
			require.NoError(t, err)
			require.Equal(t, int64(1), asked())
			require.Eventually(t, func() bool { return storedEntries(valkey) == 1 }, 3*time.Second, 5*time.Millisecond)

			if tc.wait > 0 {
				valkey.FastForward(tc.wait)
			}
			server.chainState = freshTip("ETH1", decisionTip+20)
			second, err := sendRelayEnd(t, server, 9101, relayEndShortWait, "", strings.Replace(request, `"id":1`, `"id":7`, 1))
			require.NoError(t, err)
			require.Equal(t, tc.servedByNode, asked())
			if tc.servedByNode == 1 {
				require.JSONEq(t, strings.Replace(tc.reply, `"id":1`, `"id":7`, 1), string(second.Reply.Data))
			}
		})
	}
}

// A router that misses its own cache and finds the trace in the secondary tier serves it and keeps a
// copy. The copy starts no hold of its own: nothing says how old the entry it was taken from is, so
// a second hold would serve the trace past the two minutes, and two zones that read each other's
// cache would start one on every read.
func TestABlockTraceTakenFromTheSecondaryTierStartsNoHoldOfItsOwn(t *testing.T) {
	rand.InitRandomSeed()
	logs, err := metrics.NewRPCConsumerLogs(nil, nil, nil)
	require.NoError(t, err)
	parser := ethJsonRPCParser(t)
	request := ethRequest("debug_traceBlockByHash", `["`+txHash+`",{"tracer":"callTracer"}]`)
	hits, server, _ := newRefusalTestServerForChain(t, "ETH1", parser, logs, refusalReply{200, wholeBlockTrace}, refusalReply{200, wholeBlockTrace}, "debug")
	asked := func() int64 { h := loadRefusalHits(hits); return h[0] + h[1] }
	otherZone, otherZoneStore := valkeyCacheForTest(t)
	ownZone, ownZoneStore := valkeyCacheForTest(t)
	server.chainState = freshTip("ETH1", decisionTip)

	// A router of the other zone asks a node and holds the trace.
	server.cache = otherZone
	_, err = sendRelayEnd(t, server, 9110, relayEndShortWait, "", request)
	require.NoError(t, err)
	require.Equal(t, int64(1), asked())
	require.Eventually(t, func() bool { return storedEntries(otherZoneStore) == 1 }, 3*time.Second, 5*time.Millisecond)

	// Five seconds before that hold ends, this router finds the trace there and keeps a copy.
	otherZoneStore.FastForward(byHashHold - 5*time.Second)
	server.cache, server.secondaryCache, server.secondaryCacheTimeout = ownZone, otherZone, 3*time.Second
	_, err = sendRelayEnd(t, server, 9111, relayEndShortWait, "", request)
	require.NoError(t, err)
	require.Equal(t, int64(1), asked(), "served by the secondary tier")
	require.Eventually(t, func() bool { return storedEntries(ownZoneStore) == 1 }, 3*time.Second, 5*time.Millisecond)

	// Six seconds on, the two minutes are over in both zones.
	otherZoneStore.FastForward(6 * time.Second)
	ownZoneStore.FastForward(6 * time.Second)
	_, err = sendRelayEnd(t, server, 9112, relayEndShortWait, "", request)
	require.NoError(t, err)
	require.Equal(t, int64(2), asked(), "the copy outlived the hold it was taken from")
}

func BenchmarkBlockTraceIsWhole(b *testing.B) {
	element := `{"txHash":"` + txHash + `","result":{"type":"CALL","from":"0x1111111111111111111111111111111111111111","to":"0x2222222222222222222222222222222222222222","gas":"0x5208","gasUsed":"0x5208","input":"0x` + strings.Repeat("ab", 400) + `","calls":[{"type":"CALL","gas":"0x1"}]}}`
	var reply bytes.Buffer
	reply.WriteString(`{"jsonrpc":"2.0","id":1,"result":[` + element)
	for reply.Len() < 1<<20 {
		reply.WriteString("," + element)
	}
	reply.WriteString(`]}`)
	b.SetBytes(int64(reply.Len()))
	for b.Loop() {
		if !blockTraceIsWhole(reply.Bytes()) {
			b.Fatal("not whole")
		}
	}
}
