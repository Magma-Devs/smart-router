package rpcsmartrouter

import (
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// TestEVMBlockHeightReadByPath covers what a read by path could get wrong where the decode it replaced
// did not: a decoy ahead of the field, a value of another kind, and a body that is not whole.
func TestEVMBlockHeightReadByPath(t *testing.T) {
	const (
		block   = "eth_getBlockByNumber"
		receipt = "eth_getTransactionReceipt"
		tx      = "eth_getTransactionByHash"
		logs    = "eth_getLogs"
	)
	for name, tc := range map[string]struct {
		method, reply string
		want          int64
	}{
		"block, geth's sorted members":     {block, `{"jsonrpc":"2.0","id":1,"result":{"baseFeePerGas":"0x7","number":"0x10","transactions":[{"blockNumber":"0x11"}]}}`, 0x10},
		"block, number after transactions": {block, `{"jsonrpc":"2.0","id":1,"result":{"transactions":[{"number":"0x11"}],"number":"0x10"}}`, 0x10},
		"receipt, logs first":              {receipt, `{"result":{"logs":[{"blockNumber":"0x11"}],"blockNumber":"0x10"},"id":1}`, 0x10},
		"id that looks like a result":      {block, `{"id":"\"result\":{\"number\":\"0x11\"}","result":{"number":"0x10"}}`, 0x10},
		"first log of several":             {logs, `{"result":[{"address":"0xa","blockNumber":"0x10"},{"blockNumber":"0x11"}]}`, 0x10},
		"first log without a block":        {logs, `{"result":[{"address":"0xa"},{"blockNumber":"0x11"}]}`, 0},
		"whitespace around the reply":      {"eth_blockNumber", "\r\n { \"result\" : \"0x10\" } \n", 0x10},

		"pending transaction":   {tx, `{"result":{"hash":"0xa","blockNumber":null}}`, 0},
		"unknown transaction":   {tx, `{"result":null}`, 0},
		"no logs":               {logs, `{"result":[]}`, 0},
		"error reply":           {block, `{"jsonrpc":"2.0","id":1,"error":{"code":-32000,"message":"number 0x10"}}`, 0},
		"number, not a string":  {block, `{"result":{"number":16}}`, 0},
		"empty hex":             {block, `{"result":{"number":"0x"}}`, 0},
		"height over 64 bits":   {block, `{"result":{"number":"0x10000000000000000"}}`, 0},
		"batch":                 {block, `[{"result":{"number":"0x10"}}]`, 0},
		"empty body":            {block, ``, 0},
		"a lone brace":          {block, `{`, 0},
		"text before the reply": {"eth_blockNumber", `x{"result":"0x10"}`, 0},
		"cut in the height":     {"eth_blockNumber", `{"jsonrpc":"2.0","id":1,"result":"0x10`, 0},
		"cut in the block":      {block, `{"result":{"number":"0x10","transactions":[{"hash":"0xa"`, 0},

		// The decode named a block for these three. It read past the first two characters whatever they
		// were, so the first was block 0x345678, and it matched a member name in any letter case.
		"no 0x in front":       {block, `{"result":{"number":"12345678"}}`, 0},
		"0X in front":          {block, `{"result":{"number":"0X10"}}`, 0},
		"name in another case": {"eth_blockNumber", `{"Result":"0x10"}`, 0},

		// The decode read the last of two members, a list of logs only, and nothing from a reply that is
		// not whole JSON or that holds a number no float64 can.
		"height twice":                  {block, `{"result":{"number":"0x10","number":"0x11"}}`, 0x10},
		"logs in an object":             {logs, `{"result":{"0":{"blockNumber":"0x10"}}}`, 0x10},
		"broken, ending in a brace":     {block, `{"result":{"number":"0x10","transactions":[{"hash":"0xa"}`, 0x10},
		"number out of range elsewhere": {block, `{"result":{"number":"0x10","x":1e999}}`, 0x10},
	} {
		t.Run(name, func(t *testing.T) {
			require.Equal(t, tc.want, extractBlockHeightFromEVMResponse([]byte(tc.reply), tc.method))
		})
	}
}

// BenchmarkEVMBlockHeight reads the block of the two largest replies the EVM fallback is asked about.
// Members are in the order geth writes them.
func BenchmarkEVMBlockHeight(b *testing.B) {
	list := func(n int, item string) string {
		items := make([]string, n)
		for i := range items {
			items[i] = fmt.Sprintf(item, i)
		}
		return strings.Join(items, ",")
	}
	for _, bench := range []struct{ name, method, reply string }{
		{"block_300_txs", "eth_getBlockByNumber", `{"jsonrpc":"2.0","id":1,"result":{"hash":"0xa","number":"0x10","transactions":[` +
			list(300, `{"blockNumber":"0x10","from":"0x%040x","input":"0x","type":"0x2"}`) + `]}}`},
		{"1000_logs", "eth_getLogs", `{"jsonrpc":"2.0","id":1,"result":[` +
			list(1000, `{"address":"0xa","blockNumber":"0x10","data":"0x","topics":["0x%064x"]}`) + `]}`},
	} {
		reply := []byte(bench.reply)
		b.Run(bench.name, func(b *testing.B) {
			b.SetBytes(int64(len(reply)))
			b.ReportAllocs()
			for i := 0; i < b.N; i++ {
				if extractBlockHeightFromEVMResponse(reply, bench.method) != 0x10 {
					b.Fatal("no block read")
				}
			}
		})
	}
}
