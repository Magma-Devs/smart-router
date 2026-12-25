package chainlib

import (
	"strings"
	"testing"

	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// BenchmarkCacheKeySpelling measures what --additional-cache-metrics adds to a request that is
// looked up: the spelling read, beside the key every cached request computes. Each is paid once
// for a message, whatever its retries and hedges (BaseProtocolMessage keeps both).
func BenchmarkCacheKeySpelling(b *testing.B) {
	const lower, checksummed = "0xd8da6bf26964af9d7eed9e03e53415d37aa96045", "0xd8dA6BF26964aF9D7eEd9e03E53415D37aA96045"
	requests := []struct {
		name, apiInterface, url, body string
	}{
		{"eth_getBalance, nothing found", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["` + lower + `","0x12a05f200"]}`},
		{"eth_getBalance, checksummed address", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_getBalance","params":["` + checksummed + `","0x12a05f200"]}`},
		{"eth_blockNumber, empty params", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_blockNumber","params":[]}`},
		{"eth_call, 4 KB of call data", spectypes.APIInterfaceJsonRPC, "", `{"jsonrpc":"2.0","id":1,"method":"eth_call","params":[{"to":"` + lower + `","data":"0x` + strings.Repeat("70a08231", 1024) + `"},"latest"]}`},
		{"REST, query in order", spectypes.APIInterfaceRest, "/cosmos/bank/v1beta1/balances/cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu?pagination.limit=10&pagination.offset=0", ""},
		{"REST, query out of order", spectypes.APIInterfaceRest, "/cosmos/bank/v1beta1/balances/cosmos1qypqxpq9qcrsszg2pvxq6rs0zqg3yyc5lzv7xu?pagination.offset=0&pagination.limit=10", ""},
	}
	for _, request := range requests {
		relayData := &pairingtypes.RelayPrivateData{
			ConnectionType: "POST", ApiUrl: request.url, Data: []byte(request.body),
			RequestBlock: -2, ApiInterface: request.apiInterface, Salt: []byte{1, 2, 3, 4, 5, 6, 7, 8}, SeenBlock: 100,
		}
		b.Run(request.name+"/key", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				if _, _, err := hashCacheRequest(relayData, "ETH1", ""); err != nil {
					b.Fatal(err)
				}
			}
		})
		b.Run(request.name+"/spelling", func(b *testing.B) {
			b.ReportAllocs()
			for b.Loop() {
				cacheKeySpelling(relayData, "ETH1", "")
			}
		})
	}
}
