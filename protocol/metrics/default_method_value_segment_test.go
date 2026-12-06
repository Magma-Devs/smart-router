package metrics

import (
	"testing"

	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// MAG-5258 (rulebook Part I, R-D Metric): a segment of 16 or more characters in an unmatched REST
// path is a value the caller sent and never reaches the method label, whatever its characters. Before, only a
// segment of 43 or more characters carrying a digit was replaced, so the addresses and ids of
// 16 to 42 characters below each became a label value of their own. The paths are real REST
// shapes; none of the chains registered a route word here, so only the length decides.
func TestAnUnmatchedPathsSegmentOf16OrMoreCharactersIsNotKeptInTheMethodLabel(t *testing.T) {
	for _, tc := range []struct{ spec, raw, label string }{
		// A Tron base58 address (34) and its hex form (42).
		{"TRX", "/v1/accounts/TR7NHqjeKQxGTCi8q8ZY4pL8otSzgjLj6t/transactions", "/v1/accounts/{}/transactions"},
		{"TRX", "/v1/accounts/41a614f803b6fd780986a42c78ec9c7f77e6ded13c/transactions", "/v1/accounts/{}/transactions"},
		// Tezos implicit (tz1) and contract (KT1) addresses, 36 each.
		{"TEZOS", "/chains/main/blocks/head/context/contracts/tz1VSUr8wwNhLAzempoch5d6hLRiTh8Cjcjb/balance", "/chains/main/blocks/head/context/contracts/{}/balance"},
		{"TEZOS", "/chains/main/blocks/head/context/contracts/KT1PWx2mnDueood7fEmfbBDKx1D9BAnnXitn/storage", "/chains/main/blocks/head/context/contracts/{}/storage"},
		// Bitcoin addresses: bech32 (42) and base58 (34).
		{"BTC", "/address/bc1qar0srrr7xfkvy5l643lydnw9re59gtzzwf5mdq/utxo", "/address/{}/utxo"},
		{"BTC", "/address/1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa/txs", "/address/{}/txs"},
		// A Hedera transaction id (29), digits split by dots and dashes.
		{"HEDERA", "/api/v1/transactions/0.0.1234-1700000000-123456789", "/api/v1/transactions/{}"},
		// A UUID (36).
		{"HEDERA", "/api/v1/schedules/123e4567-e89b-12d3-a456-426614174000", "/api/v1/schedules/{}"},
		// Without a digit: a name the caller made up is caller text all the same.
		{"TRX", "/wallet/getsomethingnospecnames", "/wallet/{}"},
		// A route word the spec did not register is not kept either (16 characters, Cosmos).
		{"COSMOSHUB", "/cosmos/distribution/v1beta1/delegators/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/withdraw_address", "/cosmos/distribution/v1beta1/delegators/{}/{}"},
		// The longer values the old rule already replaced still are: a Substrate SS58 address (48)
		// and a Stellar account (56).
		{"POLKADOTASSETHUB", "/accounts/15oF4uVJwmo4TdGW7VfQxNLavjCXviqxT9S1MgbjMNHr6Sp5/balance-info", "/accounts/{}/balance-info"},
		{"XLM", "/accounts/GAAZI4TCR3TY5OJHCTJC2A4QSY6CJWJH5IAJTGKIN2ER7LBNVKOCCWN7/payments", "/accounts/{}/payments"},
		// Shorter segments are kept: route words and short values alike.
		{"COSMOSHUB", "/cosmos/bank/v1beta1/supply/by_denom", "/cosmos/bank/v1beta1/supply/by_denom"},
		{"XLM", "/accounts/transactions/payments", "/accounts/transactions/payments"},
	} {
		t.Run(tc.raw, func(t *testing.T) {
			m := newTestMetricsManager(t)
			require.Equal(t, defaultName(tc.label), m.normalizeMethodLabelFor(tc.spec, spectypes.APIInterfaceRest, defaultName(tc.raw)))
		})
	}
}
