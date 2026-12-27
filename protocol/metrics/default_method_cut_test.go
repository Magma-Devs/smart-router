package metrics

import (
	"fmt"
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	spectypes "github.com/magma-Devs/smart-router/types/spec"
)

// An unlisted method's label is cut to 64 bytes with its control characters escaped, and the cut
// label then spends the spec's budget of 32 shapes (Part I lines 904, 930 and 184). A listed name is
// never cut, and a short unlisted name keeps its own label, on a chain whose listed names are short
// too. The label, normalised again, is the label, and spends nothing more.
func TestAnUnlistedMethodLabelIsCutTo64BytesWithControlCharactersEscaped(t *testing.T) {
	grpc, jsonrpc := spectypes.APIInterfaceGrpc, spectypes.APIInterfaceJsonRPC

	t.Run("a 60 KiB name is cut to 64 bytes", func(t *testing.T) {
		m := newTestMetricsManager(t)
		madeUp := defaultName("/routertest.undescribed.v1.Query/Get" + strings.Repeat("x", 60*1024))
		label := m.normalizeMethodLabelFor("GRPCTEST", grpc, madeUp)
		require.Len(t, label, maxUnlistedMethodLabelBytes)
		require.Equal(t, madeUp[:maxUnlistedMethodLabelBytes], label, "the name's first 64 bytes")
		require.Equal(t, label, m.normalizeMethodLabelFor("GRPCTEST", grpc, label), "normalised again, the label is the label")

		// Every made-up name that shares its first 64 bytes shares the label, so a flood of them spends
		// one entry of the budget and leaves the rest for real names.
		for i := range 100 {
			other := madeUp + strings.Repeat("z", i)
			require.Equal(t, label, m.normalizeMethodLabelFor("GRPCTEST", grpc, other))
		}
		for i := range MaxDefaultMethodsPerSpec - 1 {
			name := defaultName(fmt.Sprintf("/routertest.undescribed.v1.Query/T%d", i))
			require.Equal(t, name, m.normalizeMethodLabelFor("GRPCTEST", grpc, name), "the budget still has room for %q", name)
		}
		require.Zero(t, testutil.ToFloat64(m.defaultMethodOverflow.WithLabelValues("GRPCTEST")))
		require.Equal(t, DefaultMethodOther, m.normalizeMethodLabelFor("GRPCTEST", grpc, defaultName("/routertest.undescribed.v1.Query/Over")),
			"the 33rd shape overflows: the cut label spent the budget like any other")
	})

	t.Run("the bound is 64 bytes", func(t *testing.T) {
		m := newTestMetricsManager(t)
		exact := defaultName(strings.Repeat("m", maxUnlistedMethodLabelBytes-len(defaultMethodPrefix)))
		require.Len(t, exact, maxUnlistedMethodLabelBytes)
		require.Equal(t, exact, m.normalizeMethodLabelFor("ETH1", jsonrpc, exact), "64 bytes is kept")
		require.Equal(t, exact, m.normalizeMethodLabelFor("ETH1", jsonrpc, exact+"n"), "65 bytes is cut")
	})

	t.Run("control characters are escaped", func(t *testing.T) {
		m := newTestMetricsManager(t)
		require.Equal(t, `Default-eth_\x00bad\nname\u0085`, m.normalizeMethodLabelFor("ETH1", jsonrpc, "Default-eth_\x00bad\nname\u0085"))
		// An escape is never split: the cut stops before one that would not fit.
		name := defaultName(strings.Repeat("e", maxUnlistedMethodLabelBytes-len(defaultMethodPrefix)-2) + "\x01")
		require.Equal(t, name[:len(name)-1], m.normalizeMethodLabelFor("ETH1", jsonrpc, name))
	})

	t.Run("a short unlisted name on a short-named chain keeps its label", func(t *testing.T) {
		m := newTestMetricsManager(t)
		// 25 bytes, longer than any name the BTC spec lists (23), well inside the cut.
		name := defaultName("signrawtransactionwithkey")
		require.Equal(t, name, m.normalizeMethodLabelFor("BTC", jsonrpc, name))
	})

	t.Run("a listed name is never cut", func(t *testing.T) {
		m := newTestMetricsManager(t)
		listed := "/cosmos.base.tendermint.v1beta1.Service/GetLatestValidatorSet" + strings.Repeat("s", 40)
		require.Equal(t, listed, m.normalizeMethodLabelFor("COSMOSHUB", grpc, listed))
	})

	t.Run("a cut that leaves part of a value is shaped, so the label is a fixed point", func(t *testing.T) {
		m := newTestMetricsManager(t)
		// The last segment is no value whole ("%" is no identifier's character), so the shape keeps
		// it before the cut. The cut keeps "5" of "5%z...", which the shape reads as a value and makes
		// "{}": one byte over, so it is cut once more, to "{", which is no value.
		head := defaultName("/" + strings.Repeat("s", maxUnlistedMethodLabelBytes-len(defaultMethodPrefix)-3) + "/")
		label := m.normalizeMethodLabelFor("GRPCTEST", grpc, head+"5%"+strings.Repeat("z", 100))
		require.Equal(t, head+"{", label)
		require.Equal(t, label, m.normalizeMethodLabelFor("GRPCTEST", grpc, label))
		// The cut keeps "12" of "12%z...": the shape makes it "{}", the same length.
		head = defaultName("/" + strings.Repeat("s", maxUnlistedMethodLabelBytes-len(defaultMethodPrefix)-4) + "/")
		label = m.normalizeMethodLabelFor("GRPCTEST", grpc, head+"12%"+strings.Repeat("z", 100))
		require.Equal(t, head+"{}", label)
		require.Equal(t, label, m.normalizeMethodLabelFor("GRPCTEST", grpc, label))
	})

	t.Run("a batch's unlisted names are cut too", func(t *testing.T) {
		m := newTestMetricsManager(t)
		madeUp := defaultName(strings.Repeat("y", 60*1024))
		label := m.normalizeMethodLabelFor("ETH1", jsonrpc, "eth_chainId"+batchMethodSeparator+madeUp)
		require.Equal(t, BatchMethodPrefix+madeUp[:maxUnlistedMethodLabelBytes]+batchSignatureElementSeparator+"eth_chainId", label)
	})

	t.Run("unlisted names that share their first 64 bytes share a label", func(t *testing.T) {
		m := newTestMetricsManager(t)
		// The seven Query/QueryConsumer* methods specs/cosmoshub.json lists, on a chain whose spec does
		// not. "Default-" leaves 56 bytes of a gRPC name, as the gRPC listener drops the call's leading
		// slash, which ends one byte past "QueryConsumer": seven names, three labels.
		const consumer = "interchain_security.ccv.provider.v1.Query/QueryConsumer"
		labels := map[string][]string{}
		for _, suffix := range []string{"ChainOptedInValidators", "ChainStarts", "ChainStops", "Chains", "ChainsValidatorHasToValidate", "Genesis", "Validators"} {
			label := m.normalizeMethodLabelFor("GRPCTEST", grpc, defaultName(consumer+suffix))
			labels[label] = append(labels[label], suffix)
		}
		require.Equal(t, map[string][]string{
			defaultName(consumer + "C"): {"ChainOptedInValidators", "ChainStarts", "ChainStops", "Chains", "ChainsValidatorHasToValidate"},
			defaultName(consumer + "G"): {"Genesis"},
			defaultName(consumer + "V"): {"Validators"},
		}, labels)
	})

	t.Run("a name in a batch takes the form it takes alone", func(t *testing.T) {
		m := newTestMetricsManager(t)
		inABatch := func(name string) string {
			return m.normalizeMethodLabelFor("ETH1", jsonrpc, "eth_chainId"+batchMethodSeparator+name)
		}
		// "12345" is a value: the shape makes it "{}", three bytes shorter, and only then is the name
		// cut, to 64 bytes. A batch that cut first kept 61.
		name := defaultName("/a/12345/" + strings.Repeat("x", 100))
		alone := m.normalizeMethodLabelFor("ETH1", jsonrpc, name)
		require.Equal(t, defaultName("/a/{}/")+strings.Repeat("x", maxUnlistedMethodLabelBytes-len(defaultName("/a/{}/"))), alone)
		batch := inABatch(name)
		require.Equal(t, BatchMethodPrefix+alone+batchSignatureElementSeparator+"eth_chainId", batch)
		require.Equal(t, batch, m.normalizeMethodLabelFor("ETH1", jsonrpc, batch), "normalised again, the signature is the signature")
		// A name within the cut is shaped in a batch as alone.
		require.Equal(t, BatchMethodPrefix+defaultName("/a/{}")+batchSignatureElementSeparator+"eth_chainId", inABatch(defaultName("/a/12345")))
		// A cut that leaves part of a value is shaped and cut again in a batch as alone, so each element
		// is a fixed point too.
		for _, tail := range []string{"5%", "12%"} {
			head := defaultName("/" + strings.Repeat("s", maxUnlistedMethodLabelBytes-len(defaultMethodPrefix)-1-len(tail)) + "/")
			name := head + tail + strings.Repeat("z", 100)
			alone := m.normalizeMethodLabelFor("GRPCTEST", grpc, name)
			require.Equal(t, alone, unlistedMethodLabel(alone, true), "%q", alone)
			require.Equal(t, BatchMethodPrefix+alone+batchSignatureElementSeparator+"eth_chainId", inABatch(name))
		}
	})

	t.Run("Tendermint RPC is cut as JSON-RPC is", func(t *testing.T) {
		m := newTestMetricsManager(t)
		// Part I line 904 exempts Tendermint URI, not Tendermint RPC. A body's name is cut. A URI's is
		// Default-REDACTED on smartrouter_requests_outcome_total before it reaches the normaliser
		// (RelayMetrics.MethodWithheld). On the families that keep main's name it is cut too.
		tendermint := spectypes.APIInterfaceTendermintRPC
		name := defaultName("consensus_params/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq")
		require.Greater(t, len(name), maxUnlistedMethodLabelBytes)
		require.Equal(t, name[:maxUnlistedMethodLabelBytes], m.normalizeMethodLabelFor("COSMOSHUB", tendermint, name))
		require.Equal(t, name[:maxUnlistedMethodLabelBytes], m.normalizeMethodLabelFor("COSMOSHUB", jsonrpc, name), "the same as on JSON-RPC")
		madeUp := defaultName("unlisted\n_" + strings.Repeat("x", 60*1024))
		label := m.normalizeMethodLabelFor("COSMOSHUB", tendermint, madeUp)
		require.Len(t, label, maxUnlistedMethodLabelBytes)
		require.True(t, strings.HasPrefix(label, defaultName(`unlisted\n_x`)), "the control character is escaped: %q", label)
		require.Equal(t, label, m.normalizeMethodLabelFor("COSMOSHUB", tendermint, label), "normalised again, the label is the label")
	})

	t.Run("REST keeps its path shape", func(t *testing.T) {
		m := newTestMetricsManager(t)
		// REST: the path's shape, each segment of 16 or more characters a value, uncut.
		path := defaultName("/cosmos/bank/v1beta1/balances/cosmos1vqpjljwsynsn58dugz0w8ut7kun7t8ls2qkmsq/by_denom")
		require.Equal(t, defaultName("/cosmos/bank/v1beta1/balances/{}/by_denom"), m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceRest, path))
		long := defaultName(strings.Repeat("/a", 64))
		require.Equal(t, long, m.normalizeMethodLabelFor("COSMOSHUB", spectypes.APIInterfaceRest, long))
	})
}
