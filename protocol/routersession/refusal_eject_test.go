package routersession

import (
	"strings"
	"testing"
	"time"

	"github.com/spf13/viper"
	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/common"
)

// MAG-6269: a provider's key-owner is magma, customer or unknown, unknown when left out; any other
// value fails the configuration.
func TestRPCStaticProviderEndpoint_KeyOwner_MAG6269(t *testing.T) {
	for _, tc := range []struct {
		value, effective string
		valid            bool
	}{
		{"", KeyOwnerUnknown, true},
		{KeyOwnerMagma, KeyOwnerMagma, true},
		{KeyOwnerCustomer, KeyOwnerCustomer, true},
		{KeyOwnerUnknown, KeyOwnerUnknown, true},
		{"Magma", "", false},
		{"vendor", "", false},
	} {
		provider := &RPCStaticProviderEndpoint{ChainID: "ETH1", ApiInterface: "jsonrpc", Name: "p", NodeUrls: []common.NodeUrl{{Url: "https://example.com"}}, KeyOwner: tc.value}
		err := provider.Validate()
		if !tc.valid {
			require.ErrorContains(t, err, "key-owner", tc.value)
			continue
		}
		require.NoError(t, err, tc.value)
		require.Equal(t, tc.effective, provider.EffectiveKeyOwner(), tc.value)
	}

	// Read as the router reads a provider's configuration: viper, then mapstructure.
	config := viper.New()
	config.SetConfigType("yaml")
	require.NoError(t, config.ReadConfig(strings.NewReader("name: p\nkey-owner: customer\n")))
	var parsed RPCStaticProviderEndpoint
	require.NoError(t, config.Unmarshal(&parsed))
	require.Equal(t, KeyOwnerCustomer, parsed.KeyOwner, "read from the provider's key-owner field")
}

// A refused probe ejects the url under access-refused without counting toward --bench-after; an url
// already out keeps the reason it went out for. The way back is the probe re-enable's, with its
// probation, and a url refused out again before a client request proved it needs twice the polls.
func TestEndpoint_EjectForRefusal_MAG6269(t *testing.T) {
	at := time.Unix(1_800_000_000, 0)
	e := &Endpoint{NetworkAddress: "https://node.example", Enabled: true}

	require.True(t, e.EjectForRefusal(at))
	snapshot := e.HealthSnapshot()
	require.False(t, snapshot.Enabled)
	require.Equal(t, EndpointDisableAccessRefused, snapshot.DisableReason)
	require.Equal(t, at, snapshot.DisabledAt)
	require.Equal(t, uint64(1), snapshot.OutOfRotationCounts[EndpointDisableAccessRefused])
	require.Zero(t, e.ConnectionRefusals, "a refusal never counts toward N")
	require.False(t, e.EjectForRefusal(at.Add(time.Second)), "already out: no second ejection")

	reenable := func(from time.Time, polls int) bool {
		for i := 1; i <= polls; i++ {
			if e.RecordProbeVerdict(from.Add(time.Duration(i)*time.Second), true, 3) {
				return i == polls
			}
		}
		return false
	}
	require.True(t, reenable(at, 3), "back after three healthy polls")
	require.True(t, e.IsEnabled())

	// Refused out again while on the probe's probation: a flap, so the next way back takes six.
	again := at.Add(time.Minute)
	require.True(t, e.EjectForRefusal(again))
	require.Equal(t, uint64(1), e.HealthSnapshot().ReenableProbeFlaps)
	require.True(t, reenable(again, 6), "back after six healthy polls")

	// An url out for faults keeps that reason.
	faulted := &Endpoint{NetworkAddress: "https://other.example", Enabled: false}
	require.False(t, faulted.EjectForRefusal(at))
	require.Empty(t, faulted.HealthSnapshot().DisableReason)
}
