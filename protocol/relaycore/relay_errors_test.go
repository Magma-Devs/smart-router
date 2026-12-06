package relaycore

import (
	"fmt"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

func TestRelayError(t *testing.T) {
	expectedValue := "Expected Error"
	testStruct := []struct {
		name        string
		relayErrors RelayErrors
	}{
		{
			name: "test stake majority error reply",
			relayErrors: RelayErrors{
				OnFailureMergeAll: true,
				RelayErrors: []RelayError{
					{
						Err: fmt.Errorf("test1"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test2"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             20,
						},
					},
					{
						Err: fmt.Errorf("test3"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             30,
						},
					},
					{
						Err: fmt.Errorf("test4"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             40,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             50,
						},
					},
				},
			},
		},
		{
			name: "test qos majority error reply",
			relayErrors: RelayErrors{
				OnFailureMergeAll: true,
				RelayErrors: []RelayError{
					{
						Err: fmt.Errorf("test1"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.5,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test1"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.25,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test3"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.6,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test3"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.7,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test4"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.7,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test4"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.7,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.8,
							ProviderStake:             10,
						},
					},
				},
			},
		},
		{
			name: "test text majority over score majority",
			relayErrors: RelayErrors{
				OnFailureMergeAll: true,
				RelayErrors: []RelayError{
					{
						Err: fmt.Errorf("test1"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             1000,
						},
					},
					{
						Err: fmt.Errorf("test2"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             1000,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.0,
							ProviderStake:             0,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.0,
							ProviderStake:             0,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 0.0,
							ProviderStake:             0,
						},
					},
				},
			},
		},
		{
			name: "test majority of error body",
			relayErrors: RelayErrors{
				OnFailureMergeAll: true,
				RelayErrors: []RelayError{
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             20,
						},
					},
					{
						Err: fmt.Errorf("test3"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             30,
						},
					},
					{
						Err: fmt.Errorf("test4"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             40,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             10,
						},
					},
				},
			},
		},
		{
			// Six errors put the majority bar at three. test1 repeats twice, which is
			// short of it, so the best score decides and the repeat must not win.
			// This case used to be a copy of "test majority of error body", whose
			// expected error has three of five and is chosen by the majority step.
			name: "test repeat short of half loses to the best score",
			relayErrors: RelayErrors{
				OnFailureMergeAll: true,
				RelayErrors: []RelayError{
					{
						Err: fmt.Errorf("test1"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test1"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             10,
						},
					},
					{
						Err: fmt.Errorf("test2"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             30,
						},
					},
					{
						Err: fmt.Errorf("test3"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             40,
						},
					},
					{
						Err: fmt.Errorf("test4"),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             20,
						},
					},
					{
						Err: fmt.Errorf("%s", expectedValue),
						ProviderInfo: common.ProviderInfo{
							ProviderReputationSummary: 1.0,
							ProviderStake:             50,
						},
					},
				},
			},
		},
	}
	for _, te := range testStruct {
		t.Run(te.name, func(t *testing.T) {
			result := te.relayErrors.GetBestErrorMessageForUser()
			require.Equal(t, result.Err.Error(), expectedValue)
		})
	}
}

// Two nodes that refused the connection, on urls that are IP addresses, read alike once their
// addresses are "[address]", but they are two nodes' own failures, not agreement on an answer: as on
// urls named by their hosts, the node's answer wins by the external preference.
func TestRelayError_NodesOnIPAddressesDoNotAgreeByTheirRedactedAddress(t *testing.T) {
	refused := func(ip, name string) error {
		url := "http://" + ip + ":8545"
		return common.WithNodeAddressAs(fmt.Errorf(`Post "%s/": dial tcp %s:8545: connect: connection refused`, url, ip), url, name)
	}
	scored := common.ProviderInfo{ProviderReputationSummary: 1.0, ProviderStake: 1}
	nodeAnswer := fmt.Errorf("execution reverted")
	relayErrors := RelayErrors{RelayErrors: []RelayError{
		{Err: refused("10.0.0.1", "node-a"), ProviderInfo: scored, RouterError: common.RouterErrorConnectionRefused},
		{Err: refused("10.0.0.2", "node-b"), ProviderInfo: scored, RouterError: common.RouterErrorConnectionRefused},
		{Err: nodeAnswer, ProviderInfo: scored, RouterError: common.RouterErrorChainExecutionReverted},
		{Err: fmt.Errorf("context deadline exceeded"), ProviderInfo: scored, RouterError: common.RouterErrorContextDeadline},
	}}
	require.Equal(t, refused("10.0.0.1", "node-a").Error(), refused("10.0.0.2", "node-b").Error(), "both read [address]")
	require.Equal(t, nodeAnswer, relayErrors.GetBestErrorMessageForUser().Err)
}
