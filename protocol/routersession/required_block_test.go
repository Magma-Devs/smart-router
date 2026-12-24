package routersession

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/stretchr/testify/require"
)

// MAG-2786 + MAG-4213 at the selection layer: GetSessionsOptions.RequiredBlock is a preference.
// Providers that hold the named block are chosen first; a provider known to be below it (its urls'
// fresh tips; for cross-validation also the optimizer's last known block) is chosen only when no
// holder is left; and it never makes a request come back empty that
// would have been served without it. Plain reads and cross-validated reads go through the same rule.

const (
	// requiredBlock is the block the requests below name. A provider "behind" is one block short.
	requiredBlock = servicedBlockNumber
	behindBlock   = requiredBlock - 1
	tipFreshFor   = time.Minute
)

// knownProvider is a provider and its url's tip: block 0 for never observed, and how long ago it
// was observed.
type knownProvider struct {
	address string
	block   int64
	age     time.Duration
}

func requiredBlockCSM(t *testing.T, primaries, backups []knownProvider) *ConsumerSessionManager {
	t.Helper()
	// Every test provider dials the same listener, so tips are keyed by provider here.
	tips := map[string]endpointtip.Tip{}
	saved := endpointTipFor
	endpointTipFor = func(provider string, _ string) (endpointtip.Tip, bool) {
		tip, ok := tips[provider]
		return tip, ok
	}
	t.Cleanup(func() { endpointTipFor = saved })
	csm := CreateConsumerSessionManager()
	pool := func(providers []knownProvider) map[uint64]*ConsumerSessionsWithProvider {
		if len(providers) == 0 {
			return nil
		}
		built := make(map[uint64]*ConsumerSessionsWithProvider, len(providers))
		for i, provider := range providers {
			if provider.block > 0 {
				tips[provider.address] = endpointtip.Tip{Block: provider.block, ObservedAt: time.Now().Add(-provider.age), Source: endpointtip.SourcePoll}
			}
			built[uint64(i)] = mkBlockListProvider(provider.address)
		}
		return built
	}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, pool(primaries), pool(backups)))
	return csm
}

func requiredBlockSessions(csm *ConsumerSessionManager, wanted int, opts GetSessionsOptions) (ConsumerSessionsMap, error) {
	if opts.RequiredBlock > 0 && opts.RequiredBlockFreshFor == 0 {
		opts.RequiredBlockFreshFor = tipFreshFor
	}
	return csm.GetSessions(context.Background(), wanted, cuForFirstRequest, NewUsedProviders(nil), requiredBlock, "", nil, common.NO_STATE, 0, "", "", opts)
}

// knowsBlock records block as the optimizer's last known block for provider, as a relay it served
// would.
func knowsBlock(t *testing.T, csm *ConsumerSessionManager, provider string, block int64) {
	t.Helper()
	optimizer, ok := csm.providerOptimizer.(*provideroptimizer.ProviderOptimizer)
	require.True(t, ok)
	optimizer.AppendRelayData(provider, 10*time.Millisecond, 10, uint64(block))
}

// pickedOver runs n independent one-provider selections and counts who was picked.
func pickedOver(t *testing.T, n int, primaries, backups []knownProvider, opts GetSessionsOptions) map[string]int {
	t.Helper()
	counts := map[string]int{}
	for i := 0; i < n; i++ {
		sessions, err := requiredBlockSessions(requiredBlockCSM(t, primaries, backups), 1, opts)
		require.NoError(t, err)
		require.Len(t, sessions, 1)
		for address := range sessions {
			counts[address]++
		}
	}
	return counts
}

func TestRequiredBlock_PrefersProvidersThatHoldIt(t *testing.T) {
	t.Run("a holder is chosen over a provider below the block", func(t *testing.T) {
		counts := pickedOver(t, 20, []knownProvider{{"behind", behindBlock, 0}, {"holds", requiredBlock, 0}}, nil, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.Equal(t, map[string]int{"holds": 20}, counts)
	})

	t.Run("control: without a required block both are chosen", func(t *testing.T) {
		counts := pickedOver(t, 40, []knownProvider{{"behind", behindBlock, 0}, {"holds", requiredBlock, 0}}, nil, GetSessionsOptions{})
		require.Positive(t, counts["behind"])
		require.Positive(t, counts["holds"])
	})

	t.Run("a provider whose tip was never observed is not passed over", func(t *testing.T) {
		counts := pickedOver(t, 40, []knownProvider{{"never-observed", 0, 0}, {"holds", requiredBlock, 0}}, nil, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.Positive(t, counts["never-observed"])
	})

	t.Run("a provider whose tip is old is not passed over", func(t *testing.T) {
		counts := pickedOver(t, 40, []knownProvider{{"stale", behindBlock, 2 * tipFreshFor}, {"holds", requiredBlock, 0}}, nil, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.Positive(t, counts["stale"])
	})

	t.Run("no fresh tip: an old last known block does not pass the provider over", func(t *testing.T) {
		for _, tc := range []knownProvider{{"never-observed", 0, 0}, {"stale", behindBlock, 2 * tipFreshFor}} {
			counts := map[string]int{}
			for i := 0; i < 40; i++ {
				csm := requiredBlockCSM(t, []knownProvider{tc, {"holds", requiredBlock, 0}}, nil)
				knowsBlock(t, csm, tc.address, behindBlock)
				sessions, err := requiredBlockSessions(csm, 1, GetSessionsOptions{RequiredBlock: requiredBlock})
				require.NoError(t, err)
				for address := range sessions {
					counts[address]++
				}
			}
			require.Positive(t, counts[tc.address], "%s has no fresh tip, so a plain read does not hold its old block against it", tc.address)
		}
	})

	t.Run("a backup that holds the block is chosen over a primary below it", func(t *testing.T) {
		counts := pickedOver(t, 10, []knownProvider{{"behind", behindBlock, 0}}, []knownProvider{{"backup-behind", behindBlock, 0}, {"backup-holds", requiredBlock, 0}}, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.Equal(t, map[string]int{"backup-holds": 10}, counts)
	})
}

func TestRequiredBlock_NeverLeavesARequestUnserved(t *testing.T) {
	t.Run("no provider holds the block: a primary below it serves", func(t *testing.T) {
		counts := pickedOver(t, 10, []knownProvider{{"behind", behindBlock, 0}}, []knownProvider{{"backup-behind", behindBlock, 0}}, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.Equal(t, map[string]int{"behind": 10}, counts)
	})

	t.Run("the only holder was already tried: the provider below the block serves the retry", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"behind", behindBlock, 0}, {"holds", requiredBlock, 0}}, nil)
		used := NewUsedProviders(nil)
		first, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, used, requiredBlock, "", nil, common.NO_STATE, 0, "", "", GetSessionsOptions{RequiredBlock: requiredBlock, RequiredBlockFreshFor: tipFreshFor})
		require.NoError(t, err)
		require.Contains(t, first, "holds")
		for _, session := range first {
			require.NoError(t, csm.OnSessionFailure(session.Session, errors.New("429 Too Many Requests")))
		}
		second, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, used, requiredBlock, "", nil, common.NO_STATE, 0, "", "", GetSessionsOptions{RequiredBlock: requiredBlock, RequiredBlockFreshFor: tipFreshFor})
		require.NoError(t, err)
		require.Contains(t, second, "behind")
	})

}

// A cross-validated read uses the same holders-first rule, but a provider known to be below the
// block never votes: its null would count against the provider that holds the block.
func TestRequiredBlock_CrossValidationNeverVotesFromBelowTheBlock(t *testing.T) {
	t.Run("holders are chosen and the quorum is not topped up from below the block", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"holds-1", requiredBlock, 0}, {"holds-2", requiredBlock, 0}, {"behind-1", behindBlock, 0}, {"behind-2", behindBlock, 0}}, nil)
		sessions, err := requiredBlockSessions(csm, 3, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.NoError(t, err)
		require.Len(t, sessions, 2)
		require.Contains(t, sessions, "holds-1")
		require.Contains(t, sessions, "holds-2")
	})

	t.Run("nothing holds the block: selection ends short", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"behind-1", behindBlock, 0}, {"behind-2", behindBlock, 0}}, nil)
		_, err := requiredBlockSessions(csm, 2, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.ErrorIs(t, err, PairingListEmptyError)
	})

	t.Run("no fresh tip and the optimizer's last known block below it: not a voter", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"holds-1", requiredBlock, 0}, {"holds-2", requiredBlock, 0}, {"never-observed", 0, 0}}, nil)
		knowsBlock(t, csm, "never-observed", behindBlock)
		sessions, err := requiredBlockSessions(csm, 3, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.NoError(t, err)
		require.Len(t, sessions, 2)
		require.NotContains(t, sessions, "never-observed")
	})

	t.Run("a url seen at the block wins over the optimizer's older block", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"holds-1", requiredBlock, 0}, {"polled-at-block", requiredBlock, 0}}, nil)
		knowsBlock(t, csm, "polled-at-block", behindBlock)
		sessions, err := requiredBlockSessions(csm, 2, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.NoError(t, err)
		require.Contains(t, sessions, "polled-at-block")
	})

	t.Run("a provider nothing is known about still votes", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"holds", requiredBlock, 0}, {"never-seen", 0, 0}, {"old-tip", behindBlock, 10 * time.Minute}, {"behind", behindBlock, 0}}, nil)
		sessions, err := requiredBlockSessions(csm, 3, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.NoError(t, err)
		require.Len(t, sessions, 3)
		require.NotContains(t, sessions, "behind")
	})
}

// The backup pick resets the ignored set when its epoch is behind the manager's, which forgets
// every provider set aside. The preference is applied again after that reset, so a backup below
// the block is not handed out by that pick. Letting it back in is the caller's step
// (getSessionWithProviderOrError), not a side effect of the reset.
func TestBackupTier_RequiredBlockSetsAsideAgainAfterItsEpochReset(t *testing.T) {
	csm := requiredBlockCSM(t, []knownProvider{{"behind", behindBlock, 0}}, []knownProvider{{"backup-behind", behindBlock, 0}})
	ignored := &ignoredProviders{
		providers:             map[string]struct{}{},
		triedByThisRequest:    map[string]struct{}{},
		currentEpoch:          csm.atomicReadCurrentEpoch() - 1,
		requiredBlock:         requiredBlock,
		requiredBlockFreshFor: tipFreshFor,
	}
	sessions, err := csm.getValidConsumerSessionsWithProviderFromBackupProviderList(context.Background(), 1, ignored, cuForFirstRequest, requiredBlock, "", nil, nil, 0, NewUsedProviders(nil))
	require.Error(t, err, "a backup below the block was handed out after the epoch reset")
	require.Empty(t, sessions)
	require.Contains(t, ignored.providers, "backup-behind")
}

// providerBlockHolding reads every url of a provider: one url at or above the block is enough to
// hold it, and the provider is below the block only when every url has a recent tip below it.
func TestProviderBlockHolding_ReadsEveryURL(t *testing.T) {
	csm := requiredBlockCSM(t, nil, nil)
	info := csm.RPCEndpoint()
	now := time.Now()
	fresh := func(block int64) *endpointtip.Tip { return &endpointtip.Tip{Block: block, ObservedAt: now} }
	old := func(block int64) *endpointtip.Tip {
		return &endpointtip.Tip{Block: block, ObservedAt: now.Add(-2 * tipFreshFor)}
	}
	for _, tc := range []struct {
		name string
		urls []*endpointtip.Tip // nil: the url has no tip
		cv   bool
		want blockHolding
	}{
		{"one url at the block, one below", []*endpointtip.Tip{fresh(behindBlock), fresh(requiredBlock)}, false, holdingYes},
		{"one url above the block, one with no tip", []*endpointtip.Tip{nil, fresh(requiredBlock + 5)}, false, holdingYes},
		{"every url recently below", []*endpointtip.Tip{fresh(behindBlock), fresh(behindBlock)}, false, holdingBelow},
		{"one url recently below, one with no tip", []*endpointtip.Tip{fresh(behindBlock), nil}, false, holdingUnknown},
		{"one url recently below, one whose tip is old", []*endpointtip.Tip{fresh(behindBlock), old(behindBlock)}, false, holdingUnknown},
		{"no url has a tip", []*endpointtip.Tip{nil, nil}, false, holdingUnknown},
		{"an old tip at the block still holds it", []*endpointtip.Tip{old(requiredBlock)}, false, holdingYes},
	} {
		t.Run(tc.name, func(t *testing.T) {
			tips := map[string]endpointtip.Tip{}
			provider := &ConsumerSessionsWithProvider{PublicAddress: "multi-url"}
			for i, tip := range tc.urls {
				url := fmt.Sprintf("http://url-%d", i)
				provider.Endpoints = append(provider.Endpoints, &Endpoint{NetworkAddress: url, Enabled: true})
				if tip != nil {
					tips[endpointtip.Key(info.ChainID, info.ApiInterface, url)] = *tip
				}
			}
			saved := endpointTipFor
			endpointTipFor = func(_ string, key string) (endpointtip.Tip, bool) {
				tip, ok := tips[key]
				return tip, ok
			}
			t.Cleanup(func() { endpointTipFor = saved })
			require.Equal(t, tc.want, csm.providerBlockHolding(provider, requiredBlock, tipFreshFor, tc.cv, now))
		})
	}

	t.Run("no recent tip: the last known block counts for cross-validation only", func(t *testing.T) {
		provider := &ConsumerSessionsWithProvider{PublicAddress: "multi-url", Endpoints: []*Endpoint{{NetworkAddress: "http://url-0", Enabled: true}}}
		saved := endpointTipFor
		endpointTipFor = func(string, string) (endpointtip.Tip, bool) { return endpointtip.Tip{}, false }
		t.Cleanup(func() { endpointTipFor = saved })
		knowsBlock(t, csm, "multi-url", behindBlock)
		require.Equal(t, holdingUnknown, csm.providerBlockHolding(provider, requiredBlock, tipFreshFor, false, now))
		require.Equal(t, holdingBelow, csm.providerBlockHolding(provider, requiredBlock, tipFreshFor, true, now))
	})
}
