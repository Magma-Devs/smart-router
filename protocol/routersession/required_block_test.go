package routersession

import (
	"context"
	"errors"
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
