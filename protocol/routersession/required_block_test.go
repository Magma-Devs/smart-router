package routersession

import (
	"context"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-2786 at the selection layer: GetSessionsOptions.RequiredBlock keeps a request off every
// provider, primary or backup, that the optimizer knows to be below the block, and leaves one it has
// never observed eligible.

const (
	// requiredBlock is the block the requests below require. A provider "behind" is one block short.
	requiredBlock = servicedBlockNumber
	behindBlock   = requiredBlock - 1
)

// knownProvider is a provider and the block the optimizer has observed of it, 0 for never.
type knownProvider struct {
	address string
	block   int64
}

func requiredBlockCSM(t *testing.T, primaries, backups []knownProvider) *ConsumerSessionManager {
	t.Helper()
	csm := CreateConsumerSessionManager()
	pool := func(providers []knownProvider) map[uint64]*ConsumerSessionsWithProvider {
		if len(providers) == 0 {
			return nil
		}
		built := make(map[uint64]*ConsumerSessionsWithProvider, len(providers))
		for i, provider := range providers {
			built[uint64(i)] = mkBlockListProvider(provider.address)
		}
		return built
	}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, pool(primaries), pool(backups)))
	for _, provider := range append(append([]knownProvider{}, primaries...), backups...) {
		if provider.block > 0 {
			csm.providerOptimizer.AppendSyncData(provider.address, uint64(provider.block), provideroptimizer.SyncReference{})
		}
	}
	return csm
}

func requiredBlockSessions(csm *ConsumerSessionManager, wanted int, opts GetSessionsOptions) (ConsumerSessionsMap, error) {
	return csm.GetSessions(context.Background(), wanted, cuForFirstRequest, NewUsedProviders(nil), requiredBlock, "", nil, common.NO_STATE, 0, "", "", opts)
}

func TestGetSessions_RequiredBlockSetsAsideProvidersBelowIt(t *testing.T) {
	primaries := []knownProvider{{"behind", behindBlock}, {"holds", requiredBlock}, {"never-observed", 0}}

	t.Run("a primary below the block is set aside, an unobserved one is not", func(t *testing.T) {
		sessions, err := requiredBlockSessions(requiredBlockCSM(t, primaries, nil), len(primaries), GetSessionsOptions{RequiredBlock: requiredBlock})
		require.NoError(t, err)
		require.Len(t, sessions, 2)
		require.Contains(t, sessions, "holds")
		require.Contains(t, sessions, "never-observed")
	})

	t.Run("control: without a required block the request block alone sets nothing aside", func(t *testing.T) {
		sessions, err := requiredBlockSessions(requiredBlockCSM(t, primaries, nil), len(primaries), GetSessionsOptions{})
		require.NoError(t, err)
		require.Contains(t, sessions, "behind")
	})

	t.Run("a backup below the block is set aside too", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"behind", behindBlock}}, []knownProvider{{"backup-behind", behindBlock}, {"backup-holds", requiredBlock}})
		sessions, err := requiredBlockSessions(csm, 1, GetSessionsOptions{RequiredBlock: requiredBlock})
		require.NoError(t, err)
		require.Len(t, sessions, 1)
		require.Contains(t, sessions, "backup-holds")
	})

	t.Run("nothing holds the block: selection runs out rather than settle", func(t *testing.T) {
		csm := requiredBlockCSM(t, []knownProvider{{"behind-1", behindBlock}, {"behind-2", behindBlock}}, nil)
		sessions, err := requiredBlockSessions(csm, 2, GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		require.ErrorIs(t, err, PairingListEmptyError)
		require.Empty(t, sessions)
	})
}

// The backup tier sets aside for itself too. Within a request the primary pass has already set aside
// every backup below the block, but the backup pass starts by forgetting every provider set aside when
// the pairing's epoch has moved on since the request began, so it must set them aside again. One
// backup, below the block, and a request whose set-aside list dates from the previous epoch: the
// backup tier must refuse the request, not hand that backup out.
func TestBackupTier_RequiredBlockSetsAsideAgainAfterItsEpochReset(t *testing.T) {
	csm := requiredBlockCSM(t, []knownProvider{{"behind", behindBlock}}, []knownProvider{{"backup-behind", behindBlock}})
	ignored := &ignoredProviders{
		providers:          map[string]struct{}{},
		triedByThisRequest: map[string]struct{}{},
		currentEpoch:       csm.atomicReadCurrentEpoch() - 1,
		requiredBlock:      requiredBlock,
	}
	sessions, err := csm.getValidConsumerSessionsWithProviderFromBackupProviderList(context.Background(), 1, ignored, cuForFirstRequest, requiredBlock, "", nil, nil, 0, NewUsedProviders(nil))
	require.Error(t, err, "a backup below the block was handed out after the epoch reset")
	require.Empty(t, sessions)
	require.Contains(t, ignored.providers, "backup-behind")
}

// A provider set aside for height goes on the request's record only when height is why it was not
// asked: it serves the request's add-on. That record is what keeps "No Providers For Addon" from
// being written when the add-on's providers exist and are only behind (MAG-5843), so a provider
// without the add-on must stay off it, or a router with no provider for the add-on would go quiet.
func TestGetSessions_RequiredBlockRecordsOnlyAddonProvidersSetAside(t *testing.T) {
	const addon = "debug"
	build := func(t *testing.T, providers []knownProvider, withAddon map[string]bool) *ConsumerSessionManager {
		t.Helper()
		csm := CreateConsumerSessionManager()
		pool := make(map[uint64]*ConsumerSessionsWithProvider, len(providers))
		for i, known := range providers {
			provider := mkBlockListProvider(known.address)
			if withAddon[known.address] {
				provider.Endpoints[0].Addons = map[string]struct{}{addon: {}}
			}
			pool[uint64(i)] = provider
		}
		require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, pool, nil))
		for _, known := range providers {
			if known.block > 0 {
				csm.providerOptimizer.AppendSyncData(known.address, uint64(known.block), provideroptimizer.SyncReference{})
			}
		}
		return csm
	}
	getSessions := func(csm *ConsumerSessionManager, used *UsedProviders) error {
		_, err := csm.GetSessions(context.Background(), 2, cuForFirstRequest, used, requiredBlock, addon, []*spectypes.Extension{}, common.NO_STATE, 0, "", "",
			GetSessionsOptions{RequiredBlock: requiredBlock, CrossValidation: true})
		return err
	}
	reasons := func(used *UsedProviders) map[string]SkipReason {
		got := map[string]SkipReason{}
		for _, skip := range used.ConsistencySkips() {
			got[skip.Provider] = skip.Reason
		}
		return got
	}

	t.Run("the add-on's providers are below the block: they are on the record, the base-only one is not", func(t *testing.T) {
		csm := build(t, []knownProvider{{"debug-1", behindBlock}, {"debug-2", behindBlock}, {"base-behind", behindBlock}},
			map[string]bool{"debug-1": true, "debug-2": true})
		used := NewUsedProviders(nil)
		require.ErrorIs(t, getSessions(csm, used), PairingListEmptyError)
		require.Equal(t, map[string]SkipReason{"debug-1": SkipBelowRequestedBlock, "debug-2": SkipBelowRequestedBlock}, reasons(used))
		for _, skip := range used.ConsistencySkips() {
			require.Zero(t, skip.Lag, "a height skip has no lag")
			require.Zero(t, skip.Threshold, "a height skip has no threshold")
			require.Zero(t, skip.Batch, "set aside before the first batch")
		}

		require.ErrorIs(t, getSessions(csm, used), PairingListEmptyError)
		require.Len(t, used.ConsistencySkips(), 2, "a second selection sets the same providers aside again; each is recorded once")
	})

	t.Run("no provider serves the add-on: nothing goes on the record", func(t *testing.T) {
		csm := build(t, []knownProvider{{"base-behind", behindBlock}, {"base-holds", requiredBlock}}, nil)
		used := NewUsedProviders(nil)
		require.ErrorIs(t, getSessions(csm, used), PairingListEmptyError)
		require.Empty(t, used.ConsistencySkips())
	})

	t.Run("control: the add-on's providers hold the block, nothing is set aside", func(t *testing.T) {
		csm := build(t, []knownProvider{{"debug-1", requiredBlock}, {"debug-2", requiredBlock}},
			map[string]bool{"debug-1": true, "debug-2": true})
		used := NewUsedProviders(nil)
		require.NoError(t, getSessions(csm, used))
		require.Empty(t, used.ConsistencySkips())
	})
}
