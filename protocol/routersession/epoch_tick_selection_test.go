package routersession

import (
	"context"
	"maps"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// An epoch that advances while a request is choosing its providers must not hand the request a
// provider it was told to leave out. Selection used to empty the request's set of left-out
// providers when it met a newer epoch, which forgot the caller's router-providers-block list and
// the providers the request had already tried.

// selectAcrossEpochTick runs one selection in the state an epoch change leaves it in: the set of
// left-out providers is built as GetSessions builds it, then the epoch advances, then selection
// runs. It returns the providers selected.
func selectAcrossEpochTick(t *testing.T, primaries, backups []string, usedProviders *UsedProviders) (selected []string, err error) {
	t.Helper()
	csm := setupBlockListCSM(t, primaries, backups)
	initUnwanted := usedProviders.GetUnwantedProvidersToSend(NewRouterKeyFromExtensions(nil))
	ignored := &ignoredProviders{
		providers:          initUnwanted,
		triedByThisRequest: maps.Clone(initUnwanted),
		currentEpoch:       csm.atomicReadCurrentEpoch(),
	}

	tier := func(addresses []string) map[uint64]*ConsumerSessionsWithProvider {
		if len(addresses) == 0 {
			return nil
		}
		providers := map[uint64]*ConsumerSessionsWithProvider{}
		for i, address := range addresses {
			providers[uint64(i)] = mkBlockListProvider(address)
		}
		return providers
	}
	require.NoError(t, csm.UpdateAllProviders(secondEpochHeight, tier(primaries), tier(backups)))
	require.Less(t, ignored.currentEpoch, csm.atomicReadCurrentEpoch(), "the epoch did not advance, so the test proves nothing")

	got, err := csm.getSessionWithProviderOrError(context.Background(), 1, usedProviders, ignored, cuForFirstRequest, servicedBlockNumber, "", nil, nil, common.NO_STATE, 0, "", "", groupBlindMinGroups, groupBlindPerGroupTarget, false)
	for address := range got {
		selected = append(selected, address)
	}
	return selected, err
}

// Repeated because selection is weighted-random: with the set emptied, one of the three blocked
// providers is selected in about three rounds of four.
const epochTickRounds = 20

func TestEpochTick_CallerBlockedProvidersStayOut(t *testing.T) {
	for range epochTickRounds {
		usedProviders := NewUsedProviders(mag2442BlockedProviders{addresses: []string{"p1", "p2", "p3"}})
		selected, err := selectAcrossEpochTick(t, []string{"p1", "p2", "p3", "p4"}, nil, usedProviders)
		require.NoError(t, err)
		require.Equal(t, []string{"p4"}, selected, "a provider the caller blocked was selected after the epoch advanced")
	}
}

func TestEpochTick_CallerBlockedBackupStaysOut(t *testing.T) {
	for range epochTickRounds {
		usedProviders := NewUsedProviders(mag2442BlockedProviders{addresses: []string{"p1", "b1", "b2"}})
		selected, err := selectAcrossEpochTick(t, []string{"p1"}, []string{"b1", "b2", "b3"}, usedProviders)
		require.NoError(t, err)
		require.Equal(t, []string{"b3"}, selected, "a provider the caller blocked was selected after the epoch advanced")
	}
}

func TestEpochTick_AProviderAlreadyTriedIsNotAskedAgain(t *testing.T) {
	for range epochTickRounds {
		csm := setupBlockListCSM(t, []string{"p1", "p2", "p3", "p4"}, nil)
		usedProviders := NewUsedProviders(nil)
		// Three earlier attempts of this request, each on another provider.
		for range 3 {
			css, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, usedProviders, servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "")
			require.NoError(t, err)
			require.Len(t, css, 1)
		}
		tried := usedProviders.GetUnwantedProvidersToSend(NewRouterKeyFromExtensions(nil))
		require.Len(t, tried, 3)

		selected, err := selectAcrossEpochTick(t, []string{"p1", "p2", "p3", "p4"}, nil, usedProviders)
		require.NoError(t, err)
		require.Len(t, selected, 1)
		require.NotContains(t, tried, selected[0], "the request was sent again to a provider it had already tried")
	}
}
