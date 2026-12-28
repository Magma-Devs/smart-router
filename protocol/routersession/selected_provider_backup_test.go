package routersession

import (
	"context"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// pinnedTo sends one request whose router-select-provider header carries name and returns the one
// provider it was handed.
func pinnedTo(t *testing.T, csm *SessionManager, stateful uint32, name string) string {
	t.Helper()
	sessions, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, stateful, 0, "", name)
	require.NoError(t, err)
	require.Len(t, sessions, 1, "a pinned request is handed one provider")
	for provider := range sessions {
		return provider
	}
	return ""
}

// twinTiersCSM returns a manager whose primary and backup names differ only in case.
func twinTiersCSM(t *testing.T, store SharedStickyStore) *SessionManager {
	t.Helper()
	csm := CreateSessionManager()
	if store != nil {
		csm.SetSharedStickyStore(store, 15*time.Minute)
	}
	primaries := map[uint64]*ProviderSessions{
		0: mkProviderForBenchTest("NodeA"),
		1: mkProviderForBenchTest("other"),
	}
	backups := map[uint64]*ProviderSessions{0: mkProviderForBenchTest("nodea")}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, primaries, backups))
	return csm
}

// A router-select-provider header reaches a backup provider by name (MAG-6802), whatever the
// primaries are doing, and nothing else about selection moves.
func TestSelectedProvider_AHeaderReachesABackup(t *testing.T) {
	ctx := context.Background()

	t.Run("with the primaries healthy", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		for i := 0; i < 10; i++ {
			require.Equal(t, "provider@backup0", pinnedTo(t, csm, common.NO_STATE, "provider@backup0"), "i #%d", i)
		}
	})

	t.Run("by a name in another case, answered in the router's own spelling", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		require.Equal(t, "provider@backup0", pinnedTo(t, csm, common.NO_STATE, "PROVIDER@BACKUP0"))
	})

	t.Run("with every primary blocked, and the block is left standing", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		blockEveryPrimary(csm)

		require.Equal(t, "provider@backup0", pinnedTo(t, csm, common.NO_STATE, "provider@backup0"))
		require.Equal(t, uint64(0), csm.numberOfResets, "a pin on a backup releases no primary")
		require.Len(t, csm.currentlyBlockedProviderAddresses, 2)
	})

	t.Run("a write goes to the named backup alone", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		require.Equal(t, "provider@backup0", pinnedTo(t, csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS, "provider@backup0"))
	})

	t.Run("requests with no header stay on the primaries", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		require.Equal(t, "provider@backup0", pinnedTo(t, csm, common.NO_STATE, "provider@backup0"))
		for i := 0; i < 20; i++ {
			require.Contains(t, []string{"provider@primary0", "provider@primary1"}, pinnedTo(t, csm, common.NO_STATE, ""), "i #%d", i)
		}
	})

	t.Run("a blocked backup is refused and stays blocked", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		csm.SetConfiguredProviderNames(benchTestConfiguredNames)
		require.NoError(t, csm.blockProvider(ctx, "provider@backup0", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))

		for i := 0; i < 3; i++ {
			_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "provider@backup0")
			require.ErrorIs(t, err, SelectedProviderUnavailableError, "i #%d", i)
			require.NotErrorIs(t, err, SelectedProviderNotConfiguredError, "the name is configured, as a backup")
		}
		csm.lock.RLock()
		_, blocked := csm.blockedBackupProviders["provider@backup0"]
		csm.lock.RUnlock()
		require.True(t, blocked, "a pin does not release a blocked backup")
	})

	t.Run("a blocked backup is refused with every primary blocked too, and no primary is released", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		require.NoError(t, csm.blockProvider(ctx, "provider@backup0", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))
		blockEveryPrimary(csm)

		_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "provider@backup0")
		require.ErrorIs(t, err, SelectedProviderUnavailableError)
		require.Equal(t, uint64(0), csm.numberOfResets)
		require.Len(t, csm.currentlyBlockedProviderAddresses, 2)
	})

	t.Run("a backup without the request's add-on is refused", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "debug", nil, common.NO_STATE, 0, "", "provider@backup0")
		require.ErrorIs(t, err, SelectedProviderUnavailableError)
	})

	t.Run("a backup this request already tried is not retried", func(t *testing.T) {
		csm := setupBenchTestCSM(t, true)
		used := NewUsedProviders(nil)
		used.AddUnwantedAddresses("provider@backup0", NewRouterKey(nil))
		_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, used, servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "provider@backup0")
		require.ErrorIs(t, err, SelectedProviderAlreadyFailedError)
	})
}

// A primary and a backup whose names differ only in case are told apart by the header's exact
// spelling, and a spelling that is neither is refused as matching both.
func TestSelectedProvider_CaseTwinsAcrossTheTiers(t *testing.T) {
	csm := twinTiersCSM(t, nil)

	require.Equal(t, "NodeA", pinnedTo(t, csm, common.NO_STATE, "NodeA"))
	require.Equal(t, "nodea", pinnedTo(t, csm, common.NO_STATE, "nodea"))

	_, err := csm.GetSessions(context.Background(), 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "NODEA")
	require.ErrorIs(t, err, SelectedProviderUnavailableError)
	require.ErrorContains(t, err, "matches more than one provider")
}

// A header that spells a provider exactly is never served by its case-twin in the other tier: when
// the named one is blocked the request is refused, whichever tier it is in.
func TestSelectedProvider_AnExactNameIsNotFoldedOntoItsTwinInTheOtherTier(t *testing.T) {
	ctx := context.Background()

	t.Run("a blocked backup is not served by the primary", func(t *testing.T) {
		csm := twinTiersCSM(t, nil)
		require.NoError(t, csm.blockProvider(ctx, "nodea", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))

		_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "nodea")
		require.ErrorIs(t, err, SelectedProviderUnavailableError)
		require.Equal(t, "NodeA", pinnedTo(t, csm, common.NO_STATE, "NodeA"), "the primary still answers to its own name")
	})

	t.Run("a blocked backup does not release its blocked twin primary", func(t *testing.T) {
		csm := twinTiersCSM(t, nil)
		require.NoError(t, csm.blockProvider(ctx, "nodea", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))
		blockEveryPrimary(csm)

		_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "nodea")
		require.ErrorIs(t, err, SelectedProviderUnavailableError)
		require.Equal(t, uint64(0), csm.numberOfResets)
		require.Len(t, csm.currentlyBlockedProviderAddresses, 2)
	})

	t.Run("a blocked primary is not served by the backup", func(t *testing.T) {
		csm := twinTiersCSM(t, nil)
		require.NoError(t, csm.blockProvider(ctx, "NodeA", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))

		_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "NodeA")
		require.ErrorIs(t, err, SelectedProviderUnavailableError)
		require.Equal(t, "nodea", pinnedTo(t, csm, common.NO_STATE, "nodea"), "the backup still answers to its own name")
	})
}

// A header that spells neither twin exactly is refused as matching more than one provider whatever
// their state: with one of the two blocked the other does not answer, and with everything blocked the
// primary is not released to answer. The node that answers never follows which one is healthy.
func TestSelectedProvider_AThirdSpellingOfTwinsAcrossTheTiersIsRefusedWhateverTheirState(t *testing.T) {
	ctx := context.Background()
	block := func(t *testing.T, csm *SessionManager, address string) {
		t.Helper()
		require.NoError(t, csm.blockProvider(ctx, address, BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))
	}
	for name, setup := range map[string]func(*testing.T, *SessionManager){
		"none blocked":        func(*testing.T, *SessionManager) {},
		"the primary blocked": func(t *testing.T, csm *SessionManager) { block(t, csm, "NodeA") },
		"the backup blocked":  func(t *testing.T, csm *SessionManager) { block(t, csm, "nodea") },
		"every provider blocked": func(t *testing.T, csm *SessionManager) {
			block(t, csm, "nodea")
			blockEveryPrimary(csm)
		},
	} {
		t.Run(name, func(t *testing.T) {
			csm := twinTiersCSM(t, nil)
			setup(t, csm)
			blockedBefore := len(csm.currentlyBlockedProviderAddresses)

			_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "NODEA")
			require.ErrorIs(t, err, SelectedProviderUnavailableError)
			require.ErrorContains(t, err, "matches more than one provider")
			require.Equal(t, uint64(0), csm.numberOfResets, "no provider is released for it")
			require.Len(t, csm.currentlyBlockedProviderAddresses, blockedBefore)
		})
	}
}

// The exact-name rule holds inside one tier too. Two primaries whose names differ only in case: a
// header that spells the blocked one exactly is refused, where the other one used to answer. Each
// still answers to its own name, and a third spelling is judged among the ones that can take the
// request, as before.
func TestSelectedProvider_AnExactNameIsNotFoldedOntoItsTwinPrimary(t *testing.T) {
	ctx := context.Background()
	csm := CreateSessionManager()
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, map[uint64]*ProviderSessions{
		0: mkProviderForBenchTest("NodeA"),
		1: mkProviderForBenchTest("nodea"),
		2: mkProviderForBenchTest("other"),
	}, nil))
	require.NoError(t, csm.blockProvider(ctx, "nodea", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))

	_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "", "nodea")
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "the blocked one is not served by its twin")
	require.Equal(t, "NodeA", pinnedTo(t, csm, common.NO_STATE, "NodeA"), "the twin still answers to its own name")
	require.Equal(t, "NodeA", pinnedTo(t, csm, common.NO_STATE, "NODEA"), "a third spelling inside one tier is unchanged")
}

// A sticky claim under --shared-state travels in the same selection value as the header, and it
// names a primary. With that primary blocked on this pod the claim is refused, as before: it does
// not land on a backup whose name differs only in case.
func TestSelectedProvider_AStickyClaimNeverResolvesToABackup(t *testing.T) {
	ctx := context.Background()
	store := newFakeSharedSticky()
	csm := twinTiersCSM(t, store)
	store.claims[csm.rpcEndpoint.ChainID+"|"+csm.rpcEndpoint.ApiInterface+"|"+StickyServiceScope("", nil)+"|"+StickyIDDigest("session-1")] = StickySession{Provider: "NodeA", Epoch: csm.atomicReadCurrentEpoch()}
	require.NoError(t, csm.blockProvider(ctx, "NodeA", BlockReasonExplicitSignal, false, firstEpochHeight, 0, 0, nil))

	_, err := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")
	require.Error(t, err, "the claim's primary is blocked here")
	sessions, _ := csm.GetSessions(ctx, 1, cuForFirstRequest, NewUsedProviders(nil), servicedBlockNumber, "", nil, common.NO_STATE, 0, "session-1", "")
	require.NotContains(t, sessions, "nodea", "a claim is resolved among the primaries alone")

	// The header, on the same manager, does reach that backup.
	require.Equal(t, "nodea", pinnedTo(t, csm, common.NO_STATE, "nodea"))
}

// A header sent with router-select-provider-allow-retry is dropped when its provider has no url for
// the method, and under --shared-state the session's claim then fills the same selection value. That
// value is the claim's, not the header's: a claim whose provider is not on this pod is refused, as it
// is with no header at all, and does not land on a backup whose name differs only in case.
func TestSelectedProvider_AClaimBehindADroppedHeaderNeverResolvesToABackup(t *testing.T) {
	primaries := append(gapFleet(t), urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:5", "", "eth_call")))
	backups := []*ProviderSessions{urlPickProvider("GONE", methodsEndpoint(t, "http://127.0.0.1:9", ""))}
	csm := lcCSM(t, primaries, backups)
	store := newFakeSharedSticky()
	csm.SetSharedStickyStore(store, 15*time.Minute)
	store.claims[fleetClaimKey(csm, StickyServiceScope("", nil), "session")] = StickySession{Provider: "gone", Epoch: csm.atomicReadCurrentEpoch()}

	_, err := methodGapGet(t, csm, "eth_getBlockByNumber", "session", "", GetSessionsOptions{})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "control: the claim alone is refused")

	sessions, err := methodGapGet(t, csm, "eth_getBlockByNumber", "session", "callonly", GetSessionsOptions{SelectedProviderMayFailOver: true})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "the claim is refused behind a dropped header too")
	require.NotContains(t, sessions, "GONE", "a claim is resolved among the primaries alone")

	// The header itself, in any case, does reach that backup.
	sessions, err = methodGapGet(t, csm, "eth_getBlockByNumber", "", "gone", GetSessionsOptions{})
	require.NoError(t, err)
	require.Equal(t, "GONE", relayRouteProvider(t, sessions))
}

// A backup with no url for the request's method is judged as a primary is (MAG-5857): a header sent
// with router-select-provider-allow-retry passes it over for the rest of the pool, and a strict
// header is refused. A method the backup serves reaches it either way.
func TestSelectedProvider_ABackupWithNoUrlForTheMethod(t *testing.T) {
	backups := []*ProviderSessions{urlPickProvider("callonly", methodsEndpoint(t, "http://127.0.0.1:5", "", "eth_call"))}
	csm := lcCSM(t, gapFleet(t), backups)
	allowRetry := GetSessionsOptions{SelectedProviderMayFailOver: true}

	for _, opts := range []GetSessionsOptions{{}, allowRetry} {
		sessions, err := methodGapGet(t, csm, "eth_call", "", "callonly", opts)
		require.NoError(t, err)
		require.Equal(t, "callonly", relayRouteProvider(t, sessions), "the backup takes a method it serves")
	}

	for range 10 {
		sessions, err := methodGapGet(t, csm, "eth_getBalance", "", "callonly", allowRetry)
		require.NoError(t, err)
		require.Contains(t, []string{"full2", "full3", "full4"}, relayRouteProvider(t, sessions), "a primary with a url for the method takes it")
	}

	_, err := methodGapGet(t, csm, "eth_getBalance", "", "callonly", GetSessionsOptions{})
	require.ErrorIs(t, err, SelectedProviderUnavailableError, "a strict header is refused")
}

// The allow-retry method check resolves a header's name by the rules selection resolves it by
// (resolveHeaderProviderLocked), so allow-retry never drops a header that a strict request is refused
// for (MAG-6802). Before, the check folded an exact name of a blocked provider onto its twin, and took
// a third spelling for the twin that was not blocked; when that twin had no url for the method the
// header was dropped and another primary answered, so the result followed which of the two was
// blocked.
func TestSelectedProvider_AllowRetryDropsNoHeaderThatSelectionRefuses(t *testing.T) {
	ctx := context.Background()
	const method = "eth_getBalance"
	full := func(name, url string) *ProviderSessions {
		return urlPickProvider(name, methodsEndpoint(t, url, ""))
	}
	callOnly := func(name, url string) *ProviderSessions {
		return urlPickProvider(name, methodsEndpoint(t, url, "", "eth_call"))
	}
	others := func() []*ProviderSessions {
		return []*ProviderSessions{full("full2", "http://127.0.0.1:2"), full("full3", "http://127.0.0.1:3")}
	}
	// The backup serves eth_call only.
	backupLacks := func() *SessionManager {
		return lcCSM(t, append(others(), full("NodeA", "http://127.0.0.1:1")), []*ProviderSessions{callOnly("nodea", "http://127.0.0.1:5")})
	}
	// The primary serves eth_call only.
	primaryLacks := func() *SessionManager {
		return lcCSM(t, append(others(), callOnly("NodeA", "http://127.0.0.1:1")), []*ProviderSessions{full("nodea", "http://127.0.0.1:5")})
	}
	// Two primaries whose names differ only in case, one serving eth_call only.
	twinPrimaries := func() *SessionManager {
		return lcCSM(t, []*ProviderSessions{full("NodeA", "http://127.0.0.1:1"), callOnly("nodea", "http://127.0.0.1:5"), full("full3", "http://127.0.0.1:3")}, nil)
	}

	for _, row := range []struct {
		name    string
		csm     func() *SessionManager
		header  string
		blocked string
	}{
		{"an exact name of a blocked primary, its twin backup lacks the method", backupLacks, "NodeA", "NodeA"},
		{"a third spelling, the primary blocked, the backup lacks the method", backupLacks, "NODEA", "NodeA"},
		{"a third spelling, nothing blocked, the backup lacks the method", backupLacks, "NODEA", ""},
		{"an exact name of a blocked backup, its twin primary lacks the method", primaryLacks, "nodea", "nodea"},
		{"a third spelling, the backup blocked, the primary lacks the method", primaryLacks, "NODEA", "nodea"},
		{"a third spelling, nothing blocked, the primary lacks the method", primaryLacks, "NODEA", ""},
		{"an exact name of a blocked primary, its twin primary lacks the method", twinPrimaries, "NodeA", "NodeA"},
	} {
		t.Run(row.name, func(t *testing.T) {
			csm := row.csm()
			if row.blocked != "" {
				require.NoError(t, csm.blockProvider(ctx, row.blocked, BlockReasonExplicitSignal, false, 1, 0, 0, nil))
			}
			_, err := methodGapGet(t, csm, method, "", row.header, GetSessionsOptions{})
			require.ErrorIs(t, err, SelectedProviderUnavailableError, "a strict header is refused")
			_, err = methodGapGet(t, csm, method, "", row.header, GetSessionsOptions{SelectedProviderMayFailOver: true})
			require.ErrorIs(t, err, SelectedProviderUnavailableError, "allow-retry gives the strict result, no other provider answers")
		})
	}

	t.Run("allow-retry still passes over a named provider that only lacks the method", func(t *testing.T) {
		sessions, err := methodGapGet(t, backupLacks(), method, "", "nodea", GetSessionsOptions{SelectedProviderMayFailOver: true})
		require.NoError(t, err)
		require.Contains(t, []string{"NodeA", "full2", "full3"}, relayRouteProvider(t, sessions))
	})
}
