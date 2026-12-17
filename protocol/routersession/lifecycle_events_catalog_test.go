package routersession

import (
	"bytes"
	"context"
	"encoding/json"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/magma-Devs/smart-router/protocol/telemetrycatalog"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
)

// captureLinesAtWarn runs fn with the router at --log-level warn and returns every line it wrote, as
// written.
func captureLinesAtWarn(t *testing.T, fn func()) [][]byte {
	t.Helper()
	utils.SetGlobalLoggingLevel("warn")
	t.Cleanup(func() { utils.SetGlobalLoggingLevel(testLogLevel) })
	utils.EnableDebugLogBuffer(debugRingCapacity)
	t.Cleanup(utils.DisableDebugLogBuffer)
	utils.ClearDebugLogBuffer()

	fn()
	return utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, debugRingCapacity)
}

// The catalog's provider lifecycle rows are the lines this package writes: each line driven here, at
// --log-level warn, is at a level its row names and carries its row's fields, in their order, every
// field the row marks always among them (telemetrycatalog.MatchLine). Every call of
// lifecycleCatalogLines is driven, the epoch pass's two releases each by its route.
// provider_reverified is the spec re-verifier's, held to its row in rpcsmartrouter.
func TestLifecycleEventsCatalog_MatchesTheLinesWritten(t *testing.T) {
	describers := map[string]func() (telemetrycatalog.Event, error){
		EventProviderBlocked.Name:      ProviderBlockedCatalogEvent,
		EventProviderUnblocked.Name:    ProviderUnblockedCatalogEvent,
		EventProviderReconnected.Name:  ProviderReconnectedCatalogEvent,
		EventProviderEpochRelease.Name: ProviderEpochReleaseCatalogEvent,
		EventProviderPoolEmpty.Name:    ProviderPoolEmptyCatalogEvent,
	}
	ctx := context.Background()
	lines := captureLinesAtWarn(t, func() {
		csm := CreateConsumerSessionManager()
		pairing := createPairingList("", true)
		require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, pairing, nil))
		block := func(address string) {
			require.NoError(t, csm.blockProvider(ctx, address, BlockReasonExplicitSignal, false, csm.atomicReadCurrentEpoch(), 0, 3, nil))
		}

		// A block, and its release by a health probe.
		block(pairing[0].PublicAddress)
		csm.validateAndReturnBlockedProviderToValidAddressesList(pairing[0].PublicAddress, ReleaseHealthProbe)
		// The reconnect loop's probe of a blocked provider passes.
		block(pairing[1].PublicAddress)
		require.NoError(t, csm.GenerateReconnectCallback(pairing[1])())
		// A block never reported carries into the next epoch, whose release pass lets it back in.
		block(pairing[2].PublicAddress)
		require.NoError(t, csm.UpdateAllProviders(secondEpochHeight, createPairingList("", true), nil))
		require.Eventually(t, func() bool {
			for _, line := range utils.ReadDebugLogBuffer("", time.Time{}, time.Time{}, debugRingCapacity) {
				if bytes.Contains(line, []byte(`"event":"provider_epoch_release"`)) {
					return true
				}
			}
			return false
		}, 5*time.Second, 10*time.Millisecond, "the epoch's release pass lets the carried block back in")
		// A block that was reported carries too, and is let back in once its probe passes.
		const probedAddress = "provider-probed"
		probed := CreateConsumerSessionManager()
		require.NoError(t, probed.UpdateAllProviders(firstEpochHeight, epochPairing(t, probedAddress, true), nil))
		require.NoError(t, probed.blockProvider(ctx, probedAddress, BlockReasonAllEndpointsDisabled, true,
			probed.atomicReadCurrentEpoch(), MaxConsecutiveConnectionAttempts, 0, nil))
		require.NoError(t, probed.UpdateAllProviders(secondEpochHeight, epochPairing(t, probedAddress, true), nil))
		awaitEpochReleasePass(t, probed)

		// Nothing can be selected.
		empty := CreateConsumerSessionManager()
		empty.releaseBlockedProvidersIfPoolEmpty(ctx, 1, &ignoredProviders{providers: map[string]struct{}{}}, 10,
			spectypes.NOT_APPLICABLE, "", nil, nil, 0, 0, "", "", 0, 0)
	})

	seen := map[string]bool{}
	epochRoutes := map[string]bool{}
	for _, line := range lines {
		var head struct {
			Event string `json:"event"`
			Route string `json:"route"`
		}
		if json.Unmarshal(line, &head) != nil {
			continue
		}
		describe, lifecycle := describers[head.Event]
		if !lifecycle {
			continue
		}
		event, err := describe()
		require.NoError(t, err)
		require.NoError(t, telemetrycatalog.MatchLine(event, line), "%s", line)
		seen[head.Event] = true
		if head.Event == EventProviderEpochRelease.Name {
			epochRoutes[head.Route] = true
		}
	}
	for name := range describers {
		require.True(t, seen[name], "a %s line is driven here", name)
	}
	require.Equal(t, map[string]bool{string(ReleaseEpochNotReported): true, string(ReleaseEpochProbe): true}, epochRoutes,
		"each of the epoch pass's two releases is driven")
}
