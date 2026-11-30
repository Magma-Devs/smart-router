package routersession

import (
	"context"
	"fmt"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// Every primary of a write's route ejected: the write's one broadcast goes to every backup and every
// ejected primary, one copy each, up to writeBroadcastLimit (MAG-5232 Expected 10, Part I R-Q step
// 6). Main walked the fallback chain: one optimizer-chosen backup, else the bench re-admitted, else
// one disabled url lent.

// wbProviders makes count providers named prefix-0, prefix-1, …, each on its own url, switched off
// (their only url disabled) when switchedOff is set.
func wbProviders(t *testing.T, prefix string, count int, switchedOff bool) []*ConsumerSessionsWithProvider {
	t.Helper()
	providers := make([]*ConsumerSessionsWithProvider, count)
	for i := range providers {
		providers[i] = lcProvider(t, fmt.Sprintf("%s-%d", prefix, i), fmt.Sprintf("http://127.0.0.1:%d", 20000+i))
		if switchedOff {
			disableAt(t, providers[i].Endpoints[0], probeBase)
		}
	}
	return providers
}

// wbBlock ejects providers by blocking them, their url still on.
func wbBlock(t *testing.T, csm *ConsumerSessionManager, providers []*ConsumerSessionsWithProvider) {
	t.Helper()
	for _, provider := range providers {
		require.NoError(t, csm.removeAddressFromValidAddresses(provider.PublicAddress, BlockRecord{Reason: BlockReasonExplicitSignal}))
	}
}

// wbWithExtension gives each provider's url the extension.
func wbWithExtension(providers []*ConsumerSessionsWithProvider, extension string) []*ConsumerSessionsWithProvider {
	for _, provider := range providers {
		provider.Endpoints[0].Extensions = map[string]struct{}{extension: {}}
	}
	return providers
}

func wbGet(csm *ConsumerSessionManager, stateful uint32) (ConsumerSessionsMap, error) {
	return csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", nil, stateful, 0, "", "")
}

func wbNames(sessions ConsumerSessionsMap) []string {
	names := make([]string, 0, len(sessions))
	for name := range sessions {
		names = append(names, name)
	}
	return names
}

func TestWriteBroadcast_EveryPrimaryEjectedReachesEveryBackupAndEjectedPrimary(t *testing.T) {
	csm := lcCSM(t, wbProviders(t, "primary", 3, true), wbProviders(t, "backup", 3, false))

	sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"primary-0", "primary-1", "primary-2", "backup-0", "backup-1", "backup-2"}, wbNames(sessions),
		"one copy to every backup and every ejected primary")
}

// The broadcast is capped at writeBroadcastLimit, every tier together, and the backups in rotation
// come first: they are the ones most likely to answer.
func TestWriteBroadcast_CappedWithTheBackupsInRotationFirst(t *testing.T) {
	csm := lcCSM(t, wbProviders(t, "primary", 6, true), wbProviders(t, "backup", 6, false))

	sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	require.NoError(t, err)
	require.Len(t, sessions, writeBroadcastLimit)
	for i := 0; i < 6; i++ {
		require.Contains(t, sessions, fmt.Sprintf("backup-%d", i))
	}
}

// A read with every primary ejected keeps the fallback chain: one backup.
func TestWriteBroadcast_AReadKeepsTheFallbackChain(t *testing.T) {
	csm := lcCSM(t, wbProviders(t, "primary", 3, true), wbProviders(t, "backup", 3, false))

	sessions, err := wbGet(csm, common.NO_STATE)
	require.NoError(t, err)
	require.Len(t, sessions, 1)
	for name := range sessions {
		require.Contains(t, []string{"backup-0", "backup-1", "backup-2"}, name)
	}
}

// With a primary in rotation the write is broadcast to the primaries in rotation, as before: the
// backups and the ejected primary are not part of it.
func TestWriteBroadcast_OnlyWhenEveryPrimaryIsEjected(t *testing.T) {
	primaries := append(wbProviders(t, "primary", 2, false), wbProviders(t, "ejected", 1, true)...)
	csm := lcCSM(t, primaries, wbProviders(t, "backup", 3, false))
	require.NoError(t, csm.removeAddressFromValidAddresses("ejected-0", BlockRecord{Reason: BlockReasonAllEndpointsDisabled}))

	sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"primary-0", "primary-1"}, wbNames(sessions))
}

// A backup of the broadcast is lent no switched-off endpoint: its copy goes to an enabled url, and a
// backup whose urls are all switched off gets no copy. An ejected primary is still lent its own, as
// it may only have been switched off for a burst of failures.
func TestWriteBroadcast_LendsNoSwitchedOffBackup(t *testing.T) {
	backups := []*ConsumerSessionsWithProvider{
		wbOffBesideOn(t, "backup-0", "http://127.0.0.1:20110", "http://127.0.0.1:20111"),
		wbOffBesideOn(t, "backup-1", "http://127.0.0.1:20120", "http://127.0.0.1:20121"),
		lcSwitchedOff(t, "off-backup", "http://127.0.0.1:20101"),
	}
	csm := lcCSM(t, wbProviders(t, "primary", 2, true), backups)

	sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	require.NoError(t, err)
	require.ElementsMatch(t, []string{"primary-0", "primary-1", "backup-0", "backup-1"}, wbNames(sessions))
	require.Equal(t, "http://127.0.0.1:20111", wbSessionEndpoint(t, sessions, "backup-0").NetworkAddress, "backup-0 was lent its switched-off url")
	require.Equal(t, "http://127.0.0.1:20121", wbSessionEndpoint(t, sessions, "backup-1").NetworkAddress, "backup-1 was lent its switched-off url")
}

// wbOffBesideOn is a provider with a switched-off url first and a url that is on after it, so a copy
// that went to the first url would be a switched-off url lent.
func wbOffBesideOn(t *testing.T, name, offURL, onURL string) *ConsumerSessionsWithProvider {
	t.Helper()
	off := lcSwitchedOff(t, name, offURL).Endpoints[0]
	on := lcProvider(t, name, onURL).Endpoints[0]
	provider := NewConsumerSessionWithProvider(name, []*Endpoint{off, on}, 999999, 1, int64(1))
	provider.StaticProvider = true
	return provider
}

// wbSessionEndpoint is the endpoint the session of name's copy goes to.
func wbSessionEndpoint(t *testing.T, sessions ConsumerSessionsMap, name string) *Endpoint {
	t.Helper()
	info, ok := sessions[name]
	require.True(t, ok, "%s got no copy", name)
	connection, ok := info.Session.Connection.(*DirectRPCSessionConnection)
	require.True(t, ok, "%s's session is a direct connection", name)
	return connection.Endpoint
}

// A route needs a primary for every primary of it to be ejected. When no primary serves the route at
// all, the write keeps the fallback chain, one backup; when the route's primaries are all ejected, the
// write is broadcast.
func TestWriteBroadcast_ARouteNoPrimaryServesKeepsTheFallbackChain(t *testing.T) {
	archive := []*spectypes.Extension{{Name: "archive"}}
	get := func(csm *ConsumerSessionManager) (ConsumerSessionsMap, error) {
		return csm.GetSessions(context.Background(), 1, 10, NewUsedProviders(nil), spectypes.LATEST_BLOCK, "", archive, common.CONSISTENCY_SELECT_ALL_PROVIDERS, 0, "", "")
	}

	t.Run("no primary serves the route", func(t *testing.T) {
		csm := lcCSM(t, wbProviders(t, "primary", 2, false), wbWithExtension(wbProviders(t, "backup", 3, false), "archive"))

		sessions, err := get(csm)
		require.NoError(t, err)
		require.Len(t, sessions, 1, "one backup, as the fallback chain sends it: %v", wbNames(sessions))
	})
	t.Run("every primary of the route ejected", func(t *testing.T) {
		primaries := wbWithExtension(wbProviders(t, "primary", 2, false), "archive")
		csm := lcCSM(t, primaries, wbWithExtension(wbProviders(t, "backup", 3, false), "archive"))
		wbBlock(t, csm, primaries)

		sessions, err := get(csm)
		require.NoError(t, err)
		require.ElementsMatch(t, []string{"primary-0", "primary-1", "backup-0", "backup-1", "backup-2"}, wbNames(sessions))
	})
}

// A backup blocked this epoch is part of the broadcast too, with --stateful-to-backup off as with it
// on: its copy goes to an endpoint that is on, as every backup's does. A backup whose endpoints are
// all switched off gets none (TestWriteBroadcast_LendsNoSwitchedOffBackup).
func TestWriteBroadcast_ABlockedBackupGetsACopyThroughAnEndpointThatIsOn(t *testing.T) {
	for _, statefulToBackup := range []bool{false, true} {
		t.Run(fmt.Sprintf("stateful-to-backup %t", statefulToBackup), func(t *testing.T) {
			primaries := wbProviders(t, "primary", 2, false)
			backups := []*ConsumerSessionsWithProvider{
				lcProvider(t, "backup-0", "http://127.0.0.1:20130"),
				wbOffBesideOn(t, "backup-1", "http://127.0.0.1:20140", "http://127.0.0.1:20141"),
			}
			csm := lcCSM(t, primaries, backups)
			csm.SetStatefulToBackup(statefulToBackup)
			wbBlock(t, csm, primaries)
			csm.lock.Lock()
			csm.blockedBackupProviders["backup-1"] = struct{}{}
			csm.lock.Unlock()

			sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
			require.NoError(t, err)
			require.ElementsMatch(t, []string{"primary-0", "primary-1", "backup-0", "backup-1"}, wbNames(sessions))
			endpoint := wbSessionEndpoint(t, sessions, "backup-1")
			require.Equal(t, "http://127.0.0.1:20141", endpoint.NetworkAddress, "the blocked backup's copy goes to its url that is on")
			require.True(t, endpoint.HealthSnapshot().Enabled)
		})
	}
}

// lcSwitchedOff is a provider whose only url is switched off.
func lcSwitchedOff(t *testing.T, name, url string) *ConsumerSessionsWithProvider {
	t.Helper()
	provider := lcProvider(t, name, url)
	disableAt(t, provider.Endpoints[0], probeBase)
	return provider
}
