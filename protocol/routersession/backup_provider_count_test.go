package routersession

import (
	"context"
	"slices"
	"testing"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/stretchr/testify/require"
)

// TestBackupProviderCount is MAG-2783: cross-validation's max-participants: all needs the backup pool
// size, which was otherwise invisible to cross-validation entirely.
func TestBackupProviderCount(t *testing.T) {
	csm := createConsumerSessionManagerWithMetrics(nil)
	require.Equal(t, 0, csm.BackupProviderCount(), "no backups loaded yet")

	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight,
		createNamedPairingList("primary-a", "primary-b"),
		createNamedPairingList("backup-a", "backup-b", "backup-c")))

	require.Equal(t, 3, csm.BackupProviderCount())
}

// TestBackupCountForRequest pins the count the request-time capacity guard adds for max-participants:
// all (MAG-2783): exactly the backups the backup selector could pick for the request — a backup blocked
// this epoch, or one that does not serve the request's addon, is not a candidate.
func TestBackupCountForRequest(t *testing.T) {
	csm := createConsumerSessionManagerWithMetrics(nil)
	backups := createNamedPairingList("backup-a", "backup-b", "backup-c")
	backups[0].Endpoints[0].Addons = map[string]struct{}{"archive": {}}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createNamedPairingList("primary-a"), backups))
	ctx := context.Background()

	require.Equal(t, 3, csm.BackupCountForRequest("", nil, "", ctx), "every backup serves the base collection")
	require.Equal(t, 1, csm.BackupCountForRequest("archive", nil, "", ctx), "only backup-a serves the archive addon")

	csm.lock.Lock()
	csm.blockedBackupProviders["backup-b"] = struct{}{}
	csm.lock.Unlock()
	require.Equal(t, 2, csm.BackupCountForRequest("", nil, "", ctx), "a backup blocked this epoch is not a candidate")

	ignored := &ignoredProviders{providers: make(map[string]struct{}), currentEpoch: firstEpochHeight}
	picked, err := csm.getValidConsumerSessionsWithProviderFromBackupProviderList(ctx, 3, ignored, cuForFirstRequest, servicedBlockNumber, "", nil, nil, 0, NewUsedProviders(nil))
	require.NoError(t, err)
	require.Len(t, picked, csm.BackupCountForRequest("", nil, "", ctx), "the guard counts exactly what the selector picks")
}

// TestCrossValidationCountsForRequest pins the one read the request-time capacity guard makes (MAG-6223):
// the same primaries by group and backups the three separate counts give, for the base collection and
// for an addon only some providers serve, and beside them every provider held for the route, in
// rotation or not, and every primary held, whatever its route.
func TestCrossValidationCountsForRequest(t *testing.T) {
	csm := createConsumerSessionManagerWithMetrics(nil)
	primaries := createNamedPairingList("primary-a", "primary-b", "primary-c")
	primaries[0].GroupLabel, primaries[1].GroupLabel = "east", "east"
	primaries[2].Endpoints[0].Addons = map[string]struct{}{"archive": {}}
	backups := createNamedPairingList("backup-a", "backup-b")
	backups[0].Endpoints[0].Addons = map[string]struct{}{"archive": {}}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, primaries, backups))
	ctx := context.Background()

	for _, addon := range []string{"", "archive"} {
		counts := csm.CrossValidationCountsForRequest(addon, nil, "", ctx)
		require.Equal(t, csm.GroupCountsForRequest(addon, nil, "", ctx), counts.PrimariesByGroup, "addon %q", addon)
		require.Equal(t, csm.BackupCountForRequest(addon, nil, "", ctx), counts.Backups, "addon %q", addon)
		providers, groups := csm.ProviderAndGroupCountsForRequest(addon, nil, "", ctx)
		sum := 0
		for _, n := range counts.PrimariesByGroup {
			sum += n
		}
		require.Equal(t, providers, sum, "addon %q: the providers are the groups' sum", addon)
		require.Equal(t, groups, len(counts.PrimariesByGroup), "addon %q: the groups are the map's keys", addon)
		require.Equal(t, counts.PrimariesByGroup, counts.HeldPrimariesByGroup, "addon %q: every primary is in rotation", addon)
		require.Equal(t, counts.Backups, counts.HeldBackups, "addon %q: no backup is blocked", addon)
	}
	counts := csm.CrossValidationCountsForRequest("", nil, "", ctx)
	require.Equal(t, 2, counts.PrimariesByGroup["east"], "two primaries in east")
	require.Len(t, counts.PrimariesByGroup, 2, "east and the default group")
	require.Equal(t, 2, counts.Backups)

	// A primary and a backup out of rotation leave the counts in rotation and stay in the held ones.
	require.NoError(t, csm.blockProvider(ctx, "primary-a", BlockReasonExplicitSignal, false, csm.atomicReadCurrentEpoch(), 0, 0, nil))
	csm.lock.Lock()
	csm.blockedBackupProviders["backup-b"] = struct{}{}
	csm.lock.Unlock()
	counts = csm.CrossValidationCountsForRequest("", nil, "", ctx)
	require.Equal(t, 1, counts.PrimariesByGroup["east"], "primary-a is out of rotation")
	require.Equal(t, 1, counts.Backups, "backup-b is blocked")
	require.Equal(t, map[string]int{"east": 2, common.DefaultProviderGroup: 1}, counts.HeldPrimariesByGroup, "every primary held for the route")
	require.Equal(t, 2, counts.HeldBackups, "every backup held for the route")
	require.Equal(t, map[string]int{"east": 2, common.DefaultProviderGroup: 1}, counts.PairedPrimariesByGroup)

	archive := csm.CrossValidationCountsForRequest("archive", nil, "", ctx)
	require.Equal(t, map[string]int{common.DefaultProviderGroup: 1}, archive.HeldPrimariesByGroup, "only primary-c serves the archive addon")
	require.Equal(t, 1, archive.HeldBackups, "only backup-a serves the archive addon")
	require.Equal(t, map[string]int{"east": 2, common.DefaultProviderGroup: 1}, archive.PairedPrimariesByGroup, "every primary held, whatever its route")
}

// TestUntriedProvidersForRequest: a read's deciding attempt is made only when a provider not yet
// asked could take the request (a primary in rotation, or a backup the backup selector could pick),
// and goes to the backup tier when the request has not reached it.
func TestUntriedProvidersForRequest(t *testing.T) {
	csm := createConsumerSessionManagerWithMetrics(nil)
	backups := createNamedPairingList("backup-a")
	backups[0].Endpoints[0].Addons = map[string]struct{}{"archive": {}}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, createNamedPairingList("primary-a", "primary-b"), backups))
	ctx := context.Background()
	untried := func(addon string, tried ...string) ([]string, []string, bool) {
		primaries, backups, backupTried := csm.UntriedProvidersForRequest(addon, nil, "", tried, nil, ctx)
		slices.Sort(primaries)
		return primaries, backups, backupTried
	}

	primaries, backupsLeft, backupTried := untried("")
	require.Equal(t, []string{"primary-a", "primary-b"}, primaries, "nothing asked yet")
	require.Equal(t, []string{"backup-a"}, backupsLeft)
	require.False(t, backupTried)

	primaries, backupsLeft, backupTried = untried("", "primary-a")
	require.Equal(t, []string{"primary-b"}, primaries)
	require.Equal(t, []string{"backup-a"}, backupsLeft)
	require.False(t, backupTried, "only a primary asked")

	primaries, backupsLeft, backupTried = untried("", "primary-a", "primary-b", "backup-a")
	require.Empty(t, primaries, "all three asked")
	require.Empty(t, backupsLeft)
	require.True(t, backupTried, "the backup tier was reached")

	primaries, backupsLeft, _ = untried("archive", "primary-a")
	require.Empty(t, primaries, "no primary serves the archive addon")
	require.Equal(t, []string{"backup-a"}, backupsLeft, "the backup does")

	csm.lock.Lock()
	csm.blockedBackupProviders["backup-a"] = struct{}{}
	csm.lock.Unlock()
	_, backupsLeft, _ = untried("", "primary-a", "primary-b")
	require.Empty(t, backupsLeft, "a backup blocked this epoch is not a candidate")
	csm.lock.Lock()
	delete(csm.blockedBackupProviders, "backup-a")
	csm.lock.Unlock()

	primaries, backupsLeft, backupTried = csm.UntriedProvidersForRequest("", nil, "", []string{"primary-a"}, []string{"primary-b", "backup-a"}, ctx)
	require.Empty(t, primaries, "a busy primary is not offered")
	require.Empty(t, backupsLeft, "nor a busy backup")
	require.False(t, backupTried, "and a busy backup is not one the request reached")
}

// TestInRotationCounts_AProviderWhoseURLsAreAllHeldCountsOut pins the layout the boot logs and the route
// shortfalls it warns of (MAG-6424): a provider every url of which is held for a check that decided
// nothing stays paired, a route's last url, but is in no rotation. ProviderGroupAssignmentsInRotation and
// InRotationCountsForRequest leave it out, as the capacity guard does once a relay finds no url of it in
// rotation and blocks it; until then ProviderGroupAssignments and the guard's own counts still hold it.
func TestInRotationCounts_AProviderWhoseURLsAreAllHeldCountsOut(t *testing.T) {
	csm := createConsumerSessionManagerWithMetrics(nil)
	primaries := createNamedPairingList("primary-a", "primary-b", "primary-c")
	primaries[0].GroupLabel, primaries[1].GroupLabel, primaries[2].GroupLabel = "east", "east", "west"
	backups := createNamedPairingList("backup-a", "backup-b")
	for _, provider := range []*ConsumerSessionsWithProvider{primaries[2], backups[1]} {
		for _, endpoint := range provider.Endpoints {
			require.True(t, endpoint.AddStateReason(EndpointDisableVerificationInconclusive, time.Now(), 0))
		}
	}
	require.NoError(t, csm.UpdateAllProviders(firstEpochHeight, primaries, backups))
	ctx := context.Background()

	require.Equal(t, map[string][]string{"east": {"primary-a", "primary-b"}, "west": {"primary-c"}}, csm.ProviderGroupAssignments(),
		"primary-c is paired")
	require.Equal(t, map[string][]string{"east": {"primary-a", "primary-b"}}, csm.ProviderGroupAssignmentsInRotation(),
		"but in no rotation")
	byGroup, inRotationBackups := csm.InRotationCountsForRequest("", nil, "", ctx)
	require.Equal(t, map[string]int{"east": 2}, byGroup)
	require.Equal(t, 1, inRotationBackups, "backup-b's only url is held")
	require.Equal(t, map[string]int{"east": 2, "west": 1}, csm.GroupCountsForRequest("", nil, "", ctx),
		"the guard counts primary-c until a relay blocks it")
	require.Equal(t, 2, csm.BackupCountForRequest("", nil, "", ctx))
}
