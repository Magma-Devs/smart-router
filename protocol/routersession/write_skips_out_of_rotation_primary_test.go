package routersession

import (
	"context"
	"testing"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/stretchr/testify/require"
)

// MAG-6080: a write whose route has a primary in rotation sends no copy to a primary whose endpoints
// are all out of rotation. Such a primary is still in the valid list when the write is selected, so
// selection picks it, finds every endpoint out, and blocks it. The write then asks for one more
// provider, and the blocked list's last chance used to lend that primary its switched-off endpoint,
// although the write already had a copy on a provider in rotation: something else serves it.

func TestWrite_ACopyInRotationKeepsAnOutOfRotationPrimaryOutOfTheWrite(t *testing.T) {
	inRotation := wbProviders(t, "primary", 1, false)
	out := lcSwitchedOff(t, "out-0", "http://127.0.0.1:20201")
	csm := lcCSM(t, append(inRotation, out), nil)

	for i := 0; i < 20; i++ { // selection walks the primaries in map order: both orders, many times
		sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
		require.NoError(t, err)
		require.Equal(t, []string{"primary-0"}, wbNames(sessions), "write %d: no copy to the primary out of rotation", i+1)
		for _, session := range sessions {
			session.Session.Free(nil)
		}
	}
	require.False(t, out.Endpoints[0].IsEnabled(), "its endpoint was not lent, and stays out")
}

// A head-stalled url is out of rotation too (Endpoint.IsUsable), though it stays switched on: the
// state reason keeps it out of normal selection, and the last chance lends it. So a write that has a
// copy on a primary in rotation sends a head-stalled primary no copy either. Each write gets a new
// manager, because the first write blocks the stalled primary and a later one would not pick it.
func TestWrite_ACopyInRotationKeepsAHeadStalledPrimaryOutOfTheWrite(t *testing.T) {
	for i := 0; i < 10; i++ { // selection walks the primaries in map order: both orders
		inRotation := wbProviders(t, "primary", 1, false)
		stalled := lcProvider(t, "stalled-0", "http://127.0.0.1:20204")
		require.True(t, stalled.Endpoints[0].AddStateReason(EndpointDisableHeadStalled, probeBase, stalledBlock))
		csm := lcCSM(t, append(inRotation, stalled), nil)

		sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
		require.NoError(t, err)
		require.Equal(t, []string{"primary-0"}, wbNames(sessions), "write %d: no copy to the head-stalled primary", i+1)
		for _, session := range sessions {
			session.Session.Free(nil)
		}
	}
}

// A read still gets the last chance when nothing else serves it: the rule is the write's, which
// already has a copy elsewhere.
func TestWrite_AReadWithNothingElseIsStillLentTheOutOfRotationPrimary(t *testing.T) {
	out := lcSwitchedOff(t, "out-0", "http://127.0.0.1:20202")
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{out}, nil)

	sessions, err := wbGet(csm, common.NO_STATE)
	require.NoError(t, err)
	require.Equal(t, []string{"out-0"}, wbNames(sessions))
}

// A write with no copy elsewhere still reaches its only primary: with that primary out and no backup,
// every primary of its route is ejected, so the write is broadcast past them (ejectedPrimary), which
// the rule above does not touch. It does not end in "No pairings available".
func TestWrite_AWriteWithNoCopyElsewhereIsStillLentItsOnlyPrimary(t *testing.T) {
	out := lcSwitchedOff(t, "out-0", "http://127.0.0.1:20203")
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{out}, nil)

	sessions, err := wbGet(csm, common.CONSISTENCY_SELECT_ALL_PROVIDERS)
	require.NoError(t, err)
	require.Equal(t, []string{"out-0"}, wbNames(sessions))
}

// A write that goes to one provider (the cost strategy) is not broadcast past its ejected primaries,
// so with its only primary out it reaches the blocked list's last chance with no copy yet. It keeps
// that last chance, and is lent the primary rather than ending in "No pairings available".
func TestWrite_AWriteWithNoCopyYetKeepsItsLastChance(t *testing.T) {
	out := lcSwitchedOff(t, "out-0", "http://127.0.0.1:20205")
	csm := lcCSM(t, []*ConsumerSessionsWithProvider{out}, nil)
	csm.providerOptimizer = provideroptimizer.NewProviderOptimizer(provideroptimizer.StrategyCost, 0, 1, nil, "dontcare")

	used := NewUsedProviders(nil)
	sessions, err := csm.GetSessions(context.Background(), 1, 10, used, spectypes.LATEST_BLOCK, "", nil, common.CONSISTENCY_SELECT_ALL_PROVIDERS, 0, "", "")
	require.NoError(t, err)
	require.Equal(t, []string{"out-0"}, wbNames(sessions))
	require.False(t, used.TakeLastChance(), "the primary came from the last chance, which took the request's one claim")
}
