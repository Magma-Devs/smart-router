package rpcsmartrouter

import (
	"time"

	cachecore "github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/performance"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// wireSharedStickyClaims gives a session manager the fleet's claim registry when --shared-state is on,
// which is what makes a sticky session cross pods.
//
// The flag is the same operator signal the chain-tip and tracker-gate sharing use: "this chain runs on
// several replicas behind one cache". A single-replica router needs no registry, and its absence leaves
// stickiness pod-local. A claim's lifetime is sized in epochs, which every pod derives from wall clock
// identically, so no clock agreement is needed between them.
func wireSharedStickyClaims(sessionManager *routersession.SessionManager, sharedState bool, cache performance.CacheBackend, epochDuration time.Duration) {
	if !sharedState {
		return
	}
	// Warn rather than fail: the feature still helps, and refusing to start over a tuning choice is worse.
	if warning := stickyClaimCeilingWarning(epochDuration, sessionManager.RPCEndpoint().ChainID); warning != nil {
		utils.FormatWarning("cross-pod sticky sessions: epoch duration exceeds the claim TTL ceiling; a claim lives no longer than the ceiling, and behind a cache server that does not report a claim's remaining life it may expire while pods still honour it", nil, warning...)
	}
	sessionManager.SetSharedStickyStore(performance.NewCacheStickyStore(cache), epochDuration)
}

// stickyClaimCeilingWarning is what the operator is told when the store cannot hold a claim for as long
// as this epoch asks, and nil when it can.
//
// Readers honour a claim for two epochs, so the store must keep it at least that long. The store clamps
// what it is asked for, and a long epoch can push the request past the ceiling, leaving a window where
// the claim is gone while pods still route on their local copies, which is the split this feature
// removes. A pod that is told how long the store still holds a claim follows the store and has no such
// window (MAG-4128); behind a cache server too old to say, it still does.
func stickyClaimCeilingWarning(epochDuration time.Duration, chainID string) []utils.Attribute {
	wanted := epochDuration * routersession.StickyClaimEpochSpan
	if wanted <= cachecore.MaxStickyTTL {
		return nil
	}
	return []utils.Attribute{
		utils.LogAttr("epochDuration", epochDuration),
		utils.LogAttr("requestedClaimTTL", wanted),
		utils.LogAttr("ceiling", cachecore.MaxStickyTTL),
		utils.LogAttr("chain", chainID),
	}
}
