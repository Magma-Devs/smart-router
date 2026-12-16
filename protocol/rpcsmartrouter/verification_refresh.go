package rpcsmartrouter

import (
	"context"
	"crypto/sha256"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// Full verification cadence is separate from the failing-check retry backoff.
var (
	SpecReVerifyInterval = 15 * time.Minute
	SpecReVerifyJitter   = 2 * time.Minute
)

func validateReverificationSchedule(interval, jitter time.Duration) error {
	if interval <= 0 || jitter < 0 || jitter > time.Duration(math.MaxInt64)-interval {
		return fmt.Errorf("--%s must be positive and --%s non-negative, with a representable total duration", common.VerificationsIntervalFlag, common.VerificationsJitterFlag)
	}
	return nil
}

func reverificationJitter(window time.Duration, seed string, pass uint64) time.Duration {
	if window <= 0 {
		return 0
	}
	var ordinal [8]byte
	binary.LittleEndian.PutUint64(ordinal[:], pass)
	sum := sha256.Sum256(append([]byte(seed), ordinal[:]...))
	return time.Duration(binary.LittleEndian.Uint64(sum[:8]) % uint64(window))
}

func waitReverification(ctx context.Context, delay time.Duration) bool {
	timer := time.NewTimer(delay)
	defer timer.Stop()
	select {
	case <-ctx.Done():
		return false
	case <-timer.C:
		return ctx.Err() == nil
	}
}

// Boot has already verified this chain. Spread the first refresh of a simultaneous
// rollout over the entire interval, with a short quiet period after boot. Later
// passes wait from completion, so missed work never accumulates.
func reverificationDelay(interval, jitter time.Duration, seed string, pass uint64) time.Duration {
	if pass == 0 && jitter > 0 {
		return min(jitter, interval) + reverificationJitter(interval, seed, pass)
	}
	return interval + reverificationJitter(jitter, seed, pass)
}

func runReverificationSchedule(ctx context.Context, interval, jitter time.Duration, seed string, wait func(context.Context, time.Duration) bool, refresh func()) {
	for pass := uint64(0); ; pass++ {
		if !wait(ctx, reverificationDelay(interval, jitter, seed, pass)) || ctx.Err() != nil {
			return
		}
		refresh()
	}
}

func (rpsr *RPCSmartRouter) startReverification(ctx context.Context, instance string) {
	interval, jitter := SpecReVerifyInterval, SpecReVerifyJitter
	rpsr.mu.Lock()
	for key, inputs := range rpsr.reverifyInputs {
		if inputs == nil {
			continue
		}
		seed := instance + "/" + key
		utils.FormatInfo("re-verify: periodic checks scheduled",
			utils.LogAttr("chainKey", key), utils.LogAttr("interval", interval.String()),
			utils.LogAttr("jitterWindow", jitter.String()),
			utils.LogAttr("firstRunIn", reverificationDelay(interval, jitter, seed, 0).String()))
		go runReverificationSchedule(ctx, interval, jitter, seed, waitReverification, func() {
			rpsr.reverifyChain(ctx, key)
		})
	}
	rpsr.mu.Unlock()
}

// Membership updates join the installed pairing. The wall clock can cross a
// boundary before the epoch callback reaches this chain.
func (rpsr *RPCSmartRouter) servingEpochLocked(key string) uint64 {
	if sm := rpsr.sessionManagers[key]; sm != nil {
		return sm.PairingEpoch()
	}
	return 0 // Test fixtures without a session manager have no installed epoch.
}

// reverifyChain runs a full capability pass independently of session rotation. Its
// barrier makes partial retries keep the latest full verdicts; a pairing reset while
// it probes invalidates the pass. Only a new completed pass advances failure streaks.
func (rpsr *RPCSmartRouter) reverifyChain(ctx context.Context, chainKey string) {
	if _, ok := rpsr.lockBetweenFullPasses(ctx, chainKey); !ok {
		return
	}
	inputs := rpsr.reverifyInputs[chainKey]
	if inputs == nil {
		rpsr.mu.Unlock()
		return
	}
	inputs.beginFullPass()
	resets := inputs.pairingResets
	rpsr.mu.Unlock()

	reverifyCtx := withCheckRefusalSink(common.WithErrorSource(ctx, common.ErrorSourceReverify), rpsr.checkRefusalSink(chainKey))
	static := probeReverification(reverifyCtx, inputs, inputs.configuredStatic, nil, nil)
	backup := probeReverification(reverifyCtx, inputs, inputs.configuredBackup, nil, nil)

	rpsr.mu.Lock()
	var after func()
	defer func() {
		inputs.endFullPass()
		rpsr.mu.Unlock()
		if after != nil {
			after()
		}
	}()
	if ctx.Err() != nil {
		return
	}
	if inputs.pairingResets != resets {
		utils.FormatInfo("re-verify: the pairing was reset while the full pass probed, its verdicts are dropped",
			utils.LogAttr("chainKey", chainKey))
		return
	}
	epoch := rpsr.servingEpochLocked(chainKey)
	// Epoch rotation may have happened during the probes. Reconcile against the
	// current pairing, never the session maps the pass started with.
	resetReverifiedHealth(inputs, reverifyTierStatic, rpsr.providerSessions[chainKey], static)
	resetReverifiedHealth(inputs, reverifyTierBackup, rpsr.backupProviderSessions[chainKey], backup)
	nextStatic, demotedStatic, promotedStatic := applyReverification(inputs, rpsr.providerSessions[chainKey], reverifyTierStatic, epoch, static)
	nextBackup, demotedBackup, promotedBackup := applyReverification(inputs, rpsr.backupProviderSessions[chainKey], reverifyTierBackup, epoch, backup)
	pruneRestoredFromFailed(rpsr.failedStaticProviders, chainKey, nameSet(promotedStatic))
	pruneRestoredFromFailed(rpsr.failedBackupProviders, chainKey, nameSet(promotedBackup))
	queueDemoted(&rpsr.failedStaticProviders, chainKey, inputs.configuredStatic, demotedStatic, promotedStatic)
	queueDemoted(&rpsr.failedBackupProviders, chainKey, inputs.configuredBackup, demotedBackup, promotedBackup)
	if len(demotedStatic)+len(demotedBackup)+len(promotedStatic)+len(promotedBackup) == 0 {
		rpsr.publishVerificationFailedLocked(chainKey, inputs)
		return
	}
	var err error
	after, err = rpsr.commitPairingLocked(chainKey, epoch, nextStatic, nextBackup, slices.Concat(demotedStatic, demotedBackup))
	if err != nil {
		utils.FormatWarning("re-verify: failed to update the pairing", err, utils.LogAttr("chainKey", chainKey))
	}
}

// A completed pass gives only the providers it did not find genuinely failing a
// fresh health budget. An epoch by itself cannot resurrect a disabled, dead url. Nor
// can a check that decided nothing: a url the pass holds on one (HeldUndecidedURLs,
// MAG-5861, MAG-6424) keeps its state (Q156), and a url the relay path disabled stays disabled.
func resetReverifiedHealth(inputs *chainReverifyInputs, tier reverifyTier, sessions map[uint64]*routersession.ConsumerSessionsWithProvider, probes []reverifyProbe) {
	failed := failedReverification(inputs, tier, probes)
	active := byName(sessions)
	for _, probe := range probes {
		name := probe.provider.Name
		session := active[name]
		if _, failing := failed[name]; failing || session == nil || probe.skipped || inputs.superseded(tier, name, probe.started) {
			continue
		}
		// The session can omit refused URLs. Match by address, not session
		// index. If two configurations share an address, require both to pass.
		var unverified map[string]bool
		if probe.admission.Verified() {
			unverified = make(map[string]bool)
			undecided := probe.admission.HeldUndecidedURLs()
			for i, url := range reverifyNodeUrls(probe.provider, inputs.chainParser) {
				if !probe.admission.URLAsked(i) || probe.admission.URLRefused(i) || slices.Contains(undecided, i) {
					unverified[url.Url] = true
				}
			}
		}
		for _, endpoint := range session.Endpoints {
			if !unverified[endpoint.NetworkAddress] {
				endpoint.ResetHealthAfterVerification(probe.started)
			}
		}
	}
}
