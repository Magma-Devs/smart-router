package routersession

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"sort"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/endpointtip"
	"github.com/magma-Devs/smart-router/protocol/holdoff"
	metrics "github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/qos"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"google.golang.org/grpc"
	"google.golang.org/grpc/metadata"
)

const (
	BlockedProviderSessionUsedStatus   = uint32(1)
	BlockedProviderSessionUnusedStatus = uint32(0)
)

// debugProbes is an atomic toggle: it is read by probe goroutines (probeProvider) while the CLI
// layer sets it from the parsed --debug-probes flag. A plain bool here raced the flag write against
// those reads under -race (a leaked probe goroutine from one test vs another test building the cobra
// command). Use SetDebugProbes/DebugProbesEnabled rather than touching it directly.
var debugProbes atomic.Bool

// SetDebugProbes applies the --debug-probes flag value (called once at startup from the CLI layer).
func SetDebugProbes(enabled bool) { debugProbes.Store(enabled) }

// DebugProbesEnabled reports whether verbose probe logging is on.
func DebugProbesEnabled() bool { return debugProbes.Load() }

// ProbeLoopInterval is the configurable cadence (MAG-2161 D5) of the proactive health prober
// (rpcsmartrouter.runProbeLoop) — the single source of truth for direct-RPC endpoint health and
// probe-fed QoS. Default 5s; validated at startup (a non-positive value is rejected back to the
// default).
var ProbeLoopInterval = 5 * time.Second

// created with NewSessionManager
type SessionManager struct {
	rpcEndpoint    *RPCEndpoint // used to filter out endpoints
	lock           sync.RWMutex
	pairing        map[string]*ProviderSessions // key == provider address
	stickySessions *StickySessionStore
	// stickyClaimCounts mirrors smartrouter_csm_sticky_claims_total in process, indexed by outcome,
	// so GET /debug/sticky-claims can report it without the metrics port (MAG-3860).
	stickyClaimCounts [numStickyOutcomes]atomic.Uint64
	// sharedSticky is the fleet-wide claim registry. Nil leaves stickiness pod-local, which is
	// the pre-existing behaviour. stickyEpochDuration sizes a claim's backstop lifetime.
	// sharedStickyRequested records that a registry was asked for at all (SetSharedStickyStore ran),
	// so a nil registry can be told apart from one never requested (MAG-3860).
	sharedSticky          SharedStickyStore
	sharedStickyRequested bool
	stickyEpochDuration   time.Duration
	currentEpoch          uint64
	numberOfResets        uint64

	// original pairingAddresses for current epoch
	// contains all addresses from the initial pairing. and the keys are the indexes of the pairing query (these indexes are used for data reliability)
	pairingAddresses       map[uint64]string
	pairingAddressesLength uint64

	// pairingGeneration increments on every UpdateAllProviders. It is the key the pool-empty
	// report throttles on: an empty pool is a property of the pairing, not of the request that
	// tripped over it, so it is worth one WARN per pairing rather than one per relay.
	pairingGeneration uint64
	// installedGeneration is pairingGeneration, readable without the lock (PairingGeneration).
	installedGeneration atomic.Uint64

	// poolEmptyReportMu guards the two fields below. A dedicated mutex rather than csm.lock: this
	// is taken on the failing-relay path, and that path must not contend the manager's central
	// lock just to decide whether a line has already been printed.
	poolEmptyReportMu     sync.Mutex
	poolEmptyReportedGen  uint64
	poolEmptyReportedWhy  string
	poolEmptyReportedEver bool

	// lastPairingUpdate is when UpdateAllProviders last rebuilt the pairing. It is reported on the
	// pool-empty line, where it separates a pool that was never populated (the provider failed its
	// startup verification and was never added) from one that has drained since the last epoch —
	// two causes that look identical once the pool is empty.
	lastPairingUpdate time.Time

	// contains all provider addresses that are currently valid
	validAddresses []string

	// rateLimitHoldoff is consulted at provider selection so requests prefer providers
	// that are not currently held off after a 429 (docs/RATE-LIMIT-HOLDOFF.md).
	// Production uses the process-wide holdoff.Shared; tests inject a clock-pinned one.
	rateLimitHoldoff *holdoff.Registry

	// statefulToBackup widens a stateful relay's broadcast to the backup tier
	// (--stateful-to-backup). It lives here, rather than as a package variable, because one
	// manager serves exactly one chain + api-interface: a customer who wants transaction
	// broadcast mirrored to an expensive backup on one chain rarely wants it on all of them.
	//
	// The zero value is the safe one. Left unset, a stateful relay reaches primaries only while a
	// primary of its route can take it. A write whose route's primaries are all ejected is broadcast
	// to every backup and every ejected primary whatever this says (everyPrimaryEjectedWriteBroadcast,
	// MAG-5232), unless it is under the cost strategy, pinned, sticky or cross-validated
	// (writeBroadcastsPastEjectedPrimaries), and one whose route no primary serves at all falls back
	// to one backup.
	statefulToBackup bool

	// contains a sorted list of blocked addresses, sorted by their cu used this epoch for higher chance of response
	currentlyBlockedProviderAddresses []string

	// blockedProviderRecords answers "why is this provider out?" for every currently blocked
	// address — regular (currentlyBlockedProviderAddresses) and backup (blockedBackupProviders)
	// alike (MAG-2599). Kept as a side map rather than folded into the slice above because that
	// slice is ordered by CU served (sortBlockedProviderListByCuServed) and the blocked-provider
	// walk depends on that order.
	//
	// Invariant: an address is present here if and only if it is blocked in one of those two
	// stores. Every write to either must keep this in step.
	//
	// The RELEASE half is centralised — releaseBlockRecordLocked owns it, and knows that the two
	// stores share one record. The BLOCK half is not: four sites write this map directly
	// (the epoch re-block pass, removeAddressFromValidAddresses, blockProvider's backup branch and
	// its second-chance fixup), so that half is still enforced by convention. Every bug found in
	// review so far has been a store mutation that forgot this map, so a new write site is the
	// thing to look at first. Folding all three stores into one owning type is the real answer and
	// is planned as stage 1 of the block/unblock consolidation.
	blockedProviderRecords map[string]BlockRecord

	// History of blocked providers from previous epoch to prevent known-bad providers
	// from getting a clean slate at epoch transitions. Carries the full record, not just the
	// address, so a block that survives an epoch keeps its original reason and Since instead of
	// resetting to "blocked because it was blocked".
	previousEpochBlockedProviders map[string]BlockRecord

	// backup providers - emergency fallback providers when no regular providers are available
	backupProviders map[string]*ProviderSessions // key == provider address

	// configuredProviderNames is every provider name in the router's config, on any chain or
	// interface, primary and backup, whether or not it passed verification
	// (SetConfiguredProviderNames). nil until set.
	configuredProviderNames []string

	// blocked backup providers - backup providers blocked this epoch due to failures.
	// Separate from currentlyBlockedProviderAddresses because backup providers are not in validAddresses.
	blockedBackupProviders map[string]struct{}

	addonAddresses    map[string][]string // key is RouterKey.String()
	reportedProviders *ReportedProviders

	// Latest selection stats for debugging provider selection (thread-safe access)
	selectionStatsLock   sync.RWMutex
	latestSelectionStats *provideroptimizer.SelectionStats
	// pairingPurge - contains all pairings that are unwanted this epoch, keeps them in memory in order to avoid release.
	// (if a consumer session still uses one of them or we want to report it.)
	pairingPurge                       map[string]*ProviderSessions
	providerOptimizer                  ProviderOptimizer
	metricsManager                     metrics.MetricsManagerInf
	routerIdentifier                   string
	activeSubscriptionProvidersStorage *ActiveSubscriptionProvidersStorage

	qosManager *qos.QoSManager

	// consensusBaselineGetter resolves THIS interface's consensus baseline (block, the time it was
	// computed, and whether a fresh majority exists) for the relay sync dimension (Topic E / F4). It
	// is per-CSM (one CSM per chain+interface) so the relay path measures sync lag against its own
	// interface's ChainState — never another interface's, the bug of the former shared-optimizer
	// getter. nil means no consensus integration is wired (legacy max-across-providers reference).
	consensusBaselineGetterLock sync.RWMutex
	consensusBaselineGetter     func() (block uint64, at time.Time, fresh bool)

	// tipNotCurrent reports whether a url's stored tip predates polls the router skipped on purpose
	// (SetTipNotCurrent). nil: every stored tip is current.
	tipNotCurrent atomic.Pointer[func(url string) bool]
}

// SetTipNotCurrent installs the check that keeps a parked backup's old block out of its sync score
// (MAG-4275): endpointTipBlock reads 0, unknown, for a url it reports.
func (csm *SessionManager) SetTipNotCurrent(notCurrent func(url string) bool) {
	csm.tipNotCurrent.Store(&notCurrent)
}

// SetConsensusBaselineGetter installs the per-interface consensus baseline source the relay sync
// dimension measures lag against (Topic E / F4). Read-only toward the data plane (reads ChainState).
func (csm *SessionManager) SetConsensusBaselineGetter(getter func() (block uint64, at time.Time, fresh bool)) {
	csm.consensusBaselineGetterLock.Lock()
	defer csm.consensusBaselineGetterLock.Unlock()
	csm.consensusBaselineGetter = getter
}

// resolveSyncReference builds the SyncReference for a relay sample from this interface's consensus
// getter. No getter → ConsensusConfigured=false (legacy reference); getter present but no fresh
// majority → ConsensusConfigured=true, Fresh=false (the optimizer then OMITS the sync update rather
// than poisoning it with max-across-providers, F5).
func (csm *SessionManager) resolveSyncReference() provideroptimizer.SyncReference {
	csm.consensusBaselineGetterLock.RLock()
	getter := csm.consensusBaselineGetter
	csm.consensusBaselineGetterLock.RUnlock()
	if getter == nil {
		return provideroptimizer.SyncReference{}
	}
	ref := provideroptimizer.SyncReference{ConsensusConfigured: true}
	if block, at, fresh := getter(); fresh && block > 0 {
		ref.Block, ref.Time, ref.Fresh = block, at, true
	}
	return ref
}

func (csm *SessionManager) GetQoSManager() *qos.QoSManager {
	return csm.qosManager
}

// GetProviderOptimizer exposes the provider optimizer so callers can wire optional capabilities
// onto it — e.g. installing the Topic E sync-reference getter (the consensus baseline the QoS sync
// dimension measures lag against). Returns the interface; callers type-assert for the capability.
func (csm *SessionManager) GetProviderOptimizer() ProviderOptimizer {
	return csm.providerOptimizer
}

// ProviderRoutingSnapshot is a consistent copy of the CSM's routing-pool state for read-only debug
// introspection (MAG-2202 /debug/provider-routing): the addresses currently eligible to route, the
// primary providers blocked this epoch, and the blocked backup providers. Every slice is a copy, so
// the caller never aliases CSM-internal state; backup providers are sorted for deterministic output.
// All slices are non-nil (empty rather than nil) so the JSON encodes as [] rather than null.
type ProviderRoutingSnapshot struct {
	ValidAddresses                    []string
	CurrentlyBlockedProviderAddresses []string
	BlockedBackupProviders            []string
	// Blocked is the same set as the two blocked lists above, with the reason each provider is out
	// (MAG-2599). The plain address lists are kept alongside it because the MAG-2202 integration
	// suite reads them; this is additive.
	Blocked []BlockedProviderInfo
	// HeldOff is a DIFFERENT thing from blocked, and the distinction matters: a provider held off
	// after a 429 is still listed in ValidAddresses and is still perfectly healthy — it is simply
	// not being asked until its deadline passes. Without this an operator sees an eligible provider
	// receiving no traffic and goes looking for a bug that is not there.
	HeldOff []HeldOffProviderInfo
}

// BlockedProviderInfo is one blocked provider and why, for /debug/provider-routing.
//
// Reported is included because it determines which recovery routes can fire — Reported=false means
// the 30-second reconnect loop will never look at it — which is the question that follows "why".
type BlockedProviderInfo struct {
	Address string
	Reason  BlockReason
	// Since is when the block was decided, preserved across epoch carry-over.
	Since time.Time
	// BlockedForSeconds is Since rendered as an age, so a reader does not have to subtract.
	BlockedForSeconds float64
	Detail            string
	Reported          bool
	// Carries is how many epoch transitions this block has survived.
	Carries uint32
	// Scope is "primary" or "backup". For a provider blocked in both pools it names the block that
	// is still standing, so it stays truthful after one of the two is released.
	Scope string
}

// HeldOffProviderInfo is one provider currently skipped for rate (BLOCKING-TODAY.md layer 6).
//
// Derived at read time from the shared hold-off registry rather than from any stored state, so it
// disappears with no migration once hold-off folds into the same gate as everything else.
type HeldOffProviderInfo struct {
	Address string
	ReadyAt time.Time
	// SecondsRemaining is clamped at 0 rather than going negative on a deadline that has just
	// passed but has not yet been observed as expired.
	SecondsRemaining float64
}

// ProviderRoutingSnapshot returns a copy of this CSM's valid / blocked / blocked-backup provider
// addresses under csm.lock. Read-only — it never mutates routing state.
func (csm *SessionManager) ProviderRoutingSnapshot() ProviderRoutingSnapshot {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	backups := make([]string, 0, len(csm.blockedBackupProviders))
	for addr := range csm.blockedBackupProviders {
		backups = append(backups, addr)
	}
	sort.Strings(backups)
	now := time.Now()
	return ProviderRoutingSnapshot{
		ValidAddresses:                    append([]string{}, csm.validAddresses...),
		CurrentlyBlockedProviderAddresses: append([]string{}, csm.currentlyBlockedProviderAddresses...),
		BlockedBackupProviders:            backups,
		Blocked:                           csm.blockedProviderInfoLocked(now),
		HeldOff:                           csm.heldOffProviderInfoLocked(now),
	}
}

// blockedProviderInfoLocked renders every current block with its reason, newest first so the most
// recent decision — usually the one being investigated — is at the top. csm.lock must be held.
func (csm *SessionManager) blockedProviderInfoLocked(now time.Time) []BlockedProviderInfo {
	blocked := make([]BlockedProviderInfo, 0, len(csm.blockedProviderRecords))
	for address, record := range csm.blockedProviderRecords {
		blocked = append(blocked, BlockedProviderInfo{
			Address:           address,
			Reason:            record.Reason,
			Since:             record.Since,
			BlockedForSeconds: record.blockedFor(now).Seconds(),
			Detail:            record.Detail,
			Reported:          record.Reported,
			Carries:           record.Carries,
			Scope:             blockScope(record.Backup),
		})
	}
	sort.Slice(blocked, func(i, j int) bool {
		if blocked[i].Since.Equal(blocked[j].Since) {
			return blocked[i].Address < blocked[j].Address // stable output for equal timestamps
		}
		return blocked[i].Since.After(blocked[j].Since)
	})
	return blocked
}

// heldOffProviderInfoLocked reports which providers the rate-limit registry is currently holding
// off, across both the regular pairing and the backup pool, as a base-collection request with no
// internal path sees them. csm.lock must be held.
//
// Lock order: csm.lock, then cswp.Lock, then endpoint.mu, with the registry's own lock as a leaf.
// providerHeldOff builds the url list under cswp.Lock and endpoint.mu (relayURLs), releases them,
// and only then asks the registry under csm.lock; the url walk asks the registry under cswp.Lock
// (endpointsInPickOrderLocked). protocol/holdoff has no dependency on this package and takes no
// other lock while holding its own, so there is no cycle.
func (csm *SessionManager) heldOffProviderInfoLocked(now time.Time) []HeldOffProviderInfo {
	held := []HeldOffProviderInfo{}
	if csm.rateLimitHoldoff == nil {
		return held
	}
	seen := make(map[string]struct{}, len(csm.pairingAddresses)+len(csm.backupProviders))
	consider := func(address string) {
		if _, done := seen[address]; done {
			return // a provider configured as both regular and backup must appear once
		}
		seen[address] = struct{}{}
		readyAt, isHeld := csm.providerHeldOff(address, "", nil, nil)
		if !isHeld {
			return
		}
		remaining := readyAt.Sub(now).Seconds()
		if remaining < 0 {
			remaining = 0
		}
		held = append(held, HeldOffProviderInfo{Address: address, ReadyAt: readyAt, SecondsRemaining: remaining})
	}
	for _, address := range csm.pairingAddresses {
		consider(address)
	}
	for address := range csm.backupProviders {
		consider(address)
	}
	sort.Slice(held, func(i, j int) bool { return held[i].Address < held[j].Address })
	return held
}

func (csm *SessionManager) GetNumberOfValidProviders() int {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	return len(csm.validAddresses)
}

// countDistinctGroups counts distinct cross-validation group labels across the given provider addresses,
// folding an empty GroupLabel into the implicit common.DefaultProviderGroup. Assumes csm.lock is held.
func (csm *SessionManager) countDistinctGroups(addresses []string) int {
	groups := make(map[string]struct{}, len(addresses))
	for _, addr := range addresses {
		label := common.DefaultProviderGroup
		if cswp, ok := csm.pairing[addr]; ok && cswp.GroupLabel != "" {
			label = cswp.GroupLabel
		}
		groups[label] = struct{}{}
	}
	return len(groups)
}

// countByGroup returns the per-group provider count for the given addresses (empty label folded into
// common.DefaultProviderGroup). Assumes csm.lock is held.
func (csm *SessionManager) countByGroup(addresses []string) map[string]int {
	counts := make(map[string]int, len(addresses))
	for _, addr := range addresses {
		label := common.DefaultProviderGroup
		if cswp, ok := csm.pairing[addr]; ok && cswp.GroupLabel != "" {
			label = cswp.GroupLabel
		}
		counts[label]++
	}
	return counts
}

// ProviderGroupAssignmentsInRotation returns a snapshot of how the providers in rotation (inRotation)
// map onto cross-validation group labels (label -> sorted provider addresses), folding an empty label
// into common.DefaultProviderGroup. It is meant for one-shot startup/diagnostic logging; it is not on any
// hot path. It holds only the providers that passed verification, so it describes the fleet serving now,
// not the configured one: a provider that failed its boot verification is absent until it is
// re-admitted. A provider every relay-capable url of which is out of rotation, held for a check that
// decided nothing (MAG-6424) or for want of a method definition (MAG-5134), is asked only as a route's
// last url, and is absent too. The probe that follows a pairing update blocks it, and the
// cross-validation capacity guard, which counts the providers not blocked, leaves it out; the boot
// layout that predicts the guard leaves it out from the start.
func (csm *SessionManager) ProviderGroupAssignmentsInRotation() map[string][]string {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	assignments := make(map[string][]string)
	for _, addr := range csm.validAddresses {
		cswp, ok := csm.pairing[addr]
		if !ok || cswp == nil || !cswp.inRotation() {
			continue
		}
		label := common.DefaultProviderGroup
		if cswp.GroupLabel != "" {
			label = cswp.GroupLabel
		}
		assignments[label] = append(assignments[label], addr)
	}
	for label := range assignments {
		sort.Strings(assignments[label])
	}
	return assignments
}

// ProvidersOutsideGroups returns every provider this session manager holds, primary or backup,
// whose cross-validation group is not one of groups (an empty label counts as
// common.DefaultProviderGroup, as everywhere else), sorted. A request that names its groups with
// router-cross-validation-groups leaves these providers out (MAG-6214).
func (csm *SessionManager) ProvidersOutsideGroups(groups []string) []string {
	named := make(map[string]struct{}, len(groups))
	for _, group := range groups {
		named[group] = struct{}{}
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	var outside []string
	for _, providers := range []map[string]*ProviderSessions{csm.pairing, csm.backupProviders} {
		for address, provider := range providers {
			label := common.DefaultProviderGroup
			if provider != nil && provider.GroupLabel != "" {
				label = provider.GroupLabel
			}
			if _, in := named[label]; !in {
				outside = append(outside, address)
			}
		}
	}
	sort.Strings(outside)
	return outside
}

// BackupProviderCount reports how many backup providers this session manager currently holds.
// Cross-validation's max-participants: all (MAG-2783) needs it — backups are otherwise invisible to
// cross-validation's provider counting, which only ever looks at ProviderGroupAssignmentsInRotation's
// primaries.
func (csm *SessionManager) BackupProviderCount() int {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	return len(csm.backupProviders)
}

// InRotationCountsForRequest is CrossValidationCountsForRequest's PrimariesByGroup and Backups for the
// providers in rotation alone (inRotation), as ProviderGroupAssignmentsInRotation counts them: the
// candidates the capacity guard counts once the probe has blocked every provider with no url in rotation
// (MAG-6424).
func (csm *SessionManager) InRotationCountsForRequest(addon string, extensions []string, method string, ctx context.Context) (primariesByGroup map[string]int, backups int) {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	var primaries []string
	for _, address := range csm.candidateAddressesForRequestLocked(addon, extensions, method, ctx) {
		if provider := csm.pairing[address]; provider != nil && provider.inRotation() {
			primaries = append(primaries, address)
		}
	}
	for _, address := range csm.eligibleBackupAddresses(addon, extensions, newRelayRoute(nil, method), nil, ctx) {
		if provider := csm.backupProviders[address]; provider != nil && provider.inRotation() {
			backups++
		}
	}
	return csm.countByGroup(primaries), backups
}

// ProvidersLackingURLForMethod counts the primaries, by cross-validation group (an empty label folds
// into common.DefaultProviderGroup, as in ProviderGroupAssignmentsInRotation), and the backups this session
// manager holds that have no url for a request of method on addon and extensions in their config
// (lacksURLForMethod). Cross-validation's max-participants: primary and all leave them out, so the
// policy asks for the providers that can take the request's route, the ones the request-time guard
// counts (ProviderAndGroupCountsForRequest). A provider with no url for the add-on or extensions at
// all is not counted: the guard leaves it out on that account, as it always has. Health plays no part:
// a provider counts by its node urls alone. Only the providers held here are counted, which leaves out
// a configured provider that failed verification until it is admitted. method "" counts none.
func (csm *SessionManager) ProvidersLackingURLForMethod(method, addon string, extensions []string) (primariesByGroup map[string]int, backups int) {
	route := newRelayRoute(nil, method)
	if route.method() == "" {
		return nil, 0
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	for _, provider := range csm.pairing {
		if provider == nil || !provider.lacksURLForMethod(addon, extensions, route) {
			continue
		}
		label := common.DefaultProviderGroup
		if provider.GroupLabel != "" {
			label = provider.GroupLabel
		}
		if primariesByGroup == nil {
			primariesByGroup = map[string]int{}
		}
		primariesByGroup[label]++
	}
	for _, provider := range csm.backupProviders {
		if provider != nil && provider.lacksURLForMethod(addon, extensions, route) {
			backups++
		}
	}
	return primariesByGroup, backups
}

// ServedCollection is one add-on, or one extension, that a request can carry.
type ServedCollection struct {
	Addon      string
	Extensions []string
}

// ServedCollections lists the add-ons and the extensions, each alone, that a relay url of a primary
// held here serves, sorted. The startup prediction for cross-validation judges each of them beside the
// base collection, since the request-time guard counts a request's candidates by its add-on and
// extensions.
func (csm *SessionManager) ServedCollections() []ServedCollection {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	addons, extensions := map[string]struct{}{}, map[string]struct{}{}
	for _, provider := range csm.pairing {
		if provider == nil {
			continue
		}
		provider.Lock.RLock()
		for _, endpoint := range provider.Endpoints {
			if !endpoint.ServesDirectRelays() {
				continue
			}
			for addon := range endpoint.Addons {
				addons[addon] = struct{}{}
			}
			for extension := range endpoint.Extensions {
				extensions[extension] = struct{}{}
			}
		}
		provider.Lock.RUnlock()
	}
	collections := make([]ServedCollection, 0, len(addons)+len(extensions))
	for _, addon := range slices.Sorted(maps.Keys(addons)) {
		collections = append(collections, ServedCollection{Addon: addon})
	}
	for _, extension := range slices.Sorted(maps.Keys(extensions)) {
		collections = append(collections, ServedCollection{Extensions: []string{extension}})
	}
	return collections
}

// ProviderAndGroupCountsForRequest returns the number of providers and the number of distinct group
// labels among the providers that actually support the request's addon + extensions and have a url
// for its method in their config — i.e. the concrete candidate set selection offers, not all valid
// providers. Used by the per-request cross-validation capacity check so a min-groups /
// max-participants policy is validated against what the request can really reach. method is the
// api's name ("" counts every method).
func (csm *SessionManager) ProviderAndGroupCountsForRequest(addon string, extensions []string, method string, ctx context.Context) (providers, groups int) {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	addresses := csm.candidateAddressesForRequestLocked(addon, extensions, method, ctx)
	return len(addresses), csm.countDistinctGroups(addresses)
}

// UntriedProvidersForRequest returns the providers not in tried that could take a request of
// method on addon and extensions now: the primaries in rotation that support them and have a url for
// the method (candidateAddressesForRequestLocked), and the backups the backup selector could pick
// (eligibleBackupAddresses), leaving out the ones in busy too. backupTried reports whether any
// provider in tried is a backup, so the request has reached the backup tier. The relay path asks it
// for a read's deciding attempt (relaycore.DecidingAttemptGate): whether there is a provider to give
// it, and which tier to aim it at; busy is the providers already running another read's deciding
// attempt. method is the api's name.
func (csm *SessionManager) UntriedProvidersForRequest(addon string, extensions []string, method string, tried, busy []string, ctx context.Context) (primaries, backups []string, backupTried bool) {
	ignored := make(map[string]struct{}, len(tried)+len(busy))
	for _, address := range tried {
		ignored[address] = struct{}{}
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	for address := range ignored {
		if _, isBackup := csm.backupProviders[address]; isBackup {
			backupTried = true
			break
		}
	}
	for _, address := range busy {
		ignored[address] = struct{}{}
	}
	for _, address := range csm.candidateAddressesForRequestLocked(addon, extensions, method, ctx) {
		if _, left := ignored[address]; !left {
			primaries = append(primaries, address)
		}
	}
	return primaries, csm.eligibleBackupAddresses(addon, extensions, newRelayRoute(nil, method), ignored, ctx), backupTried
}

// CrossValidationCounts is everything the cross-validation capacity guard counts for one request
// (CrossValidationCountsForRequest, MAG-6223).
type CrossValidationCounts struct {
	// PrimariesByGroup is the primaries not blocked that can take the request's route, by group (an
	// empty label folded into common.DefaultProviderGroup): those supporting its addon and extensions
	// with a url for its method in their config (candidateAddressesForRequestLocked). The per-group-quorum
	// check reads how many providers each group has, not only how many groups there are. Their sum and
	// the map's length are ProviderAndGroupCountsForRequest's two counts.
	PrimariesByGroup map[string]int
	// Backups is the backups the backup selector could pick for the request now: it picks from the same
	// list (eligibleBackupAddresses). max-participants: all (MAG-2783) is the one policy whose fan-out
	// reaches the backup tier.
	Backups int
	// HeldPrimariesByGroup and HeldBackups count the same way every provider this manager holds that
	// can take the route, in rotation or not: a blocked primary and a blocked backup count. They are
	// what the route has once every provider the manager holds is back in rotation.
	HeldPrimariesByGroup map[string]int
	HeldBackups          int
	// PairedPrimariesByGroup is every primary this manager holds, by group, whatever its route: the
	// count a configured layout is compared with. A configured primary missing from it has not passed
	// its verification yet.
	PairedPrimariesByGroup map[string]int
}

// CrossValidationCountsForRequest is everything the cross-validation capacity guard counts for a request
// of method on addon and extensions (CrossValidationCounts), read under one lock so every count is of
// the same moment (MAG-6223).
func (csm *SessionManager) CrossValidationCountsForRequest(addon string, extensions []string, method string, ctx context.Context) CrossValidationCounts {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	route := newRelayRoute(nil, method)
	paired := make([]string, 0, len(csm.pairing))
	held := make([]string, 0, len(csm.pairing))
	for address, provider := range csm.pairing {
		paired = append(paired, address)
		if provider.IsSupportingAddon(addon) && provider.IsSupportingExtensions(extensions, ctx) {
			held = append(held, address)
		}
	}
	heldBackups := 0
	for _, provider := range csm.backupProviders {
		if backupServesRoute(provider, addon, extensions, route, ctx) {
			heldBackups++
		}
	}
	return CrossValidationCounts{
		PrimariesByGroup:       csm.countByGroup(csm.candidateAddressesForRequestLocked(addon, extensions, method, ctx)),
		Backups:                len(csm.eligibleBackupAddresses(addon, extensions, route, nil, ctx)),
		HeldPrimariesByGroup:   csm.countByGroup(csm.withoutProvidersLackingMethodLocked(held, addon, extensions, route)),
		HeldBackups:            heldBackups,
		PairedPrimariesByGroup: csm.countByGroup(paired),
	}
}

// candidateAddressesForRequestLocked is the primaries the capacity guard counts for a request: those
// supporting its addon + extensions, without the ones with no url for its method in their config, as
// selectProviderAddresses offers them. csm.lock must be held.
func (csm *SessionManager) candidateAddressesForRequestLocked(addon string, extensions []string, method string, ctx context.Context) []string {
	return csm.withoutProvidersLackingMethodLocked(csm.CalculateAddonValidAddresses(addon, extensions, ctx), addon, extensions, newRelayRoute(nil, method))
}

// IsStaticProvider returns true when the given provider address belongs to a
// static provider in the current pairing (including backup providers and
// purged providers that may still be serving active subscriptions across an
// epoch boundary).
//
// This is used by higher-level flows (e.g. WS subscriptions) to decide whether
// to skip reply signature verification, matching the behavior of regular RPC
// calls for static providers.
func (csm *SessionManager) IsStaticProvider(providerAddr string) bool {
	if csm == nil || providerAddr == "" {
		return false
	}

	csm.lock.RLock()
	defer csm.lock.RUnlock()

	if cswp, ok := csm.pairing[providerAddr]; ok && cswp != nil {
		cswp.Lock.RLock()
		defer cswp.Lock.RUnlock()
		return cswp.StaticProvider
	}

	if cswp, ok := csm.backupProviders[providerAddr]; ok && cswp != nil {
		cswp.Lock.RLock()
		defer cswp.Lock.RUnlock()
		return cswp.StaticProvider
	}

	// pairingPurge holds providers from the previous epoch that may still be
	// actively serving subscriptions. Check it so static providers are not
	// misclassified after an epoch handover.
	if cswp, ok := csm.pairingPurge[providerAddr]; ok && cswp != nil {
		cswp.Lock.RLock()
		defer cswp.Lock.RUnlock()
		return cswp.StaticProvider
	}

	return false
}

// usablePreferredProvider returns the request's preferred provider when selection may hand it this
// request right now, or "" and the reason it may not, in which case the request is selected as
// usual. The reason is "" too when there is no preference to judge, or it has already been tried.
//
// Usable means: not already tried by this request, which also keeps a refill after it fails from
// handing it back; with a url for the request's method in its config (lacksURLForMethod); not held
// off after a rate limit; and either a valid primary serving the
// collection, or an unblocked backup serving it. Backups count because a write can be accepted by
// one — under --stateful-to-backup, or when every primary is blocked — and the follow-up read
// belongs where the write landed.
//
// Decided under the same lock as the selection it feeds, so the answer cannot go stale before it
// is used, and never through the selectedProvider path: a preference that fails falls back, it does
// not fail the request or release the blocked list.
//
// csm must be rlocked here.
func (csm *SessionManager) usablePreferredProvider(ctx context.Context, request *ignoredProviders, addon string, extensions []string, relayRoute *RelayRoute) (provider string, reason string) {
	preferred := request.preferredProvider
	if preferred == "" {
		return "", ""
	}
	if _, tried := request.providers[preferred]; tried {
		return "", ""
	}
	if csm.providerLacksURLForMethodLocked(preferred, addon, extensions, relayRoute) {
		return "", "no url for the method"
	}
	if csm.rateLimitHoldoff != nil {
		if _, held := csm.providerHeldOff(preferred, addon, extensions, relayRoute); held {
			return "", "held off after a rate limit"
		}
	}
	if slices.Contains(csm.getValidAddresses(addon, extensions, ctx), preferred) {
		return preferred, ""
	}
	backup, isBackup := csm.backupProviders[preferred]
	if !isBackup || backup == nil {
		return "", "not a valid primary for this request, and not a backup"
	}
	if _, blocked := csm.blockedBackupProviders[preferred]; blocked {
		return "", "blocked backup"
	}
	if !backup.IsSupportingAddon(addon) || !backup.IsSupportingExtensions(extensions, ctx) {
		return "", "backup does not serve this collection"
	}
	return preferred, ""
}

// this is being read in multiple locations and but never changes so no need to lock.
func (csm *SessionManager) RPCEndpoint() RPCEndpoint {
	return *csm.rpcEndpoint
}

func (csm *SessionManager) UpdateAllProviders(epoch uint64, pairingList map[uint64]*ProviderSessions, backupProviderList map[uint64]*ProviderSessions) error {
	utils.FormatDebug("UpdateAllProviders", utils.Attribute{Key: "epoch", Value: epoch}, utils.Attribute{Key: "pairingListLen", Value: len(pairingList)})
	pairingListLength := len(pairingList)
	// TODO: we can block updating until some of the probing is done, this can prevent failed attempts on epoch change when we have no information on the providers,
	// and all of them are new (less effective on big pairing lists or a process that runs for a few epochs)

	// The pairing generation this update writes, under csm.lock below. The release pass is tied to
	// it, so it reads and clears only the set this update carried over.
	var generation uint64
	defer func() {
		// run this after done updating pairing
		go func() {
			// Up to 500ms, to scatter the chains' probes. In the goroutine, because the caller holds
			// the router's lock (rpcsmartrouter.pushPairingLocked, MAG-6714).
			time.Sleep(time.Duration(rand.Intn(500)) * time.Millisecond)
			ctx := context.Background()
			// Check re-blocked providers from previous epoch and unblock if healthy
			csm.checkAndUnblockHealthyReBlockedProviders(ctx, epoch, generation)
		}()
	}()
	previousEpoch := csm.atomicReadCurrentEpoch()
	// clean qos manager purged epochs.
	csm.qosManager.CleanPurgedEpochs(previousEpoch)

	csm.lock.Lock()         // start by locking the class lock.
	defer csm.lock.Unlock() // we defer here so in case we return an error it will unlock automatically.

	if epoch < previousEpoch { // sentry shouldn't update an old epoch
		return utils.FormatError("trying to update provider list for older epoch", nil, utils.Attribute{Key: "epoch", Value: epoch}, utils.Attribute{Key: "currentEpoch", Value: csm.atomicReadCurrentEpoch()})
	}

	// For same-epoch updates, we still need to proceed with the update
	// because each SessionManager has its own state (validAddresses, reportedProviders, etc.)
	// that needs to be reset. We just skip the epoch write to avoid redundant atomic operations.
	skipEpochWrite := (epoch == previousEpoch)
	if skipEpochWrite {
		utils.FormatDebug("UpdateAllProviders called with same epoch, updating state anyway",
			utils.Attribute{Key: "epoch", Value: epoch},
			utils.Attribute{Key: "spec", Value: csm.rpcEndpoint.Key()})
	}

	// Update Epoch (only if it's different)
	if !skipEpochWrite {
		csm.atomicWriteCurrentEpoch(epoch)
	}

	// Reset States - MUST run even for same-epoch updates because each CSM has its own state
	// csm.validAddresses length is reset in setValidAddressesToDefaultValue
	csm.pairingAddresses = make(map[uint64]string, pairingListLength)

	// Save blocking history from previous epoch before clearing
	// This prevents known-bad providers from getting a clean slate at epoch transition
	csm.previousEpochBlockedProviders = make(map[string]BlockRecord)
	for _, blockedAddr := range csm.currentlyBlockedProviderAddresses {
		csm.previousEpochBlockedProviders[blockedAddr] = csm.blockRecordOrUnknownLocked(blockedAddr)
		utils.FormatDebug("UpdateAllProviders: Preserving blocked provider from previous epoch",
			utils.Attribute{Key: "provider", Value: blockedAddr},
			utils.Attribute{Key: "fromEpoch", Value: previousEpoch},
			utils.Attribute{Key: "toEpoch", Value: epoch},
		)
	}
	for blockedAddr := range csm.blockedBackupProviders {
		csm.previousEpochBlockedProviders[blockedAddr] = csm.blockRecordOrUnknownLocked(blockedAddr)
		utils.FormatDebug("UpdateAllProviders: Preserving blocked backup provider from previous epoch",
			utils.Attribute{Key: "provider", Value: blockedAddr},
			utils.Attribute{Key: "fromEpoch", Value: previousEpoch},
			utils.Attribute{Key: "toEpoch", Value: epoch},
		)
	}
	// Drop the records for the backup blocks being torn down here. Without this a backup that was
	// blocked and is then absent from the new backup list leaks its record permanently: the re-block
	// loop below only re-seeds records for backups still present, and no other path deletes them.
	// The per-reason gauge is level-triggered, so a leaked record is a phantom block that never
	// self-corrects — the same shape as the MAG-3106 bug this package just fixed.
	//
	// Cleared first so releaseBlockRecordLocked sees the store as it now is; a provider also blocked
	// as regular keeps its record, re-pointed at that block.
	previouslyBlockedBackups := csm.blockedBackupProviders
	csm.blockedBackupProviders = make(map[string]struct{})
	for blockedAddr := range previouslyBlockedBackups {
		csm.releaseBlockRecordLocked(blockedAddr, true)
	}

	csm.reportedProviders.Reset()
	csm.pairingAddressesLength = uint64(pairingListLength)
	csm.numberOfResets = 0

	providerAddressToEndpoint := map[string]string{}

	csm.RemoveAddonAddresses("", nil)
	// Reset the pairingPurge.
	// This happens only after an entire epoch. so its impossible to have session connected to the old purged list
	// Save reference to old pairingPurge BEFORE updating, so we can close connections outside the lock
	oldPairingPurge := csm.pairingPurge
	csm.pairingPurge = csm.pairing
	// Membership of the outgoing pairing, captured before the map is replaced, so the line at the
	// end of this function can report what actually changed rather than only the new size. A
	// provider silently dropping out between epochs is the failure this makes visible.
	previousPairingAddresses := make([]string, 0, len(csm.pairing))
	for address := range csm.pairing {
		previousPairingAddresses = append(previousPairingAddresses, address)
	}
	csm.pairing = make(map[string]*ProviderSessions, pairingListLength)
	for idx, provider := range pairingList {
		csm.pairingAddresses[idx] = provider.PublicAddress
		csm.pairing[provider.PublicAddress] = provider
		if len(provider.Endpoints) > 0 {
			providerAddressToEndpoint[provider.PublicAddress] = provider.Endpoints[0].NetworkAddress
		}
	}
	csm.setValidAddressesToDefaultValue("", nil, context.Background(), ReleaseEpochRebuild) // the starting point is that valid addresses are equal to pairing addresses.

	// Re-block providers that were blocked in previous epoch and still exist in new pairing
	// This prevents users from hitting known-bad providers at epoch transition
	for blockedAddr, carried := range csm.previousEpochBlockedProviders {
		if _, exists := csm.pairing[blockedAddr]; exists {
			record := carried.withCarryOver()
			// This loop is the REGULAR pool. A record carried from a backup block still says
			// Backup: true, and nothing else resets it, so /debug/provider-routing would report
			// Scope="backup" for a provider whose only standing block is the primary one.
			record.Backup = false
			utils.FormatDebug("UpdateAllProviders: Re-blocking provider from previous epoch",
				utils.Attribute{Key: "provider", Value: blockedAddr},
				utils.Attribute{Key: "epoch", Value: epoch},
				utils.Attribute{Key: "block_reason", Value: record.Reason},
			)
			// Remove from valid addresses to keep it blocked, carrying the ORIGINAL reason and
			// Since forward: the provider has been out since it was first blocked, and replacing
			// that with "blocked at the epoch tick" would erase the only useful answer.
			csm.removeAddressFromValidAddresses(blockedAddr, record)
		}
	}

	// reset session related metrics
	go csm.metricsManager.ResetSessionRelatedMetrics()
	// UpdateWeights is required for stake-weighted selection; run it synchronously so early relays/probes
	// (which may start immediately after UpdateAllProviders) see correct stake values.
	// Both static and backup providers are registered via CalcWeightsByStake so the optimizer can rank
	// among providers of each tier by QoS. Statics and backups are never in the same candidate list
	// (backups only appear in the backup fallback path), so their weights only affect within-tier ranking.
	weights := CalcWeightsByStake(pairingList)
	backupWeights := CalcWeightsByStake(backupProviderList)
	for addr, w := range backupWeights {
		weights[addr] = w
	}
	csm.providerOptimizer.UpdateWeights(weights, epoch)
	// The per-provider blocked gauge covers the backup pool too (MAG-4735), so a backup is seeded
	// at 0 here like a regular provider; publishStateSizes then keeps both pools current.
	for _, provider := range backupProviderList {
		if len(provider.Endpoints) > 0 {
			providerAddressToEndpoint[provider.PublicAddress] = provider.Endpoints[0].NetworkAddress
		}
	}
	go csm.metricsManager.ResetBlockedProvidersMetrics(csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, providerAddressToEndpoint)

	// Membership of the outgoing backup pool, captured before the map is replaced, for the same
	// reason the pairing membership is: since MAG-2525 a chain can serve on backups alone, so a
	// backup silently leaving the pool is the same invisible failure with the same blast radius.
	previousBackupAddresses := make([]string, 0, len(csm.backupProviders))
	for address := range csm.backupProviders {
		previousBackupAddresses = append(previousBackupAddresses, address)
	}

	// Store backup providers separately from main pairing list for emergency fallback scenarios
	csm.backupProviders = make(map[string]*ProviderSessions, len(backupProviderList))
	for _, provider := range backupProviderList {
		csm.backupProviders[provider.PublicAddress] = provider
	}

	// Re-block backup providers that were blocked in previous epoch and still exist in new backup list
	for blockedAddr, carried := range csm.previousEpochBlockedProviders {
		if _, exists := csm.backupProviders[blockedAddr]; exists {
			csm.blockedBackupProviders[blockedAddr] = struct{}{}
			record := carried.withCarryOver()
			record.Backup = true
			csm.blockedProviderRecords[blockedAddr] = record
			utils.FormatDebug("UpdateAllProviders: Re-blocking backup provider from previous epoch",
				utils.Attribute{Key: "provider", Value: blockedAddr},
				utils.Attribute{Key: "epoch", Value: epoch},
				utils.Attribute{Key: "block_reason", Value: record.Reason},
			)
		}
	}

	// Clean up expired sticky sessions
	csm.stickySessions.DeleteOldSessions(previousEpoch)

	csm.lastPairingUpdate = time.Now()
	csm.pairingGeneration++
	generation = csm.pairingGeneration
	csm.installedGeneration.Store(generation)

	// The pairing inventory is the answer to "why was the primary not even a candidate?". A pool
	// that never contained a provider and one that dropped it look identical from the selection
	// path — every line there can only report what IS in the pool, never what left it.
	//
	// Emitted on every provider-set push, not strictly once per epoch: readmitRecoveredProviders
	// pushes a rebuilt set from its retry backoff timer too, which is a feature — a provider coming
	// back shows up as `added` the moment it is readmitted. Either way it is nowhere near the relay
	// path, so INFO costs nothing per request.
	currentPairingAddresses := make([]string, 0, len(csm.pairing))
	for address := range csm.pairing {
		currentPairingAddresses = append(currentPairingAddresses, address)
	}
	sort.Strings(currentPairingAddresses)
	currentBackupAddresses := make([]string, 0, len(csm.backupProviders))
	for address := range csm.backupProviders {
		currentBackupAddresses = append(currentBackupAddresses, address)
	}
	sort.Strings(currentBackupAddresses)
	added, removed, carriedOver := diffAddressSets(previousPairingAddresses, currentPairingAddresses)
	backupAdded, backupRemoved, _ := diffAddressSets(previousBackupAddresses, currentBackupAddresses)
	utils.FormatInfo("pairing updated",
		utils.LogAttr("epoch", epoch),
		utils.LogAttr("spec", csm.rpcEndpoint.Key()),
		utils.LogAttr("size", len(currentPairingAddresses)),
		utils.LogAttr("providers", currentPairingAddresses),
		utils.LogAttr("added", added),
		utils.LogAttr("removed", removed),
		utils.LogAttr("carried_over", carriedOver),
		utils.LogAttr("backup_pool_size", len(currentBackupAddresses)),
		utils.LogAttr("backup_providers", currentBackupAddresses),
		utils.LogAttr("backup_added", backupAdded),
		utils.LogAttr("backup_removed", backupRemoved),
	)

	// Close old connections OUTSIDE the lock to prevent blocking other operations
	// This is safe because after an entire epoch, it's impossible to have sessions connected to the old purged list
	go csm.closePurgedUnusedPairingsConnections(oldPairingPurge)

	return nil
}

func (csm *SessionManager) Initialized() bool {
	csm.lock.RLock()         // start by locking the class lock.
	defer csm.lock.RUnlock() // we defer here so in case we return an error it will unlock automatically.
	return len(csm.pairingAddresses) != 0
}

// EndpointWithDirectConnection holds an endpoint and its direct RPC connection.
// Used by smart router for pre-warming ChainTrackers.
type EndpointWithDirectConnection struct {
	Endpoint         *Endpoint
	DirectConnection DirectRPCConnection
	ProviderAddress  string
	// HoldoffKey is the provider's key in the rate-limit hold-off (holdoff.ProviderKey): its
	// name on this chain and api-interface, the key the relay path holds its urls under.
	HoldoffKey string
	Backup     bool // from the backup provider list rather than the pairing
	// KeyOwner is the provider's key-owner (ProviderSessions.KeyOwner), for the refusal
	// path's poll-side refusals (MAG-6269).
	KeyOwner string
}

// GetAllDirectRPCEndpoints returns all endpoints with direct RPC connections from both
// the primary pairing and the backup provider list. This is used by the smart router for
// initializing ChainTrackers on startup — excluding backups left their endpoints without a
// tracker until a relay happened to hit them (rare, because backups are fallback-only),
// which meant dedicated-URL backups like base.example.com had no block data on the dashboard.
// Returns empty slice if no direct RPC endpoints are configured.
//
// NOT a silent filter on reachability (MAG-2622 chased this as a suspect and it was not the
// cause): IsDirectRPC() IS len(DirectConnections) > 0, and an endpoint only ever reaches the
// pairing with a connection attached — convertProvidersToSessions drops a URL whose
// NewDirectRPCConnection failed, and drops the whole provider when every URL failed. So the
// set returned here is "every configured direct-RPC endpoint currently paired", reachable or
// not; a DOWN endpoint is present and must be given a tracker (see initializeChainTrackers).
func (csm *SessionManager) GetAllDirectRPCEndpoints() []*EndpointWithDirectConnection {
	csm.lock.RLock()
	defer csm.lock.RUnlock()

	var results []*EndpointWithDirectConnection

	collect := func(providers map[string]*ProviderSessions, backup bool) {
		for providerAddr, cswp := range providers {
			for _, endpoint := range cswp.Endpoints {
				// The length check is redundant today (IsDirectRPC IS len(DirectConnections) > 0)
				// but it is what makes the [0] index below safe, so it stays: a future change to
				// IsDirectRPC must not silently turn this into a panic.
				if endpoint.IsDirectRPC() && len(endpoint.DirectConnections) > 0 {
					results = append(results, &EndpointWithDirectConnection{
						Endpoint:         endpoint,
						DirectConnection: endpoint.DirectConnections[0],
						ProviderAddress:  providerAddr,
						HoldoffKey:       csm.holdoffKey(providerAddr),
						Backup:           backup,
						KeyOwner:         cswp.KeyOwner,
					})
				}
			}
		}
	}

	collect(csm.pairing, false)
	collect(csm.backupProviders, true)

	return results
}

// PairingGeneration is the generation of the last provider set UpdateAllProviders installed, read
// without the manager's lock. It moves with every install.
func (csm *SessionManager) PairingGeneration() uint64 {
	return csm.installedGeneration.Load()
}

// URLsWithStateReason returns the urls whose every endpoint the manager holds, in either tier,
// carries reason, and the pairing generation they were read at. One url can back several endpoints
// (the chart lists an archive node url twice, once with the add-on, and verification decides each
// entry on its own checks): a url with an endpoint free of reason is left out, since that endpoint is
// the same node. A reason set when an endpoint is built, as verification-inconclusive is (MAG-5134),
// changes only when UpdateAllProviders installs a rebuilt endpoint, so a caller may keep the set
// while PairingGeneration still returns that generation.
func (csm *SessionManager) URLsWithStateReason(reason EndpointDisableReason) (urls map[string]struct{}, generation uint64) {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	var endpoints []*Endpoint
	for _, providers := range []map[string]*ProviderSessions{csm.pairing, csm.backupProviders} {
		for _, cswp := range providers {
			endpoints = append(endpoints, cswp.Endpoints...)
		}
	}
	return URLsHeldAtEveryEndpoint(endpoints, reason), csm.pairingGeneration
}

// URLsHeldAtEveryEndpoint returns the urls of endpoints whose every endpoint in the list carries
// reason. A url with an endpoint free of it is left out: that endpoint is the same node
// (URLsWithStateReason reads the pairing so).
func URLsHeldAtEveryEndpoint(endpoints []*Endpoint, reason EndpointDisableReason) map[string]struct{} {
	urls := map[string]struct{}{}
	free := map[string]struct{}{}
	for _, endpoint := range endpoints {
		if endpoint == nil {
			continue
		}
		if _, carries := endpoint.StateReason(reason); carries {
			urls[endpoint.NetworkAddress] = struct{}{}
		} else {
			free[endpoint.NetworkAddress] = struct{}{}
		}
	}
	for url := range free {
		delete(urls, url)
	}
	return urls
}

// URLLendRank ranks url the way relay selection ranks a url on its last chance (lendRankLocked):
// 0 in rotation, 1 switched on but held by a state reason (head-stalled: the node answers, a block
// behind), 2 switched off after repeated failures. One url can back several endpoints in the pairing
// and the backup list (the chart writes an archive node-url twice), and the url takes the best rank
// among them. A url with no endpoint here ranks 0: nothing is known against it.
//
// A websocket url never takes a relay (Endpoint.ServesDirectRelays), so nothing ever switches it off
// or holds it head-stalled. It takes its provider's rank instead, the best rank among the provider's
// urls that can take a relay, and so reads out of rotation exactly when the provider does
// (ProviderSessions.inRotation). A provider with no such url is judged by its own urls.
//
// The subscription managers pick from their own url lists and read this to place a new subscription
// on a url in rotation while one is left (MAG-4161).
func (csm *SessionManager) URLLendRank(url string) int {
	csm.lock.RLock()
	defer csm.lock.RUnlock()

	rank, found := 0, false
	for _, providers := range []map[string]*ProviderSessions{csm.pairing, csm.backupProviders} {
		for _, cswp := range providers {
			for _, endpoint := range cswp.Endpoints {
				if endpoint.NetworkAddress != url {
					continue
				}
				endpointRank := endpoint.lendRank()
				if !endpoint.ServesDirectRelays() {
					if providerRank, relayCapable := relayLendRank(cswp.Endpoints); relayCapable {
						endpointRank = providerRank
					}
				}
				if !found || endpointRank < rank {
					rank, found = endpointRank, true
				}
			}
		}
	}
	return rank
}

// relayLendRank is the best lend rank among the endpoints that can take a relay, and whether there is
// one.
func relayLendRank(endpoints []*Endpoint) (rank int, relayCapable bool) {
	for _, endpoint := range endpoints {
		if !endpoint.ServesDirectRelays() {
			continue
		}
		if endpointRank := endpoint.lendRank(); !relayCapable || endpointRank < rank {
			rank, relayCapable = endpointRank, true
		}
	}
	return rank, relayCapable
}

func (csm *SessionManager) RemoveAddonAddresses(addon string, extensions []string) {
	if addon == "" && len(extensions) == 0 {
		// purge all
		csm.addonAddresses = make(map[string][]string)
	} else {
		routerKey := NewRouterKey(append(extensions, addon))
		if csm.addonAddresses == nil {
			csm.addonAddresses = make(map[string][]string)
		}
		csm.addonAddresses[routerKey.String()] = []string{}
	}
}

// csm is Rlocked
func (csm *SessionManager) CalculateAddonValidAddresses(addon string, extensions []string, ctx context.Context) (supportingProviderAddresses []string) {
	utils.FormatDebug("🔎 CALCULATING VALID ADDRESSES", utils.LogAttr("addon", addon), utils.LogAttr("extensions", extensions), utils.LogAttr("totalValidAddresses", len(csm.validAddresses)), utils.LogAttr("currentlyBlockedCount", len(csm.currentlyBlockedProviderAddresses)), utils.LogAttr("GUID", ctx))
	for _, providerAdress := range csm.validAddresses {
		providerEntry := csm.pairing[providerAdress]
		supportsAddon := providerEntry.IsSupportingAddon(addon)
		supportsExtensions := providerEntry.IsSupportingExtensions(extensions, ctx)
		utils.FormatTrace("[Archive Debug] Provider extension check",
			utils.LogAttr("providerAddress", providerAdress),
			utils.LogAttr("supportsAddon", supportsAddon),
			utils.LogAttr("supportsExtensions", supportsExtensions),
			utils.LogAttr("GUID", ctx))
		if supportsAddon && supportsExtensions {
			supportingProviderAddresses = append(supportingProviderAddresses, providerAdress)
			utils.FormatTrace("[Archive Debug] Provider added to supporting list",
				utils.LogAttr("providerAddress", providerAdress),
				utils.LogAttr("GUID", ctx))
		} else {
			utils.FormatTrace("[Archive Debug] Provider filtered out",
				utils.LogAttr("providerAddress", providerAdress),
				utils.LogAttr("reason", "does not support addon or extensions"),
				utils.LogAttr("GUID", ctx))
		}
	}
	utils.FormatDebug("CALCULATION RESULT", utils.LogAttr("addon", addon), utils.LogAttr("extensions", extensions), utils.LogAttr("supportingProviderCount", len(supportingProviderAddresses)), utils.LogAttr("supportingProviders", supportingProviderAddresses), utils.LogAttr("GUID", ctx))
	return supportingProviderAddresses
}

// assuming csm is Rlocked
func (csm *SessionManager) getValidAddresses(addon string, extensions []string, ctx context.Context) (addresses []string) {
	utils.FormatTrace("[Archive Debug] getValidAddresses called",
		utils.LogAttr("addon", addon),
		utils.LogAttr("extensions", extensions),
		utils.LogAttr("GUID", ctx))
	routerKey := NewRouterKey(append(extensions, addon))
	routerKeyString := routerKey.String()
	if csm.addonAddresses == nil || csm.addonAddresses[routerKeyString] == nil {
		utils.FormatTrace("[Archive Debug] Calling CalculateAddonValidAddresses",
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx))
		return csm.CalculateAddonValidAddresses(addon, extensions, ctx)
	}
	utils.FormatTrace("[Archive Debug] Using cached addonAddresses",
		utils.LogAttr("routerKeyString", routerKeyString),
		utils.LogAttr("cachedAddresses", csm.addonAddresses[routerKeyString]),
		utils.LogAttr("GUID", ctx))
	return csm.addonAddresses[routerKeyString]
}

// withoutProvidersLackingMethodLocked is addresses without the providers that have no url for
// relayRoute's method by their configuration (lacksURLForMethod). addresses is not modified: it can
// be the list getValidAddresses keeps per add-on. csm.lock must be held.
func (csm *SessionManager) withoutProvidersLackingMethodLocked(addresses []string, addon string, extensions []string, relayRoute *RelayRoute) []string {
	if relayRoute.method() == "" {
		return addresses
	}
	var kept []string
	for i, address := range addresses {
		provider := csm.pairing[address]
		lacks := provider != nil && provider.lacksURLForMethod(addon, extensions, relayRoute)
		switch {
		case lacks && kept == nil:
			kept = append(make([]string, 0, len(addresses)-1), addresses[:i]...)
		case !lacks && kept != nil:
			kept = append(kept, address)
		}
	}
	if kept == nil {
		return addresses
	}
	return kept
}

// methodURLsOutLocked is ProviderSessions.methodURLsOut for the provider at address in
// the pairing. csm.lock must be held.
func (csm *SessionManager) methodURLsOutLocked(address string, addon string, extensions []string, relayRoute *RelayRoute) bool {
	provider := csm.pairing[address]
	return provider != nil && provider.methodURLsOut(addon, extensions, relayRoute)
}

// providerLacksURLForMethodLocked is ProviderSessions.lacksURLForMethod for the primary or
// backup at address. An address this route does not hold lacks nothing here. csm.lock must be held.
func (csm *SessionManager) providerLacksURLForMethodLocked(address string, addon string, extensions []string, relayRoute *RelayRoute) bool {
	provider := csm.providerByAddress(address)
	return provider != nil && provider.lacksURLForMethod(addon, extensions, relayRoute)
}

// providerLacksURLForMethod is providerLacksURLForMethodLocked for a caller that does not hold
// csm.lock.
func (csm *SessionManager) providerLacksURLForMethod(address string, addon string, extensions []string, relayRoute *RelayRoute) bool {
	if relayRoute.method() == "" {
		return false
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	return csm.providerLacksURLForMethodLocked(address, addon, extensions, relayRoute)
}

// selectedProviderLacksURLForMethod reports whether the provider a router-select-provider header names
// has no url for relayRoute's method in its config. The name is resolved by the function selection
// resolves a header with (resolveHeaderProviderLocked), among the primaries and the unblocked backups
// serving the add-on and extensions (MAG-6802). A name selection would refuse is left to selection's
// own refusal, so allow-retry never drops it and sends the request to the rest of the pool: a name
// that matches no such provider or more than one, an exact name whose provider cannot take the
// request, and a third spelling of a primary and a backup.
func (csm *SessionManager) selectedProviderLacksURLForMethod(ctx context.Context, selectedProvider string, addon string, extensions []string, relayRoute *RelayRoute) bool {
	if relayRoute.method() == "" {
		return false
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	candidates := slices.Clone(csm.getValidAddresses(addon, extensions, ctx))
	for backupAddress, backup := range csm.backupProviders {
		if _, blocked := csm.blockedBackupProviders[backupAddress]; blocked {
			continue
		}
		if backup.IsSupportingAddon(addon) && backup.IsSupportingExtensions(extensions, ctx) {
			candidates = append(candidates, backupAddress)
		}
	}
	address, ambiguous := csm.resolveHeaderProviderLocked(selectedProvider, candidates)
	if address == "" || len(ambiguous) > 0 {
		return false
	}
	return csm.providerLacksURLForMethodLocked(address, addon, extensions, relayRoute)
}

// After 2 epochs we need to close all open connections.
// otherwise golang garbage collector is not closing network connections and they
// will remain open forever.
// This function is now called asynchronously to avoid blocking UpdateAllProviders while closing connections.
func (csm *SessionManager) closePurgedUnusedPairingsConnections(pairingPurge map[string]*ProviderSessions) {
	if pairingPurge == nil {
		return
	}

	for providerAddr, purgedPairing := range pairingPurge {
		callbackPurge := func() {
			for _, endpoint := range purgedPairing.Endpoints {
				for _, endpointConnection := range endpoint.Connections {
					if endpointConnection.connection != nil {
						utils.FormatTrace("purging connection",
							utils.LogAttr("providerAddr", providerAddr),
							utils.LogAttr("endpoint", metrics.NodeLogName(providerAddr, endpoint.NetworkAddress)),
						)
						endpointConnection.connection.Close()
					}
				}
			}
		}
		// on cases where there is still an active subscription over the epoch handover, we purge the connection when subscription ends.
		if csm.activeSubscriptionProvidersStorage.IsProviderCurrentlyUsed(providerAddr) {
			utils.FormatTrace("skipping purge for provider, as its currently used in a subscription",
				utils.LogAttr("providerAddr", providerAddr),
			)
			csm.activeSubscriptionProvidersStorage.addToPurgeWhenDone(providerAddr, callbackPurge)
			continue
		}
		callbackPurge()
	}
}

// this code needs to be thread safe
func (csm *SessionManager) probeProvider(ctx context.Context, providerSessions *ProviderSessions, epoch uint64, tryReconnectToDisabledEndpoints bool) (providerAddress string, err error) {
	// Static providers (direct RPC in smart router mode) use HTTP/WebSocket connections,
	// not gRPC. Skip fetchEndpointConnection entirely —
	// it returns endpoints with nil chosenEndpointConnection for direct RPC, which causes
	// the gRPC probe loop below to fail with "returned nil client in endpoint", resulting
	// in success=false, latency=0s for every probe.
	if providerSessions.StaticProvider {
		return csm.probeDirectRPCEndpoints(providerSessions, providerSessions.PublicAddress)
	}

	// A probe measures reachability of the provider, not of one api collection —
	// no internal path to match on, so every endpoint stays eligible.
	pickMode := endpointPickSkipDisabled
	if tryReconnectToDisabledEndpoints {
		pickMode = endpointPickReconnectDisabled
	}
	connected, endpoints, providerAddress, err := providerSessions.fetchEndpointConnection(ctx, pickMode, true, "", nil, nil, nil)
	if err != nil || !connected {
		if errors.Is(err, AllProviderEndpointsDisabledError) {
			csm.blockProvider(ctx, providerAddress, BlockReasonAllEndpointsDisabled, true, epoch, BenchAfter(), 0, csm.GenerateReconnectCallback(providerSessions)) // reporting and blocking provider this epoch
		}
		return providerAddress, err
	}

	var endpointInfos []EndpointInfo
	lastError := fmt.Errorf("endpoints list is empty") // this error will happen if we had 0 endpoints
	for _, endpointAndConnection := range endpoints {
		err := func() error {
			connectCtx, cancel := context.WithTimeout(ctx, common.AverageWorldLatency)
			defer cancel()
			guid, found := utils.GetUniqueIdentifier(connectCtx)
			if !found {
				return utils.FormatError("probeProvider failed fetching unique identifier from context when it's set", nil)
			}
			if endpointAndConnection == nil ||
				endpointAndConnection.chosenEndpointConnection == nil ||
				endpointAndConnection.chosenEndpointConnection.Client == nil {
				// returned nil client in endpoint - this shouldn't happen for provider-relay endpoints
				// For direct RPC, we handle this case above
				providerSessions.Lock.Lock()
				defer providerSessions.Lock.Unlock()
				return utils.FormatError("returned nil client in endpoint", nil, utils.Attribute{Key: "provider", Value: providerAddress})
			}
			client := endpointAndConnection.chosenEndpointConnection.Client
			probeReq := &pairingtypes.ProbeRequest{
				Guid:         guid,
				SpecId:       csm.rpcEndpoint.ChainID,
				ApiInterface: csm.rpcEndpoint.ApiInterface,
			}
			var trailer metadata.MD
			relaySentTime := time.Now()
			metadataAdd := metadata.New(map[string]string{common.LB_UNIQUE_ID_HEADER: endpointAndConnection.chosenEndpointConnection.GetLbUniqueId()})
			connectCtx = metadata.NewOutgoingContext(connectCtx, metadataAdd)

			probeResp, err := client.Probe(connectCtx, probeReq, grpc.Trailer(&trailer))

			relayLatency := time.Since(relaySentTime)
			if err != nil {
				nodeURL := ""
				if endpointAndConnection.endpoint != nil {
					nodeURL = endpointAndConnection.endpoint.NetworkAddress
				}
				return utils.FormatError("probe call error", metrics.NodeError(err, providerAddress, nodeURL),
					utils.Attribute{Key: "provider", Value: providerAddress},
					utils.Attribute{Key: "endpoint", Value: metrics.NodeLogName(providerAddress, nodeURL)})
			}
			providerGuid := probeResp.GetGuid()
			if providerGuid != guid {
				return utils.FormatWarning("mismatch probe response", nil, utils.Attribute{Key: "provider", Value: providerAddress}, utils.Attribute{Key: "provider Guid", Value: providerGuid}, utils.Attribute{Key: "sent guid", Value: guid})
			}
			if probeResp.LatestBlock == 0 {
				return utils.FormatWarning("provider returned 0 latest block", nil, utils.Attribute{Key: "provider", Value: providerAddress}, utils.Attribute{Key: "sent guid", Value: guid})
			}

			endpointInfos = append(endpointInfos, EndpointInfo{
				Latency:  relayLatency,
				Endpoint: endpointAndConnection.endpoint,
			})
			// public address is a value that is not changing, so it's thread safe
			if DebugProbesEnabled() {
				utils.FormatDebug("Probed provider successfully", utils.Attribute{Key: "latency", Value: relayLatency}, utils.Attribute{Key: "provider", Value: providerSessions.PublicAddress})
			}
			return nil
		}()
		if err != nil {
			lastError = err
		}
	}

	if len(endpointInfos) == 0 {
		// no endpoints.
		return providerAddress, lastError
	}
	sort.Sort(EndpointInfoList(endpointInfos))
	providerSessions.sortEndpointsByLatency(endpointInfos)
	return providerAddress, nil
}

// probeDirectRPCEndpoints handles health checking for direct RPC endpoints (smart router mode).
// Unlike provider-relay endpoints which use gRPC Probe() calls, direct RPC endpoints
// are probed by checking the health status of their DirectRPCConnections.
// This avoids the "nil client" errors that occur when trying to use provider gRPC clients
// for endpoints that don't have them.
func (csm *SessionManager) probeDirectRPCEndpoints(
	providerSessions *ProviderSessions,
	providerAddress string,
) (address string, err error) {
	providerSessions.Lock.RLock()
	defer providerSessions.Lock.RUnlock()

	var usableEndpoints int
	var totalEndpoints int

	for _, endpoint := range providerSessions.Endpoints {
		if !endpoint.IsDirectRPC() {
			continue
		}

		totalEndpoints++

		// The relay path no longer gates on a per-socket health bit (a dead socket
		// fails the real relay, which feeds QoS via OnSessionFailure and trips the
		// endpoint.Enabled consecutive-failure backoff — both self-healing). So the
		// probe no longer reads connection health either. We still honour
		// endpoint.Enabled: a backup that hit MaxConsecutiveConnectionAttempts
		// consecutive refusals stays backed off and must not be optimistically
		// unblocked at epoch transition. Active
		// per-endpoint probing/recovery is handled by the chain tracker (Step 3).
		// Read Enabled through the synchronized accessor: the real prober (Topic D) writes this bit
		// under e.mu (RecordProbeVerdict), and an unsynchronized read here raced with it (F3). This
		// path no longer emits liveness metrics or QoS — it is only a race-free routability gate for
		// the epoch-transition unblock/reconnect callers; the prober owns direct-RPC liveness.
		// IsUsable, not IsEnabled: an endpoint held by a state reason (head-stalled, MAG-3986) is
		// as unroutable as a backed-off one, and treating it as routable here would let the
		// epoch-transition unblock release a provider whose every endpoint is stalled.
		if !endpoint.IsUsable() {
			utils.FormatDebug("Direct RPC endpoint is not usable, skipping probe",
				utils.LogAttr("provider", providerAddress),
				utils.LogAttr("endpoint", metrics.NodeLogName(providerAddress, endpoint.NetworkAddress)),
			)
			continue
		}
		// A ws/wss url is never sent a relay (ServesDirectRelays), so it never fails and stays
		// usable while every https url is off. Counting it here would release a provider that
		// fetchEndpointConnection just blocked for having no
		// relay-capable url left, on the very next reconnect or epoch probe (MAG-4285).
		if !endpoint.ServesDirectRelays() {
			continue
		}

		for _, conn := range endpoint.DirectConnections {
			if conn == nil {
				continue
			}

			usableEndpoints++

			if DebugProbesEnabled() {
				utils.FormatDebug("Direct RPC endpoint probe (no health gate)",
					utils.LogAttr("provider", providerAddress),
					utils.LogAttr("endpoint", metrics.NodeLogName(providerAddress, conn.GetURL())),
					utils.LogAttr("protocol", conn.GetProtocol()),
				)
			}
		}
	}

	if totalEndpoints == 0 {
		return providerAddress, fmt.Errorf("no direct RPC endpoints found for provider %s", providerAddress)
	}

	if usableEndpoints == 0 {
		return providerAddress, fmt.Errorf("no enabled direct RPC endpoints for provider %s", providerAddress)
	}

	// No per-connection latency is measured anymore (the old "latency" was just the
	// time to read an atomic bool). Report a nominal minimal latency for parity with
	// the provider-relay probe API.
	utils.FormatTrace("Direct RPC endpoints probe completed",
		utils.LogAttr("provider", providerAddress),
		utils.LogAttr("usableEndpoints", usableEndpoints),
		utils.LogAttr("totalEndpoints", totalEndpoints),
	)

	return providerAddress, nil
}

// csm needs to be locked here
// setValidAddressesToDefaultValue refills validAddresses from the pairing and drops the regular
// blocked list at once: the whole list for the default collection, and for an add-on or extension
// only the providers that serve it.
//
// route names who is doing it — the pool-empty last resort, an operator reset, or an epoch rebuild.
// The first two write one provider_unblocked per block they end, as a single release does, so a
// provider_blocked is answered whichever way the provider comes back (MAG-2599). The epoch rebuild
// writes none.
//
// Backup blocks are NOT touched here, so their reason records deliberately survive.
//
// With a non-empty addon or extensions the branch below APPENDS only the providers that serve them,
// so only those leave the blocked list. Releasing the rest as well left each of them neither valid
// nor blocked until the next pairing rebuild: out of routing even once healthy, out of the blocked
// count and the last-chance walk while still dead, and back in the pool at the next epoch with no
// block carried over (MAG-5078).
func (csm *SessionManager) setValidAddressesToDefaultValue(addon string, extensions []string, ctx context.Context, route ReleaseRoute) {
	released := csm.currentlyBlockedProviderAddresses
	stillBlocked := make([]string, 0)
	if addon != "" || len(extensions) > 0 {
		released = make([]string, 0, len(csm.currentlyBlockedProviderAddresses))
		for _, address := range csm.currentlyBlockedProviderAddresses {
			if provider := csm.pairing[address]; provider != nil && provider.IsSupportingAddon(addon) && provider.IsSupportingExtensions(extensions, ctx) {
				released = append(released, address)
			} else {
				stillBlocked = append(stillBlocked, address)
			}
		}
	}
	csm.currentlyBlockedProviderAddresses = stillBlocked
	// The list first, then the records: releaseBlockRecordLocked answers "is this provider still
	// blocked anywhere", and it has to see the store as it now is. A provider whose BACKUP block
	// still stands keeps its record — deleting it here would leave a genuinely blocked provider with
	// no reason, absent from the gauge, and eventually released with no log line.
	for index, address := range released {
		record, hadRecord := csm.releaseBlockRecordLocked(address, false)
		// Same reset the per-provider release and the operator reset perform: a provider that
		// came back through this drain used to keep its redemption flag, so every later failure
		// read as a second-chance attempt and never re-blocked it until a success landed.
		//
		// Not on ReleaseEpochRebuild: UpdateAllProviders re-blocks every carried-over provider
		// right after this drain, so none of them is back in rotation. The failed-provider
		// readmit and /debug/reset-pairing rebuild in the same epoch with the same session
		// objects, and clearing the flag there erases a redemption still in flight, whose
		// success (OnSessionDone) would then not return the provider to rotation.
		if provider := csm.pairing[address]; provider != nil && route != ReleaseEpochRebuild {
			provider.atomicWriteBlockedStatus(BlockedProviderSessionUnusedStatus)
		}
		// ReleaseEpochRebuild is not a decision about any of these providers: UpdateAllProviders
		// drains the list and then immediately re-blocks whatever carried over, so a release line
		// there claims a recovery that did not happen. The epoch's genuine releases are logged per
		// provider by checkAndUnblockHealthyReBlockedProviders.
		//
		// blocked_count is what a single release reports, the blocks standing once this provider is
		// back: the list is already drained, so the entries of released still to come are added.
		if hadRecord && route != ReleaseEpochRebuild {
			csm.logProviderReleased(address, record, route, csm.blockedTotalLocked()+len(released)-1-index)
		}
	}
	if addon == "" && len(extensions) == 0 {
		csm.validAddresses = make([]string, len(csm.pairingAddresses))
		index := 0
		for _, provider := range csm.pairingAddresses {
			csm.validAddresses[index] = provider
			index++
		}
	} else {
		// check if one of the pairing addresses supports the addon
	addingToValidAddresses:
		for _, provider := range csm.pairingAddresses {
			supportsAddon := csm.pairing[provider].IsSupportingAddon(addon)
			supportsExtensions := csm.pairing[provider].IsSupportingExtensions(extensions, ctx)

			utils.FormatTrace("[Archive Debug] Provider filtering check",
				utils.LogAttr("providerAddress", provider),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensions),
				utils.LogAttr("supportsAddon", supportsAddon),
				utils.LogAttr("supportsExtensions", supportsExtensions),
				utils.LogAttr("GUID", ctx))

			if supportsAddon && supportsExtensions {
				for _, validAddress := range csm.validAddresses {
					if validAddress == provider {
						// it exists, no need to add it again
						continue addingToValidAddresses
					}
				}
				// get here only it found a supporting provider that is not valid
				utils.FormatTrace("[Archive Debug] Adding provider to valid addresses",
					utils.LogAttr("providerAddress", provider),
					utils.LogAttr("GUID", ctx))
				csm.validAddresses = append(csm.validAddresses, provider)
			} else {
				utils.FormatTrace("[Archive Debug] Provider filtered out",
					utils.LogAttr("providerAddress", provider),
					utils.LogAttr("reason", "does not support addon or extensions"),
					utils.LogAttr("GUID", ctx))
			}
		}
		csm.RemoveAddonAddresses(addon, extensions) // refresh the list
		csm.addonAddresses[NewRouterKey(append(extensions, addon)).String()] = csm.CalculateAddonValidAddresses(addon, extensions, ctx)
	}
}

// poolInventory is a snapshot of the state that explains an empty selectable pool, taken once
// under a single RLock so every line reporting it agrees. Reading the fields one at a time across
// separate locks would let a concurrent UpdateAllProviders land between them, and the resulting
// line would describe a state that never existed.
type poolInventory struct {
	pairingSize       int
	validCount        int
	blockedCount      int
	backupPoolSize    int
	lastPairingUpdate time.Time

	// capable counts pairing members that could serve THIS request — they pass the same
	// addon/extension predicates the selectable set is built from — and capableBlocked how many of
	// those are currently blocked.
	//
	// These exist because validCount cannot answer the question. validCount is the DEFAULT
	// collection's size, while the emptiness that brings us here is addon-scoped, so comparing them
	// is apples to oranges: a pairing of five with one archive provider that is blocked and four
	// that never served archive has validCount=4 and reports "the addon filtered everything out",
	// when the truth is that the single archive-capable provider is blocked. Scoping the counts to
	// the request is what makes the reason survive contact with an addon.
	capable        int
	capableBlocked int

	// generation is the pairing generation this snapshot was taken at, carried here rather than
	// read separately so the throttle key and the counts it guards describe the same instant.
	generation uint64
}

// snapshotPoolInventory reads the pool state for the diagnostic lines, scoped to the request that
// found the pool empty. Callers MUST NOT hold csm.lock — this takes the read lock itself, and takes
// it once so every field describes the same instant.
func (csm *SessionManager) snapshotPoolInventory(addon string, extensions []string, ctx context.Context) poolInventory {
	csm.lock.RLock()
	defer csm.lock.RUnlock()

	blocked := make(map[string]struct{}, len(csm.currentlyBlockedProviderAddresses))
	for _, address := range csm.currentlyBlockedProviderAddresses {
		blocked[address] = struct{}{}
	}

	inventory := poolInventory{
		pairingSize:       len(csm.pairingAddresses),
		validCount:        len(csm.validAddresses),
		blockedCount:      len(csm.currentlyBlockedProviderAddresses),
		backupPoolSize:    len(csm.backupProviders),
		lastPairingUpdate: csm.lastPairingUpdate,
		generation:        csm.pairingGeneration,
	}

	// Same predicates CalculateAddonValidAddresses filters on, so "capable" means exactly "would
	// have been selectable had it not been blocked".
	for _, address := range csm.pairingAddresses {
		provider, ok := csm.pairing[address]
		if !ok || provider == nil {
			continue
		}
		if !provider.IsSupportingAddon(addon) || !provider.IsSupportingExtensions(extensions, ctx) {
			continue
		}
		inventory.capable++
		if _, isBlocked := blocked[address]; isBlocked {
			inventory.capableBlocked++
		}
	}
	return inventory
}

// reason names WHY the selectable pool is empty, in the same kebab-case vocabulary as
// BlockReason and EndpointDisableReason. The distinction is the whole point of the line: the causes
// below are investigated in different places, and the empty pool they produce looks identical.
//
//	pairing-empty        nothing was ever registered for this chain — the provider failed startup
//	                     verification, or the epoch rebuilt with an empty list. Not a routing problem.
//	addon-filtered       members are registered, and not one of them serves this addon/extension.
//	                     A spec or config problem; no amount of routing recovers it.
//	no-usable-endpoints  the request asks for the default collection, which every provider serves by
//	                     definition, yet nothing is capable — the only predicate left is having at
//	                     least one endpoint, so these providers registered with none.
//	all-blocked          every member that COULD serve this request is blocked. A routing problem,
//	                     and the block reasons (MAG-2599) say which.
//
// Every branch keys on capable/capableBlocked, which are scoped to this request. Keying on
// validCount instead — as this did before — compares the default collection's size against an
// addon-scoped emptiness, and the two mislabels that produces are exact mirror images: testing
// blockedCount first called a filtered pool "all-blocked", and testing validCount first called a
// blocked pool "addon-filtered". Neither is fixed by reordering; both are fixed by counting the
// providers that could actually have served.
func (inv poolInventory) reason(addon string, extensions []string) string {
	switch {
	case inv.pairingSize == 0:
		return "pairing-empty"
	case inv.capable == 0 && (addon != "" || len(extensions) > 0):
		return "addon-filtered"
	case inv.capable == 0:
		return "no-usable-endpoints"
	case inv.capableBlocked >= inv.capable:
		return "all-blocked"
	default:
		// Providers that can serve this request exist and are not all blocked, yet nothing was
		// selectable. Not a shape we model — name it rather than borrow one of the above.
		return "unspecified"
	}
}

// logPoolEmpty reports that nothing is selectable, and why. It is the one place the pool-empty
// vocabulary is rendered, so the call sites in releaseBlockedProvidersIfPoolEmpty cannot drift into
// describing the same state differently.
//
// The first report for a given pairing generation and reason goes to WARN; every repeat until one
// of those changes goes to DEBUG. An empty pool is a property of the pairing, and the pairing does
// not change between relays — a chain whose providers all failed startup verification stays empty
// indefinitely, and this runs on every relay (more than once per relay, per GetSessions' retry
// cascade). Reporting it per-relay at WARN would turn a permanent state into a sustained alert
// stream, which is the log-flood this whole change set exists to reduce, only at a level alerts
// fire on. Throttling on the generation means a genuinely new outage still warns immediately.
//
// Callers MUST NOT hold csm.lock: the inventory is snapshotted separately, and this takes
// poolEmptyReportMu.
func (csm *SessionManager) logPoolEmpty(ctx context.Context, inventory poolInventory, addon string, extensions []string) {
	why := inventory.reason(addon, extensions)

	csm.poolEmptyReportMu.Lock()
	generation := inventory.generation
	firstForThisPairing := !csm.poolEmptyReportedEver ||
		csm.poolEmptyReportedGen != generation ||
		csm.poolEmptyReportedWhy != why
	if firstForThisPairing {
		csm.poolEmptyReportedEver = true
		csm.poolEmptyReportedGen = generation
		csm.poolEmptyReportedWhy = why
	}
	csm.poolEmptyReportMu.Unlock()

	// The first report is the declared provider_pool_empty event, written at every level; repeats
	// stay debug narrative without the event.
	report := utils.FormatDebug
	if firstForThisPairing {
		report = func(description string, attributes ...utils.Attribute) error {
			return utils.FormatEvent(utils.LOG_WARN, EventProviderPoolEmpty, description, nil, append(csm.lifecycleAttrs(""), attributes...)...)
		}
	}

	report("provider pool empty",
		utils.LogAttr("reason", why),
		utils.LogAttr("repeat", !firstForThisPairing),
		utils.LogAttr("pairing_generation", generation),
		utils.LogAttr("capable", inventory.capable),
		utils.LogAttr("capable_blocked", inventory.capableBlocked),
		utils.LogAttr("spec", csm.rpcEndpoint.Key()),
		utils.LogAttr("pairing_size", inventory.pairingSize),
		utils.LogAttr("valid", inventory.validCount),
		utils.LogAttr("blocked", inventory.blockedCount),
		utils.LogAttr("backup_pool", inventory.backupPoolSize),
		utils.LogAttr("last_pairing_update", formatPairingUpdateTime(inventory.lastPairingUpdate)),
		utils.LogAttr("addon", addon),
		utils.LogAttr("extensions", extensions),
		utils.LogAttr("GUID", ctx),
	)
}

// formatPairingUpdateTime renders the last pairing rebuild for the log. The zero value means
// UpdateAllProviders has not run yet, which is a genuinely different state from "rebuilt long ago".
func formatPairingUpdateTime(at time.Time) string {
	return utils.FormatUTCRFC3339(at, "never")
}

// diffAddressSets reports how membership changed between two provider-address sets. Every result
// is sorted so the log line is stable across epochs — the inputs come from Go map iteration, whose
// order is deliberately randomised, and an unsorted line would read as churn on every epoch even
// when nothing moved.
func diffAddressSets(previous, current []string) (added, removed, carriedOver []string) {
	previousSet := make(map[string]struct{}, len(previous))
	for _, address := range previous {
		previousSet[address] = struct{}{}
	}
	currentSet := make(map[string]struct{}, len(current))
	for _, address := range current {
		currentSet[address] = struct{}{}
	}
	// Non-nil empties. The log renders nil and empty identically (both ""), so this is for the
	// callers: a returned slice is always safe to range over and append to.
	added, removed, carriedOver = []string{}, []string{}, []string{}
	for _, address := range current {
		if _, existed := previousSet[address]; existed {
			carriedOver = append(carriedOver, address)
		} else {
			added = append(added, address)
		}
	}
	for _, address := range previous {
		if _, kept := currentSet[address]; !kept {
			removed = append(removed, address)
		}
	}
	sort.Strings(added)
	sort.Strings(removed)
	sort.Strings(carriedOver)
	return added, removed, carriedOver
}

// PairingEpoch returns the epoch actually installed in the serving session manager.
func (csm *SessionManager) PairingEpoch() uint64 { return csm.atomicReadCurrentEpoch() }

func (csm *SessionManager) atomicWriteCurrentEpoch(epoch uint64) {
	atomic.StoreUint64(&csm.currentEpoch, epoch)
}

// reads cs.currentEpoch atomically
func (csm *SessionManager) atomicReadCurrentEpoch() (epoch uint64) {
	return atomic.LoadUint64(&csm.currentEpoch)
}

func (csm *SessionManager) atomicReadNumberOfResets() (resets uint64) {
	return atomic.LoadUint64(&csm.numberOfResets)
}

// resetValidAddresses releases the blocked list, refills validAddresses from the pairing, and
// increments numberOfResets.
//
// didReset reports whether this call actually did that. The re-verify below can find the pool
// already refilled — an epoch tick landing while we waited for the write lock — in which case this
// is a no-op, and a caller that assumed otherwise would credit that epoch's recovery to a reset
// that never ran. Returning the fact is what lets the caller describe what it actually did.
//
// The outcome is reported by the single caller, releaseBlockedProvidersIfPoolEmpty, not here: that
// frame holds the pool inventory and the request GUID, so it can name the cause and attribute it to
// a chain and a relay.
func (csm *SessionManager) resetValidAddresses(addon string, extensions []string) (didReset bool) {
	csm.lock.Lock() // lock write
	defer csm.lock.Unlock()
	if len(csm.getValidAddresses(addon, extensions, context.Background())) == 0 { // re verify it didn't change while waiting for lock.
		csm.setValidAddressesToDefaultValue(addon, extensions, context.Background(), ReleasePoolEmpty)
		csm.numberOfResets += 1
		didReset = true
	}
	return didReset
}

func (csm *SessionManager) cacheAddonAddresses(addon string, extensions []string, ctx context.Context) []string {
	// Clone extensions to avoid mutating / aliasing the caller's backing array via append.
	routerKey := NewRouterKey(append(slices.Clone(extensions), addon))
	routerKeyString := routerKey.String()

	// OPTIMIZATION: Double-check locking pattern to reduce contention
	// First, try with read lock (allows concurrent readers)
	csm.lock.RLock()
	if csm.addonAddresses != nil {
		if cached, ok := csm.addonAddresses[routerKeyString]; ok && cached != nil {
			// Cache hit - return immediately with read lock (fast path)
			csm.lock.RUnlock()
			return cached
		}
	}
	csm.lock.RUnlock()

	// Cache miss - need to write, acquire write lock
	csm.lock.Lock()
	defer csm.lock.Unlock()

	// Double-check: re-verify after acquiring write lock
	// Another goroutine may have populated the cache while we waited
	if csm.addonAddresses != nil {
		if cached, ok := csm.addonAddresses[routerKeyString]; ok && cached != nil {
			return cached
		}
	} else {
		csm.addonAddresses = make(map[string][]string)
	}

	// Actually need to populate the cache.
	// Note: CalculateAddonValidAddresses assumes the CSM is at least RLocked; holding the write lock is fine.
	result := csm.CalculateAddonValidAddresses(addon, extensions, ctx)
	csm.addonAddresses[routerKeyString] = result
	return result
}

// releaseCouldServeThisRequest reports whether releasing the blocked list could hand THIS request a
// provider it has not already tried. A release refills validAddresses from the whole pairing pool,
// so the question is whether any of those providers is absent from this request's ignored set, able
// to serve the addon and extensions asked for, and has a url a relay can use (inRotation, MAG-4737):
// a released provider with none is handed out, found undialable and blocked again, and the last
// chance lends it anyway.
//
// When the answer is no, releasing cannot rescue the request and only destroys standing state that
// every other relay depends on. That happens whenever the pool empties *during* a request rather
// than before it: each provider is blocked as it fails, and by the time the last one goes the
// request has already tried them all.
//
// selectedProvider narrows "any of those providers" to the one the request pinned, and is the
// difference between a release that rescues the request and one that only destroys state. A pinned
// request can only ever be handed the provider its pin resolves to, so the question becomes whether
// a release would let the pin resolve to a provider this request has not tried. The pinned path
// reaches this guard when the name is not in the pairing at all, when it is in the pairing but
// blocked, when it is in the pairing but cannot serve this addon, or when it folds onto more than
// one address. A release fixes the blocked case, and an ambiguous pin whose exact spelling is among
// the addresses it restores. It fixes nothing else. Without the narrowing the guard answered on the
// strength of some OTHER provider being available, which is a fact a pinned request can never use:
// it released every blocked provider for every other relay and then failed anyway.
//
// The same fact bounds what a pinned request may release, so the provider its pin resolves to is
// returned as pinned: releaseBlockedProvidersIfPoolEmpty returns that one provider to the pool and
// no other (MAG-4731).
func (csm *SessionManager) releaseCouldServeThisRequest(ignored map[string]struct{}, addon string, extensions []string, selectedProvider string, ctx context.Context) (pinned string, couldServe bool) {
	csm.lock.RLock()
	defer csm.lock.RUnlock()

	// The same predicates CalculateAddonValidAddresses filters on, so "capable" means exactly
	// "selectable for this request once a release has put it back".
	capable := func(address string) bool {
		provider, ok := csm.pairing[address]
		return ok && provider != nil && provider.IsSupportingAddon(addon) && provider.IsSupportingExtensions(extensions, ctx)
	}

	if selectedProvider != "" {
		// A name that spells a backup exactly is that backup's (MAG-6802), and a release brings back
		// primaries only: it cannot serve a pin on a blocked backup, and must not release the
		// primary whose name differs from it only in case.
		if _, backup := csm.backupProviders[selectedProvider]; backup {
			return "", false
		}
		// A name that spells no provider exactly and matches one in each tier by case is refused by
		// selection as matching more than one, so a release cannot serve it either: without this the
		// primary of the two was released and answered.
		if len(csm.caseTwinsAcrossTiersLocked(selectedProvider)) > 0 {
			return "", false
		}
		// A release refills the pool with the capable pairing addresses, so resolve the pin against
		// those, the way getValidProviderAddresses will resolve it once the pool is back. An exact
		// spelling wins and a single case-insensitive match is accepted. A name that is not there,
		// or one that folds onto several addresses with no exact spelling among them, resolves to
		// nothing after any release too, so releasing could not serve this request.
		var candidates []string
		for _, address := range csm.pairingAddresses {
			if capable(address) {
				candidates = append(candidates, address)
			}
		}
		resolved, _ := resolveSelectedProviderAddress(selectedProvider, candidates)
		if resolved == "" {
			return "", false
		}
		// Looked up by the resolved address exactly, as selection does: a pin this request has
		// already tried fails as already-failed after a release, whatever its case-twin looks like.
		if _, alreadyTried := ignored[resolved]; alreadyTried {
			return "", false
		}
		// A release puts a provider back in selection, not in service. When none of its urls can
		// take a relay (inRotation, the rule the blocked gauge and the last-chance walk read) this
		// request is handed it, finds nothing to dial and blocks it again on the spot, failing as it
		// would have anyway. Meanwhile a dead provider sat in the pool where a new sticky session
		// could claim it fleet-wide (MAG-4731), and every request the session sent reset its node's
		// block and logged both edges.
		if !csm.pairing[resolved].inRotation() {
			return "", false
		}
		return resolved, true
	}

	// The unpinned release asks the same question of every candidate (MAG-4737). A blocked provider
	// with no usable url cannot serve this request through a release: selection would hand it out,
	// find nothing to dial and block it again on the spot, and the last chance would then lend it
	// anyway. So the release is withheld and the walk lends it directly, without the release and
	// re-block every request used to log while a lone provider stayed head-stalled or switched off.
	// A blocked provider whose url is usable again (a stale block) is still released.
	for _, address := range csm.pairingAddresses {
		if _, alreadyTried := ignored[address]; alreadyTried {
			continue
		}
		if capable(address) && csm.pairing[address].inRotation() {
			return "", true
		}
	}
	return "", false
}

// releaseBlockedProvidersIfPoolEmpty releases the standing blocked list and retries selection once,
// as the last resort of the failover cascade. A pinned request releases only the provider it pinned.
//
// Two guards, and both matter. The pool must be genuinely empty: the errors that bring us here also
// cover "every valid address is already ignored by this request", which is ordinary retry
// exhaustion, and releasing on that would let one retried relay wipe the blocked list for every
// other relay in the process. And the release must be able to help the request making it — see
// releaseCouldServeThisRequest — because GetSessions runs this chain more than once per relay, so a
// request whose providers are blocked one by one arrives here a second time with nothing left to
// try. Releasing then leaves the pool looking healthy while nothing in it can serve.
//
// Returns ok=false when nothing was released, or when the retry after a release still found nothing.
func (csm *SessionManager) releaseBlockedProvidersIfPoolEmpty(ctx context.Context, wantedProviderNumber int, tempIgnoredProviders *ignoredProviders, cuNeededForSession uint64, requestedBlock int64, addon string, extensionNames []string, relayRoute *RelayRoute, stateful uint32, virtualEpoch uint64, stickiness string, selectedProvider string, minGroups, perGroupTarget int) (SessionWithProviderMap, bool) {
	if len(csm.cacheAddonAddresses(addon, extensionNames, ctx)) != 0 {
		return nil, false
	}

	// Inventory of the pool, taken BEFORE the guard below rather than after it. The guard declines
	// the release for an empty pairing too — its loop over pairingAddresses never executes, so it
	// returns false — and that return is the one shape this whole line exists to report. Taking the
	// snapshot after the guard put the diagnosis on the far side of the branch that swallows it.
	inventory := csm.snapshotPoolInventory(addon, extensionNames, ctx)

	pinned, couldServe := csm.releaseCouldServeThisRequest(tempIgnoredProviders.providers, addon, extensionNames, selectedProvider, ctx)
	if !couldServe {
		// A declined release is usually ordinary retry exhaustion: this request has already tried
		// every provider, releasing rescues nothing, and that stays at DEBUG.
		//
		// It is not always that, and the discriminator is whether this request tried anything — NOT
		// whether the pairing is empty. releaseCouldServeThisRequest returns false for every
		// structural emptiness too: an empty pairing, a pairing where nothing serves the requested
		// addon, and a pairing whose members registered with no endpoints (IsSupportingExtensions
		// is false for a zero-endpoint provider, so it fails the capability test even for the
		// default collection). In all three nothing was tried, and "every provider has already been
		// tried" is not merely unhelpful, it is false — the request tried nothing. Keying on
		// pairingSize rescued only the first of the three and left the other two on the false line.
		//
		// A pinned request is none of that, so it is answered first. Both lines below describe the
		// pool, and for a pin the pool is not the finding — the named provider is. It stays at DEBUG
		// because the loud signal already exists: getValidProviderAddresses logged the pin itself at
		// ERROR before this chain was ever entered.
		if selectedProvider != "" {
			utils.FormatDebug("no release can serve this pinned provider, leaving the blocked list standing",
				utils.LogAttr("selectedProvider", selectedProvider),
				// The pin is the finding, but the pool state is why we were called at all, and this
				// is the branch that would otherwise swallow it: an all-pinned deployment would
				// never report an all-blocked pool. It rides along here rather than on a second
				// line, which is also what stops the snapshot above being taken for nothing.
				utils.LogAttr("reason", inventory.reason(addon, extensionNames)),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensionNames),
				utils.LogAttr("GUID", ctx))
			return nil, false
		}
		if len(tempIgnoredProviders.providers) == 0 {
			csm.logPoolEmpty(ctx, inventory, addon, extensionNames)
			return nil, false
		}
		utils.FormatDebug("every provider has already been tried by this request, leaving the blocked list standing",
			utils.LogAttr("addon", addon), utils.LogAttr("extensions", extensionNames), utils.LogAttr("GUID", ctx))
		return nil, false
	}

	csm.logPoolEmpty(ctx, inventory, addon, extensionNames)

	// A pinned request is answered by the provider its pin resolves to or by nothing, so that one
	// provider is all a release on its behalf returns. Releasing the whole list put every OTHER
	// blocked provider back in the pool, dead or not, undoing the outage for every other relay: a
	// new sticky session could be claimed to a dead one fleet-wide and fail on it until the claim
	// expired, two epochs later (MAG-4731).
	didReset := false
	if pinned != "" {
		csm.validateAndReturnBlockedProviderToValidAddressesList(pinned, ReleasePoolEmpty)
	} else {
		didReset = csm.resetValidAddresses(addon, extensionNames)
	}

	// The reset refills validAddresses straight from the pairing, so it can only restore what the
	// pairing holds. With an empty pairing it is a no-op — and the line that used to report this
	// said "RESET COMPLETED" at INFO either way, which reads as recovery precisely when none
	// happened. Report the two outcomes as the different events they are.
	restored := len(csm.cacheAddonAddresses(addon, extensionNames, ctx))
	switch {
	case pinned != "":
		// Not a reset, so none of the lines below describes it: the release above logged the one
		// provider it returned.
	case !didReset:
		// The re-verify inside resetValidAddresses found the pool already refilled, so this call
		// released nothing. Whatever repopulated it — an epoch tick that landed while we waited for
		// the write lock — is not ours to claim, and "pool reset restored providers" would credit
		// this request with a recovery it did not perform.
		utils.FormatDebug("pool refilled before the reset ran, nothing released",
			utils.LogAttr("selectable", restored),
			utils.LogAttr("spec", csm.rpcEndpoint.Key()),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensionNames),
			utils.LogAttr("GUID", ctx),
		)
	case restored == 0:
		// Re-snapshot. The reset cleared the blocked list and refilled validAddresses, so the
		// pre-reset reason no longer describes the state we are in — reusing it would report
		// all-blocked for a pool whose blocked list was just released and which still came up
		// empty, naming the one cause the reset has already ruled out.
		afterReset := csm.snapshotPoolInventory(addon, extensionNames, ctx)
		utils.FormatWarning("pool reset recovered no providers", nil,
			utils.LogAttr("reason", afterReset.reason(addon, extensionNames)),
			utils.LogAttr("spec", csm.rpcEndpoint.Key()),
			utils.LogAttr("pairing_size", afterReset.pairingSize),
			// Named for its provenance: this count comes from the pre-reset snapshot, while the
			// reason and size beside it come from the post-reset one. Two snapshots on one line is
			// unavoidable here — the whole point is to contrast before with after — but a reader
			// must not take them for one instant.
			utils.LogAttr("blocked_before_reset", inventory.blockedCount),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensionNames),
			utils.LogAttr("GUID", ctx),
		)
	default:
		utils.FormatInfo("pool reset restored providers",
			utils.LogAttr("restored", restored),
			utils.LogAttr("blocked_before_reset", inventory.blockedCount),
			utils.LogAttr("spec", csm.rpcEndpoint.Key()),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensionNames),
			utils.LogAttr("GUID", ctx),
		)
	}

	sessionWithProviderMap, err := csm.getValidProviderSessions(ctx, wantedProviderNumber, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, stickiness, selectedProvider, minGroups, perGroupTarget)
	if err != nil {
		return nil, false
	}

	utils.FormatDebug("Successfully got session after releasing the blocked provider list", utils.LogAttr("GUID", ctx))
	return sessionWithProviderMap, true
}

func (csm *SessionManager) getSessionWithProviderOrError(ctx context.Context, wantedProviderNumber int, usedProviders UsedProvidersInf, tempIgnoredProviders *ignoredProviders, cuNeededForSession uint64, requestedBlock int64, addon string, extensionNames []string, relayRoute *RelayRoute, stateful uint32, virtualEpoch uint64, stickiness string, selectedProvider string, minGroups, perGroupTarget int, includeBackups bool) (sessionWithProviderMap SessionWithProviderMap, err error) {
	sessionWithProviderMap, err = csm.getValidProviderSessions(ctx, wantedProviderNumber, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, stickiness, selectedProvider, minGroups, perGroupTarget)
	if err != nil {
		if errors.Is(err, PairingListEmptyError) {
			// A write with every primary of its route ejected is not served by the fallback chain
			// below: its one broadcast goes to every backup and every ejected primary (MAG-5232).
			if csm.writeBroadcastsPastEjectedPrimaries(ctx, stateful, selectedProvider, stickiness, tempIgnoredProviders, addon, extensionNames) {
				return csm.everyPrimaryEjectedWriteBroadcast(ctx, tempIgnoredProviders, cuNeededForSession, addon, extensionNames, relayRoute, virtualEpoch, usedProviders)
			}
			// Emergency fallback chain, in order: backup providers, then releasing the standing
			// blocked list, then the blocked providers themselves, for maximum availability.
			if len(csm.backupProviders) > 0 {
				utils.FormatDebug("No regular providers available, trying backup providers", utils.LogAttr("GUID", ctx))
				// try to get a session from the backup providers. Every primary is gone, so
				// includeBackups (max-participants: all, MAG-2783) asks for the full
				// wantedProviderNumber here instead of the usual single emergency spare — with
				// zero primaries, backups are the ENTIRE participant set, not a top-up.
				backupWanted := 1
				if includeBackups {
					backupWanted = wantedProviderNumber
				}
				sessionWithProviderMap, err = csm.getValidProviderSessionsFromBackupProviderList(ctx, backupWanted, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, virtualEpoch, usedProviders)
				if err == nil {
					// backup providers succeeded, return the session
					utils.FormatDebug("Successfully got session from backup providers", utils.LogAttr("GUID", ctx))
					return sessionWithProviderMap, nil
				}
				// backup providers failed, continue to the standing-bench release
				utils.FormatDebug("Backup providers failed, releasing the blocked provider list", utils.LogAttr("error", err.Error()), utils.LogAttr("GUID", ctx))
			}

			// A cross-validated request ends the cascade here (MAG-2785). Both steps below serve
			// it from providers the router has blocked: the release returns the whole blocked list
			// to the pool and selects from it, and the last chance hands the request a blocked
			// provider outright, group-blind. Either way that provider's answer is counted as a
			// vote, so the quorum would vouch for an answer from a provider the router has stopped
			// trusting. The request comes back short instead, and the caller fails it as
			// insufficient-capacity. It returns PairingListEmptyError whatever the backup tier
			// answered, because that is what the caller reads as running out of providers.
			if tempIgnoredProviders.crossValidation {
				return nil, utils.FormatDebugErr("cross-validation is never served from a blocked provider, selection ends short", PairingListEmptyError, utils.LogAttr("GUID", ctx))
			}

			// Every primary is blocked and backup could not serve either, so release the standing
			// blocked list and give the primaries one more chance. This used to run at the top of
			// every GetSessions, which refilled validAddresses before the backup tier was ever
			// consulted — so backup was unreachable via this path, and the block never held for
			// longer than a single request. Running it here is what lets "every primary is blocked"
			// actually mean "serve backup".
			if released, ok := csm.releaseBlockedProvidersIfPoolEmpty(ctx, wantedProviderNumber, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, stickiness, selectedProvider, minGroups, perGroupTarget); ok {
				return released, nil
			}

			// try to recover a session from the currently blocked providers
			var errOnRetry error
			sessionWithProviderMap, errOnRetry = csm.tryGetProviderSessionsFromBlockedProviderList(ctx, wantedProviderNumber, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, usedProviders)
			if errOnRetry != nil {
				utils.FormatDebug("All providers failed (regular, backup, and blocked)", utils.LogAttr("GUID", ctx))
				return nil, errOnRetry
			}
			utils.FormatDebug("Successfully got session from blocked providers", utils.LogAttr("GUID", ctx))
		} else if errors.Is(err, SelectedProviderUnavailableError) {
			// A pinned request must never fall through to a provider the caller did not ask for, so
			// neither the backup tier nor the blocked-provider walk applies here (a header naming a
			// usable backup was served by it in selection, MAG-6802). But an empty pool
			// still has to give the pinned provider back, as the old top-of-GetSessions reset did:
			// without this, router-select-provider stops resolving the moment every provider is
			// blocked, even though the pinned provider is sitting in that blocked list. Only that
			// provider comes back; the rest of the list stands (MAG-4731).
			if released, ok := csm.releaseBlockedProvidersIfPoolEmpty(ctx, wantedProviderNumber, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, stickiness, selectedProvider, minGroups, perGroupTarget); ok {
				return released, nil
			}
			return nil, err
		} else {
			return nil, err
		}
		// if we got here we managed to get a sessionWithProviderMap
	}
	return sessionWithProviderMap, nil
}

// GetSessions will return a session, given cu needed for that session.
// The user can also request specific providers to not be included in the search for a session.
// selectedProvider allows forcing selection of a specific provider by address (smartrouter only).
// GetSessionsOptions carries optional cross-validation selection hints for GetSessions.
const (
	// groupBlindMinGroups / groupBlindPerGroupTarget request provider selection with NO cross-validation
	// group-diversity fan-out: providers are chosen purely by QoS. This is the default for the many
	// non-cross-validation callers, and the deliberate mode for the emergency blocked-provider fallback —
	// the downstream diversity / per-group gate still enforces any real requirement, so a non-diverse
	// fallback fails rather than under-validates.
	groupBlindMinGroups      = 1
	groupBlindPerGroupTarget = 1
)

type GetSessionsOptions struct {
	// PreferredProvider routes the request to this provider when selection could hand it the
	// request right now (usablePreferredProvider), and leaves the request to ordinary selection
	// when it could not. Unlike a header pin it is the router's preference rather than the caller's
	// demand: it never fails a request, never releases the blocked list, never outranks the caller's
	// router-select-provider or router-stickiness, and is ignored under a group-diversity policy. It may
	// name a backup, as a header pin may (MAG-6802). Read-your-writes pins use it (MAG-4032).
	PreferredProvider string
	// MinGroups > 1 makes selection fan out across at least this many distinct provider groups so a
	// group-diversity cross-validation policy can be satisfied. Default 0/1 means group-blind selection.
	MinGroups int
	// PerGroupTarget > 1 makes selection front-load up to this many providers from EACH of the MinGroups
	// groups (highest-QoS within the group) before filling the rest by QoS. Set to the per-group quorum's
	// agreement threshold so each group can independently reach its internal quorum; default 0/1 keeps the
	// one-provider-per-group behavior (group-blind fill).
	PerGroupTarget int
	// InternalPath is the internal path of the api collection this relay
	// resolved to ("/v2", "/P", or "" for a spec's root collection). Endpoint
	// selection matches on it EXACTLY, because in direct mode the path lives in
	// the upstream URL: a chain serving two API versions over two node-urls
	// (TON's toncenter v2 + tonindex v3) has one endpoint per version, and
	// dialing the wrong one returns that vendor's 404 as if it were an answer.
	//
	// nil — not "" — is the "no collection to match on" case (probes, tests),
	// which leaves selection unfiltered. "" is a real path: a chain that
	// enables a root collection alongside versioned ones (STRK) must keep its
	// root traffic on the root url.
	InternalPath *string
	// Method is the name of the api this relay resolved to, as the spec names it. Endpoint
	// selection keeps it off a url whose `methods` list does not name it, and sends it only to
	// the urls whose list does when one of them can take the request (Endpoint.Methods,
	// MAG-5667). "" matches on nothing, so probes and tests stay unfiltered.
	Method string
	// SelectedProviderMayFailOver says the request's router-select-provider came with
	// router-select-provider-allow-retry: true, so the selection is a first choice and not a strict
	// pin (relaycore.PinnedByDirectives). A selected provider with no url for Method in its config
	// is passed over and the request goes to the rest of the pool. Without it, selection refuses
	// that provider as unavailable.
	SelectedProviderMayFailOver bool
	// IncludeBackups makes selection top up a primary-only shortfall from the backup tier, up to
	// wantedProviderNumber, instead of treating backups as the emergency-only fallback they are for
	// every other request (MAG-2783's max-participants: all). Default false preserves today's
	// behavior exactly: backups are only ever tried when the primaries return zero candidates.
	IncludeBackups bool
	// CrossValidation marks a cross-validated request (MAG-2785). A quorum is only as good as the
	// providers it is drawn from, so when selection runs out of providers such a request does not
	// end the failover cascade the way every other request does: it neither releases the blocked
	// list nor takes the last chance on a blocked provider. It comes back short instead, and the
	// caller fails it as insufficient-capacity. The backup tier is not part of this: it is
	// consulted as for any request.
	CrossValidation bool
	// RequiredBlock, when positive, is a block every provider the request goes to must hold
	// (MAG-2786). Selection sets aside, for this request, every primary and backup whose last known
	// block is below it (ProviderOptimizer.KnownBelowBlock, unless one of its urls has been seen at
	// or above it: endpointTipReaches), so a provider that holds it is chosen instead, and selection
	// runs out of providers rather than settle for one that does not. A provider whose block is
	// unknown stays eligible. Cross-validation sets it; the blocked-provider
	// fallback does not read it, and a cross-validated request never reaches that fallback.
	RequiredBlock int64
}

func (csm *SessionManager) GetSessions(ctx context.Context, wantedProviderNumber int, cuNeededForSession uint64, usedProviders UsedProvidersInf, requestedBlock int64, addon string, extensions []*spectypes.Extension, stateful uint32, virtualEpoch uint64, stickiness string, selectedProvider string, opts ...GetSessionsOptions) (
	sessionMap SessionsMap, errRet error,
) {
	// minGroups > 1 (cross-validation group diversity) makes selection fan out across distinct provider
	// groups. Variadic so the many existing non-cross-validation callers are unchanged.
	minGroups := groupBlindMinGroups
	perGroupTarget := groupBlindPerGroupTarget
	var relayRoute *RelayRoute
	includeBackups := false
	if len(opts) > 0 {
		if opts[0].MinGroups > 1 {
			minGroups = opts[0].MinGroups
		}
		if opts[0].PerGroupTarget > 1 {
			perGroupTarget = opts[0].PerGroupTarget
		}
		relayRoute = newRelayRoute(opts[0].InternalPath, opts[0].Method)
		includeBackups = opts[0].IncludeBackups
	}

	// A group-diversity mandate outranks any caller directive, and the drop happens HERE, before
	// anything else in this call reads either value.
	//
	// It used to happen deep inside getValidProviderSessions, at the one call that
	// needed it. That left this frame and the failover cascade below holding a pin that selection
	// had already discarded — and the cascade reads selectedProvider to decide whether releasing
	// the blocked provider list could serve this request. Answering that for an address nobody
	// will be routed to declines a release the request genuinely needs, so a cross-validation
	// relay that the pool could still have satisfied comes back short of its required providers.
	//
	// Doing it before the cross-pod resolution below also saves a fleet round trip for a claim
	// that would be discarded the moment it came back.
	//
	// The rpcsmartrouter caller drops these earlier still, for cross-validation at ANY minGroups.
	// This one is the library's own invariant: GetSessions must not carry a directive that its own
	// selection will ignore, whoever called it.
	if minGroups > 1 && (selectedProvider != "" || stickiness != "") {
		utils.FormatWarning("group-diversity selection overrides caller provider selection / stickiness", nil,
			utils.LogAttr("selectedProvider", selectedProvider),
			utils.LogAttr("stickiness", stickiness),
			utils.LogAttr("minGroups", minGroups),
			utils.LogAttr("chainID", csm.rpcEndpoint.ChainID),
			utils.LogAttr("GUID", ctx))
		selectedProvider = ""
		stickiness = ""
	}

	// A pool emptied by the caller's own router-providers-block is the caller's doing, not a router with
	// no provider for the request: it is marked ProvidersBlockedByCallerError (MAG-5255), with the
	// error's text unchanged. A pinned refusal keeps its own error. The deferred check reads relayRoute,
	// set above from opts, when GetSessions returns.
	defer func() {
		if errors.Is(errRet, PairingListEmptyError) && !errors.Is(errRet, SelectedProviderUnavailableError) &&
			!errors.Is(errRet, SelectedProviderAlreadyFailedError) &&
			csm.callerBlockedEveryProvider(ctx, usedProviders, addon, common.GetExtensionNames(extensions), relayRoute) {
			errRet = &providersBlockedByCaller{err: errRet}
		}
	}()

	// The caller's own router-select-provider name, before a sticky claim below can fill
	// selectedProvider. Only that name can be the caller's mistake: a refusal of it that names no
	// provider of this router at all is marked SelectedProviderNotConfiguredError, which the
	// listeners answer as a refused request (MAG-3800). A blocked provider, one that lacks the
	// add-on, a name matching two providers by case, and a sticky claim whose provider is gone keep
	// the plain SelectedProviderUnavailableError: none of them is the caller's mistake.
	if headerPin := selectedProvider; headerPin != "" {
		defer func() {
			if errors.Is(errRet, SelectedProviderUnavailableError) && !csm.selectedProviderConfigured(headerPin) {
				errRet = fmt.Errorf("%w: %w", SelectedProviderNotConfiguredError, errRet)
			}
		}()
	}

	// A selection the caller allowed to fail over (router-select-provider-allow-retry) names a first
	// choice, and a provider with no url for this request's method in its config can never take the
	// first attempt. The selection is dropped here, before the failover cascade below can read it, and
	// the request goes to the rest of the pool. A strict pin keeps the selection and is refused as
	// unavailable (selectProviderAddresses).
	if selectedProvider != "" && len(opts) > 0 && opts[0].SelectedProviderMayFailOver &&
		csm.selectedProviderLacksURLForMethod(ctx, selectedProvider, addon, common.GetExtensionNames(extensions), relayRoute) {
		utils.FormatDebug("the selected provider has no url for the method; the request goes to the rest of the pool",
			utils.LogAttr("selectedProvider", selectedProvider),
			utils.LogAttr("method", relayRoute.method()),
			utils.LogAttr("GUID", ctx))
		selectedProvider = ""
	}

	// Read here, after the allow-retry drop above and before a sticky claim below can fill
	// selectedProvider: a value still set at this point is the caller's own header. A claim only
	// resolves when it is empty, also behind a header the drop above removed, so a claim is never
	// taken for a header (MAG-6802).
	selectedByHeader := selectedProvider != ""

	// Cross-pod stickiness resolves BEFORE any lock is taken, because it may call the fleet
	// store and no network round trip may happen while csm.lock is held.
	//
	// A resolved claim is then carried as selectedProvider rather than as stickiness. That is
	// not a shortcut: under the fail-closed contract a fleet claim and a header-pinned provider
	// have identical semantics — route here or fail — so reusing that path gives the guarantee
	// exactly, and leaves the locked selection code untouched. With no store wired, stickiness
	// passes through unchanged and keeps its pod-local meaning. It passes through as well for a
	// request whose claim's provider has no url for its method in its config: the claim is not
	// enforced for that request, and selection serves it as the pod-local path does.
	//
	// selectedProvider WINS over a sticky claim when both are present. That order predates this
	// feature — getValidProviderAddresses handles selectedProvider and returns before it ever
	// reaches the sticky block — and naming a provider explicitly is the more specific ask of
	// the two. Resolving stickiness here unconditionally would silently invert it, and only on
	// deployments running --shared-state.
	unclaimed := false // a sticky request no primary can take
	if stickiness != "" && selectedProvider == "" && csm.sharedSticky != nil {
		resolved, localKey, stickyErr := csm.resolveStickyPin(ctx, stickiness, usedProviders, cuNeededForSession, requestedBlock, addon, common.GetExtensionNames(extensions), relayRoute, stateful)
		switch {
		case errors.Is(stickyErr, PairingListEmptyError):
			// This pod has no PRIMARY upstream to claim, and the session holds no claim on one that
			// can serve it. Claims only ever name primaries today, so there is nothing here to be
			// consistent with — and failing closed would buy the caller nothing while costing it
			// the backup tier that ordinary traffic still gets.
			//
			// Without this, an all-primaries-blocked incident hard-failed every sticky session
			// while identical traffic without the header was served from backups. A claim already
			// made is left in the registry: the session is back on its node if that returns first.
			//
			// The request proceeds unclaimed: normal selection runs, kept off the providers that are
			// down (ignoreDownProviders), which is what reaches the backup cascade. The session is
			// simply not pinned until primaries return, though the request still gets one attempt
			// only: the retry policy reads the header (relaycore.PinnedByDirectives). Backup
			// providers becoming claimable is separate work.
			utils.FormatDebug("sticky session: no primary upstream to claim, serving unpinned",
				utils.LogAttr("chainID", csm.rpcEndpoint.ChainID), utils.LogAttr("GUID", ctx))
			stickiness = ""
			unclaimed = true
		case stickyErr != nil:
			return nil, stickyErr
		case csm.providerLacksURLForMethod(resolved, addon, common.GetExtensionNames(extensions), relayRoute):
			// The claim's provider has no url for this request's method in its config, so its node
			// never answers this method. A claim is scoped by add-on and extensions, not by method:
			// enforced, it would refuse this method on the session for as long as it lives. The claim
			// stays for the methods its provider serves. This request keeps its sticky id, so
			// selection hands it to one provider that can take it and pins nothing
			// (selectProviderAddresses), as without --shared-state: a write goes to one node and is
			// not broadcast.
			utils.FormatDebug("sticky session: the claimed provider has no url for the method, serving this request off the claim",
				utils.LogAttr("provider", resolved),
				utils.LogAttr("method", relayRoute.method()),
				utils.LogAttr("chainID", csm.rpcEndpoint.ChainID),
				utils.LogAttr("GUID", ctx))
		default:
			selectedProvider = resolved
			stickiness = ""
		}
		// A resolved claim is enforced as a hard pin below, so an upstream that stopped being
		// selectable here since the claim was resolved fails this request. Drop the local claim on
		// that outcome, so the next request reads the registry and moves the session if it must.
		defer func() {
			// selectedProvider is empty on the unpinned fall-through above, so this only ever
			// fires for a request that actually routed on a claim.
			if selectedProvider != "" && errors.Is(errRet, SelectedProviderUnavailableError) {
				csm.invalidateStickyPin(localKey)
			}
		}()
	}

	// set usedProviders if they were chosen for this relay; TryLockSelection bounds its own wait
	cantSelectError := usedProviders.TryLockSelection(ctx)
	if cantSelectError != nil {
		if errors.Is(cantSelectError, ContextDoneNoNeedToLockSelectionError) {
			return nil, utils.FormatDebug("Context deadline exceeded when trying to lock selection", utils.LogAttr("GUID", ctx))
		}
		return nil, utils.FormatError("failed getting sessions from used Providers", nil, utils.LogAttr("usedProviders", usedProviders), utils.LogAttr("endpoint", csm.rpcEndpoint), utils.LogAttr("GUID", ctx))
	}
	defer func() { usedProviders.AddUsed(sessionMap, errRet) }()
	routerKey := NewRouterKeyFromExtensions(extensions)
	initUnwantedProviders := usedProviders.GetUnwantedProvidersToSend(routerKey)

	extensionNames := common.GetExtensionNames(extensions)
	utils.FormatTrace("[Archive Debug] GetSessions extension conversion",
		utils.LogAttr("originalExtensions", extensions),
		utils.LogAttr("extensionNames", extensionNames),
		utils.LogAttr("GUID", ctx))
	// Warm the addon/extension address cache for this router key. The empty-pool reset that used
	// to run here has moved into getSessionWithProviderOrError, so it fires only once the backup
	// tier has also been ruled out rather than before the tier is consulted at all.
	validAddresses := csm.cacheAddonAddresses(addon, extensionNames, ctx)
	// currentlyBlockedProviderAddresses is intentionally not read here: no csm.lock is held, so
	// reading the shared slice for a log attr races a concurrent writer (blockProvider / restore).
	utils.FormatDebug("VALIDATING PROVIDERS", utils.LogAttr("addon", addon), utils.LogAttr("extensions", extensionNames), utils.LogAttr("validAddressesCount", len(validAddresses)), utils.LogAttr("validAddresses", validAddresses), utils.LogAttr("GUID", ctx))

	// providers that we don't try to connect this iteration.
	tempIgnoredProviders := &ignoredProviders{
		providers:          initUnwantedProviders,
		triedByThisRequest: maps.Clone(initUnwantedProviders),
		currentEpoch:       csm.atomicReadCurrentEpoch(),
		crossValidation:    len(opts) > 0 && opts[0].CrossValidation,
		selectedByHeader:   selectedByHeader,
	}
	if len(opts) > 0 {
		tempIgnoredProviders.requiredBlock = opts[0].RequiredBlock
	}
	// Read here, after the fleet sticky claim has been resolved into selectedProvider above: any
	// directive of the caller's outranks the router's own preference.
	if selectedProvider == "" && stickiness == "" && len(opts) > 0 {
		tempIgnoredProviders.preferredProvider = opts[0].PreferredProvider
	}
	if unclaimed {
		csm.ignoreDownProviders(ctx, tempIgnoredProviders, addon, extensionNames, relayRoute, stateful)
	}
	utils.FormatTrace("GetSessions tempIgnoredProviders", utils.LogAttr("tempIgnoredProviders", tempIgnoredProviders), utils.LogAttr("GUID", ctx))

	// Get a valid providerSessions
	sessionWithProviderMap, err := csm.getSessionWithProviderOrError(ctx, wantedProviderNumber, usedProviders, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, stickiness, selectedProvider, minGroups, perGroupTarget, includeBackups)
	if err != nil {
		utils.FormatTrace("GetSessions error", utils.LogAttr("error", err.Error()), utils.LogAttr("GUID", ctx))
		return nil, err
	}

	// max-participants: all (MAG-2783): the primaries above may have returned fewer than
	// wantedProviderNumber without erroring — getValidProviderSessions succeeds on
	// any non-zero result — so a policy that explicitly asked for every upstream would otherwise
	// silently settle for the primaries alone. Top up from the backup tier BEFORE wantedSession
	// captures the goal below, so the retry loop's own target reflects the combined count.
	if includeBackups {
		if shortfall := wantedProviderNumber - len(sessionWithProviderMap); shortfall > 0 {
			csm.topUpWithBackups(ctx, sessionWithProviderMap, shortfall, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, virtualEpoch, usedProviders)
		}
	}

	// Save how many sessions we are aiming to have
	wantedSession := len(sessionWithProviderMap)
	// Save sessions to return
	sessions := make(SessionsMap, wantedSession)
	for {
		for providerAddress, sessionWithProvider := range sessionWithProviderMap {
			// Extract values from session with provider
			providerSessions := sessionWithProvider.SessionsWithProvider
			sessionEpoch := sessionWithProvider.CurrentEpoch

			// Get a valid Endpoint from the provider chosen. A provider the blocked-list fallback handed
			// out as this request's last chance, or an ejected primary of a write's broadcast past its
			// ejected primaries, is lent a disabled endpoint instead of skipping it. A backup of that
			// broadcast is not: its copy goes to an enabled endpoint, and a backup with none gets no copy.
			pickMode := endpointPickSkipDisabled
			if sessionWithProvider.lastChance || sessionWithProvider.ejectedPrimary {
				pickMode = endpointPickLendDisabled
			}
			connected, endpoints, _, err := providerSessions.fetchEndpointConnection(ctx, pickMode, false, addon, extensionNames, relayRoute, csm.urlHeldOff(providerAddress))
			if err != nil {
				// verify err is AllProviderEndpointsDisabled and report.
				if errors.Is(err, AllProviderEndpointsDisabledError) {
					tempIgnoredProviders.providers[providerAddress] = struct{}{}
					err = csm.blockProvider(ctx, providerAddress, BlockReasonAllEndpointsDisabled, true, sessionEpoch, BenchAfter(), 0, csm.GenerateReconnectCallback(providerSessions)) // reporting and blocking provider this epoch
					if err != nil {
						if !errors.Is(err, EpochMismatchError) {
							// only acceptable error is EpochMismatchError so if different, throw fatal
							utils.FormatFatal("Unsupported Error", err, utils.LogAttr("GUID", ctx))
						}
					}
					continue
				} else {
					utils.FormatFatal("Unsupported Error", err, utils.LogAttr("GUID", ctx))
				}
			} else if !connected {
				// If failed to connect we ignore this provider for this get session request only
				// and try again getting a random provider to pick from
				tempIgnoredProviders.providers[providerAddress] = struct{}{}
				continue
			}

			// get the endpoint we got: the only one returned, since we asked with getAllEndpoints=false
			endpoint := endpoints[0]
			if pickMode == endpointPickLendDisabled {
				// A write that already has a copy on a provider in rotation is not lent an endpoint out
				// of rotation as its last chance, whether it is switched off or held by a state reason
				// (head-stalled, which leaves it switched on): something else serves it, and a write
				// goes to every provider in rotation, not to one taken out (MAG-6080). Selection picks
				// a primary whose endpoints are all out while it is still in the valid list, blocks it
				// on finding them out, and asks for one more provider; the blocked list's last chance
				// handed that same primary back. A write with every primary of its route ejected is
				// broadcast instead (ejectedPrimary), and one with no copy yet keeps its last chance.
				// An endpoint usable again (a stale block) is served as before.
				if sessionWithProvider.lastChance && stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS && len(sessions) > 0 && !endpoint.endpoint.IsUsable() {
					tempIgnoredProviders.providers[providerAddress] = struct{}{}
					continue
				}
				if snap := endpoint.endpoint.HealthSnapshot(); !snap.Enabled {
					// An ejected primary of a write's broadcast is lent its endpoint whatever this
					// request was lent before: the broadcast is the write's one send.
					if !usedProviders.TakeLastChance() && !sessionWithProvider.ejectedPrimary {
						// This request was already lent a disabled endpoint once; never a second.
						tempIgnoredProviders.providers[providerAddress] = struct{}{}
						continue
					}
					utils.FormatInfo("last chance: nothing else can serve, lending an out-of-rotation endpoint for this request",
						utils.LogAttr("provider", providerAddress),
						utils.LogAttr("endpoint", metrics.NodeLogName(providerAddress, endpoint.endpoint.NetworkAddress)),
						utils.LogAttr("disable_reason", string(snap.DisableReason)),
						utils.LogAttr("disabled_for", time.Since(snap.DisabledAt).String()),
						utils.LogAttr("GUID", ctx),
					)
				}
			}

			// we get the reported providers here after we try to connect, so if any provider didn't respond he will already be added to the list.
			reportedProviders := csm.GetReportedProviders(sessionEpoch)

			// Get session from endpoint or create new or continue. if more than 10 connections are open.
			session, pairingEpoch, err := providerSessions.GetSessionInstanceFromEndpoint(endpoint.chosenEndpointConnection, csm.qosManager, endpoint.endpoint.NetworkAddress, endpoint.endpoint)
			if err != nil {
				// Capacity is not an error. The provider has no free session and is already at
				// the total-session ceiling, so skip it for THIS request and pick another —
				// bench-after is the health signal, and this says nothing about health.
				//
				// validAddresses is deliberately not logged: it is read without csm.lock, which the
				// surrounding code avoids for exactly that reason.
				if errors.Is(err, MaximumNumberOfSessionsExceededError) {
					utils.FormatDebug("provider is at its session ceiling, skipping it for this request",
						utils.LogAttr("providerAddress", providerAddress),
						utils.LogAttr("error", err.Error()),
						utils.LogAttr("GUID", ctx),
					)
					tempIgnoredProviders.providers[providerAddress] = struct{}{}
				} else {
					utils.FormatError("Error on consumerSessionWithProvider.getConsumerSessionInstanceFromEndpoint", err,
						utils.LogAttr("providerAddress", providerAddress),
						utils.LogAttr("Error", err.Error()),
						utils.LogAttr("GUID", ctx),
					)
					utils.FormatFatal("Unsupported Error", err, utils.LogAttr("GUID", ctx))
				}

				continue
			}

			if pairingEpoch != sessionEpoch {
				// pairingEpoch and SessionEpoch must be the same, we validate them here if they are different we raise an error and continue with pairingEpoch
				utils.FormatError("sessionEpoch and pairingEpoch mismatch", nil, utils.Attribute{Key: "sessionEpoch", Value: sessionEpoch}, utils.Attribute{Key: "pairingEpoch", Value: pairingEpoch})
				sessionEpoch = pairingEpoch
			}

			// If we successfully got a session we can apply the current CU to the providerSessions.UsedComputeUnits
			err = providerSessions.addUsedComputeUnits(cuNeededForSession, virtualEpoch)
			if err != nil {
				utils.FormatDebug("consumerSessionWithProvider.addUsedComputeUnit", utils.Attribute{Key: "Error", Value: err.Error()}, utils.LogAttr("GUID", ctx))
				if errors.Is(err, MaxComputeUnitsExceededError) {
					tempIgnoredProviders.providers[providerAddress] = struct{}{}
					// We must unlock the consumer session before continuing.
					session.Free(nil)
					continue
				} else {
					utils.FormatFatal("Unsupported Error", err, utils.LogAttr("GUID", ctx))
				}
			} else {
				// consumer session is locked and valid, we need to set the relayNumber and the relay cu. before returning.
				// Successfully created/got a session.

				utils.FormatTrace("Consumer get session",
					utils.LogAttr("provider", providerAddress),
					utils.LogAttr("sessionEpoch", sessionEpoch),
					utils.LogAttr("consumerSession.CUSum", session.CuSum),
					utils.LogAttr("consumerSession.RelayNum", session.RelayNum),
					utils.LogAttr("consumerSession.SessionId", session.SessionId),
					utils.LogAttr("GUID", ctx),
				)

				// If no error, add provider session map
				sessionInfo := &SessionInfo{
					StakeSize:         providerSessions.getProviderStakeSize(),
					Session:           session,
					Epoch:             sessionEpoch, // Must use pairing epoch (epoch start block) for provider validation
					ReportedProviders: reportedProviders,
				}

				sessions[providerAddress] = sessionInfo

				qosReport, _ := csm.providerOptimizer.GetReputationReportForProvider(providerAddress)
				session.SetUsageForSession(cuNeededForSession, qosReport, usedProviders, routerKey)
				// We successfully added provider, we should ignore it if we need to fetch new
				tempIgnoredProviders.providers[providerAddress] = struct{}{}
				if len(sessions) == wantedSession {
					return sessions, nil
				}
				continue
			}
		}

		// If we do not have enough fetch more
		sessionWithProviderMap, err = csm.getSessionWithProviderOrError(ctx, 1, usedProviders, tempIgnoredProviders, cuNeededForSession, requestedBlock, addon, extensionNames, relayRoute, stateful, virtualEpoch, stickiness, selectedProvider, minGroups, perGroupTarget, includeBackups)
		// If error exists but we have sessions, return them
		if err != nil && len(sessions) != 0 {
			return sessions, nil
		}
		// If error happens, and we do not have any sessions return an error
		if err != nil {
			return nil, err
		}
		// A write's broadcast past its ejected primaries is the whole of what it is sent to, so it
		// sets the goal, whatever the primaries' count set it to.
		if isWriteBroadcast(sessionWithProviderMap) {
			wantedSession = len(sessions) + len(sessionWithProviderMap)
		}
		// if we got here we managed to get more sessions so we will try to connect and return a session to the user.
	}
}

// statefulFanoutPerTier caps how many providers a stateful relay broadcasts to within one tier.
// It bounds the fan-out, not the number of tiers: primaries and backups are capped separately, so
// enabling the backup tier widens the broadcast instead of evicting primaries from it.
const statefulFanoutPerTier = 10

// broadcastsWrite reports whether a relay of this statefulness goes to every provider and not to one.
// The cost strategy sends a write to one provider.
func (csm *SessionManager) broadcastsWrite(stateful uint32) bool {
	return stateful == common.CONSISTENCY_SELECT_ALL_PROVIDERS && csm.providerOptimizer.Strategy() != provideroptimizer.StrategyCost
}

// getProvidersForStatefulCalls returns the providers a stateful relay broadcasts to.
//
// The primary tier is always included. The backup tier is appended only when this chain enables it
// (--stateful-to-backup, off by default), and it is appended rather than merged: each tier is
// ranked on its own and primaries come first. Ranking the two together would mean comparing compute
// units served between a warm primary and a cold backup, a number that says nothing about either —
// and since the cap is what decides who survives, a merged ranking would let a backup that has been
// serving for a while start pushing primaries out of the broadcast.
//
// Order does not decide who is relayed to: every address returned here gets a session and its own
// goroutine. It decides only who survives the cap.
//
// honourHoldoff says whether a backup held off after a 429 is left out, as getValidProviderAddresses
// already left held-off primaries out of validAddresses. It is false for a broadcast: a write goes to
// every provider whatever the hold-off says (MAG-4388).
//
// csm must be rlocked here.
func (csm *SessionManager) getProvidersForStatefulCalls(ctx context.Context, validAddresses []string, ignoredProvidersList map[string]struct{}, addon string, extensions []string, relayRoute *RelayRoute, honourHoldoff bool) []string {
	providers := csm.rankStatefulTier(validAddresses, ignoredProvidersList)
	if !csm.statefulToBackup {
		return providers
	}

	backups := csm.rankStatefulTier(csm.eligibleBackupsForStateful(ctx, ignoredProvidersList, addon, extensions, relayRoute, providers, honourHoldoff), ignoredProvidersList)
	if len(backups) == 0 {
		return providers
	}

	// Only logged when the backup tier actually joins a broadcast, so a router with the flag off —
	// or with no eligible backup — pays nothing and says nothing. The request's relay_end names each
	// upstream it reached among its attempts, a backup among them, but does not say which is a backup.
	utils.FormatDebug("stateful relay broadcasting to the backup tier as well",
		utils.LogAttr("primaries", providers),
		utils.LogAttr("backups", backups),
		utils.LogAttr("addon", addon),
		utils.LogAttr("extensions", extensions),
		utils.LogAttr("GUID", ctx),
	)
	return append(providers, backups...)
}

// writeBroadcastsPastEjectedPrimaries reports whether a request whose selection found no primary is
// a write that is broadcast to every backup and every ejected primary of its route instead of
// walking the fallback chain (MAG-5232 Expected 10, Part I R-Q step 6): a write that is broadcast
// at all (stateful, and not under the cost strategy, which sends a write to one provider), pinned
// to no provider, not cross-validated, and with every primary of its route ejected: blocked, or out
// of rotation. A route needs a primary for that: one that no primary serves at all has nothing
// ejected, and keeps the fallback chain, which sends the write to one backup. A write whose
// primaries are only all taken by this request, one of them having failed to connect at selection,
// keeps the fallback chain too. A write's route carries no extension the caller names (ParseRelay):
// extensions describe the blocks a request reads.
func (csm *SessionManager) writeBroadcastsPastEjectedPrimaries(ctx context.Context, stateful uint32, selectedProvider, stickiness string, ignored *ignoredProviders, addon string, extensions []string) bool {
	if !csm.broadcastsWrite(stateful) {
		return false
	}
	if selectedProvider != "" || stickiness != "" || ignored.crossValidation {
		return false
	}
	if len(csm.cacheAddonAddresses(addon, extensions, ctx)) != 0 {
		return false
	}
	return csm.routeHasPrimary(ctx, addon, extensions)
}

// routeHasPrimary reports whether a primary provider serves the route, the add-on and the
// extensions, whether or not it is valid now.
func (csm *SessionManager) routeHasPrimary(ctx context.Context, addon string, extensions []string) bool {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	for _, provider := range csm.pairing {
		if provider != nil && provider.IsSupportingAddon(addon) && provider.IsSupportingExtensions(extensions, ctx) {
			return true
		}
	}
	return false
}

// writeBroadcastLimit caps a write's broadcast past its ejected primaries, every tier together.
const writeBroadcastLimit = statefulFanoutPerTier

// everyPrimaryEjectedWriteBroadcast is a write's one broadcast when every primary of its route is
// ejected (MAG-5232 Expected 10, Part I R-Q step 6, Omer 15 Nov): one copy to every backup and every
// ejected primary of the route, up to writeBroadcastLimit, and nothing after it. Main walked the
// fallback chain instead: one optimizer-chosen backup at a time, else the whole bench re-admitted for
// every request, else one disabled url lent. That left a write the backup tier could have landed on
// a single provider, and never asked a primary switched off for a burst of failures, which may well
// be the one that lands it.
//
// The order decides who survives the cap: the backups in rotation first, the ones most likely to
// answer, ranked by compute units served; then the ejected primaries, in the blocked list's order;
// then the backups that are out themselves. The backup tier joins this broadcast whether or not
// --stateful-to-backup is set: that flag widens every write to the backups, this broadcast only the
// write whose primaries are all gone. An ejected primary is lent its disabled endpoint for this one
// copy (ejectedPrimary). A backup is not, blocked or not: its copy goes to an enabled endpoint, and a
// backup whose endpoints are all switched off gets no copy. A provider blocked is marked so that a
// copy it serves returns it to the pool, as the last chance does. A provider this request already
// tried is left out.
func (csm *SessionManager) everyPrimaryEjectedWriteBroadcast(ctx context.Context, ignored *ignoredProviders, cuNeededForSession uint64, addon string, extensions []string, relayRoute *RelayRoute, virtualEpoch uint64, usedProviders UsedProvidersInf) (SessionWithProviderMap, error) {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	currentEpoch := csm.atomicReadCurrentEpoch()
	routerKey := NewRouterKey(extensions)

	ejected := csm.lastChanceCandidatesLocked(addon, extensions, relayRoute)
	out := make(map[string]struct{}, len(ejected))
	for _, provider := range ejected {
		out[provider.PublicAddress] = struct{}{}
	}
	var candidates []*ProviderSessions
	inRotationBackups := make([]string, 0, len(csm.backupProviders))
	for address, provider := range csm.backupProviders {
		if _, isOut := out[address]; provider != nil && !isOut {
			inRotationBackups = append(inRotationBackups, address)
		}
	}
	for _, address := range csm.rankStatefulTier(inRotationBackups, nil) {
		candidates = append(candidates, csm.backupProviders[address])
	}
	for _, provider := range ejected {
		if _, isPrimary := csm.pairing[provider.PublicAddress]; isPrimary {
			candidates = append(candidates, provider)
		}
	}
	for _, provider := range ejected {
		if _, isPrimary := csm.pairing[provider.PublicAddress]; !isPrimary {
			candidates = append(candidates, provider)
		}
	}

	broadcast := SessionWithProviderMap{}
	for _, provider := range candidates {
		if len(broadcast) == writeBroadcastLimit {
			break
		}
		address := provider.PublicAddress
		if _, tried := ignored.triedByThisRequest[address]; tried {
			continue
		}
		if _, already := broadcast[address]; already {
			continue
		}
		ignored.providers[address] = struct{}{}
		ignored.markTried(address)
		usedProviders.AddUnwantedAddresses(address, routerKey)
		if provider.validateComputeUnits(cuNeededForSession, virtualEpoch) != nil {
			continue
		}
		if !provider.IsSupportingAddon(addon) || !provider.IsSupportingExtensions(extensions, ctx) {
			continue
		}
		if _, isOut := out[address]; isOut {
			provider.atomicWriteBlockedStatus(BlockedProviderSessionUsedStatus) // returned to the pool if its copy is served
		}
		_, isPrimary := csm.pairing[address]
		broadcast[address] = &SessionWithProvider{SessionsWithProvider: provider, CurrentEpoch: currentEpoch, writeBroadcast: true, ejectedPrimary: isPrimary}
	}
	if len(broadcast) == 0 {
		return nil, utils.FormatDebugErr("every primary is ejected and no backup or ejected primary is left for this write", PairingListEmptyError, utils.LogAttr("GUID", ctx))
	}
	addresses := make([]string, 0, len(broadcast))
	for address := range broadcast {
		addresses = append(addresses, address)
	}
	sort.Strings(addresses)
	utils.FormatInfo("every primary is ejected: broadcasting the write to every backup and ejected primary",
		utils.LogAttr("providers", addresses),
		utils.LogAttr("addon", addon),
		utils.LogAttr("extensions", extensions),
		utils.LogAttr("GUID", ctx),
	)
	return broadcast, nil
}

// isWriteBroadcast reports whether a selection is a write's broadcast past its ejected primaries.
func isWriteBroadcast(selection SessionWithProviderMap) bool {
	for _, sessionWithProvider := range selection {
		return sessionWithProvider.writeBroadcast
	}
	return false
}

// rankStatefulTier orders one tier's addresses by compute units served, highest first, drops the
// providers this request has already tried, and caps what is left at statefulFanoutPerTier.
//
// It never reorders its argument. validAddresses can be the cached addon-address slice shared with
// every other reader of that router key, and sorting it in place — as this code used to — races
// them under the read lock this runs beneath.
//
// Ties break on the address so the broadcast is reproducible. Compute units are equal for every
// provider on a freshly started router, which makes the tie the common case rather than the corner
// one.
//
// csm must be rlocked here.
func (csm *SessionManager) rankStatefulTier(addresses []string, ignoredProvidersList map[string]struct{}) []string {
	ranked := make([]string, 0, len(addresses))
	for _, address := range addresses {
		if _, alreadyTried := ignoredProvidersList[address]; alreadyTried {
			continue
		}
		ranked = append(ranked, address)
	}

	sort.Slice(ranked, func(i, j int) bool {
		cuI, cuJ := csm.usedComputeUnits(ranked[i]), csm.usedComputeUnits(ranked[j])
		if cuI != cuJ {
			return cuI > cuJ
		}
		return ranked[i] < ranked[j]
	})

	if len(ranked) > statefulFanoutPerTier {
		ranked = ranked[:statefulFanoutPerTier]
	}
	return ranked
}

// eligibleBackupsForStateful returns the backups a stateful broadcast may include: not already
// chosen from the primary tier, not already tried by this request, not blocked, and able to serve
// the addon and extensions asked for.
//
// alreadySelected is the primary tier's result. UpdateAllProviders builds the two pools from
// separate inputs with no dedup, so one address can sit in both — and appending it twice would put
// the caller's target above what its session map can hold, so the caller's "enough providers" check
// would never fire and every stateful relay would pay a second, pointless selection pass. A linear
// scan rather than a set: alreadySelected is capped at statefulFanoutPerTier, so building one costs
// more than the comparisons it saves.
//
// currentlyBlockedProviderAddresses is deliberately NOT consulted, and the omission is a decision
// rather than an oversight: a provider blocked out of the primary tier for repeated failures can
// still be broadcast to as a backup. It only bites for an address configured in both pools — one
// blocked as a primary is absent from validAddresses, so it is absent from alreadySelected and this
// exclusion does not catch it — and ValidateUniqueProviderNames rejects that configuration at boot,
// so nothing reaches it today. Whether a node the router has already judged bad should serve as the
// backup it is paying for is a policy question, and changing it here would widen this change past
// the broadcast. Revisit it with the tier consolidation, not in passing.
//
// A backup held off after a 429 is included, as a held-off primary is: the broadcast is the write's
// redundancy, and a backup still limiting answers it with a 429 the broadcast does not wait on
// (MAG-4388). honourHoldoff is set only when the selection is not delivered as a broadcast (a
// sticky write, a claim candidate), and then a held-off backup is excluded outright, unlike
// filterRateLimitedProviders, which keeps the soonest-to-expire candidate rather than leave a
// request with nowhere to go. That rescue cannot be needed on this path: the backup tier is
// additive.
//
// csm must be rlocked here.
func (csm *SessionManager) eligibleBackupsForStateful(ctx context.Context, ignoredProvidersList map[string]struct{}, addon string, extensions []string, relayRoute *RelayRoute, alreadySelected []string, honourHoldoff bool) []string {
	eligible := make([]string, 0, len(csm.backupProviders))
	for address, provider := range csm.backupProviders {
		if provider == nil {
			continue
		}
		if slices.Contains(alreadySelected, address) {
			continue
		}
		if _, alreadyTried := ignoredProvidersList[address]; alreadyTried {
			continue
		}
		if _, blocked := csm.blockedBackupProviders[address]; blocked {
			continue
		}
		if !provider.IsSupportingAddon(addon) || !provider.IsSupportingExtensions(extensions, ctx) {
			continue
		}
		if honourHoldoff && csm.rateLimitHoldoff != nil {
			if _, heldOff := csm.providerHeldOff(address, addon, extensions, relayRoute); heldOff {
				continue
			}
		}
		eligible = append(eligible, address)
	}
	return eligible
}

// usedComputeUnits reads a provider's compute units served this epoch, whichever tier it belongs
// to. Unknown addresses report 0 and therefore rank last, which is the right answer for the only
// way one can occur: a provider dropped from the pairing between selection and this read.
//
// csm must be rlocked here.
func (csm *SessionManager) usedComputeUnits(address string) uint64 {
	if provider := csm.providerByAddress(address); provider != nil {
		return provider.atomicReadUsedComputeUnits()
	}
	return 0
}

// providerByAddress resolves an address to its session pool across both tiers.
//
// Everything that walks a selected-provider list has to go through this rather than reach into
// csm.pairing directly, because a stateful broadcast can now carry backup addresses alongside
// primary ones and csm.pairing does not hold backups.
//
// csm must be rlocked here.
func (csm *SessionManager) providerByAddress(address string) *ProviderSessions {
	if provider, ok := csm.pairing[address]; ok {
		return provider
	}
	return csm.backupProviders[address]
}

// resolveHeaderProviderLocked resolves the name a router-select-provider header carries to one of
// candidates, the providers that can take the request. Selection and the allow-retry method check
// both call it, so the two cannot disagree on which provider a header names (MAG-6802). It is
// resolveSelectedProviderAddress with two rules on top:
//
//   - A name that spells a provider of this router exactly is that provider or nothing. When that
//     provider is not among candidates (it is blocked, or lacks the add-on or the method), a provider
//     whose name differs from it only in case, a primary or a backup, is not the one the caller asked
//     for: the name resolves to nothing, and is not folded. This holds for two primaries with such
//     names too, where the other one used to answer.
//   - A name that spells no provider exactly and matches one in each tier by case is returned as
//     ambiguous, whatever their state. candidates leave out a provider that cannot take the request,
//     so with one of the two blocked the other would be the only match and would answer: the node
//     that answers would follow which one is healthy.
//
// csm must be rlocked here.
func (csm *SessionManager) resolveHeaderProviderLocked(name string, candidates []string) (address string, ambiguous []string) {
	address, ambiguous = resolveSelectedProviderAddress(name, candidates)
	if address != name && csm.providerByAddress(name) != nil {
		return "", nil
	}
	if twins := csm.caseTwinsAcrossTiersLocked(name); len(twins) > 0 {
		return "", twins
	}
	return address, ambiguous
}

// caseTwinsAcrossTiersLocked returns the providers whose names equal name ignoring case, sorted, when
// name spells none of them exactly and they are spread over both tiers: at least one primary and at
// least one backup. Every provider of the route counts, blocked or not, so the answer does not move
// with their health (MAG-6802). It returns nil otherwise, also for names that differ only in case
// inside one tier, which resolveSelectedProviderAddress judges among the providers that can take the
// request, as before.
//
// csm must be rlocked here.
func (csm *SessionManager) caseTwinsAcrossTiersLocked(name string) []string {
	if csm.providerByAddress(name) != nil {
		return nil
	}
	var twins []string
	primaries := 0
	for address := range csm.pairing {
		if strings.EqualFold(address, name) {
			twins = append(twins, address)
			primaries++
		}
	}
	for address := range csm.backupProviders {
		if strings.EqualFold(address, name) {
			twins = append(twins, address)
		}
	}
	if primaries == 0 || primaries == len(twins) {
		return nil
	}
	sort.Strings(twins)
	return twins
}

// SetConfiguredProviderNames records every provider name in the router's config, on any chain or
// interface, primary and backup, healthy or not. csm.pairing and csm.backupProviders hold only this
// route's providers that passed verification, so they cannot tell a name that is not configured at
// all from a configured provider that is out of rotation or has no URL for this route (MAG-3800).
func (csm *SessionManager) SetConfiguredProviderNames(names []string) {
	csm.lock.Lock()
	defer csm.lock.Unlock()
	csm.configuredProviderNames = append([]string{}, names...)
}

// selectedProviderConfigured reports whether name, a router-select-provider value, names a provider
// this router is configured with: a primary or a backup, in rotation or not, in any letter case, the
// way resolveSelectedProviderAddress matches it. With no configured list recorded, every name
// counts as configured: an unknown answer must not tell a caller their provider does not exist in
// the middle of an outage. It takes the read lock itself, so the caller must not hold csm.lock.
func (csm *SessionManager) selectedProviderConfigured(name string) bool {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	if csm.configuredProviderNames == nil {
		return true
	}
	for _, configured := range csm.configuredProviderNames {
		if strings.EqualFold(configured, name) {
			return true
		}
	}
	for address := range csm.pairing {
		if strings.EqualFold(address, name) {
			return true
		}
	}
	for address := range csm.backupProviders {
		if strings.EqualFold(address, name) {
			return true
		}
	}
	return false
}

// callerBlockedEveryProvider reports whether the request's own router-providers-block names every
// provider that could serve it: every primary or backup, blocked by the router or not, that supports
// the request's add-on and extensions and has a url for its method on its route (as GetSessions
// filters them). A request no provider could serve at all is not the caller's doing. It takes the
// read lock itself, so the caller must not hold csm.lock.
func (csm *SessionManager) callerBlockedEveryProvider(ctx context.Context, usedProviders UsedProvidersInf, addon string, extensions []string, relayRoute *RelayRoute) bool {
	caller, ok := usedProviders.(interface{ CallerBlockedProviders() map[string]struct{} })
	if !ok {
		return false
	}
	blocked := caller.CallerBlockedProviders()
	if len(blocked) == 0 {
		return false
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	eligible := 0
	for _, providers := range []map[string]*ProviderSessions{csm.pairing, csm.backupProviders} {
		for address, provider := range providers {
			if provider == nil || !provider.IsSupportingAddon(addon) || !provider.IsSupportingExtensions(extensions, ctx) ||
				provider.lacksURLForMethod(addon, extensions, relayRoute) {
				continue
			}
			if _, excluded := blocked[address]; !excluded {
				return false
			}
			eligible++
		}
	}
	return eligible > 0
}

// convertSelectionStatsToMetrics converts SelectionStats to metrics format with all provider scores
func convertSelectionStatsToMetrics(stats *provideroptimizer.SelectionStats) (allScores []metrics.ProviderSelectionScores, rngValue float64) {
	if stats == nil {
		return nil, 0
	}
	rngValue = stats.RNGValue
	allScores = make([]metrics.ProviderSelectionScores, 0, len(stats.UpstreamScores))
	for _, score := range stats.UpstreamScores {
		allScores = append(allScores, metrics.ProviderSelectionScores{
			ProviderAddress: score.Address,
			Availability:    score.Availability,
			Latency:         score.Latency,
			Sync:            score.Sync,
			Stake:           score.Stake,
			Composite:       score.Composite,
		})
	}
	return allScores, rngValue
}

// warnOnSelectionStatsGap warns when the optimizer picked provider without selection stats
// (noStats) or with stats that carry no provider scores (noScores): the provider-selected metric
// then publishes no scores for the pick. A sticky pick and a fresh pick pass their own wording.
func (csm *SessionManager) warnOnSelectionStatsGap(ctx context.Context, provider string, stats *provideroptimizer.SelectionStats, addon string, extensions []string, noStats, noScores string) {
	switch {
	case stats == nil:
		utils.FormatWarning(noStats, nil,
			utils.LogAttr("provider", provider),
			utils.LogAttr("chainId", csm.rpcEndpoint.ChainID),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx),
		)
	case len(stats.UpstreamScores) == 0:
		utils.FormatWarning(noScores, nil,
			utils.LogAttr("provider", provider),
			utils.LogAttr("selectedProvider", stats.SelectedProvider),
			utils.LogAttr("chainId", csm.rpcEndpoint.ChainID),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx),
		)
	}
}

// resolveSelectedProviderAddress maps a header-supplied provider name onto the address
// the router registered. Provider names are free-form config strings and the pipeline
// does not preserve their case — the helm chart folds node names into the router's
// config, the values file spells them for humans — so the match folds case.
//
// It returns the canonical address rather than the header's spelling because everything
// past this point keys on the router's own name: csm.pairing, the session store, the
// in-request ignored set, the metrics labels. csm.pairing in particular is a
// FormatFatal on a miss, so handing the caller's spelling downstream would turn a
// mis-cased header from a rejected relay into a dead router.
//
// An exact hit wins outright, so a config registering two names that differ only in case
// still resolves the way the caller spelled it. Absent one, a fold matching more than one
// address resolves to nothing and returns those candidates instead: validAddresses is
// built by ranging a map and is reordered as providers are blocked and recovered, so
// picking one would serve the same pinned name from a different upstream run to run —
// the opposite of what pinning is for. The caller reports the collision so the operator
// can rename a provider.
func resolveSelectedProviderAddress(selectedProvider string, addresses []string) (address string, ambiguous []string) {
	// The router's own string, never the caller's, even on an exact match. selectedProvider comes
	// from a request header, which a listener may hand over still pointing into a buffer the next
	// request reuses; the resolved address outlives the request as the session-map key and the
	// endpoint_id / provider_address metric labels. A label whose text changed under Prometheus
	// took down the whole /metrics page (MAG-3881).
	if i := slices.Index(addresses, selectedProvider); i >= 0 {
		return addresses[i], nil
	}
	var folded []string
	for _, candidate := range addresses {
		if strings.EqualFold(candidate, selectedProvider) {
			folded = append(folded, candidate)
		}
	}
	if len(folded) == 1 {
		return folded[0], nil
	}
	// Sorted so the same collision reports the same way on every run.
	sort.Strings(folded)
	return "", folded
}

// providerHeldOff reports whether the provider at address is held off after a rate limit for a
// request of this collection, and when it next has a url worth trying: held only while every url of
// it that could serve the request is held (MAG-4732). csm.rateLimitHoldoff must be non-nil.
//
// csm must be rlocked here.
func (csm *SessionManager) providerHeldOff(address string, addon string, extensions []string, relayRoute *RelayRoute) (readyAt time.Time, held bool) {
	var urls []string
	if provider := csm.providerByAddress(address); provider != nil {
		urls = provider.relayURLs(addon, extensions, relayRoute)
	}
	return csm.rateLimitHoldoff.ProviderReadyAt(csm.holdoffKey(address), urls)
}

// holdoffKey is the rate-limit registry key of the provider at address on this chain and
// api-interface (holdoff.ProviderKey), the key the relay path records its 429s under.
func (csm *SessionManager) holdoffKey(address string) string {
	if csm.rpcEndpoint == nil {
		return holdoff.ProviderKey("", "", address)
	}
	return holdoff.ProviderKey(csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, address)
}

// urlHeldOff tells the url walk of the provider at address which of its urls are held off
// after a rate limit; nil without a registry, which keeps the walk in config order.
func (csm *SessionManager) urlHeldOff(address string) func(url string) bool {
	if csm.rateLimitHoldoff == nil {
		return nil
	}
	key := csm.holdoffKey(address)
	return func(url string) bool { return csm.rateLimitHoldoff.HeldOff(key, url) }
}

// Get a valid provider address.
// filterRateLimitedProviders drops providers currently held off after a rate limit —
// unless that would leave nothing choosable: the request must still be served (the
// Retry-After stays internal, a customer is never answered with a synthesized 429), so
// when every candidate is held off the soonest-to-expire one stays in.
func (csm *SessionManager) filterRateLimitedProviders(ctx context.Context, validAddresses []string, ignoredProvidersList map[string]struct{}, addon string, extensions []string, relayRoute *RelayRoute) []string {
	reg := csm.rateLimitHoldoff
	if reg == nil {
		return validAddresses
	}
	ready := make([]string, 0, len(validAddresses))
	soonest := ""
	var soonestAt time.Time
	heldCount := 0
	readyChoosable := 0
	for _, addr := range validAddresses {
		readyAt, held := csm.providerHeldOff(addr, addon, extensions, relayRoute)
		if !held {
			ready = append(ready, addr)
			if _, ignored := ignoredProvidersList[addr]; !ignored {
				readyChoosable++
			}
			continue
		}
		heldCount++
		if _, ignored := ignoredProvidersList[addr]; ignored {
			continue // already out of this request — cannot be the fallback either
		}
		if soonest == "" || readyAt.Before(soonestAt) {
			soonest, soonestAt = addr, readyAt
		}
	}
	if heldCount == 0 {
		return validAddresses
	}
	if readyChoosable > 0 {
		utils.FormatDebug("rate-limit hold-off: skipping held-off providers",
			utils.LogAttr("held", heldCount),
			utils.LogAttr("ready", readyChoosable),
			utils.LogAttr("GUID", ctx),
		)
		return ready
	}
	if soonest == "" {
		return ready // every held candidate is also ignored this request — nothing to add
	}
	utils.FormatWarning("rate-limit hold-off: every candidate held off, keeping the soonest to expire", nil,
		utils.LogAttr("provider", soonest),
		utils.LogAttr("readyAt", soonestAt),
		utils.LogAttr("GUID", ctx),
	)
	return append(ready, soonest)
}

// getValidProviderAddresses selects the providers a request is sent to. The caller sends the request
// to every address returned, so a write selected here is broadcast to all of them. The selection's
// "Choosing providers" line goes to choices (providerChoices.record).
func (csm *SessionManager) getValidProviderAddresses(ctx context.Context, wantedProviders int, ignoredProvidersList map[string]struct{}, triedByThisRequest map[string]struct{}, cu uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32, stickiness string, selectedProvider string, choices *providerChoices) (addresses []string, err error) {
	return csm.selectProviderAddresses(ctx, wantedProviders, ignoredProvidersList, triedByThisRequest, cu, requestedBlock, addon, extensions, relayRoute, stateful, stickiness, selectedProvider, false, false, choices)
}

// providerChoice is one "Choosing providers" line: what a selection chose among, copied while
// csm.lock is held, so the line can be written once the lock is released.
type providerChoice struct {
	validAddresses       []string
	ignoredProvidersList map[string]struct{}
	chosenProviders      []string
	addon                string
	extensions           []string
	stateful             uint32
}

// providerChoices holds the "Choosing providers" lines of the selections made under one hold of
// csm.lock, for the holder to write after it releases the lock. A nil collector writes each line as
// its selection makes it. Below debug nothing is copied.
type providerChoices struct {
	choices []providerChoice
}

// record notes one selection's line. The ignored set grows after the selection (the caller adds the
// providers it takes), so it is copied, as the address lists are.
func (c *providerChoices) record(ctx context.Context, validAddresses []string, ignoredProvidersList map[string]struct{}, chosenProviders []string, addon string, extensions []string, stateful uint32) {
	if !utils.IsDebugEnabled() {
		return
	}
	if c == nil {
		writeChoosingProviders(ctx, providerChoice{validAddresses, ignoredProvidersList, chosenProviders, addon, extensions, stateful})
		return
	}
	c.choices = append(c.choices, providerChoice{
		validAddresses:       slices.Clone(validAddresses),
		ignoredProvidersList: maps.Clone(ignoredProvidersList),
		chosenProviders:      slices.Clone(chosenProviders),
		addon:                addon,
		extensions:           slices.Clone(extensions),
		stateful:             stateful,
	})
}

// write writes the recorded lines, in the order the selections were made.
func (c *providerChoices) write(ctx context.Context) {
	for _, choice := range c.choices {
		writeChoosingProviders(ctx, choice)
	}
}

func writeChoosingProviders(ctx context.Context, choice providerChoice) {
	utils.FormatDebug("Choosing providers",
		utils.LogAttr("validAddresses", choice.validAddresses),
		utils.LogAttr("ignoredProvidersList", choice.ignoredProvidersList),
		utils.LogAttr("chosenProviders", choice.chosenProviders),
		utils.LogAttr("addon", choice.addon),
		utils.LogAttr("extensions", choice.extensions),
		utils.LogAttr("stateful", choice.stateful),
		utils.LogAttr("GUID", ctx),
	)
}

// selectProviderAddresses is getValidProviderAddresses for any caller. pickOne is set by a caller
// that uses only the first address returned (stickyCandidate proposing a claim): the selection is
// then a single pick even for a write, so the rate-limit hold-off still applies to it.
//
// pickOne is not wantedProviders == 1: the refill in getValidProviderSessions passes 1
// for a broadcast too, and a broadcast ignores wantedProviders, so the refill of a write must still
// skip the hold-off.
//
// selectedByHeader says selectedProvider is the caller's own router-select-provider name, which may
// resolve to a backup provider, and not a sticky claim carried in the same value, which may not
// (MAG-6802).
func (csm *SessionManager) selectProviderAddresses(ctx context.Context, wantedProviders int, ignoredProvidersList map[string]struct{}, triedByThisRequest map[string]struct{}, cu uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32, stickiness string, selectedProvider string, selectedByHeader bool, pickOne bool, choices *providerChoices) (addresses []string, err error) {
	// cs.Lock must be Rlocked here.
	ignoredProvidersListLength := len(ignoredProvidersList)
	// A provider with no url the request's method may take by its configuration cannot serve it, as
	// one without the add-on cannot: it is not offered, and a strict router-select-provider pin on it
	// is refused as unavailable (MAG-5667). A sticky session on it keeps its provider while this
	// request is served by another (the sticky block below).
	validAddresses := csm.withoutProvidersLackingMethodLocked(csm.getValidAddresses(addon, extensions, ctx), addon, extensions, relayRoute)
	validAddressesLength := len(validAddresses)
	totalValidLength := validAddressesLength - ignoredProvidersListLength

	// Handle provider selection via header (smartrouter only)
	if selectedProvider != "" {
		// Resolve to the router's own spelling first, so every check below — and everything
		// downstream — keys on the canonical address rather than on what the header said.
		//
		// A name the caller's own router-select-provider header carries is resolved among the
		// primaries and the backups that can take this request, as one list (MAG-6802): a backup is
		// reachable by name while the primaries are healthy, and names that differ only in case are
		// told apart across both tiers. A blocked backup is not in the list, so a header naming it
		// is refused as unavailable and the backup stays blocked. A sticky claim under
		// --shared-state travels in selectedProvider too, and it only ever names a primary: it is
		// resolved among the primaries alone, so a claim whose primary is blocked here cannot land
		// on a backup whose name differs from it only in case.
		pinCandidates := validAddresses
		if selectedByHeader {
			pinCandidates = append(slices.Clone(validAddresses), csm.eligibleBackupAddresses(addon, extensions, relayRoute, nil, ctx)...)
		}
		var providerAddress string
		var ambiguous []string
		if selectedByHeader {
			// A header gets two more rules than a claim (resolveHeaderProviderLocked): an exact name is
			// that provider or a refusal, and a third spelling of a primary and a backup is refused
			// whatever their state.
			providerAddress, ambiguous = csm.resolveHeaderProviderLocked(selectedProvider, pinCandidates)
		} else {
			providerAddress, ambiguous = resolveSelectedProviderAddress(selectedProvider, pinCandidates)
		}

		if len(ambiguous) > 0 {
			// Providers whose names differ only in case, and a header matching none of them
			// exactly: which one the caller meant is unknowable. Pinning exists so a request
			// is never served by a provider the caller did not ask for, so report the
			// collision rather than picking one. Each refusal of a pin here is answered over gRPC
			// with its description alone (common.WithRouterSentence), without the fields after it.
			const sentence = "Selected provider name matches more than one provider"
			return nil, common.WithRouterSentence(sentence, utils.FormatError(
				sentence,
				SelectedProviderUnavailableError,
				utils.LogAttr("selectedProvider", selectedProvider),
				utils.LogAttr("matchingProviders", ambiguous),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensions),
				utils.LogAttr("GUID", ctx),
			))
		}

		if providerAddress == "" {
			// Return error instead of falling back to random selection.
			//
			// Deliberately broad. This branch fires both for a name that is not configured at
			// all and for one that is configured but not usable for this request — blocked
			// (removeAddressFromValidAddresses pops it into currentlyBlockedProviderAddresses)
			// or not serving this addon/extension, since getValidAddresses returns the filtered
			// list. Calling that "unknown" would tell an operator their provider does not exist
			// in the middle of an outage, which is the same class of misdirection the split of
			// this error from SelectedProviderAlreadyFailedError exists to remove. The sentinel
			// carries the precision; this description, which a gRPC caller reads alone, has to
			// stay true for every way the branch is reached.
			const sentence = "Selected provider not available"
			return nil, common.WithRouterSentence(sentence, utils.FormatError(
				sentence,
				SelectedProviderUnavailableError,
				utils.LogAttr("selectedProvider", selectedProvider),
				utils.LogAttr("validProviders", pinCandidates),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensions),
				utils.LogAttr("GUID", ctx),
			))
		}

		// If the pinned provider has already been added to ignoredProvidersList during this
		// GetSessions call (e.g. a prior fetchEndpointConnection
		// returned connected=false), the outer loop would otherwise re-call us with the same
		// selectedProvider and we'd return the same address again — an unbounded spin. Bound
		// it here by returning an error the caller propagates as a single attempt.
		//
		// Looked up by the resolved address, exactly: the set is only ever written with
		// addresses that came out of the pairing, so folding case here as well would let a
		// case-twin's failure reject a provider that never failed.
		if _, ignored := ignoredProvidersList[providerAddress]; ignored {
			const sentence = "Selected provider cannot be retried"
			return nil, common.WithRouterSentence(sentence, utils.FormatWarning(
				sentence,
				SelectedProviderAlreadyFailedError,
				utils.LogAttr("provider", providerAddress),
				utils.LogAttr("selectedProvider", selectedProvider),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensions),
				utils.LogAttr("GUID", ctx),
			))
		}

		addresses = []string{providerAddress}
		utils.FormatDebug("Provider selected via header",
			utils.LogAttr("provider", providerAddress),
			utils.LogAttr("requestedProvider", selectedProvider),
			utils.LogAttr("addon", addon),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx))
		return addresses, nil
	}

	// keepPin is set when this request is served by ordinary selection while the session keeps its
	// pin: the pinned provider has no url for the request's method in its config (MAG-5857). The tail
	// then hands the request to one provider, as it does every sticky request, and pins nothing. With
	// --shared-state the session's pin is its fleet claim, which GetSessions resolves and carries as
	// selectedProvider; a sticky id reaches this far there only for a request whose claim's provider has
	// no url for the method, so the pod-local table is neither read nor written.
	keepPin := csm.sharedSticky != nil
	stickysession, ok := csm.stickySessions.Get(stickiness)
	if ok && !keepPin && csm.providerLacksURLForMethodLocked(stickysession.Provider, addon, extensions, relayRoute) {
		// The session's provider has no url for this request's method in its config, so its node never
		// answers this method. This request goes to ordinary selection, and the session keeps its
		// provider for the methods that provider serves: a filter created there is still read there.
		// Moving the session would send its next request to a node that does not hold its state.
		utils.FormatTrace("sticky session provider has no url for the method, serving this request elsewhere",
			utils.LogAttr("provider", stickysession.Provider),
			utils.LogAttr("id", stickiness),
			utils.LogAttr("method", relayRoute.method()),
			utils.LogAttr("GUID", ctx))
		keepPin = true
	}
	if ok && !keepPin {
		// A sticky provider that already failed THIS request is not replaced (MAG-2280). The retry
		// policy never retries a pinned request, so selection only sees this on a path nobody meant
		// to take; falling through to ordinary selection here would be the silent substitution the
		// pin exists to prevent. Refuse the way router-select-provider does, and keep the session's
		// choice: the provider answered, it is not unusable.
		if _, failedThisRequest := triedByThisRequest[stickysession.Provider]; failedThisRequest {
			const sentence = "Sticky session provider cannot be retried"
			return nil, common.WithRouterSentence(sentence, utils.FormatWarning(
				sentence,
				SelectedProviderAlreadyFailedError,
				utils.LogAttr("provider", stickysession.Provider),
				utils.LogAttr("id", stickiness),
				utils.LogAttr("addon", addon),
				utils.LogAttr("extensions", extensions),
				utils.LogAttr("GUID", ctx),
			))
		}
		if slices.Contains(validAddresses, stickysession.Provider) && !csm.methodURLsOutLocked(stickysession.Provider, addon, extensions, relayRoute) {
			// A provider that is still a valid address but was set aside during this GetSessions
			// call is BUSY, not unhealthy: its compute units for the epoch are spent, its session
			// cap is reached, or its connection is not up. The session is not moved for that
			// (MAG-4826): a sticky request is answered by its node or fails, so this one fails
			// and the session keeps its node for the next request.
			//
			// Returning an error here is also what bounds the caller's refill loop. The caller adds
			// a provider that cannot take the relay to ignoredProvidersList and calls back here for
			// a replacement; handing the same provider back every time would be an unbounded spin
			// under csm.lock.RLock that pegs a core and starves the next UpdateAllProviders writer,
			// wedging the whole chain. The router-select-provider branch above carries the same guard.
			// When the caller already holds a session (a refill after a success), it keeps that
			// session and ignores this error.
			if _, setAside := ignoredProvidersList[stickysession.Provider]; setAside {
				const sentence = "Sticky session provider cannot take this request; a sticky request is not served by another provider"
				return nil, common.WithRouterSentence(sentence, utils.FormatWarning(
					sentence,
					SelectedProviderUnavailableError,
					utils.LogAttr("provider", stickysession.Provider),
					utils.LogAttr("id", stickiness),
					utils.LogAttr("addon", addon),
					utils.LogAttr("extensions", extensions),
					utils.LogAttr("GUID", ctx),
				))
			}
			addresses = []string{stickysession.Provider}
			utils.FormatTrace("returning sticky session", utils.LogAttr("provider", stickysession.Provider), utils.LogAttr("id", stickiness), utils.LogAttr("GUID", ctx))
			return addresses, nil
		}
		// No longer a valid address here: blocked by the health machinery (all endpoints
		// disabled, consecutive failures), removed from the config, or not serving this request's
		// addon or extension. Or every url it has for this request's method is out, which
		// leaves it out of rotation for the request though another method keeps it unblocked
		// (methodURLsOut, MAG-5667). That is the one case a sticky session moves (MAG-4826 D1): fall
		// through to ordinary selection, and the tail of this function re-pins the session to
		// whatever is chosen.
		utils.FormatTrace("sticky session provider no longer valid, re-selecting",
			utils.LogAttr("provider", stickysession.Provider),
			utils.LogAttr("id", stickiness),
			utils.LogAttr("GUID", ctx))
		csm.stickySessions.Delete(stickiness)
	}

	if totalValidLength <= 0 {
		// check all ignored are actually valid addresses
		ignoredProvidersListLength = 0
		for _, address := range validAddresses {
			if _, ok := ignoredProvidersList[address]; ok {
				ignoredProvidersListLength++
			}
		}
		if validAddressesLength-ignoredProvidersListLength <= 0 {
			utils.FormatDebug("Pairing list empty", utils.Attribute{Key: "Provider list", Value: validAddresses}, utils.Attribute{Key: "IgnoredProviderList", Value: ignoredProvidersList}, utils.Attribute{Key: "addon", Value: addon}, utils.Attribute{Key: "extensions", Value: extensions}, utils.LogAttr("GUID", ctx))
			err = PairingListEmptyError
			return addresses, err
		}
	}
	// Rate-limit hold-off (docs/RATE-LIMIT-HOLDOFF.md): prefer providers that are not
	// currently held off after a 429. A header-pinned provider and an existing sticky
	// session bypass this above on purpose — an explicit ask outranks the hold-off.
	//
	// A write broadcast does not apply it (MAG-4388). The hold-off chooses which provider a
	// request goes to, and a broadcast goes to all of them: a provider still limiting answers the
	// write with a 429, which is not the answer, so the broadcast waits for the others, and one
	// that has recovered lands it. Filtering held-off providers out of the broadcast left a write on
	// one provider for as long as the hold-off lasted, up to its 30-minute cap, and with every
	// provider held off, on the soonest-to-expire alone. A write that still reaches one provider
	// keeps the filter: a sticky write collapses to providers[0] below, a pickOne caller uses only
	// the first address, and the cost strategy does not broadcast.
	broadcastsWrite := csm.broadcastsWrite(stateful)
	deliveredToOne := stickiness != "" || pickOne // the tail collapses a sticky selection to providers[0]
	honourHoldoff := !broadcastsWrite || deliveredToOne
	if honourHoldoff {
		validAddresses = csm.filterRateLimitedProviders(ctx, validAddresses, ignoredProvidersList, addon, extensions, relayRoute)
	}

	var providers []string
	if broadcastsWrite {
		providers = csm.getProvidersForStatefulCalls(ctx, validAddresses, ignoredProvidersList, addon, extensions, relayRoute, honourHoldoff)
	} else if stickiness != "" {
		var selectionStats *provideroptimizer.SelectionStats
		providers, selectionStats = csm.providerOptimizer.ChooseUpstreamWithStats(ctx, validAddresses, ignoredProvidersList, cu, requestedBlock)
		if selectionStats != nil {
			csm.setSelectionStats(selectionStats)
		}
		// Track provider selection for metrics with all provider scores
		if len(providers) > 0 {
			csm.warnOnSelectionStatsGap(ctx, providers[0], selectionStats, addon, extensions,
				"Selection stats missing for sticky session provider",
				"Selection stats missing provider scores for sticky session")
			allScores, rngValue := convertSelectionStatsToMetrics(selectionStats)
			csm.metricsManager.SetProviderSelected(csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, providers[0], allScores, rngValue)
		}
	} else {
		// Make a copy of ignoredProvidersList to avoid modifying the original
		ignoredProvidersListCopy := make(map[string]struct{}, len(ignoredProvidersList))
		for k, v := range ignoredProvidersList {
			ignoredProvidersListCopy[k] = v
		}
		for i := 0; i < wantedProviders; i++ {
			provider, selectionStats := csm.providerOptimizer.ChooseUpstreamWithStats(ctx, validAddresses, ignoredProvidersListCopy, cu, requestedBlock)
			if len(provider) == 0 {
				break
			}
			// Store the latest selection stats for the first provider selection
			if i == 0 && selectionStats != nil {
				csm.setSelectionStats(selectionStats)
			}
			// Track provider selection for metrics with all provider scores
			csm.warnOnSelectionStatsGap(ctx, provider[0], selectionStats, addon, extensions,
				"Selection stats missing for provider selection",
				"Selection stats missing provider scores")
			allScores, rngValue := convertSelectionStatsToMetrics(selectionStats)
			for _, providerAddr := range provider {
				ignoredProvidersListCopy[providerAddr] = struct{}{}
				csm.metricsManager.SetProviderSelected(csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, providerAddr, allScores, rngValue)
			}
			providers = append(providers, provider...)
		}
	}

	choices.record(ctx, validAddresses, ignoredProvidersList, providers, addon, extensions, stateful)

	// Archive-specific debug logging
	if len(extensions) > 0 {
		utils.FormatTrace("[Archive Debug] Final provider selection",
			utils.LogAttr("validAddresses", validAddresses),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("chosenProviders", providers),
			utils.LogAttr("GUID", ctx))
	}

	// make sure we have at least 1 valid provider
	if len(providers) == 0 || providers[0] == "" {
		utils.FormatInfo("No providers returned by the optimizer", utils.Attribute{Key: "Provider list", Value: validAddresses}, utils.Attribute{Key: "IgnoredProviderList", Value: ignoredProvidersList}, utils.LogAttr("GUID", ctx))
		err = PairingListEmptyError
		return addresses, err
	}

	// If stickiness is requested, store the first provider for future use
	if stickiness != "" {
		if !keepPin {
			utils.FormatTrace("setting sticky session", utils.LogAttr("provider", providers[0]), utils.LogAttr("id", stickiness), utils.LogAttr("GUID", ctx))
			csm.stickySessions.Set(stickiness, &StickySession{
				Provider: providers[0],
				Epoch:    csm.atomicReadCurrentEpoch(),
			})
		}
		return []string{providers[0]}, nil
	}
	return providers, nil
}

// lastChanceCandidatesLocked is what the blocked-list fallback walks, in order: the blocked primaries
// (the list is kept in compute-units-served order by sortBlockedProviderListByCuServed), the other
// primaries out of rotation for this request (no url a relay can use is usable, inRotation; or none
// of the urls for the request's method is, methodURLsOut), then the same two groups of backups, the
// blocked ones by compute units served this epoch, highest first. csm.lock must be held.
//
// The blocked list alone does not name every provider that is out (MAG-4829). Under concurrent
// traffic a provider whose endpoints are all out flips in and out of that list many times while one
// request runs: every request that passes over it blocks it again, and every pool-empty release puts
// it back. One request can then miss it both ways — normal selection saw it blocked, the walk saw it
// released — and end in "No pairings available" with a provider it could have been lent. Its
// endpoints do not flip, so they decide here. A provider with a usable endpoint is left to normal
// selection: one passed over for a failed dial or a session ceiling, or one that already holds a
// session of this request.
func (csm *SessionManager) lastChanceCandidatesLocked(addon string, extensions []string, relayRoute *RelayRoute) []*ProviderSessions {
	allEndpointsOut := func(pool map[string]*ProviderSessions, listed func(string) bool) []*ProviderSessions {
		var found []*ProviderSessions
		for address, provider := range pool {
			if provider == nil || len(provider.Endpoints) == 0 || listed(address) {
				continue
			}
			// inRotation, not "any endpoint usable". A ws/wss url is never sent a relay, so it is
			// never switched off: counting it kept an https + wss provider whose https urls are all
			// off, the documented ETH1 shape, out of this list, and with MAG-4285 blocking such a
			// provider it flips in and out of the blocked list like any other. inRotation counts
			// only the urls a relay can use, the rule the per-provider blocked gauge reads
			// (MAG-4735), and keeps a websocket-only provider out while its url is up.
			//
			// A provider in rotation whose every url for this request's method is out is out for
			// the request: normal selection passes it over and nothing blocks it (methodURLsOut,
			// MAG-5667).
			if provider.inRotation() && !provider.methodURLsOut(addon, extensions, relayRoute) {
				continue
			}
			found = append(found, provider)
		}
		sort.Slice(found, func(i, j int) bool { return found[i].PublicAddress < found[j].PublicAddress })
		return found
	}

	candidates := make([]*ProviderSessions, 0, csm.blockedTotalLocked())
	for _, address := range csm.currentlyBlockedProviderAddresses {
		if provider := csm.pairing[address]; provider != nil {
			candidates = append(candidates, provider)
		}
	}
	candidates = append(candidates, allEndpointsOut(csm.pairing, func(address string) bool {
		return slices.Contains(csm.currentlyBlockedProviderAddresses, address)
	})...)

	backups := make([]*ProviderSessions, 0, len(csm.blockedBackupProviders))
	for address := range csm.blockedBackupProviders {
		if backup := csm.backupProviders[address]; backup != nil {
			backups = append(backups, backup)
		}
	}
	sort.Slice(backups, func(i, j int) bool {
		cuI, cuJ := backups[i].atomicReadUsedComputeUnits(), backups[j].atomicReadUsedComputeUnits()
		if cuI != cuJ {
			return cuI > cuJ
		}
		return backups[i].PublicAddress < backups[j].PublicAddress
	})
	candidates = append(candidates, backups...)
	return append(candidates, allEndpointsOut(csm.backupProviders, func(address string) bool {
		_, blocked := csm.blockedBackupProviders[address]
		return blocked
	})...)
}

// On cases where the valid provider list is empty, by being already used in this attempt, and we got to a point
// where we need another session (for retry or a timeout happened) we want to try fetching a blocked provider for the list.
// the list will be sorted by most cu served giving the best provider that was blocked a second chance to get back to valid addresses.
//
// This is the request's last chance before "No pairings available" (MAG-4232). It walks the
// primaries, then the backups, that are blocked, have every endpoint out, or have every url for the
// request's method out (lastChanceCandidatesLocked). Such a provider has no endpoint normal selection can use, so the
// provider handed out here is marked
// lastChance: GetSessions lends it one of those disabled endpoints for this request instead of
// skipping them. It skips only the providers this request already tried (triedByThisRequest), not
// the ones this attempt just passed over — those are the blocked providers this fallback exists
// for. GetSessions lends a disabled endpoint at most once per request
// (UsedProvidersInf.TakeLastChance), so a retrying request is not lent one disabled endpoint after
// another. A blocked provider whose endpoint already works again (a stale block) is served as
// before, with no such limit.
func (csm *SessionManager) tryGetProviderSessionsFromBlockedProviderList(ctx context.Context, wantedProviderNumber int, ignoredProviders *ignoredProviders, cuNeededForSession uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32, virtualEpoch uint64, usedProviders UsedProvidersInf) (sessionWithProviderMap SessionWithProviderMap, err error) {
	csm.lock.RLock()
	// we do not defer yet as we might need to unlock due to an epoch change

	// reading the epoch here while locked, to get the epoch of the pairing.
	currentEpoch := csm.atomicReadCurrentEpoch()

	// if len(csm.currentlyBlockedProviderAddresses) == 0 we probably reset the state so we can fetch it normally OR ||
	// on a very rare case epoch change can happen. in this case we should just fetch a provider from the new pairing list.
	// we also enter this case if all validAddresses are inside ignoredProviders
	if csm.blockedTotalLocked() == 0 || ignoredProviders.currentEpoch < currentEpoch {
		// epoch changed just now (between the getValidProviderSessions to tryGetProviderSessionsFromBlockedProviderList)
		epochChanged := ignoredProviders.currentEpoch < currentEpoch
		if epochChanged {
			utils.FormatDebug("Epoch changed between getValidConsumerSessionsWithProvider to tryGetConsumerSessionWithProviderFromBlockedProviderList getting pairing from new epoch list", utils.LogAttr("GUID", ctx))
		}
		csm.lock.RUnlock() // unlock because getValidProviderSessions is locking.
		// Emergency blocked-provider fallback: group-blind selection. The diversity / per-group gate still
		// enforces the requirement, so a non-diverse fallback fails rather than under-validates.
		sessionWithProviderMap, err = csm.getValidProviderSessions(ctx, wantedProviderNumber, ignoredProviders, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, stateful, virtualEpoch, "", "", groupBlindMinGroups, groupBlindPerGroupTarget)
		if epochChanged || err == nil || !errors.Is(err, PairingListEmptyError) {
			return sessionWithProviderMap, err
		}
		// An empty blocked list does not always mean a reset this request can use (MAG-4829). Under
		// concurrent traffic another request's pool-empty release can empty it after this request
		// passed over a provider whose every endpoint is out, so normal selection ignores that
		// provider and just failed. Or the provider was blocked again in between. Either way it still
		// gets the last chance below: lastChanceCandidatesLocked finds it by its endpoints.
		// With nothing out to lend, normal selection's answer stands as it was.
		csm.lock.RLock()
		if csm.atomicReadCurrentEpoch() != currentEpoch || len(csm.lastChanceCandidatesLocked(addon, extensions, relayRoute)) == 0 {
			csm.lock.RUnlock()
			return nil, err
		}
	}

	// if we got here we validated the epoch is still the same epoch as we expected and we need to fetch a session from the blocked provider list.
	defer csm.lock.RUnlock()

	routerKey := NewRouterKey(extensions)
	// Highest cu used this epoch first: that provider probably has the highest success ratio.
	for _, providerSessions := range csm.lastChanceCandidatesLocked(addon, extensions, relayRoute) {
		providerAddress := providerSessions.PublicAddress
		// check if we have this provider already.
		if _, tried := ignoredProviders.triedByThisRequest[providerAddress]; tried {
			utils.FormatTrace("[continue] provider already tried by this request", utils.LogAttr("providerAddress", providerAddress), utils.LogAttr("GUID", ctx))
			continue
		}
		// Add to ignored and tried (no matter what)
		ignoredProviders.providers[providerAddress] = struct{}{}
		ignoredProviders.markTried(providerAddress)
		usedProviders.AddUnwantedAddresses(providerAddress, routerKey) // add the address to our unwanted providers to avoid infinite recursion

		// validate this provider has enough cu to be used
		if err := providerSessions.validateComputeUnits(cuNeededForSession, virtualEpoch); err != nil {
			// we already added to ignored we can just continue to the next provider
			utils.FormatTrace("[continue] no compute units", utils.LogAttr("providerAddress", providerAddress), utils.LogAttr("GUID", ctx))
			continue
		}

		// validate this provider supports the required extension or addon
		if !providerSessions.IsSupportingAddon(addon) || !providerSessions.IsSupportingExtensions(extensions, ctx) {
			utils.FormatTrace("[continue] no addon or extensions", utils.LogAttr("providerAddress", providerAddress), utils.LogAttr("GUID", ctx))
			continue
		}

		providerSessions.atomicWriteBlockedStatus(BlockedProviderSessionUsedStatus) // will add to valid addresses if successful
		// If no error, return session map
		return SessionWithProviderMap{
			providerAddress: &SessionWithProvider{
				SessionsWithProvider: providerSessions,
				CurrentEpoch:         currentEpoch,
				lastChance:           true,
			},
		}, nil
	}

	// if we got here we failed to fetch a valid provider meaning no pairing available.
	return nil, utils.FormatError(csm.rpcEndpoint.ChainID+" could not get a provider address from blocked provider list", PairingListEmptyError, utils.LogAttr("csm.currentlyBlockedProviderAddresses", csm.currentlyBlockedProviderAddresses), utils.LogAttr("addons", addon), utils.LogAttr("extensions", extensions), utils.LogAttr("ignoredProviders", ignoredProviders.providers), utils.LogAttr("GUID", ctx))
}

// eligibleBackupAddresses returns the backup providers a request may be served by: not in ignored
// (already tried or picked for this request; nil ignores none), not blocked this epoch for repeated
// failures, supporting the request's addon and extensions (simplified validation for emergency
// scenarios), and with a url for relayRoute's method in its config (lacksURLForMethod), as a primary
// must have. Assumes csm.lock is held. The backup selector picks from this list and
// CrossValidationCountsForRequest counts it, so the cross-validation capacity guard can never count a
// backup the selector would not pick.
func (csm *SessionManager) eligibleBackupAddresses(addon string, extensions []string, relayRoute *RelayRoute, ignored map[string]struct{}, ctx context.Context) []string {
	addresses := []string{}
	for providerAddress, providerSessions := range csm.backupProviders {
		if _, exists := ignored[providerAddress]; exists {
			continue
		}
		if _, blocked := csm.blockedBackupProviders[providerAddress]; blocked {
			continue
		}
		if !backupServesRoute(providerSessions, addon, extensions, relayRoute, ctx) {
			continue
		}
		addresses = append(addresses, providerAddress)
	}
	return addresses
}

// backupServesRoute reports whether a backup provider can take a request of relayRoute on addon and
// extensions, blocked or not: it supports them (simplified validation for emergency scenarios), and it
// has a url for relayRoute's method in its config (lacksURLForMethod), as a primary must have.
func backupServesRoute(provider *ProviderSessions, addon string, extensions []string, relayRoute *RelayRoute, ctx context.Context) bool {
	return provider.IsSupportingAddon(addon) && provider.IsSupportingExtensions(extensions, ctx) && !provider.lacksURLForMethod(addon, extensions, relayRoute)
}

// getValidProviderSessionsFromBackupProviderList retrieves up to wantedCount valid
// backup provider sessions: emergency fallback (wantedCount 1) when no regular providers are
// available at all, or a cross-validation "all" fan-out's top-up (wantedCount > 1, MAG-2783) when
// the primaries alone fell short. Returns as many as the backup pool can actually offer, which may
// be fewer than wantedCount — the caller decides whether a partial result is still useful.
func (csm *SessionManager) getValidProviderSessionsFromBackupProviderList(ctx context.Context, wantedCount int, ignoredProviders *ignoredProviders, cuNeededForSession uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, virtualEpoch uint64, usedProviders UsedProvidersInf) (sessionWithProviderMap SessionWithProviderMap, err error) { //nolint:unparam // virtualEpoch is unused: CU accounting never trips in this fork (MAG-4243); kept so the backup path mirrors the primary one
	csm.lock.RLock()
	defer csm.lock.RUnlock()

	utils.FormatDebug("[BackupProviders] Static providers exhausted — entering backup fallback",
		utils.LogAttr("ignored_providers", ignoredProviders.providers),
		utils.LogAttr("backup_pool_size", len(csm.backupProviders)),
		utils.LogAttr("GUID", ctx),
	)

	currentEpoch := csm.atomicReadCurrentEpoch() // reading the epoch here while locked, to get the epoch of the pairing.
	if ignoredProviders.currentEpoch < currentEpoch {
		// The epoch advanced after this selection built its set. The set is kept: a provider is
		// named in the config, so a name means the same provider in the next epoch, and a provider
		// the caller left out or this request already tried stays out. Only the stamp moves.
		ignoredProviders.currentEpoch = currentEpoch
	}
	// See GetSessionsOptions.RequiredBlock.
	csm.ignoreProvidersBelowRequiredBlock(ctx, ignoredProviders)

	// Check if backup providers exist
	if len(csm.backupProviders) == 0 {
		utils.FormatDebug("No backup providers configured", utils.LogAttr("GUID", ctx))
		return nil, utils.FormatError("no backup providers configured", nil, utils.LogAttr("GUID", ctx))
	}

	// Get valid backup provider addresses that support the required addon and extensions
	backupProviderAddresses := csm.eligibleBackupAddresses(addon, extensions, relayRoute, ignoredProviders.providers, ctx)

	// No backup serves the request: the error is built without a line. Every caller reads it into a
	// debug line of its own, and an add-on request that ends unserved writes `No Providers For Addon`.
	if len(backupProviderAddresses) == 0 {
		return nil, utils.FormatErrorSilent("no valid backup providers available", nil, utils.LogAttr("GUID", ctx))
	}

	// Ask the optimizer for one backup at a time by QoS score, up to wantedCount: ChooseUpstream
	// always returns exactly one address (a weighted-random pick, not a ranked list — despite its own
	// doc comment), so reaching more than one means calling it again. Each pick is added to
	// ignoredProviders before the next call, which is also what ChooseUpstream reads to exclude it,
	// so the loop cannot pick the same address twice. On cold start (no relay history) selection is
	// uniform; as backups serve relays the optimizer accumulates latency/availability data and
	// improves ranking.
	selectedAddresses := make([]string, 0, wantedCount)
	for len(selectedAddresses) < wantedCount {
		picked := csm.providerOptimizer.ChooseUpstream(ctx, backupProviderAddresses, ignoredProviders.providers, cuNeededForSession, requestedBlock)
		if len(picked) == 0 {
			break
		}
		ignoredProviders.providers[picked[0]] = struct{}{}
		selectedAddresses = append(selectedAddresses, picked[0])
	}
	if len(selectedAddresses) == 0 {
		utils.FormatInfo("[BackupProviders] Optimizer returned no selection from backup candidates",
			utils.LogAttr("candidates", backupProviderAddresses),
			utils.LogAttr("GUID", ctx),
		)
		return nil, utils.FormatError("optimizer returned no backup provider", nil, utils.LogAttr("GUID", ctx))
	}

	sessionWithProviderMap = make(SessionWithProviderMap, len(selectedAddresses))
	for _, selectedAddress := range selectedAddresses {
		providerSessions := csm.backupProviders[selectedAddress]
		if providerSessions == nil {
			utils.FormatFatal("optimizer selected backup provider missing from map", nil,
				utils.Attribute{Key: "selectedAddress", Value: selectedAddress},
				utils.Attribute{Key: "backupProviderAddresses", Value: backupProviderAddresses},
				utils.Attribute{Key: "epochAtStart", Value: currentEpoch},
				utils.Attribute{Key: "currentEpoch", Value: csm.atomicReadCurrentEpoch()},
				utils.LogAttr("GUID", ctx),
			)
		}

		// Already added to ignoredProviders by the selection loop above, so a following call
		// (retry, or a future top-up needing more) picks a different backup.
		sessionWithProviderMap[selectedAddress] = &SessionWithProvider{
			SessionsWithProvider: providerSessions,
			CurrentEpoch:         currentEpoch,
		}
	}

	utils.FormatDebug("[BackupProviders] Optimizer selected backup providers",
		utils.LogAttr("selected", selectedAddresses),
		utils.LogAttr("wanted", wantedCount),
		utils.LogAttr("candidates_considered", backupProviderAddresses),
		utils.LogAttr("remaining_backups", len(backupProviderAddresses)-len(selectedAddresses)),
		utils.LogAttr("GUID", ctx),
	)

	return sessionWithProviderMap, nil
}

// topUpWithBackups fills a primary-only shortfall from the backup tier into base, in place, when a
// cross-validation policy explicitly asked to include backups (max-participants: all, MAG-2783).
// Best-effort: if backups cannot fill the whole shortfall (none configured, all ignored/blocked, or
// the optimizer has nothing left to offer), base's own count stands — the capacity guard downstream
// judges the final combined count against the request's agreement-threshold, the same way it already
// judges an ordinary primary-only shortfall today.
func (csm *SessionManager) topUpWithBackups(ctx context.Context, base SessionWithProviderMap, shortfall int, ignoredProviders *ignoredProviders, cuNeededForSession uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, virtualEpoch uint64, usedProviders UsedProvidersInf) {
	backupSessions, err := csm.getValidProviderSessionsFromBackupProviderList(ctx, shortfall, ignoredProviders, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, virtualEpoch, usedProviders)
	if err != nil {
		utils.FormatDebug("cross-validation backup top-up could not fill the shortfall",
			utils.LogAttr("shortfall", shortfall), utils.LogAttr("error", err.Error()), utils.LogAttr("GUID", ctx))
		return
	}
	for addr, session := range backupSessions {
		base[addr] = session
	}
}

// ignoreProvidersBelowRequiredBlock sets aside, for this request, every primary and backup the
// optimizer knows to be below the block the request requires (GetSessionsOptions.RequiredBlock).
// Backups too: a request whose primaries run out is offered the backup tier. A request that
// requires no block is left alone. csm.lock must be held.
//
// A provider one of whose urls has already been seen at or above the block is not set aside,
// whatever the optimizer holds (endpointTipReaches).
func (csm *SessionManager) ignoreProvidersBelowRequiredBlock(ctx context.Context, ignoredProviders *ignoredProviders) {
	if ignoredProviders.requiredBlock <= 0 {
		return
	}
	var setAside []string
	for _, pool := range []map[string]*ProviderSessions{csm.pairing, csm.backupProviders} {
		for address, provider := range pool {
			if _, ignored := ignoredProviders.providers[address]; ignored {
				continue
			}
			if csm.providerOptimizer.KnownBelowBlock(address, ignoredProviders.requiredBlock) && !csm.endpointTipReaches(provider, ignoredProviders.requiredBlock) {
				ignoredProviders.providers[address] = struct{}{}
				setAside = append(setAside, address)
			}
		}
	}
	if len(setAside) > 0 {
		utils.FormatDebug("not selecting providers known to be below the requested block",
			utils.LogAttr("requiredBlock", ignoredProviders.requiredBlock),
			utils.LogAttr("providers", setAside),
			utils.LogAttr("GUID", ctx),
		)
	}
}

// endpointTipReaches reports whether one of the provider's urls has been seen at or above block,
// by its own poll or by a relay it answered (the endpointtip store). The optimizer's block for a
// provider moves only when the provider serves a relay or the probe cycle runs (every
// --probe-loop-interval), so it can trail the url's own poll by a whole cycle: on a chain faster
// than the cycle, a synced provider reads one or more blocks short of the newest block for most
// of it. A request refused for that sends no relay, so it does not refresh the block either.
// csm.lock must be held.
func (csm *SessionManager) endpointTipReaches(provider *ProviderSessions, block int64) bool {
	if provider == nil {
		return false
	}
	info := csm.RPCEndpoint()
	provider.Lock.RLock()
	defer provider.Lock.RUnlock()
	for _, endpoint := range provider.Endpoints {
		if endpoint == nil {
			continue
		}
		if endpointtip.Default().Block(endpointtip.Key(info.ChainID, info.ApiInterface, endpoint.NetworkAddress)) >= block {
			return true
		}
	}
	return false
}

func (csm *SessionManager) getValidProviderSessions(ctx context.Context, wantedProviderNumber int, ignoredProviders *ignoredProviders, cuNeededForSession uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32, virtualEpoch uint64, stickiness string, selectedProvider string, minGroups, perGroupTarget int) (sessionWithProviderMap SessionWithProviderMap, err error) {
	// Deferred before the unlock, so it runs after it: the selections' lines are written with the
	// lock released.
	var choices providerChoices
	defer choices.write(ctx)
	csm.lock.RLock()
	defer csm.lock.RUnlock()

	utils.FormatTrace("Called getValidConsumerSessionsWithProvider", utils.LogAttr("wantedProviderNumber", wantedProviderNumber), utils.LogAttr("ignoredProviders", ignoredProviders), utils.LogAttr("GUID", ctx))

	currentEpoch := csm.atomicReadCurrentEpoch() // reading the epoch here while locked, to get the epoch of the pairing.
	if ignoredProviders.currentEpoch < currentEpoch {
		// The epoch advanced after this selection built its set. The set is kept: a provider is
		// named in the config, so a name means the same provider in the next epoch, and a provider
		// the caller left out or this request already tried stays out. Only the stamp moves.
		ignoredProviders.currentEpoch = currentEpoch
	}
	// Before anything below ranks a candidate: every path below (the group-diverse ranking, plain
	// selection and the refill) reads the ignored set, so this one call keeps all of them off a
	// provider below the required block.
	csm.ignoreProvidersBelowRequiredBlock(ctx, ignoredProviders)

	// Fetch provider addresses. When a cross-validation policy requires group diversity (minGroups > 1)
	// we over-fetch the full QoS-ranked pool and reorder it so the front spans at least minGroups distinct
	// provider groups (highest-QoS per group first), then fill the rest by QoS — otherwise group-blind
	// selection could pick the top providers all from one group and fail the diversity gate even when a
	// diverse set exists. minGroups <= 1 keeps the original group-blind selection byte-identical.
	var providerAddresses []string
	if minGroups > 1 {
		// A group-diversity policy (an operator mandate) needs >= minGroups distinct provider groups,
		// which is fundamentally incompatible with a single-provider directive: router-select-provider
		// and a sticky session each pin selection to exactly ONE provider (getValidProviderAddresses
		// returns just that address). The operator policy wins (UC-1: stricter validation regardless
		// of what the caller asked).
		//
		// Both are still passed empty explicitly, so this fetch says what it selects on rather than
		// inheriting it. GetSessions has already cleared them for minGroups > 1 and reported the
		// override, so by the time we get here there is nothing left to discard or to warn about.
		ranked, rankErr := csm.getValidProviderAddresses(ctx, len(csm.validAddresses), ignoredProviders.providers, ignoredProviders.triedByThisRequest, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, stateful, "", "", &choices)
		if rankErr != nil {
			utils.FormatDebug(csm.rpcEndpoint.ChainID+" could not get group-diverse provider addresses", utils.LogAttr("error", rankErr), utils.LogAttr("GUID", ctx))
			return nil, rankErr
		}
		providerAddresses = csm.orderForGroupDiversity(ranked, wantedProviderNumber, minGroups, perGroupTarget)
	} else if preferred, reason := csm.usablePreferredProvider(ctx, ignoredProviders, addon, extensions, relayRoute); preferred != "" {
		utils.FormatDebug("routing to the preferred provider",
			utils.LogAttr("provider", preferred),
			utils.LogAttr("GUID", ctx),
		)
		providerAddresses = []string{preferred}
	} else {
		if reason != "" {
			utils.FormatDebug("preferred provider cannot take this request, selecting normally",
				utils.LogAttr("provider", ignoredProviders.preferredProvider),
				utils.LogAttr("reason", reason),
				utils.LogAttr("GUID", ctx),
			)
		}
		providerAddresses, err = csm.selectProviderAddresses(ctx, wantedProviderNumber, ignoredProviders.providers, ignoredProviders.triedByThisRequest, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, stateful, stickiness, selectedProvider, ignoredProviders.selectedByHeader, false, &choices)
		if err != nil {
			utils.FormatDebug(csm.rpcEndpoint.ChainID+" could not get a provider addresses", utils.LogAttr("error", err), utils.LogAttr("GUID", ctx))
			return nil, err
		}
	}

	// save how many providers we are aiming to return
	wantedProviderNumber = len(providerAddresses)

	// Create map to save sessions with providers
	sessionWithProviderMap = make(SessionWithProviderMap, wantedProviderNumber)

	// Iterate till we fill map or do not have more
	for {
		// Iterate over providers
		for _, providerAddress := range providerAddresses {
			// Both tiers, because a stateful broadcast may include backups (--stateful-to-backup)
			// and those live outside csm.pairing. An address in neither map is still a genuine
			// invariant break in selection, and still fatal.
			providerSessions := csm.providerByAddress(providerAddress)
			if providerSessions == nil {
				// A fatal line ends the process, so the deferred write would never run.
				choices.write(ctx)
				choices.choices = nil
				utils.FormatFatal("invalid provider address returned from csm.getValidProviderAddresses", nil,
					utils.Attribute{Key: "providerAddress", Value: providerAddress},
					utils.Attribute{Key: "all_providerAddresses", Value: providerAddresses},
					utils.Attribute{Key: "pairing", Value: csm.pairing},
					utils.Attribute{Key: "backupProviders", Value: csm.backupProviders},
					utils.Attribute{Key: "epochAtStart", Value: currentEpoch},
					utils.Attribute{Key: "currentEpoch", Value: csm.atomicReadCurrentEpoch()},
					utils.Attribute{Key: "validAddresses", Value: csm.getValidAddresses(addon, extensions, ctx)},
					utils.Attribute{Key: "wantedProviderNumber", Value: wantedProviderNumber},
					utils.LogAttr("GUID", ctx),
				)
			}
			if err := providerSessions.validateComputeUnits(cuNeededForSession, virtualEpoch); err != nil {
				// Add to ignored
				ignoredProviders.providers[providerAddress] = struct{}{}
				continue
			}

			// If no error, add provider session map
			sessionWithProviderMap[providerAddress] = &SessionWithProvider{
				SessionsWithProvider: providerSessions,
				CurrentEpoch:         currentEpoch,
			}
			// Add to ignored
			ignoredProviders.providers[providerAddress] = struct{}{}

			// If we have enough providers return
			if len(sessionWithProviderMap) == wantedProviderNumber {
				return sessionWithProviderMap, nil
			}
		}

		// If we do not have enough fetch more.
		//
		// selectedProvider is carried into the refill, NOT blanked. Blanking it silently broke
		// the pin: an upstream that is perfectly valid but cannot take THIS relay — its compute
		// units for the epoch are spent, or it is at its session cap — is added to the ignored
		// set just above, and a pin-less refill then served the request from a different
		// upstream with no error and no metric. For a header-pinned provider that is the
		// opposite of what the header asks for; for a resolved sticky claim it is the exact
		// split cross-pod stickiness exists to remove, arriving under ordinary load rather than
		// during an incident.
		//
		// Carrying it through routes the refill into the "selected provider already failed in
		// this request" guard, so the request fails instead — which is what pinning means. The
		// first fetch above has always passed it; only this one did not.
		providerAddresses, err = csm.selectProviderAddresses(ctx, 1, ignoredProviders.providers, ignoredProviders.triedByThisRequest, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, stateful, stickiness, selectedProvider, ignoredProviders.selectedByHeader, false, &choices)

		// If error exists but we have providers, return them
		if err != nil && len(sessionWithProviderMap) != 0 {
			return sessionWithProviderMap, nil
		}

		// If error happens, and we do not have any provider return error
		if err != nil {
			utils.FormatError("could not get a provider addresses", err, utils.LogAttr("GUID", ctx))
			return nil, err
		}
	}
}

// orderForGroupDiversity reorders a QoS-ranked address list so the front covers up to minGroups distinct
// cross-validation groups (highest-QoS provider per new group first), then fills the remaining slots by
// QoS order, returning at most `wanted` addresses. An empty GroupLabel folds into common.DefaultProviderGroup.
//
// perGroupTarget controls how many providers Phase 1 front-loads from each covered group: 1 (the default)
// reproduces the original "one highest-QoS provider per group" behavior; a larger value (the per-group
// quorum's agreement threshold) front-loads up to that many highest-QoS providers from each of minGroups
// groups, so each group can independently reach its internal quorum before QoS fill claims the slots.
// Must be called with csm.lock held (reads csm.pairing).
func (csm *SessionManager) orderForGroupDiversity(ranked []string, wanted, minGroups, perGroupTarget int) []string {
	if perGroupTarget < 1 {
		perGroupTarget = 1
	}
	groupOf := func(addr string) string {
		if cswp, ok := csm.pairing[addr]; ok && cswp.GroupLabel != "" {
			return cswp.GroupLabel
		}
		return common.DefaultProviderGroup
	}

	// Count how many providers each group has available in the ranked pool, so Phase 1 can prefer groups
	// that can actually reach perGroupTarget. Without this, a higher-QoS but under-provisioned group (e.g.
	// one with a single provider) could be opened ahead of a viable one, be unable to reach its internal
	// quorum, and spuriously fail per-group quorum even though a satisfiable set existed.
	groupAvail := make(map[string]int)
	for _, addr := range ranked {
		groupAvail[groupOf(addr)]++
	}

	picked := make([]string, 0, wanted)
	pickedSet := make(map[string]struct{}, wanted)
	groupPickCount := make(map[string]int, minGroups)

	// Phase 1: front-load up to perGroupTarget highest-QoS providers from each of minGroups groups. Run two
	// passes over the QoS-ranked list: the first opens only groups that can reach the full perGroupTarget;
	// the second (a best-effort fallback) opens any remaining group when too few viable groups exist — the
	// per-group gate then fails the request rather than under-validating. In both passes a group is filled
	// only up to perGroupTarget, and no more than minGroups groups are opened.
	phase1 := func(canOpen func(group string) bool) {
		for _, addr := range ranked {
			if len(picked) >= wanted {
				return
			}
			g := groupOf(addr)
			if _, opened := groupPickCount[g]; !opened {
				if len(groupPickCount) >= minGroups || !canOpen(g) {
					continue
				}
			}
			if groupPickCount[g] >= perGroupTarget {
				continue
			}
			picked = append(picked, addr)
			pickedSet[addr] = struct{}{}
			groupPickCount[g]++
		}
	}
	phase1(func(g string) bool { return groupAvail[g] >= perGroupTarget }) // prefer groups that can reach the target
	phase1(func(string) bool { return true })                              // fallback: open any remaining group best-effort

	// Phase 2: fill remaining slots by QoS order with providers not already picked.
	for _, addr := range ranked {
		if len(picked) >= wanted {
			break
		}
		if _, already := pickedSet[addr]; already {
			continue
		}
		picked = append(picked, addr)
		pickedSet[addr] = struct{}{}
	}
	return picked
}

// must be locked before use
func (csm *SessionManager) sortBlockedProviderListByCuServed() {
	// Defining the custom sorting rule (used cu per provider)
	// descending order of cu used (highest to lowest)
	customSort := func(i, j int) bool {
		return csm.pairing[csm.currentlyBlockedProviderAddresses[i]].atomicReadUsedComputeUnits() > csm.pairing[csm.currentlyBlockedProviderAddresses[j]].atomicReadUsedComputeUnits()
	}
	// Sort the slice using the custom sorting rule
	sort.Slice(csm.currentlyBlockedProviderAddresses, customSort)
}

// removes a given address from the valid addresses list, recording WHY it was blocked (MAG-2599).
//
// Deliberately not logged here. Two callers reach this with very different volume — blockProvider,
// once per real block, and UpdateAllProviders' epoch re-block pass, once per carried-over provider
// every epoch — so the operator-facing INFO lives in blockProvider, where the full outcome is known
// and the epoch pass cannot reach it.
func (csm *SessionManager) removeAddressFromValidAddresses(address string, record BlockRecord) error {
	// cs Must be Locked here.
	for idx, addr := range csm.validAddresses {
		if addr == address {
			// remove the index from the valid list.
			csm.validAddresses = append(csm.validAddresses[:idx], csm.validAddresses[idx+1:]...)
			csm.RemoveAddonAddresses("", nil)
			// add the address to our block provider list.
			csm.currentlyBlockedProviderAddresses = append(csm.currentlyBlockedProviderAddresses, address)
			csm.blockedProviderRecords[address] = record
			// sort the blocked provider list by cu served
			csm.sortBlockedProviderListByCuServed()
			provider, ok := csm.pairing[addr]
			if ok {
				// Published here, not from a goroutine: a goroutine could land after a later release's
				// publication and leave the provider reading blocked while it serves (MAG-4919).
				info := csm.RPCEndpoint()
				csm.metricsManager.SetBlockedProvider(info.ChainID, info.ApiInterface, addr, provider.Endpoints[0].NetworkAddress, true)
			}
			return nil
		}
	}
	return AddressIndexWasNotFoundError
}

// blockDetail renders the discriminating number a block call site carried, for the operator-facing
// record. Both counters are zero on paths that carry neither (the dead-session cap), which is
// itself the honest answer: nothing was counted, the allowance was simply reached.
func blockDetail(disconnections, consecutiveErrors uint64) string {
	switch {
	case disconnections > 0 && consecutiveErrors > 0:
		return fmt.Sprintf("disconnections=%d consecutiveErrors=%d", disconnections, consecutiveErrors)
	case disconnections > 0:
		return fmt.Sprintf("disconnections=%d", disconnections)
	case consecutiveErrors > 0:
		return fmt.Sprintf("consecutiveErrors=%d", consecutiveErrors)
	default:
		return ""
	}
}

// Blocks a provider making him unavailable for pick this epoch, will also report him as unavailable if reportProvider is set to true.
// Validates that the sessionEpoch is equal to cs.currentEpoch otherwise doesn't take effect.
//
// reason names WHY, and is recorded against the address for as long as the block stands so
// /debug/provider-routing, the per-reason gauge and the log line below can all answer the question
// (MAG-2599). Every call site names one; there is no default.
func (csm *SessionManager) blockProvider(ctx context.Context, address string, reason BlockReason, reportProvider bool, sessionEpoch uint64, disconnections uint64, consecutiveErrors uint64, reconnectCallback func() error) error {
	utils.FormatDebug("🔒 BLOCKING PROVIDER", utils.LogAttr("address", address), utils.LogAttr("reason", reason), utils.LogAttr("GUID", ctx))

	// find Index of the address
	if sessionEpoch != csm.atomicReadCurrentEpoch() { // we read here atomically so cs.currentEpoch cant change in the middle, so we can save time if epochs mismatch
		return EpochMismatchError
	}

	// Set only once the provider is genuinely out of rotation, so the INFO below cannot fire for a
	// block that did not happen — an epoch mismatch, or an address in neither pool.
	var blocked *BlockRecord
	var blockedCount, validRemaining int

	csm.lock.Lock() // we lock RW here because we need to make sure nothing changes while we verify validAddresses/addedToPurgeAndReport
	defer func() {
		csm.lock.Unlock()

		// Logged after the unlock, not under it: this is the one operator-facing line for the whole
		// block decision, and formatting it is not worth holding the write lock the relay path
		// needs. Every field was captured above while the lock was held.
		if blocked != nil {
			utils.FormatEvent(utils.LOG_INFO, EventProviderBlocked, "provider blocked", nil, append(csm.lifecycleAttrs(address),
				utils.LogAttr("address", address),
				utils.LogAttr("block_reason", blocked.Reason),
				utils.LogAttr("detail", blocked.Detail),
				utils.LogAttr("reported", blocked.Reported),
				utils.LogAttr("scope", blockScope(blocked.Backup)),
				utils.LogAttr("blocked_count", blockedCount),
				utils.LogAttr("valid_remaining", validRemaining),
				utils.LogAttr("GUID", ctx),
			)...)
		}
	}()

	if sessionEpoch != csm.atomicReadCurrentEpoch() { // After we lock we need to verify again that the epoch didn't change while we waited for the lock.
		return EpochMismatchError
	}

	// Reported is filled in after the report flow below, not from reportProvider: asking to report
	// and actually reporting are different outcomes — the report is a no-op on an address already
	// in the register, and the epoch's release pass reads that field.
	record := BlockRecord{
		Reason: reason,
		Since:  time.Now(),
		Detail: blockDetail(disconnections, consecutiveErrors),
	}

	err := csm.removeAddressFromValidAddresses(address, record)
	if err != nil {
		if errors.Is(err, AddressIndexWasNotFoundError) {
			// Address not in validAddresses — check if it's a backup provider and block it there.
			if _, isBackup := csm.backupProviders[address]; isBackup {
				// Already out — leave the first reason and Since standing, and emit nothing. The
				// regular path gets this for free (removeAddressFromValidAddresses returns
				// AddressIndexWasNotFoundError once the address has left validAddresses); backups
				// had no equivalent, so a failing backup re-fired the INFO on every block-triggering
				// failure, reset its Since so blocked_for never grew, and overwrote the reason that
				// actually took it out with whatever failed last.
				if _, alreadyBlocked := csm.blockedBackupProviders[address]; !alreadyBlocked {
					csm.blockedBackupProviders[address] = struct{}{}
					record.Backup = true
					csm.blockedProviderRecords[address] = record
					blocked = &record
				}
			} else {
				utils.FormatDebug("address was not found in valid addresses list", utils.Attribute{Key: "address", Value: address}, utils.Attribute{Key: "error", Value: err}, utils.Attribute{Key: "validAddresses", Value: csm.validAddresses}, utils.LogAttr("GUID", ctx))
			}
		} else {
			return err
		}
	} else {
		blocked = &record
	}

	// A caller asking to report reports, first offence or not. The second-chance arm that used to
	// withhold the first report for 3 minutes was removed with FAILOVER-TASKS section 2 — see
	// OnSessionFailure for why it was never a health mechanism.
	reportedNow := false
	if reportProvider {
		csm.reportedProviders.ReportProvider(address, consecutiveErrors, disconnections, reconnectCallback)
		reportedNow = true
	}

	// Whether the provider was actually reported is only known after the flow above, and the epoch's
	// release pass reads that field — so the stored record and the log both have to wait for it.
	if blocked != nil {
		blocked.Reported = reportedNow
		csm.blockedProviderRecords[address] = *blocked
		blockedCount = csm.blockedTotalLocked()
		validRemaining = len(csm.validAddresses)
	} else {
		csm.refreshBlockOutcomeLocked(address, reportedNow)
	}

	return nil
}

// refreshBlockOutcomeLocked updates the record of an ALREADY-blocked provider with the outcome of a
// repeat block.
//
// A repeat call takes the provider out of nothing — it is already out — so the identity of the block
// (Reason, Since, Detail) stays with the call that actually did it. But the report flow runs
// regardless of that: a call can block nothing and still be the one that puts the address into the
// reported register. On that call blocked is nil, so without this the record keeps Reported = false
// forever — the map is edge-triggered and the next edge is the release.
//
// That inverts the contract BlockRecord documents: Reported == false is supposed to mean the
// 30-second reconnect loop will never look at this provider, so an operator reads
// /debug/provider-routing and concludes manual intervention is needed while the reconnect loop is in
// fact already working on it.
//
// Reported is never cleared here: a provider that has been reported stays reported for as long as
// the block stands. csm.lock must be held.
func (csm *SessionManager) refreshBlockOutcomeLocked(address string, reportedNow bool) {
	if !reportedNow {
		return
	}
	record, ok := csm.blockedProviderRecords[address]
	if !ok {
		return // not blocked in either store — nothing this call did, and nothing to refresh
	}
	if !record.Reported {
		record.Reported = true
		csm.blockedProviderRecords[address] = record
	}
}

// blockScope renders which pool a block landed in, for logs and debug output.
func blockScope(backup bool) string {
	if backup {
		return "backup"
	}
	return "primary"
}

// releaseWithoutPenalty is the shared body of the "this told us nothing about the
// provider" release paths. It returns the reserved compute units and unlocks the session,
// deliberately recording NO QoS failure, NO consecutive provider error, and NO optimizer
// availability sample. caller names the entry point so a lock-order violation still
// reports the site that caused it.
func (csm *SessionManager) releaseWithoutPenalty(session *SingleSession, reason error, caller string) error {
	if err := session.VerifyLock(); err != nil {
		return fmt.Errorf("%s, consumerSession.lock must be locked before accessing this method: %w", caller, err)
	}

	cuToDecrease := session.LatestRelayCu
	parentProviderSessions := session.Parent
	session.LatestRelayCu = 0
	session.Free(reason)

	return parentProviderSessions.decreaseUsedComputeUnits(cuToDecrease)
}

// OnSessionDiscarded releases a session that was selected but intentionally
// dropped before any relay was dispatched. It returns the reserved compute
// units and unlocks the session without recording a QoS failure or adding a
// consecutive provider error: no upstream request was made, so availability
// was not actually tested.
func (csm *SessionManager) OnSessionDiscarded(session *SingleSession, reason error) error {
	return csm.releaseWithoutPenalty(session, reason, "OnSessionDiscarded")
}

// OnSessionCancelled releases a session whose relay WAS dispatched but was then cancelled
// by us — a relay-race loser on a stateful broadcast, or a client that hung up — rather
// than answered or failed by the endpoint (MAG-2648).
//
// It shares OnSessionDiscarded's accounting, and for the same reason: the endpoint's
// availability was never actually tested. It was mid-flight and we told it to stop. Routing
// these through OnSessionFailure is the bug — that path calls AddFailedRelay (which lands
// in the availability ratio), appends a consecutive error, and feeds the optimizer an
// availability sample of 0, penalising a node that did nothing wrong. On a broadcast the
// fastest node wins and EVERY other healthy node takes that hit, so the damage is
// structural rather than correlated with node quality.
//
// It is a separate name from OnSessionDiscarded on purpose: "discarded" means never sent,
// and a reader at the call site needs to be able to tell those apart even though the
// bookkeeping is identical today.
func (csm *SessionManager) OnSessionCancelled(session *SingleSession, reason error) error {
	return csm.releaseWithoutPenalty(session, reason, "OnSessionCancelled")
}

// OnSessionRateLimited releases a session whose relay the upstream refused for rate. A
// rate-limit is neither failure nor success — the endpoint is healthy but busy, and it
// was not exercised — so no QoS sample lands in either direction. The hold-off registry,
// not session scoring, is what keeps traffic away from it (docs/RATE-LIMIT-HOLDOFF.md).
func (csm *SessionManager) OnSessionRateLimited(session *SingleSession, reason error) error {
	return csm.releaseWithoutPenalty(session, reason, "OnSessionRateLimited")
}

// OnSessionNotScored releases a session whose endpoint gave a reply that leaves its score untouched:
// an unknown reply, a refusal of the router, or a well-formed request it turned down (rulebook Part
// I: "'Not scored' means none: the score is untouched"; common.UnscoredReply). No availability or
// latency sample lands, and the session's consecutive errors are neither added to nor cleared.
func (csm *SessionManager) OnSessionNotScored(session *SingleSession, reason error) error {
	return csm.releaseWithoutPenalty(session, reason, "OnSessionNotScored")
}

// OnSessionDataNotHeld releases a session whose endpoint answered that it does not hold the
// requested data (SubCategoryDataScope). The fast error says nothing about availability or latency,
// so neither is sampled; the endpoint's tip still is evidence, so a lagging node keeps losing sync.
func (csm *SessionManager) OnSessionDataNotHeld(session *SingleSession, reason error) error {
	if err := session.VerifyLock(); err != nil {
		return fmt.Errorf("OnSessionDataNotHeld, consumerSession.lock must be locked before accessing this method: %w", err)
	}
	if endpointBlock := csm.endpointTipBlock(session); endpointBlock > 0 {
		go csm.providerOptimizer.AppendSyncData(session.Parent.PublicAddress, uint64(endpointBlock), csm.resolveSyncReference())
	}
	return csm.releaseWithoutPenalty(session, reason, "OnSessionDataNotHeld")
}

// endpointTipBlock reads the session endpoint's tip from the shared endpointtip store, 0 when unknown.
// It can be a PEER pod's observation (the fleet tracker gate): block height belongs to the endpoint,
// not to the path, so a provider lagging only on this pod's path may not be demoted.
func (csm *SessionManager) endpointTipBlock(session *SingleSession) int64 {
	drsc, ok := session.Connection.(*DirectRPCSessionConnection)
	if !ok || drsc.Endpoint == nil {
		return 0
	}
	if notCurrent := csm.tipNotCurrent.Load(); notCurrent != nil && (*notCurrent)(drsc.Endpoint.NetworkAddress) {
		return 0
	}
	info := csm.RPCEndpoint()
	return endpointtip.Default().Block(endpointtip.Key(info.ChainID, info.ApiInterface, drsc.Endpoint.NetworkAddress))
}

// Report session failure, mark it as blocked from future usages, report if timeout happened.
func (csm *SessionManager) OnSessionFailure(session *SingleSession, errorReceived error) error {
	return csm.releaseWithAvailabilityFailure(session, errorReceived, "OnSessionFailure")
}

// OnSessionUnresponsive releases a session that was still silent when the request's budget expired
// — the endpoint hung. Records the same availability failure as OnSessionFailure.
//
// Separate from OnSessionFailure on purpose: "failed" means the endpoint answered with something
// unusable, "unresponsive" means it answered nothing, and a punishment added to failure handling
// later must not land on hangs by default. Same reasoning as OnSessionDiscarded vs
// OnSessionCancelled above.
//
// Not OnSessionCancelled: that is for a relay we stopped while it still had budget left (a race
// loser or client disconnect), where availability was never tested. Routing a hang there records
// nothing, so the endpoint keeps its score and is selected again.
func (csm *SessionManager) OnSessionUnresponsive(session *SingleSession, errorReceived error) error {
	return csm.releaseWithAvailabilityFailure(session, errorReceived, "OnSessionUnresponsive")
}

func (csm *SessionManager) releaseWithAvailabilityFailure(session *SingleSession, errorReceived error, caller string) error {
	// session must be locked when getting here.
	if err := session.VerifyLock(); err != nil {
		return fmt.Errorf("%s, consumerSession.lock must be locked before accessing this method, additional info: %w", caller, err)
	}
	// redemptionSession = true, if we got this provider from the blocked provider list.
	// if so, it means we already reported this provider and blocked it we do not need to do it again.
	// due to session failure we also don't need to remove it from the blocked provider list.
	// we will just update the QOS info, and return
	redemptionSession := session.Parent.atomicReadBlockedStatus() == BlockedProviderSessionUsedStatus

	// consumer Session should be locked here. so we can just apply the session failure here.
	if session.BlockListed {
		// if consumer session is already blocklisted, free it and return an error.
		// CRITICAL: Must call Free() to release the lock even when returning early
		session.Free(errorReceived)
		return fmt.Errorf("trying to report a session failure of a blocklisted consumer session: %w", SessionIsAlreadyBlockListedError)
	}

	// check if need to block & report
	var blockProvider, reportProvider bool
	// Why we would block, for the operator-facing record. Only the explicit sentinels reach
	// blockProvider from here now that the never-served rule is gone (FAILOVER-TASKS section 2).
	blockReason := BlockReasonExplicitSignal
	if errors.Is(errorReceived, ReportAndBlockProviderError) {
		blockProvider = true
		reportProvider = true
	} else if errors.Is(errorReceived, BlockProviderError) {
		blockProvider = true
	}

	if errors.Is(errorReceived, BlockEndpointError) {
		utils.FormatTrace("Got BlockEndpointError, blocking endpoint and session",
			utils.LogAttr("error", errorReceived),
			utils.LogAttr("sessionID", session.SessionId),
		)

		// Block the endpoint and the consumer session from future usages
		// Only block EndpointConnection for provider-relay sessions
		if session.EndpointConnection != nil {
			session.EndpointConnection.blockListed.Store(true)
		}
		session.BlockListed = true
	}

	csm.qosManager.AddFailedRelay(session.epoch, session.SessionId)
	session.ConsecutiveErrors = append(session.ConsecutiveErrors, errorReceived)
	session.errorsCount += 1
	// if this session failed more than MaximumNumberOfFailuresAllowedPerConsumerSession times or session went out of sync we block it.
	if len(session.ConsecutiveErrors) > MaximumNumberOfFailuresAllowedPerConsumerSession || IsSessionSyncLoss(errorReceived) {
		utils.FormatInfo("Blocking consumer session",
			utils.LogAttr("ConsecutiveErrors", session.ConsecutiveErrors),
			utils.LogAttr("errorsCount", session.errorsCount),
			utils.LogAttr("id", session.SessionId),
		)
		session.BlockListed = true // block this session from future usages

		// A dead session used to block the whole provider here when its compute-unit total showed
		// no successful relay ("never served successfully"), granting a 3-minute second chance
		// instead of reporting it. Both were removed with FAILOVER-TASKS section 2:
		//
		//   - The rule only ever caught a provider broken from its very first request. One success
		//     leaves a permanent entry on the total, after which it can never fire again — so a
		//     provider that worked an hour ago and is failing everything now was never caught.
		//     Concurrent in-flight requests inflate the same total, switching it off on a busy
		//     router, and the epoch rebuild resets it every 15 minutes anyway.
		//   - The second chance was not a health mechanism. It came from the upstream provider-relay protocol, where reporting a
		//     provider filed an on-chain unresponsiveness complaint against an operator with staked
		//     collateral; the 3 minutes existed so a brief restart could not cost them money. This
		//     product submits that list nowhere, so the penalty it deferred does not exist.
		//
		// bench-after replaces both. A timed return after a bench is section 3's cooldown.
	}
	cuToDecrease := session.LatestRelayCu
	// latency, isHangingApi, syncScore aren't updated when there is a failure
	go csm.providerOptimizer.AppendRelayFailure(session.Parent.PublicAddress)
	session.LatestRelayCu = 0 // making sure no one uses it in a wrong way
	consecutiveErrors := uint64(len(session.ConsecutiveErrors))
	parentProviderSessions := session.Parent // must read this pointer before unlocking
	csm.updateMetricsManager(session, time.Duration(0), false)
	// finished with session here can unlock.
	session.Free(errorReceived) // we unlock before we change anything in the parent ProviderSessions

	err := parentProviderSessions.decreaseUsedComputeUnits(cuToDecrease) // change the cu in parent
	if err != nil {
		return err
	}

	if !redemptionSession && blockProvider {
		publicProviderAddress, pairingEpoch := parentProviderSessions.getPublicAddressAndPairingEpoch()
		err = csm.blockProvider(context.Background(), publicProviderAddress, blockReason, reportProvider, pairingEpoch, 0, consecutiveErrors, nil)
		if err != nil {
			if errors.Is(err, EpochMismatchError) {
				return nil // no effects this epoch has been changed
			}
			return err
		}
	}
	return nil
}

// validating if the provider is currently not in valid addresses list. if the session was successful we can return the provider
// to our valid addresses list and resume its usage
//
// route names WHO is releasing it. There are more ways back into the pool than out of it and they
// can undo one another — the health probe in particular can release a provider on cheap-poll
// evidence moments after real relay traffic blocked it — so the route is logged alongside the
// reason the provider was blocked in the first place (MAG-2599). Grepping one address then yields
// the block and its matching release.
func (csm *SessionManager) validateAndReturnBlockedProviderToValidAddressesList(providerAddress string, route ReleaseRoute) {
	csm.lock.Lock()
	defer csm.lock.Unlock()
	csm.validateAndReturnBlockedProviderToValidAddressesListLocked(providerAddress, route)
}

// internal version that assumes csm.lock is already held
func (csm *SessionManager) validateAndReturnBlockedProviderToValidAddressesListLocked(providerAddress string, route ReleaseRoute) {
	for idx, addr := range csm.currentlyBlockedProviderAddresses {
		if addr == providerAddress {
			// Remove it from the csm.currentlyBlockedProviderAddresses
			csm.currentlyBlockedProviderAddresses = append(csm.currentlyBlockedProviderAddresses[:idx], csm.currentlyBlockedProviderAddresses[idx+1:]...)
			record, released := csm.releaseBlockRecordLocked(providerAddress, false)
			// Reapply it to the valid addresses — but never duplicate (an address blocked once is
			// absent from validAddresses, yet a concurrent restore path makes the guard cheap insurance).
			if !slices.Contains(csm.validAddresses, addr) {
				csm.validAddresses = append(csm.validAddresses, addr)
			}
			// Purge the current addon addresses so it will be created again next time get session is called.
			csm.RemoveAddonAddresses("", nil)
			// Reset redemption status
			if provider, ok := csm.pairing[providerAddress]; ok {
				info := csm.RPCEndpoint()
				provider.atomicWriteBlockedStatus(BlockedProviderSessionUnusedStatus)
				csm.metricsManager.SetBlockedProvider(info.ChainID, info.ApiInterface, providerAddress, provider.Endpoints[0].NetworkAddress, false)
			}
			if released {
				csm.logProviderReleased(providerAddress, record, route, csm.blockedTotalLocked())
			}
			return
		}
	}
	// if we didn't find it, we might had two sessions in parallel and thats ok. the first one dealt with it we can just return
}

// blockRecordOrUnknownLocked returns a blocked provider's record, or a placeholder when none is
// stored. csm.lock must be held.
//
// The placeholder fails CLOSED: Reported is true, so an unknown block faces the epoch's probe rather
// than being waved through. That field decides whether a re-blocked provider has to prove itself,
// and its zero value would read as "never reported, no evidence against it, let it back in" — which
// is precisely the free clean slate the re-block exists to prevent. When we do not know why a
// provider is out, the safe answer is to make it prove itself, not to assume the best.
//
// Reaching this means a block path did not record a reason, which is a bug in that path rather than
// a state to tolerate quietly — hence the warning.
func (csm *SessionManager) blockRecordOrUnknownLocked(providerAddress string) BlockRecord {
	if record, ok := csm.blockedProviderRecords[providerAddress]; ok {
		return record
	}
	utils.FormatWarning("blocked provider carried no block record at the epoch boundary", nil,
		utils.LogAttr("address", providerAddress),
	)
	return BlockRecord{Reason: BlockReasonPreviousEpoch, Since: time.Now(), Reported: true}
}

// releaseBlockedProvider returns a provider to routing in both pools: off the primaries' blocked
// list and off the blocked backups. A pool it is not blocked in is left as it is.
func (csm *SessionManager) releaseBlockedProvider(providerAddress string, route ReleaseRoute) {
	csm.lock.Lock()
	defer csm.lock.Unlock()
	csm.validateAndReturnBlockedProviderToValidAddressesListLocked(providerAddress, route)
	csm.releaseBlockedBackupLocked(providerAddress, route)
}

// releaseBlockedBackupLocked lifts a backup's block and logs the release. A no-op when the backup is
// not blocked. csm.lock must be held.
func (csm *SessionManager) releaseBlockedBackupLocked(providerAddress string, route ReleaseRoute) {
	if _, blocked := csm.blockedBackupProviders[providerAddress]; !blocked {
		return
	}
	delete(csm.blockedBackupProviders, providerAddress)
	// Same reset the primaries' release performs: the lent flag belongs to the block that just
	// ended. A backup lent while stalled keeps the flag until it is released (OnSessionDone), and
	// this release may come from another route (the head-stall step, the probe).
	if provider := csm.backupProviders[providerAddress]; provider != nil {
		provider.atomicWriteBlockedStatus(BlockedProviderSessionUnusedStatus)
	}
	if record, released := csm.releaseBlockRecordLocked(providerAddress, true); released {
		csm.logProviderReleased(providerAddress, record, route, csm.blockedTotalLocked())
	}
}

// blockedTotalLocked is how many providers are out across both pools — the number an operator wants
// beside a block or release line. csm.lock must be held.
func (csm *SessionManager) blockedTotalLocked() int {
	return len(csm.currentlyBlockedProviderAddresses) + len(csm.blockedBackupProviders)
}

// releaseBlockRecordLocked is called after an address has been removed from ONE of the two blocked
// stores. releasedBackup names which one. It hands back the record describing the block that just
// ended, and reports whether there was one to end.
//
// The two stores hold one record between them, so the release has to ask about both — a provider
// configured as regular AND backup can be blocked in each (the epoch re-block pass does exactly
// that). Dropping the record on the first release would strip the reason from a block that is still
// standing, leaving a genuinely blocked provider with no reason on /debug/provider-routing, missing
// from the per-reason gauge, and eventually released with no log line at all. So the record survives
// while the other store holds the address, re-pointed at the block that remains.
//
// A surviving record does NOT mean the caller should stay quiet. The two stores gate different
// traffic: currentlyBlockedProviderAddresses keeps a provider out of ordinary selection, while
// blockedBackupProviders only gates the backup fallback. Releasing the regular block of a dual-pool
// provider genuinely returns it to service even though its backup block stands — reading that as
// "still idle, say nothing" would hide a real return to service, which is the gap this reporting
// exists to close. So every block that ends is announced, carrying the scope of the block that
// ended rather than of one that remains.
//
// Call it ONLY after actually removing the address from a store — a missing record then means a
// block path failed to write one, which is why that case warns. csm.lock must be held.
func (csm *SessionManager) releaseBlockRecordLocked(providerAddress string, releasedBackup bool) (BlockRecord, bool) {
	record, hadRecord := csm.blockedProviderRecords[providerAddress]
	if !hadRecord {
		// The invariant is that a record exists for every blocked address. Reaching here means some
		// block path did not write one — worth surfacing rather than quietly logging "unspecified".
		utils.FormatWarning("released a blocked provider that carried no block record", nil,
			utils.LogAttr("address", providerAddress),
		)
		return BlockRecord{Reason: BlockReasonUnspecified}, false
	}

	ended := record
	ended.Backup = releasedBackup

	if backupRemains, stillBlocked := csm.remainingBlockScopeLocked(providerAddress); stillBlocked {
		record.Backup = backupRemains
		csm.blockedProviderRecords[providerAddress] = record
	} else {
		delete(csm.blockedProviderRecords, providerAddress)
	}
	return ended, true
}

// remainingBlockScopeLocked reports whether the address is still held by either blocked store, and
// if so whether the remaining hold is the backup one. csm.lock must be held.
func (csm *SessionManager) remainingBlockScopeLocked(providerAddress string) (backup, stillBlocked bool) {
	if _, ok := csm.blockedBackupProviders[providerAddress]; ok {
		return true, true
	}
	if slices.Contains(csm.currentlyBlockedProviderAddresses, providerAddress) {
		return false, true
	}
	return false, false
}

// logProviderReleased emits the one operator-facing line for a provider returning to routing.
//
// Logged under csm.lock, unlike its counterpart in blockProvider: every caller holds it, and
// threading the fields back out of all of them would cost more clarity than the lock hold is worth.
// The line is a handful of preformatted fields; a release of the whole blocked list writes one per
// block it ends, the size of the pool at most.
func (csm *SessionManager) logProviderReleased(providerAddress string, record BlockRecord, route ReleaseRoute, blockedCount int) {
	utils.FormatEvent(utils.LOG_INFO, EventProviderUnblocked, "provider released", nil, append(csm.lifecycleAttrs(providerAddress),
		utils.LogAttr("address", providerAddress),
		utils.LogAttr("released_by", route),
		utils.LogAttr("block_reason", record.Reason),
		utils.LogAttr("blocked_for", record.blockedFor(time.Now()).String()),
		utils.LogAttr("scope", blockScope(record.Backup)),
		utils.LogAttr("blocked_count", blockedCount),
	)...)
}

// RestoreRecoveredProvider returns a probe-recovered provider to normal routing (F2). The prober
// (Topic D) re-enables an endpoint's transport bit (Endpoint.Enabled) when it proves recovery, but
// the endpoint can still be unroutable because its PROVIDER is blocked at the session-manager level:
// a regular provider in currentlyBlockedProviderAddresses (absent from validAddresses), or a backup
// in blockedBackupProviders. This restores both so selection can reach it again without waiting for
// the next epoch — the whole point of proactive recovery.
//
// It is idempotent (safe to call once per recovered endpoint even when several endpoints of one
// provider recover in the same cycle) and handles a provider that sits in BOTH pools. The prober
// calls this AFTER Endpoint.RecordProbeVerdict has returned (the endpoint mutex is already released),
// so taking csm.lock here introduces no endpoint.mu→csm.lock nesting.
func (csm *SessionManager) RestoreRecoveredProvider(providerAddress string) {
	// A provider overlapping both pools is restored in both.
	csm.releaseBlockedProvider(providerAddress, ReleaseHealthProbe)

	// Clear any standing report so a re-blocked provider isn't immediately re-blocked at epoch flip.
	// RemoveReport takes its own lock; call it outside csm.lock to avoid any lock-order coupling.
	csm.reportedProviders.RemoveReport(providerAddress)
}

// On a successful session this function will update all necessary fields in the session. and unlock it when it finishes
func (csm *SessionManager) OnSessionDone(
	session *SingleSession,
	latestServicedBlock int64,
	specComputeUnits uint64,
	currentLatency time.Duration,
	syncGap int64,
	numOfProviders int,
	providersCount uint64,
	isHangingApi bool,
	extensions []*spectypes.Extension,
) error {
	// release locks, update CU, relaynum etc..
	if err := session.VerifyLock(); err != nil {
		return fmt.Errorf("OnSessionDone, consumerSession.lock must be locked before accessing this method: %w", err)
	}

	if session.Parent.atomicReadBlockedStatus() == BlockedProviderSessionUsedStatus {
		// this provider is probably in the ignored provider list. we need to validate and return it to valid addresses
		providerAddress := session.Parent.PublicAddress
		parent := session.Parent
		// we want this method to run last after we unlock the consumer session
		// golang defer operates in a Last-In-First-Out (LIFO) order, meaning this defer will run last.
		defer func() {
			go func() {
				// A lent answer does not always leave the provider with a url to dial. The last
				// chance lends a url whatever holds it out: a stall survives the answer, and a
				// client error or the router's own health check never switches the url back on
				// (only a real success does, through ResetHealth, before this runs). Releasing a
				// provider that is still out of rotation hands selection nothing to dial: the next
				// request blocks it again, and the one after borrows it again — a block and a
				// release on every request while the stall lasts (MAG-4737). It stays blocked
				// instead; the head-stall step releases it when the stall clears.
				//
				// The lent flag is cleared only with the release. Two lent requests can be in
				// flight at once: cleared up front, a first answer that leaves the url out would
				// take the flag with it, and the second answer, the real success that switches the
				// url on, would find nothing to act on and leave a usable provider blocked.
				//
				// This clear is also the only one for a provider lent while on neither blocked list
				// (the walk's out-of-rotation group, MAG-4829): the two pool releases clear only an
				// address they hold. The check is best effort, as on the other release routes: a
				// stall or disable landing between this read and the release costs one
				// evidence-driven re-block.
				if !parent.inRotation() {
					return
				}
				parent.atomicWriteBlockedStatus(BlockedProviderSessionUnusedStatus)
				csm.releaseBlockedProvider(providerAddress, ReleaseSuccessfulRelay)
			}()
		}()
	}

	defer session.Free(nil)                // we need to be locked here, if we didn't get it locked we try lock anyway
	session.CuSum += session.LatestRelayCu // add CuSum to current cu usage.
	session.LatestRelayCu = 0              // reset cu just in case
	session.ConsecutiveErrors = []error{}
	session.LatestBlock = latestServicedBlock // update latest serviced block
	// calculate QoS - syncGap is the difference between expected and actual block height (0 if not tracked)
	csm.qosManager.CalculateQoS(csm.atomicReadCurrentEpoch(), session.SessionId, session.Parent.PublicAddress, syncGap, numOfProviders, int64(providersCount))
	if !isHangingApi {
		// Append relay data only for non-hanging apis. Two composed fixes:
		//
		// MAG-1748: latestServicedBlock is the GLOBAL chain-tracker head for methods whose response
		// body carries no block height (eth_getBalance/eth_call/eth_estimateGas) — identical for every
		// provider, so feeding it would leave the per-provider sync-score blind to a stale provider.
		// Prefer the per-endpoint ChainTracker block (Endpoint.LatestBlock, kept current regardless of
		// method) so a lagging provider is actually demoted.
		syncBlock := uint64(latestServicedBlock)
		if endpointBlock := csm.endpointTipBlock(session); endpointBlock > 0 {
			syncBlock = uint64(endpointBlock)
		}
		// F4/F5: resolve THIS interface's consensus baseline so the optimizer measures sync lag
		// against the agreed tip — or omits sync when there is no fresh majority — instead of the
		// shared-getter/max-across-providers behavior. The per-endpoint block above is the provider's
		// observed position; syncRef is the reference it is compared against.
		syncRef := csm.resolveSyncReference()
		// Still a goroutine, unlike the metric increments: OnSessionDone runs before the relay
		// goroutine hands its result to the processor, and AppendRelayDataConsensus rebuilds the
		// chain's adaptive T-Digest under a chain-global lock on every sample. Inline, that
		// rebuild would sit on every response's latency. Inline it once the rebuild is off the
		// per-sample path (audit §4.6 F1).
		go csm.providerOptimizer.AppendRelayDataConsensus(session.Parent.PublicAddress, currentLatency, specComputeUnits, syncBlock, syncRef)
	}

	csm.updateMetricsManager(session, currentLatency, !isHangingApi) // apply latency only for non hanging apis
	return nil
}

// updates QoS metrics for a provider
// session should still be locked when accessing this method as it fetches information from the session it self
func (csm *SessionManager) updateMetricsManager(session *SingleSession, relayLatency time.Duration, sessionSuccessful bool) {
	if csm.metricsManager == nil {
		return
	}
	info := csm.RPCEndpoint()
	apiInterface := info.ApiInterface
	chainId := info.ChainID

	var lastQos *pairingtypes.QualityOfServiceReport
	lastQoSReport := csm.qosManager.GetLastQoSReport(csm.atomicReadCurrentEpoch(), session.SessionId)
	if lastQoSReport != nil {
		qos := *lastQoSReport
		lastQos = &qos
	}

	var lastReputation *pairingtypes.QualityOfServiceReport
	lastReputationReport := csm.qosManager.GetLastReputationQoSReport(csm.atomicReadCurrentEpoch(), session.SessionId)
	if lastReputationReport != nil {
		qosRep := *lastReputationReport
		lastReputation = &qosRep
	}
	publicProviderAddress := session.Parent.PublicAddress
	publicProviderEndpoint := session.Parent.Endpoints[0].NetworkAddress
	// Capture the session-owned fields while the caller still holds the session lock (this method is
	// documented as called under it). The goroutine below outlives OnSessionDone's `defer Free`, so a
	// concurrent relay can re-acquire the session and mutate LatestBlock/RelayNum (SetUsageForSession)
	// — reading them inside the goroutine was a data race. Snapshot, then read only locals.
	latestBlock := session.LatestBlock
	relayNum := session.RelayNum

	csm.metricsManager.SetQOSMetrics(chainId, apiInterface, publicProviderAddress, publicProviderEndpoint, lastQos, lastReputation, latestBlock, relayNum, relayLatency, sessionSuccessful)
}

// setSelectionStats stores the latest selection stats (thread-safe)
func (csm *SessionManager) setSelectionStats(stats *provideroptimizer.SelectionStats) {
	csm.selectionStatsLock.Lock()
	defer csm.selectionStatsLock.Unlock()
	csm.latestSelectionStats = stats
}

// GetSelectionStats retrieves the latest selection stats (thread-safe)
func (csm *SessionManager) GetSelectionStats() *provideroptimizer.SelectionStats {
	csm.selectionStatsLock.RLock()
	defer csm.selectionStatsLock.RUnlock()
	return csm.latestSelectionStats
}

// Get the reported providers currently stored in the session manager.
func (csm *SessionManager) GetReportedProviders(epoch uint64) []*pairingtypes.ReportedProvider {
	// Hold the read lock for the entire operation so that UpdateAllProviders cannot
	// reset reportedProviders and rebuild pairing between the epoch check and the
	// pairing lookup, which would cause a spurious "not found" error.
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	if epoch != csm.atomicReadCurrentEpoch() {
		return nil // if epochs are not equal, we will return an empty list.
	}
	reportedProviders := csm.reportedProviders.GetReportedProviders()
	filteredReportedProviders := []*pairingtypes.ReportedProvider{}
	for _, reportedProvider := range reportedProviders {
		_, ok := csm.pairing[reportedProvider.Address]
		if !ok {
			// Provider may be a backup provider — they are stored separately
			// from the main pairing but can still be reported on failure.
			_, ok = csm.backupProviders[reportedProvider.Address]
		}
		if !ok {
			utils.FormatError("Failed to find a reported provider in pairing list", nil, utils.LogAttr("provider_address", reportedProvider.Address), utils.LogAttr("epoch", csm.currentEpoch))
			continue
		}
		filteredReportedProviders = append(filteredReportedProviders, reportedProvider)
	}
	return filteredReportedProviders
}

// Atomically read csm.pairingAddressesLength for data reliability.
func (csm *SessionManager) GetAtomicPairingAddressesLength() uint64 {
	return atomic.LoadUint64(&csm.pairingAddressesLength)
}

// On a successful Subscribe relay
func (csm *SessionManager) OnSessionDoneIncreaseCUOnly(session *SingleSession, latestServicedBlock int64) error {
	if err := session.VerifyLock(); err != nil {
		return fmt.Errorf("OnSessionDoneIncreaseRelayAndCu consumerSession.lock must be locked before accessing this method: %w", err)
	}

	defer session.Free(nil) // we need to be locked here, if we didn't get it locked we try lock anyway
	session.LatestBlock = latestServicedBlock
	session.CuSum += session.LatestRelayCu // add CuSum to current cu usage.
	session.LatestRelayCu = 0              // reset cu just in case
	session.ConsecutiveErrors = []error{}
	return nil
}

func (csm *SessionManager) GenerateReconnectCallback(providerSessions *ProviderSessions) func() error {
	return func() error {
		ctx := utils.WithUniqueIdentifier(context.Background(), utils.GenerateUniqueIdentifier()) // unique identifier for retries
		providerAddress, err := csm.probeProvider(ctx, providerSessions, csm.atomicReadCurrentEpoch(), true)
		if err == nil {
			utils.FormatEvent(utils.LOG_INFO, EventProviderReconnected, "Reconnecting provider succeeded returning provider to valid addresses list", nil,
				append(csm.lifecycleAttrs(providerAddress), utils.LogAttr("provider", providerAddress))...)
			// csm.pairing and csm.backupProviders are built from separate inputs by
			// UpdateAllProviders with no dedup, so a provider address can legitimately
			// appear in both. Release both sides independently.
			csm.releaseBlockedProvider(providerAddress, ReleaseReconnectLoop)
		}
		return err
	}
}

// checkAndUnblockHealthyReBlockedProviders checks providers that were re-blocked from previous epoch
// and immediately unblocks them if their probe was successful. This only happens at epoch transitions.
// Other providers and normal blocking behavior during an epoch remain unchanged.
//
// generation is the pairing generation of the UpdateAllProviders that carried the set over. A later
// update replaces the set with its own and starts its own pass, so this pass leaves that set alone.
// It used to clear it: a pass that had not finished when the next update came wiped the next
// update's set, and that update's pass then released no one (MAG-4919).
func (csm *SessionManager) checkAndUnblockHealthyReBlockedProviders(ctx context.Context, epoch uint64, generation uint64) {
	// Check if epoch is still current - if epoch changed, our previousEpochBlockedProviders data is stale
	currentEpoch := csm.atomicReadCurrentEpoch()
	if epoch != currentEpoch {
		utils.FormatDebug("Skipping re-blocked provider check due to epoch change",
			utils.Attribute{Key: "requestedEpoch", Value: epoch},
			utils.Attribute{Key: "currentEpoch", Value: currentEpoch},
		)
		return
	}

	// Ensure context has unique identifier for probing
	if _, found := utils.GetUniqueIdentifier(ctx); !found {
		ctx = utils.AppendUniqueIdentifier(ctx, utils.GenerateUniqueIdentifier())
	}

	// Clean up previousEpochBlockedProviders after processing, unless a later update has replaced it
	defer func() {
		csm.lock.Lock()
		if csm.pairingGeneration == generation {
			csm.previousEpochBlockedProviders = make(map[string]BlockRecord)
		}
		csm.lock.Unlock()
	}()

	type reBlockedProviderInfo struct {
		cswp     *ProviderSessions
		isBackup bool
	}

	csm.lock.Lock()
	if csm.pairingGeneration != generation {
		csm.lock.Unlock()
		utils.FormatDebug("Skipping re-blocked provider check: a later pairing update carried its own set over",
			utils.Attribute{Key: "generation", Value: generation},
			utils.LogAttr("GUID", ctx),
		)
		return
	}

	// First pass: Identify which re-blocked providers had successful probes
	providersNeedingComprehensiveProbe := make(map[string]reBlockedProviderInfo)

	for blockedAddr, carried := range csm.previousEpochBlockedProviders {
		cswp, exists := csm.pairing[blockedAddr]
		isBackup := false
		if !exists {
			cswp, exists = csm.backupProviders[blockedAddr]
			isBackup = true
		}
		if !exists {
			continue // Provider not in current pairing or backup list
		}

		// A backup ALWAYS takes the comprehensive-probe branch: !isBackup short-circuits, so a
		// backup's report state is never consulted at all. That is deliberate — report state is
		// only meaningful as a health signal for a provider we actually have evidence about, and
		// a backup that was never selected has none. Falling through to "not reported" for it would
		// read that as "healthy" and unblock it with no real check.
		//
		// The report state comes from the CARRIED BLOCK RECORD, not from csm.reportedProviders.
		// The live register cannot answer this question at an epoch transition: UpdateAllProviders
		// calls reportedProviders.Reset() in its body, before it starts the goroutine this pass
		// runs in — so a report made before the update is gone by the time we get here. Reading
		// it made every non-backup look unreported, sent all of them down the immediate-unblock
		// branch, and left this else-branch unreachable for regular providers. The whole point of
		// re-blocking them ("prevents known-bad providers from getting a clean slate") was undone
		// in the same tick.
		//
		// The record is the honest source: it holds whether the provider was reported at the moment
		// it was blocked, which is exactly what the register held before the reset.
		if !isBackup && !carried.Reported {
			// Non-backup provider that was never reported — no evidence it is bad. Unblock
			// immediately.
			utils.FormatEvent(utils.LOG_INFO, EventProviderEpochRelease, "Re-blocked provider's probe succeeded, immediately unblocking", nil, append(csm.lifecycleAttrs(blockedAddr),
				utils.LogAttr("route", ReleaseEpochNotReported),
				utils.Attribute{Key: "provider", Value: blockedAddr},
				utils.Attribute{Key: "isBackup", Value: isBackup},
				utils.Attribute{Key: "epoch", Value: epoch},
				utils.LogAttr("GUID", ctx),
			)...)
			csm.validateAndReturnBlockedProviderToValidAddressesListLocked(blockedAddr, ReleaseEpochNotReported)
			// No RemoveReport here. UpdateAllProviders resets the register in its body before this
			// pass runs, so there has never been anything to remove — and this branch no longer
			// consults it at all. Leaving the call in would suggest the register is meaningful on
			// this path, which is the assumption that produced the bug above.
		} else {
			// Either a backup provider (always routed here by the short-circuit above),
			// or a non-backup that was reported for relay failures.
			// In both cases, run a comprehensive probe with tryReconnect=true.
			providersNeedingComprehensiveProbe[blockedAddr] = reBlockedProviderInfo{cswp: cswp, isBackup: isBackup}
			utils.FormatDebug("Re-blocked provider needs explicit probe",
				utils.Attribute{Key: "provider", Value: blockedAddr},
				utils.Attribute{Key: "isBackup", Value: isBackup},
				utils.Attribute{Key: "epoch", Value: epoch},
				utils.LogAttr("GUID", ctx),
			)
		}
	}
	csm.lock.Unlock()

	// Second pass: For providers that failed initial probe, try comprehensive probe with reconnection
	for blockedAddr, info := range providersNeedingComprehensiveProbe {
		utils.FormatDebug("Attempting comprehensive probe with endpoint reconnection",
			utils.Attribute{Key: "provider", Value: blockedAddr},
			utils.Attribute{Key: "isBackup", Value: info.isBackup},
			utils.Attribute{Key: "epoch", Value: epoch},
			utils.LogAttr("GUID", ctx),
		)

		providerAddress, err := csm.probeProvider(ctx, info.cswp, epoch, true)

		if err == nil {
			utils.FormatEvent(utils.LOG_INFO, EventProviderEpochRelease, "Re-blocked provider's comprehensive probe succeeded, immediately unblocking", nil, append(csm.lifecycleAttrs(providerAddress),
				utils.LogAttr("route", ReleaseEpochProbe),
				utils.Attribute{Key: "provider", Value: providerAddress},
				utils.Attribute{Key: "isBackup", Value: info.isBackup},
				utils.Attribute{Key: "epoch", Value: epoch},
				utils.LogAttr("GUID", ctx),
			)...)
			if info.isBackup {
				csm.lock.Lock()
				csm.releaseBlockedBackupLocked(providerAddress, ReleaseEpochProbe)
				csm.lock.Unlock()
			} else {
				csm.validateAndReturnBlockedProviderToValidAddressesList(providerAddress, ReleaseEpochProbe)
			}
			csm.reportedProviders.RemoveReport(providerAddress)
		} else {
			utils.FormatDebug("Re-blocked provider still unhealthy after comprehensive probe, keeping blocked",
				utils.Attribute{Key: "provider", Value: providerAddress},
				utils.Attribute{Key: "isBackup", Value: info.isBackup},
				utils.Attribute{Key: "error", Value: err.Error()},
				utils.Attribute{Key: "epoch", Value: epoch},
				utils.LogAttr("GUID", ctx),
			)
		}
	}
}

func NewSessionManager(
	rpcEndpoint *RPCEndpoint,
	providerOptimizer ProviderOptimizer,
	metricsManager metrics.MetricsManagerInf,
	routerIdentifier string,
	activeSubscriptionProvidersStorage *ActiveSubscriptionProvidersStorage,
) *SessionManager {
	csm := &SessionManager{
		reportedProviders:      NewReportedProviders(),
		metricsManager:         metrics.SafeMetrics(metricsManager),
		routerIdentifier:       routerIdentifier,
		qosManager:             qos.NewQoSManager(),
		blockedBackupProviders: make(map[string]struct{}),
		blockedProviderRecords: make(map[string]BlockRecord),
		rateLimitHoldoff:       holdoff.Shared,
	}
	csm.rpcEndpoint = rpcEndpoint
	csm.providerOptimizer = providerOptimizer
	csm.activeSubscriptionProvidersStorage = activeSubscriptionProvidersStorage
	csm.stickySessions = NewStickySessionStore()
	csm.startStateSizesPublisher()
	return csm
}

// SetStatefulToBackup widens this chain's stateful broadcast to the backup tier
// (--stateful-to-backup). Call it during setup, before the manager serves any relay; it is not
// safe to flip under traffic and there is no reason to.
//
// Left unset the manager keeps stateful relays on the primary tier, which is what every release
// before this flag did.
func (csm *SessionManager) SetStatefulToBackup(enabled bool) {
	csm.statefulToBackup = enabled
}

// ResetTransientFailureState clears every cross-epoch failure-tracking store
// without forcing an epoch transition. The "live pairing" (pairing,
// pairingAddresses, validAddresses, currentlyBlockedProviderAddresses,
// backupProviders) is left intact so the very next relay can route normally.
//
// Used by the /debug/reset-all debug endpoint to return the router to a clean
// state between black-box test runs.
//
// Cleared:
//   - previousEpochBlockedProviders (cross-epoch known-bad memory)
//   - blockedBackupProviders (backup-provider failure memory for this epoch)
//   - stickySessions (session affinities)
//   - reportedProviders (accumulated unresponsiveness reports)
//
// We deliberately do NOT touch currentlyBlockedProviderAddresses: blocking is
// a destructive move (removeAddressFromValidAddresses pops out of
// validAddresses and pushes onto currentlyBlockedProviderAddresses), so
// clearing the latter without restoring those addresses to validAddresses
// would put the provider in routing limbo until the next epoch transition.
// Unblocking is an epoch-boundary operation by design.
func (csm *SessionManager) ResetTransientFailureState() {
	csm.lock.Lock()
	csm.previousEpochBlockedProviders = make(map[string]BlockRecord)
	// Backup blocks are cleared here, so their reason records go with them. Regular blocks are
	// deliberately preserved (see the doc comment above), and so are their records — including for a
	// provider blocked in BOTH pools, whose regular block survives this reset.
	clearedBackups := csm.blockedBackupProviders
	csm.blockedBackupProviders = make(map[string]struct{})
	// Each backup block ended here is written as a provider_unblocked. blocked_count is the blocks
	// standing once that backup is back, so the cleared ones still to come are added.
	remaining := len(clearedBackups)
	for address := range clearedBackups {
		remaining--
		if record, hadRecord := csm.releaseBlockRecordLocked(address, true); hadRecord {
			csm.logProviderReleased(address, record, ReleaseOperatorReset, csm.blockedTotalLocked()+remaining)
		}
	}
	csm.lock.Unlock()

	// stickySessions and reportedProviders carry their own locks; do not hold
	// csm.lock across them to avoid lock-ordering hazards with the rest of the
	// session-manager code.
	if csm.stickySessions != nil {
		csm.stickySessions.Clear()
	}
	if csm.reportedProviders != nil {
		csm.reportedProviders.Reset()
	}

	// Emit the state-size gauges immediately so /debug/reset-all callers see
	// the post-condition (everything at 0) on the very next /metrics scrape,
	// without waiting for the periodic publisher tick.
	csm.publishStateSizes()
}

// ResetEndpointHealth re-enables every endpoint across this manager's active pairing and
// backup providers via Endpoint.ResetHealth (clears ConnectionRefusals, sets Enabled = true).
// Returns the number of endpoints that were actually unhealthy and got re-enabled.
//
// Why this is needed and not covered by the other resets: an endpoint that hits
// MaxConsecutiveConnectionAttempts is disabled (Endpoint.Enabled = false). The ONLY paths
// back are a successful relay through that endpoint or the per-epoch updateEpoch tick, which
// is the only other ResetHealth caller. After an all-providers-down burst every endpoint is
// disabled, so no relay can succeed to re-enable them — and ResetBlockedProviders only refills
// validAddresses, so the next selection immediately re-blocks the providers on their still-
// disabled endpoints. Without re-enabling endpoint health the router stays stuck until the
// next epoch or a pod restart. The debug reset endpoint calls this to recover synchronously.
//
// Snapshot the provider records under csm.lock, then call ResetHealth without holding it:
// ResetHealth and the per-cswp Endpoints read carry their own locks, and not holding csm.lock
// across them avoids the lock-ordering hazards the sibling reset helpers warn about.
func (csm *SessionManager) ResetEndpointHealth() int {
	csm.lock.RLock()
	cswps := make([]*ProviderSessions, 0, len(csm.pairing)+len(csm.backupProviders))
	for _, cswp := range csm.pairing {
		cswps = append(cswps, cswp)
	}
	for _, cswp := range csm.backupProviders {
		cswps = append(cswps, cswp)
	}
	csm.lock.RUnlock()

	count := 0
	for _, cswp := range cswps {
		if cswp == nil {
			continue
		}
		cswp.Lock.RLock()
		endpoints := cswp.Endpoints
		cswp.Lock.RUnlock()
		for _, endpoint := range endpoints {
			if endpoint.ResetHealth() {
				count++
			}
		}
	}
	return count
}

// ResetBlockedProviders is the direct-rpc-mode escape hatch for
// /debug/reset-all. It bypasses the epoch-boundary invariant documented on
// ResetTransientFailureState by atomically restoring every
// currentlyBlockedProviderAddresses entry back to validAddresses, then
// resetting the per-provider redemption flag.
//
// Why ResetTransientFailureState alone is not enough:
// The pairing-network mode relies on UpdateAllProviders firing on every
// epoch transition to repopulate validAddresses from pairingAddresses — that
// is the only path that drains currentlyBlockedProviderAddresses without
// stranding addresses in routing limbo. In direct-rpc mode the pairing list
// is loaded once from YAML and never refreshed, so currentlyBlockedProvider
// Addresses grows monotonically as tests trigger blockProvider, and the
// pool of routable providers shrinks until tests cascade.
//
// We pair the three state changes (clear blocked list, refill valid list,
// purge addon cache) inside a single lock-held block so observers never see
// the "blocked-but-not-valid" state that the original doc warned against.
// The addon-cache purge mirrors what removeAddressFromValidAddresses and
// validateAndReturnBlockedProviderToValidAddressesListLocked already do on
// every single-provider mutation.
func (csm *SessionManager) ResetBlockedProviders() {
	csm.lock.Lock()
	hadBlocked := len(csm.currentlyBlockedProviderAddresses) > 0
	if hadBlocked {
		// setValidAddressesToDefaultValue("", nil, ctx) refills validAddresses
		// from pairingAddresses but does NOT touch addonAddresses in the
		// no-addon branch. RemoveAddonAddresses("", nil) wipes the whole map
		// so the next request rebuilds against the restored pool.
		csm.setValidAddressesToDefaultValue("", nil, context.Background(), ReleaseOperatorReset)
		csm.RemoveAddonAddresses("", nil)
	}
	pairing := csm.pairing
	endpoint := csm.RPCEndpoint()
	csm.lock.Unlock()

	if !hadBlocked {
		return
	}

	// Clear the per-provider redemption flag for every entry returned to
	// validAddresses. blockProvider sets this to Used in the second-chance
	// path; without resetting, future failures see a "Used" status and skip
	// retry logic. Done outside csm.lock: atomicWriteBlockedStatus does not
	// take csm.lock.
	for addr, provider := range pairing {
		if provider == nil {
			continue
		}
		provider.atomicWriteBlockedStatus(BlockedProviderSessionUnusedStatus)
		if csm.metricsManager != nil && len(provider.Endpoints) > 0 {
			csm.metricsManager.SetBlockedProvider(endpoint.ChainID, endpoint.ApiInterface, addr, provider.Endpoints[0].NetworkAddress, false)
		}
	}

	csm.publishStateSizes()
}

// stateSizesPublishInterval drives the periodic CSM state-size gauge tick.
// Variable (not const) so unit tests can shorten it to deterministic timing
// without exposing the goroutine internals.
var stateSizesPublishInterval = time.Second

// publishStateSizes reads the current size of every black-box state store
// that /debug/reset-all promises to clear and emits them as Prometheus gauges
// (MAG-1762). Safe to call from any goroutine: takes its locks lazily.
//
// Callers MUST NOT hold csm.lock — this function takes csm.lock.RLock
// internally for the two map reads and then defers to the external stores
// (which carry their own locks).
func (csm *SessionManager) publishStateSizes() {
	if csm == nil || csm.metricsManager == nil || csm.rpcEndpoint == nil {
		return
	}

	csm.lock.RLock()
	// currentlyBlockedProviderAddresses is the standing block: these providers receive no traffic
	// until they recover. previousEpochBlockedProviders is only the cross-epoch carry-over set,
	// populated at an epoch boundary and cleared moments later by the re-block pass — publishing
	// that as "blocked providers" reported 0 through entire outages.
	blockedCount := len(csm.currentlyBlockedProviderAddresses)
	prevEpochBlockedCount := len(csm.previousEpochBlockedProviders)
	blockedBackupCount := len(csm.blockedBackupProviders)

	// Snapshot the per-provider blocked state for the whole pairing and the backup pool, not just
	// the addresses that changed. The per-provider gauge MUST be level-triggered: the blocked list is also drained
	// wholesale by setValidAddressesToDefaultValue — on every epoch transition, and on the
	// pool-empty release in releaseBlockedProvidersIfPoolEmpty — and neither drain publishes
	// anything per provider. Edge-triggered publishing alone therefore left every series it
	// emptied stuck at 1 for a provider that was back in rotation and serving fine (MAG-3106).
	// Republishing the full truth each tick makes the gauge self-correcting instead.
	blockedSet := make(map[string]struct{}, blockedCount)
	for _, address := range csm.currentlyBlockedProviderAddresses {
		blockedSet[address] = struct{}{}
	}
	// A provider reads blocked when it is on a block list or when none of its urls can take a
	// relay right now (MAG-4735; the url rule is ProviderSessions.inRotation). The
	// block lists alone lag: a provider joins one only when a request picks it and finds nothing
	// usable, so a backup on a healthy chain, never picked, read serving for as long as its only
	// url stayed head-stalled. The backup pool keeps its own block set. The urls are read after
	// csm.lock is released, so no provider lock nests in it.
	type providerState struct {
		listed bool
		cswp   *ProviderSessions
	}
	states := make(map[string]providerState, len(csm.pairing)+len(csm.backupProviders))
	for address, cswp := range csm.pairing {
		_, listed := blockedSet[address]
		states[address] = providerState{listed: listed, cswp: cswp}
	}
	for address, cswp := range csm.backupProviders {
		_, listed := csm.blockedBackupProviders[address]
		states[address] = providerState{listed: listed, cswp: cswp}
	}
	blockedByReason := csm.blockedCountsByReasonLocked()
	csm.lock.RUnlock()

	providerBlocked := make(map[string]bool, len(states))
	for address, state := range states {
		providerBlocked[address] = state.listed || (state.cswp != nil && !state.cswp.inRotation())
	}

	var stickyCount, reportedCount int
	if csm.stickySessions != nil {
		stickyCount = csm.stickySessions.Len()
	}
	if csm.reportedProviders != nil {
		reportedCount = csm.reportedProviders.Len()
	}

	chainID := csm.rpcEndpoint.ChainID
	apiInterface := csm.rpcEndpoint.ApiInterface
	csm.metricsManager.SetCSMBlockedProvidersCount(chainID, apiInterface, blockedCount)
	csm.metricsManager.SetCSMBlockedProvidersByReason(chainID, apiInterface, blockedByReason)
	csm.metricsManager.SetCSMPreviousEpochBlockedProvidersCount(chainID, apiInterface, prevEpochBlockedCount)
	csm.metricsManager.SetCSMBlockedBackupProvidersCount(chainID, apiInterface, blockedBackupCount)
	csm.metricsManager.SetCSMStickySessionsCount(chainID, apiInterface, stickyCount)
	csm.metricsManager.SetCSMReportedProvidersCount(chainID, apiInterface, reportedCount)
	// The endpoint argument is unused by the smart router (a node URL can carry an API key and
	// must never become a label) but is fixed by the shared interface.
	for address, blocked := range providerBlocked {
		csm.metricsManager.SetBlockedProvider(chainID, apiInterface, address, "", blocked)
	}
}

// blockedCountsByReasonLocked counts the current blocks per reason, across both the regular and
// backup pools.
//
// Every known reason is present, zeros included. Publishing the zeros is the whole point: a reason
// that stops applying must be actively set to 0, or its series stays at its last value forever and
// a sum() over the gauge double-counts. csm.lock must be held (read lock is enough).
func (csm *SessionManager) blockedCountsByReasonLocked() map[string]int {
	reasons := AllBlockReasons()
	counts := make(map[string]int, len(reasons))
	for _, reason := range reasons {
		counts[string(reason)] = 0
	}
	for _, record := range csm.blockedProviderRecords {
		reason := record.Reason
		if reason == "" {
			reason = BlockReasonUnspecified
		}
		counts[string(reason)]++
	}
	return counts
}

// startStateSizesPublisher kicks off the periodic gauge tick. Per-CSM
// goroutine, follows the same shape as the ReconnectProviders ticker in
// reported_providers.go (no stop channel — bound to process lifetime).
//
// Skipped when the metrics manager is the NoOp variant — SafeMetrics(nil)
// wraps a typed NoOp into the interface, so a plain nil check is never true;
// we detect the NoOp explicitly to avoid spinning a useless goroutine in
// every test that passes nil metrics.
func (csm *SessionManager) startStateSizesPublisher() {
	if csm == nil || csm.metricsManager == nil {
		return
	}
	if _, isNoOp := csm.metricsManager.(metrics.NoOpMetrics); isNoOp {
		return
	}
	go func() {
		ticker := time.NewTicker(stateSizesPublishInterval)
		defer ticker.Stop()
		for range ticker.C {
			csm.publishStateSizes()
		}
	}()
}

const (
	// stickyStoreTimeout bounds each fleet-store call on the relay path. Under the fail-closed
	// contract a timeout FAILS the request rather than degrading it, which cuts both ways: too
	// short turns a briefly slow backend into refused traffic, too long spends the caller's
	// relay budget before any upstream is contacted. The backend is an in-cluster hop, so this
	// is generous for a healthy one and still well inside a normal relay deadline.
	stickyStoreTimeout = 300 * time.Millisecond
	// StickyClaimEpochSpan sizes a claim's lifetime in epochs: the store holds it this long, and a
	// pod trusts its copy for as long as the store says it still holds it (MAG-4128). It must also
	// cover the window the epoch rule accepts (an entry stays valid through the following epoch):
	// a pod falls back to that rule when the store does not report the remaining time, and the
	// store would otherwise drop claims such a pod still honours — reopening the split this
	// feature closes. Exported so the wiring site can warn when the configured epoch pushes the
	// TTL past the ceiling.
	StickyClaimEpochSpan = 2
	// stickyClaimRecheckInterval is how old a pod's copy of a claim may get before the session's
	// next request reads the registry again. A peer that finds the claim's upstream gone or down
	// moves the session (MAG-6881), and a pod that still reaches the old upstream would otherwise
	// serve it from there until its copy expires, up to two epochs later: one session on two
	// upstreams, which is the split cross-pod stickiness exists to remove. This bounds that split,
	// for one registry read per session, pod and interval.
	stickyClaimRecheckInterval = 5 * time.Second
)

// stickyOutcome is one way a sticky id resolves, counted by smartrouter_csm_sticky_claims_total and
// by GET /debug/sticky-claims. A closed set, so the series stays bounded. Declaring an outcome here
// is what gives it a count slot, so the route cannot miss one the metric counts.
type stickyOutcome uint8

const (
	stickyOutcomeLocalHit stickyOutcome = iota
	stickyOutcomeAdopted
	stickyOutcomeClaimed
	stickyOutcomeLostRace
	stickyOutcomeError
	// stickyOutcomeNoCandidate is this pod having no upstream to offer (an empty pairing), which
	// is not a registry failure and must not share a series with one.
	stickyOutcomeNoCandidate
	// stickyOutcomeInvalidated is a request that failed because its claim's upstream could not serve
	// here, with the local claim dropped. The next request moves the session, unless the cache
	// server is too old to move one.
	stickyOutcomeInvalidated
	// stickyOutcomeConfirmed is a claim this pod holds, read again and found unchanged.
	stickyOutcomeConfirmed
	// stickyOutcomeMoved is this pod taking a session off an upstream that is gone, down or
	// out of rotation: its write took the place of the claim naming it.
	stickyOutcomeMoved
	numStickyOutcomes
)

// stickyOutcomes is each outcome's value for the metric's outcome label, which is also its key in
// StickyClaimCounts.
var stickyOutcomes = [numStickyOutcomes]string{
	stickyOutcomeLocalHit:    "local_hit",
	stickyOutcomeAdopted:     "adopted",
	stickyOutcomeClaimed:     "claimed",
	stickyOutcomeLostRace:    "lost_race",
	stickyOutcomeError:       "error",
	stickyOutcomeNoCandidate: "no_candidate",
	stickyOutcomeInvalidated: "invalidated",
	stickyOutcomeConfirmed:   "confirmed",
	stickyOutcomeMoved:       "moved",
}

// SetSharedStickyStore wires the fleet-wide claim registry and the epoch length used to size a
// claim's lifetime. Called once at construction; nil leaves stickiness pod-local.
func (csm *SessionManager) SetSharedStickyStore(store SharedStickyStore, epochDuration time.Duration) {
	csm.sharedSticky = store
	csm.sharedStickyRequested = true
	csm.stickyEpochDuration = epochDuration
}

// stickyEpochValid applies the same staleness rule the pod-local table applies when the pairing
// refreshes: a claim survives the epoch it was made in and the one after it. Epochs come from
// wall clock, so every pod reaches the same verdict without comparing clocks. Written as an
// addition rather than a subtraction because epoch is unsigned and may legitimately be 0.
func (csm *SessionManager) stickyEpochValid(epoch uint64) bool {
	return epoch+1 >= csm.atomicReadCurrentEpoch()
}

func (csm *SessionManager) stickyClaimTTL() time.Duration {
	return csm.stickyEpochDuration * StickyClaimEpochSpan
}

// stickyPinLive reports whether a confirmed local claim may still be routed on. A claim that
// carries its own end is live until that end and no longer, whatever its epoch: the end is the
// registry's, so every pod stops trusting the claim when the registry forgets it. Before
// MAG-4128 the epoch rule alone decided, and it ends earlier than the registry's hold by however
// far into its epoch the claim was made. In that gap every request for the session read the
// registry, proposed its own upstream and was refused: two round trips for a claim that had not
// changed. Only a claim with no known end is still judged by its epoch.
func (csm *SessionManager) stickyPinLive(pin *StickySession) bool {
	if !pin.Expires.IsZero() {
		return time.Now().Before(pin.Expires)
	}
	return csm.stickyEpochValid(pin.Epoch)
}

// stickyClaimExpiry turns the remaining life the registry reported into the moment this pod stops
// trusting the claim. It is counted from when the request was sent, not from when the reply
// arrived: the registry measured the remaining life after that, so this pod's copy ends no later
// than the registry's without a safety margin to tune. Zero in, zero out: no end is known.
func stickyClaimExpiry(sent time.Time, timeLeft time.Duration) time.Time {
	if timeLeft <= 0 {
		return time.Time{}
	}
	return sent.Add(timeLeft)
}

// canHoldStickyClaimLocked reports whether the primary at address has a url a session of this
// service class can be sent to now. It is one rule for making a claim (stickyCandidate) and for
// keeping one (stickyClaimIsDead), so a session is never moved to an upstream the next request
// would move it off. While its node is busy, held off after a rate limit or behind the tip the session
// waits for it (MAG-4826). csm.lock must be held.
func (csm *SessionManager) canHoldStickyClaimLocked(address string, addon string, extensions []string, relayRoute *RelayRoute) bool {
	provider := csm.pairing[address]
	return provider != nil && provider.canTakeSession(addon, extensions, relayRoute)
}

// ignoreDownProviders keeps a request of a sticky session that no primary can take off every provider
// that is down (nextRelayURLDown), when there is a backup to take it. Such a provider is still in
// rotation, so ordinary selection would hand it the request, and a sticky request gets one attempt
// only (relaycore.PinnedByDirectives). With no backup to take it, a provider that looks down is asked
// all the same. A write that is broadcast to the backup tier too (--stateful-to-backup) reaches the
// backups as it is, and keeps its whole broadcast.
func (csm *SessionManager) ignoreDownProviders(ctx context.Context, request *ignoredProviders, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32) {
	if csm.statefulToBackup && csm.broadcastsWrite(stateful) {
		return
	}
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	if !slices.ContainsFunc(csm.eligibleBackupAddresses(addon, extensions, relayRoute, request.providers, ctx), func(address string) bool {
		return csm.backupProviders[address].canTakeSession(addon, extensions, relayRoute)
	}) {
		return
	}
	for _, tier := range []map[string]*ProviderSessions{csm.pairing, csm.backupProviders} {
		for address, provider := range tier {
			if provider != nil && provider.nextRelayURLDown(addon, extensions, relayRoute) {
				request.providers[address] = struct{}{}
			}
		}
	}
}

// stickyClaimIsDead reports whether a session claimed to provider has to leave it: the provider is
// not in this pod's config, is blocked, no longer serves the claim's add-on or extensions, or has
// no url in rotation for the request: the cases a pod-local session moves on as well
// (selectProviderAddresses, MAG-4826 D1). It is dead too once the url its next request goes to is
// down (nextRelayURLDown), which is well before that url leaves rotation.
//
// revivable is true for a provider that is dead only because it is on the blocked list while its
// urls are back in rotation. With no other primary to move to, a pinned request gets such a
// provider released and is served by it (releaseBlockedProvidersIfPoolEmpty).
//
// A provider with no url for the request's method in its config is not dead: the claim stays for
// the methods it serves, and GetSessions serves this one request elsewhere (MAG-5857).
func (csm *SessionManager) stickyClaimIsDead(ctx context.Context, provider string, addon string, extensions []string, relayRoute *RelayRoute) (dead bool, revivable bool) {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	if held := csm.pairing[provider]; held != nil && held.lacksURLForMethod(addon, extensions, relayRoute) {
		return false, false
	}
	// Resolved as selection resolves the pin the claim becomes, so the two agree on a name whose
	// letter case changed in the config.
	if address, _ := resolveSelectedProviderAddress(provider, csm.getValidAddresses(addon, extensions, ctx)); address != "" {
		return !csm.canHoldStickyClaimLocked(address, addon, extensions, relayRoute), false
	}
	held := csm.pairing[provider]
	return true, held != nil && held.IsSupportingAddon(addon) && held.IsSupportingExtensions(extensions, ctx) &&
		csm.canHoldStickyClaimLocked(provider, addon, extensions, relayRoute)
}

// alreadyAskedForThisRequest returns a provider this request was already sent to, or "" when there is
// none. The caller's own router-providers-block list does not count.
func alreadyAskedForThisRequest(usedProviders UsedProvidersInf, extensions []string) string {
	asked := usedProviders.GetUnwantedProvidersToSend(NewRouterKey(extensions))
	if caller, ok := usedProviders.(interface{ CallerBlockedProviders() map[string]struct{} }); ok {
		for blocked := range caller.CallerBlockedProviders() {
			delete(asked, blocked)
		}
	}
	for provider := range asked {
		return provider
	}
	return ""
}

// stickyCandidate picks the upstream this pod would choose for a session it has never seen,
// using the ordinary optimizer path. Held under the read lock only for the pick itself: the
// fleet-store round trip that follows must never happen while csm.lock is held, or a slow
// backend would stall pairing updates and provider blocking fleet-wide.
//
// A primary none of whose urls can take a relay (inRotation), or whose next url is down
// (nextRelayURLDown), is no candidate, blocked or not. A provider joins the blocked list only once a
// request picks it and finds nothing to dial, so until then selection still offers it, and a claim on it held the session to a dead node on every
// replica until the claim expired, two epochs later (MAG-5078). With no candidate left this returns
// PairingListEmptyError, and the request is served unclaimed, as during an outage of every primary.
//
// A session for an add-on or extension is served only by the urls that carry it (relayURLs), so a
// primary whose plain url is up but whose urls for that scope are all out is no candidate either.
// Nor is a primary whose urls for the request's method are all out (methodURLsOut), or one with no
// url for the method at all, which selectProviderAddresses does not offer (MAG-5667).
func (csm *SessionManager) stickyCandidate(ctx context.Context, cuNeededForSession uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32) (string, error) {
	// Deferred before the unlock, so the selection's line is written with the lock released.
	var choices providerChoices
	defer choices.write(ctx)
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	outOfRotation := map[string]struct{}{}
	for _, address := range csm.getValidAddresses(addon, extensions, ctx) {
		if !csm.canHoldStickyClaimLocked(address, addon, extensions, relayRoute) {
			outOfRotation[address] = struct{}{}
		}
	}
	// A single pick even for a write: the claim pins the whole session to the first address, so it
	// is chosen among providers the hold-off is not holding off, as a read's provider is.
	addresses, err := csm.selectProviderAddresses(ctx, 1, outOfRotation, nil, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, stateful, "", "", false, true, &choices)
	if err != nil {
		return "", err
	}
	if len(addresses) == 0 {
		return "", PairingListEmptyError
	}
	return addresses[0], nil
}

// resolveStickyPin turns a client's sticky id into the upstream the WHOLE FLEET routes it to.
//
// The fast path is a locally confirmed claim, which costs nothing. The registry keeps the claim at
// least as long as this pod trusts it (stickyPinLive), and first-writer-wins stops a peer claiming
// a different upstream meanwhile, with one exception: a peer that finds the upstream gone or down
// moves the session. So a copy is read again once it is stickyClaimRecheckInterval old, and at
// once when its upstream is dead here.
//
// A claim whose upstream is dead on this pod (stickyClaimIsDead) is moved: this pod proposes
// another upstream in its place, and the fleet follows (MAG-6881). Pods whose views differ can
// move a session more than once. During a rolling config change that replaces every provider, old
// and new pods hold no upstream in common: the claim goes back and forth, and each pod keeps the
// session on the upstream it holds it on. A pod that first reads the claim while it names an upstream
// dead here takes its own pick, and keeps it until it reads a claim of a pod it shares providers
// with, which it then joins. Once every pod has, the session is on two upstreams, one old and one
// new, until the last old pod is gone. The alternative is refusing the session on half the fleet.
// For up to a minute after a node comes back, a pod whose next poll of it is backed off still finds
// it down, and moves a session a peer has just claimed to it. Moves only ever leave an upstream
// that is dead here.
//
// Every failure is returned, never swallowed. Answering "no claim" when the truth is "could not
// find out" would let this pod invent its own upstream while a peer routes the same session
// elsewhere, which is the split cross-pod stickiness exists to remove.
func (csm *SessionManager) resolveStickyPin(ctx context.Context, stickiness string, usedProviders UsedProvidersInf, cuNeededForSession uint64, requestedBlock int64, addon string, extensions []string, relayRoute *RelayRoute, stateful uint32) (provider string, localKey string, err error) {
	scope := StickyServiceScope(addon, extensions)
	localKey = StickyLocalKey(scope, stickiness)

	// A request that was already sent to an upstream stays with it, and fails there, wherever the
	// claim points now: it may be a write, and asking a second upstream could run it twice.
	if asked := alreadyAskedForThisRequest(usedProviders, extensions); asked != "" {
		return asked, localKey, nil
	}

	// held is the upstream of this pod's own live copy, while that upstream can serve the session.
	held := ""
	if pin, ok := csm.stickySessions.Get(localKey); ok && pin.Confirmed && csm.stickyPinLive(pin) {
		if dead, _ := csm.stickyClaimIsDead(ctx, pin.Provider, addon, extensions, relayRoute); !dead {
			held = pin.Provider
		}
	}
	if held != "" && !csm.stickySessions.TakeRecheck(localKey, stickyClaimRecheckInterval) {
		csm.recordStickyOutcome(stickyOutcomeLocalHit)
		return held, localKey, nil
	}

	digest := StickyIDDigest(stickiness)
	chainID := csm.rpcEndpoint.ChainID
	apiInterface := csm.rpcEndpoint.ApiInterface

	fetchCtx, cancelFetch := context.WithTimeout(ctx, stickyStoreTimeout)
	fetchSent := time.Now()
	claimed, epoch, timeLeft, found, fetchErr := csm.sharedSticky.Fetch(fetchCtx, chainID, apiInterface, scope, digest)
	cancelFetch()
	if fetchErr != nil {
		if held != "" {
			// The copy is still within the life the registry gave it, so an unreachable registry
			// does not refuse the session: it is served as it was a moment ago.
			csm.recordStickyOutcome(stickyOutcomeLocalHit)
			return held, localKey, nil
		}
		csm.recordStickyOutcome(stickyOutcomeError)
		return "", localKey, utils.FormatWarning("sticky session: could not read the fleet claim", ErrStickyUnavailable,
			utils.LogAttr("error", fetchErr), utils.LogAttr("chainID", chainID), utils.LogAttr("GUID", ctx))
	}
	// A claim the registry returned with its remaining life is live, and is adopted whatever its
	// epoch. Only a registry that does not report the remaining life leaves the epoch to decide.
	deadUpstream := ""
	if found && (timeLeft > 0 || csm.stickyEpochValid(epoch)) {
		dead, revivable := csm.stickyClaimIsDead(ctx, claimed, addon, extensions, relayRoute)
		if !dead || (revivable && !csm.hasStickyCandidate(ctx, addon, extensions, relayRoute)) {
			csm.stickySessions.Set(localKey, &StickySession{Provider: claimed, Epoch: epoch, Confirmed: true, Expires: stickyClaimExpiry(fetchSent, timeLeft), CheckedAt: fetchSent})
			if claimed == held {
				csm.recordStickyOutcome(stickyOutcomeConfirmed)
			} else {
				csm.recordStickyOutcome(stickyOutcomeAdopted)
			}
			return claimed, localKey, nil
		}
		deadUpstream = claimed
	}

	// Nobody holds a live claim, or the one there is names an upstream that is dead here, so this
	// pod proposes one. The claim is what makes the choice fleet-wide; the local pick alone would
	// only be this pod's opinion. While the upstream this pod holds the session on can serve it,
	// that is the one proposed: a registry that lost the claim does not move the session, and
	// against a peer whose claim names an upstream dead here, the session stays on one upstream
	// on this pod and does not take a new one at every read.
	candidate := held
	if candidate == "" || candidate == deadUpstream {
		var candidateErr error
		candidate, candidateErr = csm.stickyCandidate(ctx, cuNeededForSession, requestedBlock, addon, extensions, relayRoute, stateful)
		if candidateErr != nil {
			// Not a registry failure — this pod simply has nothing to offer for this request. Kept
			// off the error series so an alert on it means what it says.
			csm.recordStickyOutcome(stickyOutcomeNoCandidate)
			return "", localKey, candidateErr
		}
	}

	publishCtx, cancelPublish := context.WithTimeout(ctx, stickyStoreTimeout)
	defer cancelPublish()
	publishSent := time.Now()
	var (
		winner      string
		winnerEpoch uint64
		winnerLeft  time.Duration
		created     bool
		publishErr  error
	)
	if deadUpstream != "" {
		winner, winnerEpoch, winnerLeft, created, publishErr = csm.sharedSticky.Replace(publishCtx, chainID, apiInterface, scope, digest, deadUpstream, candidate, csm.atomicReadCurrentEpoch(), csm.stickyClaimTTL())
	} else {
		winner, winnerEpoch, winnerLeft, created, publishErr = csm.sharedSticky.PublishIfAbsent(publishCtx, chainID, apiInterface, scope, digest, candidate, csm.atomicReadCurrentEpoch(), csm.stickyClaimTTL())
	}
	if publishErr != nil {
		csm.recordStickyOutcome(stickyOutcomeError)
		return "", localKey, utils.FormatWarning("sticky session: could not claim an upstream for the fleet", ErrStickyUnavailable,
			utils.LogAttr("error", publishErr), utils.LogAttr("chainID", chainID), utils.LogAttr("GUID", ctx))
	}
	// The registry says whether this write stored the claim, and that alone is a win: a peer's
	// claim that happens to name the upstream this pod picked was still the peer's, and counting
	// it here made claimed read higher than the number of claims that exist. A registry that does
	// not report (no remaining life in its reply) leaves only the names to compare, as before.
	won := created
	if winnerLeft <= 0 {
		won = winner == candidate
	}
	switch {
	case won && deadUpstream != "":
		csm.recordStickyOutcome(stickyOutcomeMoved)
		utils.FormatDebug("sticky session: moved off an upstream that cannot serve it",
			utils.LogAttr("from", deadUpstream), utils.LogAttr("to", winner), utils.LogAttr("chainID", chainID), utils.LogAttr("GUID", ctx))
	case won:
		csm.recordStickyOutcome(stickyOutcomeClaimed)
	case winner == deadUpstream:
		// A cache server older than Replace kept the claim. The request fails on the dead upstream
		// below, and the session with it until the claim expires or the cache server is upgraded.
		csm.recordStickyOutcome(stickyOutcomeAdopted)
	default:
		// A peer claimed this session first. Adopting its winner here — rather than using our
		// own pick and letting the two pods disagree until the claim expires — is why the write
		// returns the effective claim instead of a bare success.
		csm.recordStickyOutcome(stickyOutcomeLostRace)
		utils.FormatTrace("sticky session: adopting a peer's claim after losing the race",
			utils.LogAttr("ourPick", candidate), utils.LogAttr("winner", winner), utils.LogAttr("GUID", ctx))
	}
	csm.stickySessions.Set(localKey, &StickySession{Provider: winner, Epoch: winnerEpoch, Confirmed: true, Expires: stickyClaimExpiry(publishSent, winnerLeft), CheckedAt: publishSent})
	return winner, localKey, nil
}

// hasStickyCandidate reports whether any selectable primary could hold a claim of this service
// class for the request (stickyCandidate would find one).
func (csm *SessionManager) hasStickyCandidate(ctx context.Context, addon string, extensions []string, relayRoute *RelayRoute) bool {
	csm.lock.RLock()
	defer csm.lock.RUnlock()
	return slices.ContainsFunc(csm.withoutProvidersLackingMethodLocked(csm.getValidAddresses(addon, extensions, ctx), addon, extensions, relayRoute), func(address string) bool {
		return csm.canHoldStickyClaimLocked(address, addon, extensions, relayRoute)
	})
}

// invalidateStickyPin drops a pod-local claim whose upstream turned out to be unusable here.
//
// It covers an upstream that stopped being selectable between resolving the claim and selecting
// on it. Dropping the copy means the next request reads the registry again, and moves the session
// if the upstream is still dead (resolveStickyPin).
//
// The FLEET claim is left alone here. A claim is only ever moved by a write that names the upstream
// to move to, never released: a gap with no claim would let two pods fill it with two upstreams.
func (csm *SessionManager) invalidateStickyPin(localKey string) {
	if localKey == "" {
		return
	}
	csm.stickySessions.Delete(localKey)
	csm.recordStickyOutcome(stickyOutcomeInvalidated)
}

// recordStickyOutcome publishes one claim resolution. The metrics manager is nil-safe, and
// SafeMetrics guarantees a non-nil consumer, so this needs no guard of its own.
func (csm *SessionManager) recordStickyOutcome(outcome stickyOutcome) {
	csm.stickyClaimCounts[outcome].Add(1)
	csm.metricsManager.RecordStickyClaim(csm.rpcEndpoint.ChainID, csm.rpcEndpoint.ApiInterface, stickyOutcomes[outcome])
}

// StickyClaimCounts reports whether the fleet-wide claim registry is wired (shared) and how many times
// each outcome has resolved on this pod since it started: the resolutions smartrouter_csm_sticky_claims_total
// counts, readable without the metrics port (MAG-3860). Every outcome is present, zero included, and without
// the registry every count stays zero, so shared is what tells "off" from "never fired". The counts are
// this process's alone: a reset does not touch them, and no pod sees another's.
func (csm *SessionManager) StickyClaimCounts() (shared bool, outcomes map[string]uint64) {
	outcomes = make(map[string]uint64, numStickyOutcomes)
	for outcome, label := range stickyOutcomes {
		outcomes[label] = csm.stickyClaimCounts[outcome].Load()
	}
	return csm.sharedSticky != nil, outcomes
}

// SharedStickyRequested reports whether a claim registry was asked for, whether or not one could be
// wired. With StickyClaimCounts' shared flag it tells apart the three states a reader of
// GET /debug/sticky-claims needs: never requested (--shared-state off), requested and wired, and
// requested but left pod-local because the configured cache backend cannot hold claims (MAG-3860).
func (csm *SessionManager) SharedStickyRequested() bool {
	return csm.sharedStickyRequested
}
