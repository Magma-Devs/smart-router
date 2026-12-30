package routersession

import (
	"context"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"time"

	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/provideroptimizer"
	"github.com/magma-Devs/smart-router/protocol/qos"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	"github.com/magma-Devs/smart-router/utils"
	"github.com/magma-Devs/smart-router/utils/rand"
	"google.golang.org/grpc"
	"google.golang.org/grpc/connectivity"
)

type EndpointInfo struct {
	Latency  time.Duration
	Endpoint *Endpoint
}

// Slice to hold EndpointInfo
type EndpointInfoList []EndpointInfo

// Implement sort.Interface for EndpointInfoList
func (list EndpointInfoList) Len() int {
	return len(list)
}

func (list EndpointInfoList) Less(i, j int) bool {
	return list[i].Latency < list[j].Latency
}

func (list EndpointInfoList) Swap(i, j int) {
	list[i], list[j] = list[j], list[i]
}

// SessionConnection is the base interface for RPC connections with QoS management.
type SessionConnection interface {
	GetQoSManager() *qos.QoSManager
	GetEndpointAddress() string
}

// ProviderRelayConnection wraps a provider-relay connection with QoS management.
type ProviderRelayConnection struct {
	EndpointConnection *EndpointConnection
	QoSManager         *qos.QoSManager
	EndpointAddress    string // Network address of the endpoint
}

func (prc *ProviderRelayConnection) GetQoSManager() *qos.QoSManager {
	return prc.QoSManager
}

func (prc *ProviderRelayConnection) GetEndpointAddress() string {
	return prc.EndpointAddress
}

// DirectRPCSessionConnection wraps a direct RPC connection with QoS management.
type DirectRPCSessionConnection struct {
	DirectConnection DirectRPCConnection
	QoSManager       *qos.QoSManager
	EndpointAddress  string
	Endpoint         *Endpoint // Direct reference to endpoint for per-endpoint tracking
}

func (drsc *DirectRPCSessionConnection) GetQoSManager() *qos.QoSManager {
	return drsc.QoSManager
}

func (drsc *DirectRPCSessionConnection) GetEndpointAddress() string {
	return drsc.EndpointAddress
}

const (
	AllowInsecureConnectionToProvidersFlag     = "allow-insecure-provider-dialing"
	MaximumStreamsOverASingleConnectionFlag    = "maximum-streams-per-connection"
	DefaultMaximumStreamsOverASingleConnection = 100
	WeightMultiplierForStaticProviders         = 10
)

var (
	AllowInsecureConnectionToProviders  = false
	MaximumStreamsOverASingleConnection = uint64(DefaultMaximumStreamsOverASingleConnection)
)

type UsedProvidersInf interface {
	RemoveUsed(providerAddress string, routerKey RouterKey, err error)
	TryLockSelection(context.Context) error
	AddUsed(SessionsMap, error)
	GetUnwantedProvidersToSend(RouterKey) map[string]struct{}
	AddUnwantedAddresses(address string, routerKey RouterKey)
	CurrentlyUsed() int
	TakeLastChance() bool
}

type SessionInfo struct {
	Session           *SingleSession
	StakeSize         int64
	Epoch             uint64
	ReportedProviders []*pairingtypes.ReportedProvider
}

type SessionsMap map[string]*SessionInfo

type ProviderOptimizer interface {
	AppendRelayFailure(providerAddress string)
	AppendRelayData(providerAddress string, latency time.Duration, cu, syncBlock uint64)
	AppendRelayDataConsensus(providerAddress string, latency time.Duration, cu, syncBlock uint64, syncRef provideroptimizer.SyncReference)
	AppendSyncData(providerAddress string, syncBlock uint64, syncRef provideroptimizer.SyncReference)
	ChooseUpstream(ctx context.Context, allAddresses []string, ignoredProviders map[string]struct{}, cu uint64, requestedBlock int64) (addresses []string)
	ChooseUpstreamWithStats(ctx context.Context, allAddresses []string, ignoredProviders map[string]struct{}, cu uint64, requestedBlock int64) (addresses []string, stats *provideroptimizer.SelectionStats)
	KnownBelowBlock(providerAddress string, block int64) bool
	GetReputationReportForProvider(string) (*pairingtypes.QualityOfServiceReport, time.Time)
	Strategy() provideroptimizer.Strategy
	UpdateWeights(map[string]int64, uint64)
}

type ignoredProviders struct {
	providers map[string]struct{}
	// triedByThisRequest is the providers this request already tried: the ones its earlier
	// attempts used, plus every blocked provider the blocked-list fallback has handed out during
	// this attempt. providers grows during the attempt too, but it also gains every provider this
	// attempt passed over because all of its endpoints are disabled — and that provider is exactly
	// the one the fallback is meant to give its last chance, so the fallback reads this set instead.
	triedByThisRequest map[string]struct{}
	currentEpoch       uint64
	// preferredProvider is this request's GetSessionsOptions.PreferredProvider, carried here
	// because this is the one piece of per-request state every level of selection receives.
	preferredProvider string
	// crossValidation is this request's GetSessionsOptions.CrossValidation, carried here for the
	// same reason as preferredProvider.
	crossValidation bool
	// requiredBlock is this request's GetSessionsOptions.RequiredBlock, carried here for the same
	// reason as preferredProvider.
	requiredBlock int64
	// selectedByHeader says the selectedProvider of this request is the caller's own
	// router-select-provider name and not a sticky claim carried in the same value. Only a name from
	// the header may resolve to a backup provider (MAG-6802).
	selectedByHeader bool
}

// markTried adds a provider to triedByThisRequest.
func (ip *ignoredProviders) markTried(providerAddress string) {
	if ip.triedByThisRequest == nil {
		ip.triedByThisRequest = map[string]struct{}{}
	}
	ip.triedByThisRequest[providerAddress] = struct{}{}
}

type EndpointConnection struct {
	Client                              pairingtypes.RelayerClient
	connection                          *grpc.ClientConn
	numberOfSessionsUsingThisConnection uint64
	// blockListed - currently unused, use it carefully as it will block this provider's endpoint until next epoch without forgiveness.
	// Can be used in cases of data reliability, self provider conflict etc..
	blockListed atomic.Bool
	lbUniqueId  string
	// In case we got disconnected, we cant reconnect as we might lose stickiness
	// with the provider, if its using a load balancer
	disconnected bool
}

func (ec *EndpointConnection) GetLbUniqueId() string {
	return ec.lbUniqueId
}

func (ec *EndpointConnection) addSessionUsingConnection() {
	atomic.AddUint64(&ec.numberOfSessionsUsingThisConnection, 1)
}

func (ec *EndpointConnection) decreaseSessionUsingConnection() {
	for {
		knownValue := ec.getNumberOfLiveSessionsUsingThisConnection()
		if knownValue >= 1 {
			swapped := atomic.CompareAndSwapUint64(&ec.numberOfSessionsUsingThisConnection, knownValue, knownValue-1)
			if swapped {
				return
			}
		} else {
			utils.FormatError("decreaseSessionUsingConnection, Value below 1 is stored in numberOfSessionsUsingThisConnection. it must always be above 1", nil)
			return
		}
	}
}

func (ec *EndpointConnection) getNumberOfLiveSessionsUsingThisConnection() uint64 {
	return atomic.LoadUint64(&ec.numberOfSessionsUsingThisConnection)
}

type EndpointAndChosenConnection struct {
	endpoint                 *Endpoint
	chosenEndpointConnection *EndpointConnection
}

type Endpoint struct {
	NetworkAddress string // change at the end to NetworkAddress
	Enabled        bool

	Connections       []*EndpointConnection // Provider-relay connections (legacy)
	DirectConnections []DirectRPCConnection // Direct RPC connections

	ConnectionRefusals uint64
	// healthResetGeneration identifies the current run of consecutive refusals.
	// A failure awaiting confirmation belongs to the run in which it was observed.
	healthResetGeneration uint64
	// consecutiveHealthyProbes counts DISTINCT post-disable successful polls confirmed while the
	// endpoint is DISABLED — the hysteresis used by the probe's proactive re-enable (Topic E / F1). It
	// is reset on any non-recovery verdict (failed/stale/pre-disable poll) and on re-enable, and is
	// held at 0 while the endpoint is Enabled (the probe never touches an enabled endpoint's state, so
	// it cannot undo the relay path's climb to the disable threshold).
	consecutiveHealthyProbes uint64
	// disabledAt is the instant the endpoint last transitioned Enabled→false (edge-triggered in
	// MarkUnhealthy, NOT re-stamped on repeated calls). Recovery requires a successful poll strictly
	// after this instant, so a poll that succeeded BEFORE the disable can never re-enable (F1).
	// Cleared (zeroed) on every re-enable.
	disabledAt time.Time
	// disableReason is WHY the endpoint was taken out, captured on the same Enabled→false edge that
	// stamps disabledAt and cleared alongside it on re-enable. The provider-level BlockReason cannot
	// answer this: it reads `all-endpoints-disabled`, which is a count of endpoints rather than a
	// cause. See EndpointDisableReason.
	disableReason EndpointDisableReason
	// lastRecoveryPoll is the LastSuccessfulPoll value already counted toward the hysteresis streak,
	// so a probe cadence faster than the poll cadence cannot count one successful poll twice — only a
	// strictly newer successful poll advances the streak (F1: "distinct post-disable polls").
	lastRecoveryPoll time.Time
	// probeReenabled is true while the endpoint's current Enabled state was granted by the probe's
	// proactive re-enable (RecordProbeVerdict) and has NOT yet been validated by a successful relay.
	// It distinguishes a genuine recovery (a real relay then succeeded → cleared in ResetHealth) from
	// a FLAP: an endpoint that answers cheap polls (re-enabling it) but fails real relays (re-disabling
	// it) gets re-disabled while this is still set, which escalates reenableProbeFlaps.
	probeReenabled bool
	// reenableProbeFlaps counts consecutive probe-grant→re-disable flaps, capped at maxReenableProbeFlaps.
	// It escalates the re-enable hysteresis (reEnableAfterK << reenableProbeFlaps) so a poll-healthy /
	// relay-failing endpoint is re-enabled progressively less often instead of tightly oscillating; a
	// successful relay (ResetHealth) decays it back to 0. The cap keeps a flapping endpoint re-probed
	// within a bounded window rather than parked until the epoch transition.
	reenableProbeFlaps uint64
	// stateReasons are the STATE-type reasons this endpoint is out of rotation for (MAG-3986),
	// kept apart from the event slot above (Enabled / disabledAt / disableReason). An event reason
	// records that something happened (50 failures in a row) and is cleared by its own proof of
	// recovery: the probe re-enable, a successful relay, the epoch reset. A state reason is a
	// condition the probe loop re-evaluates from stored telemetry every cycle (head-stalled today),
	// and only the probe loop and the operator reset may remove it. None of the event-slot
	// transitions read or write this map, so no re-enable path can clear a state reason by
	// accident. The endpoint is usable only when Enabled AND this map is empty (usableLocked).
	// Nil until the first state reason is added.
	stateReasons map[EndpointDisableReason]StateReasonRecord
	// outOfRotationCounts counts, per reason, how many times this endpoint has left rotation
	// (MAG-5244): each Enabled→false transition under its disable reason, and each state reason
	// added. It only goes up, so the metrics publisher can tell from it that the url went out even
	// when it came back before the publisher looked. Nil until the first time the endpoint goes out.
	outOfRotationCounts map[EndpointDisableReason]uint64
	// pollFailing is whether the url's last health poll got no answer (RecordPollOutcome). It never
	// takes the url out of rotation; a sticky claim reads it beside the two counts isDown adds up.
	pollFailing bool
	// silent is pollFailing with no block from the url, by poll or by relay, for as long as the probe
	// takes to call a url not alive. Its last known block is then old because the node stopped
	// answering, and not because the node lags.
	silent bool
	// staleRefusals counts the pinned requests the consistency gate has kept from the url while it was
	// silent (NoteStaleRefusal). An answered poll or request clears it.
	staleRefusals uint64
	Addons        map[string]struct{}
	Extensions    map[string]struct{}
	// StandaloneAddons mirrors common.NodeUrl.StandaloneAddons: this endpoint
	// serves ONLY the collections its Addons name, not those plus the base one.
	// Set for a url whose add-on REPLACES the base api surface rather than
	// extending it — Acala's `evm` against a Substrate base. It keeps
	// base-collection traffic off an endpoint that cannot answer it (MAG-3296).
	StandaloneAddons bool
	// InternalPath is the spec collection this endpoint's url serves — "/v2",
	// "/P", or "" for the root. It mirrors the chain router's own per-path
	// proxies (chainlib/chain_router.go): a node-url declaring `internal-path`
	// IS that path's root, and a node-url declaring none is expanded into one
	// endpoint per path at construction, with the path appended to its url.
	//
	// Session selection has to match on it, because the url is where the path
	// lives: dialing the /v2 upstream for a /v3 api asks the vendor for a route
	// it does not serve, and the vendor's 404 then reads as a verdict on the
	// request.
	InternalPath string
	// Methods mirrors common.NodeUrl.Methods: the apis this endpoint's url is restricted to.
	// Selection keeps every other api off it, and sends an api it names only to the endpoints
	// that name it while one of them is usable (servesMethod, restrictsToMethodLocked), as the
	// chain router's method routes do (chainlib/chain_router.go). Nil takes every other api
	// (MAG-5667).
	Methods map[string]struct{}
	mu      sync.RWMutex // Protects Connections, ConnectionRefusals, Enabled, consecutiveHealthyProbes, disabledAt, disableReason, lastRecoveryPoll, probeReenabled, reenableProbeFlaps, stateReasons, outOfRotationCounts, pollFailing, silent, staleRefusals

	// siblings are the provider entry's other endpoints, for an endpoint with a methods list
	// (LinkProviderSiblings, MAG-5861). Set before the endpoint is published and never written
	// after, so no lock is taken.
	siblings []*Endpoint
	// position is the endpoint's place in its provider entry, in configured order
	// (LinkProviderSiblings): the first of the entry's urls that all leave the head method out reads
	// the head for the rest. Written as siblings is.
	position int

	// Per-endpoint observed tip lives in the shared endpointtip store (single source of
	// truth), keyed by chain+apiInterface+NetworkAddress — not on the Endpoint — so the
	// poll and relay-harvest writers and the QoS reader all touch one gated store instead
	// of this struct holding a second, ungated copy.
}

// IsDirectRPC returns true if this endpoint uses direct RPC connections (smart router mode)
func (e *Endpoint) IsDirectRPC() bool {
	return len(e.DirectConnections) > 0
}

// ServesDirectRelays reports whether a relay sent to this endpoint can ever be answered.
//
// A ws:// or wss:// url listed under an interface (a vendor's websocket door next to its
// https one, the shape most jsonrpc configs take) becomes an endpoint of its own, but no
// relay can use it: the JSON-RPC and REST relay paths require an HTTPDirectRPCDoer and
// refuse a websocket connection outright, and the gRPC path needs a gRPC one. The url is
// there for subscriptions, which never come through endpoint selection — they are served
// by DirectWSSubscriptionManager from its own ws url list (collectEndpoints).
//
// While the https sibling is enabled this never shows, because selection returns the first
// enabled endpoint and the https url is listed first. Once that sibling is backed off for
// timing out, the websocket endpoint became the first enabled one and every relay to the
// provider failed in microseconds with "connection does not support HTTP requests
// (protocol: wss)" — burning the request's retry budget on an answer known in advance
// instead of moving to another provider.
//
// A provider-relay endpoint (no direct connection) is unaffected.
func (e *Endpoint) ServesDirectRelays() bool {
	if !e.IsDirectRPC() || e.DirectConnections[0] == nil {
		return true
	}
	switch e.DirectConnections[0].GetProtocol() {
	case DirectRPCProtocolWS, DirectRPCProtocolWSS:
		return false
	default:
		return true
	}
}

// ServesInternalPath reports whether this endpoint's url is the one to dial for
// an api served under `internalPath`.
func (e *Endpoint) ServesInternalPath(internalPath string) bool {
	return e.InternalPath == internalPath
}

// servesRequest reports whether this endpoint can take a relay of this collection and method: it
// is on the request's internal path when the provider restricts to it (restrictsToPathLocked), its
// method list lets the method through (servesMethod), it answers relays (ServesDirectRelays), and
// it serves the add-on and extensions. It is the one rule both the url walk and relayURLs apply, so
// the rate-limit read and the pick agree on which urls count (MAG-4732). Whether the endpoint is
// usable right now is left to each caller: the walk relaxes it for the reconnect probe and the
// last chance.
func (e *Endpoint) servesRequest(addon string, extensions []string, restriction routeRestriction, relayRoute *RelayRoute) bool {
	if method := relayRoute.method(); method != "" && !e.servesMethod(method, restriction.method) {
		return false
	}
	return e.servesCollection(addon, extensions, restriction.path, relayRoute)
}

// servesCollection is servesRequest without the method: the path, relay and add-on checks. It is
// what restrictsToMethodLocked asks of an endpoint before reading its method list.
func (e *Endpoint) servesCollection(addon string, extensions []string, restrictToPath bool, relayRoute *RelayRoute) bool {
	if restrictToPath && !e.ServesInternalPath(*relayRoute.internalPath()) {
		return false
	}
	return e.ServesDirectRelays() && e.CheckSupportForServices(addon, extensions)
}

// LinkProviderSiblings gives each endpoint of one provider entry that has a methods list the
// entry's other endpoints (Siblings). The urls of one entry are one node, since urls that act as
// independent nodes go in separate entries: a url whose list leaves out the method the head is read
// with takes the node's head from a sibling that reads it (MAG-5861). It runs once the entry's
// endpoints are built, before any of them is published.
func LinkProviderSiblings(endpoints []*Endpoint) {
	for position, endpoint := range endpoints {
		endpoint.position = position
		if len(endpoint.Methods) == 0 {
			continue
		}
		endpoint.siblings = make([]*Endpoint, 0, len(endpoints)-1)
		for _, other := range endpoints {
			if other != endpoint {
				endpoint.siblings = append(endpoint.siblings, other)
			}
		}
	}
}

// Siblings are the provider entry's other endpoints, for an endpoint with a methods list
// (LinkProviderSiblings); nil for any other.
func (e *Endpoint) Siblings() []*Endpoint {
	return e.siblings
}

// EntryPosition is the endpoint's place in its provider entry, in configured order
// (LinkProviderSiblings).
func (e *Endpoint) EntryPosition() int {
	return e.position
}

// servesMethod reports whether this endpoint may take a relay for method. One with a method list
// takes only what the list names. One without takes the rest: every method unless claimed, which
// says a usable sibling that could take this request names the method (restrictsToMethodLocked).
// The method then goes only to the endpoints that name it, as a method route comes first in the
// chain router.
func (e *Endpoint) servesMethod(method string, claimed bool) bool {
	if len(e.Methods) == 0 {
		return !claimed
	}
	_, named := e.Methods[method]
	return named
}

// IsEnabled returns the endpoint's enable bit under the endpoint mutex. Enabled is written under
// e.mu by MarkUnhealthy / ResetHealth / RecordProbeVerdict; every production READ must go through a
// synchronized accessor like this to avoid the data race the race detector flagged (F3).
func (e *Endpoint) IsEnabled() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.Enabled
}

// ConnectionRefusalCount returns ConnectionRefusals under the endpoint mutex, which every write of it
// holds. A read that can overlap a relay still running goes through here: a request that ended on its
// budget can leave an attempt that strikes its endpoint after the caller has the reply.
func (e *Endpoint) ConnectionRefusalCount() uint64 {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return e.ConnectionRefusals
}

// EndpointHealthSnapshot is a consistent, point-in-time view of an endpoint's enable/recovery state
// for read-only debug introspection (MAG-2202 /debug/endpoint-state). Captured under e.mu so a caller
// never observes a half-applied MarkUnhealthy / RecordProbeVerdict transition. DisabledAt and
// LastRecoveryPoll are zero while the endpoint is enabled / has never disabled.
type EndpointHealthSnapshot struct {
	Enabled    bool
	DisabledAt time.Time
	// DisableReason is WHY the endpoint was taken out, captured on the same transition as
	// DisabledAt and empty while enabled. The provider-level BlockReason cannot answer this — it
	// reads `all-endpoints-disabled`, a count rather than a cause.
	DisableReason            EndpointDisableReason
	ConsecutiveHealthyProbes uint64 // distinct post-disable successful polls counted toward F1 re-enable
	LastRecoveryPoll         time.Time
	// ReenableProbeFlaps is the current flap-escalation level (effective re-enable hysteresis is
	// reEnableAfterK << ReenableProbeFlaps) — on-call's answer to "why is this endpoint earning
	// such a long streak".
	ReenableProbeFlaps uint64
	// Usable is whether selection may route to this endpoint right now: Enabled AND no state reason
	// (MAG-3986). Enabled alone describes only the event slot.
	Usable bool
	// StateReasons lists the state-type reasons (head-stalled) this endpoint is out for, in a stable
	// order, each with when it was added and the block it was recorded at. Empty when none.
	StateReasons []StateReasonRecord
	// OutOfRotationCounts is how many times the endpoint has left rotation, per reason, since it was
	// created (MAG-5244). A copy; nil when it never went out.
	OutOfRotationCounts map[EndpointDisableReason]uint64
}

// HealthSnapshot returns the endpoint's enable/recovery state under e.mu. Read-only companion to
// IsEnabled for debug introspection — it never mutates state. The unexported recovery fields
// (disabledAt / consecutiveHealthyProbes / lastRecoveryPoll) are otherwise invisible outside the
// package, so this is the only synchronized read path for them.
func (e *Endpoint) HealthSnapshot() EndpointHealthSnapshot {
	e.mu.RLock()
	defer e.mu.RUnlock()
	return EndpointHealthSnapshot{
		Enabled:                  e.Enabled,
		DisabledAt:               e.disabledAt,
		DisableReason:            e.disableReason,
		ConsecutiveHealthyProbes: e.consecutiveHealthyProbes,
		LastRecoveryPoll:         e.lastRecoveryPoll,
		ReenableProbeFlaps:       e.reenableProbeFlaps,
		Usable:                   e.usableLocked(),
		StateReasons:             e.stateReasonsLocked(),
		OutOfRotationCounts:      maps.Clone(e.outOfRotationCounts),
	}
}

// IsProviderRelay returns true if this endpoint uses provider-relay connections (consumer mode)
func (e *Endpoint) IsProviderRelay() bool {
	return len(e.Connections) > 0
}

// ServesBaseCollection reports whether this endpoint answers for the spec's base
// collection as well as its add-ons, by the same rule as the NodeUrl it is populated
// from. See StandaloneAddons.
func (e *Endpoint) ServesBaseCollection() bool {
	return common.ServesBaseCollection(e.StandaloneAddons, len(e.Addons))
}

func (e *Endpoint) CheckSupportForServices(addon string, extensions []string) (supported bool) {
	if addon == "" {
		// The base collection is not automatically everybody's. An endpoint whose
		// add-ons REPLACE the base surface rather than extending it cannot serve a
		// base-collection request at all — routing one to an EVM-only Acala node
		// gets a -32601 the client reads as a verdict on its request (MAG-3296).
		if !e.ServesBaseCollection() {
			return false
		}
	} else {
		if _, ok := e.Addons[addon]; !ok {
			return false
		}
	}
	for _, extension := range extensions {
		if extension == "" {
			continue
		}
		if _, ok := e.Extensions[extension]; !ok {
			return false
		}
	}
	return true
}

// clearRecoveryStreakLocked resets ONLY the F1 hysteresis streak — the post-disable healthy-poll
// progress (consecutiveHealthyProbes) and the newest poll already counted toward it
// (lastRecoveryPoll). It deliberately leaves disabledAt untouched so the disable path (which
// stamps disabledAt) and the enabled-domain reset share one definition of "forget the streak".
// Caller must hold e.mu. NOTE: the invalid-evidence reset in RecordProbeVerdict intentionally does
// NOT use this — it zeroes the counter but PRESERVES lastRecoveryPoll, so a faster probe cadence
// cannot re-count an already-counted poll across a streak break (the recoveryPoll.After guard).
func (e *Endpoint) clearRecoveryStreakLocked() {
	e.consecutiveHealthyProbes = 0
	e.lastRecoveryPoll = time.Time{}
}

// clearRecoveryTrackingLocked resets ALL F1 recovery state for an Enabled→true transition: the
// streak AND the disable timestamp, so a re-enabled endpoint gets a clean slate and a future
// disable starts a fresh streak. Every re-enable site funnels through this, making "an Enabled
// transition resets the recovery fields" a property of the type rather than a block each caller
// must remember to copy. Caller must hold e.mu.
func (e *Endpoint) clearRecoveryTrackingLocked() {
	e.clearRecoveryStreakLocked()
	e.disabledAt = time.Time{}
	// The reason describes the episode that just ended, so it is cleared with the timestamp it was
	// captured alongside. An enabled endpoint carrying a stale reason would read, in
	// /debug/endpoint-state, as an endpoint that is somehow both serving and disabled-because-of-X.
	e.disableReason = ""
}

// reenableFromProbeLocked applies a PROBE-GRANTED Enabled→true transition. Unlike ResetHealth
// (real-relay evidence → full clean slate), a probe grant rests on cheap polls, which do not
// exercise the method that failed, so the endpoint returns to rotation with only a TRIAL refusal budget
// (probeReenableTrialBudget consecutive failures re-disable it) instead of a fresh
// MaxConsecutiveConnectionAttempts — bounding each flap cycle's client exposure (MAG-2550).
// Caller must hold e.mu and logs the transition itself.
func (e *Endpoint) reenableFromProbeLocked() {
	e.healthResetGeneration++
	e.Enabled = true
	e.ConnectionRefusals = 0
	if threshold := BenchAfter(); threshold > probeReenableTrialBudget {
		e.ConnectionRefusals = threshold - probeReenableTrialBudget
	}
	// Mark the re-enable as probe-granted: a subsequent disable with this still set is a flap,
	// a successful relay clears it (ResetHealth). clearRecoveryTrackingLocked deliberately does NOT
	// touch reenableProbeFlaps — the escalation must persist across re-enables to dampen the flap.
	e.probeReenabled = true
	e.clearRecoveryTrackingLocked()
}

// endpointApproachingDisable reports whether a just-recorded failure leaves the endpoint still
// enabled but inside the last endpointDisableWarningWindow of its refusal budget — the window in
// which the run-up to a disable is worth a breadcrumb (MAG-2599).
//
// Extracted so the boundedness claim in common.go ("at most this many lines per disable episode")
// is testable without capturing log output; it is the load-bearing property of the whole breadcrumb.
// wasEnabled && !transitioned is what rules out both an underflow and a line on an already-disabled
// endpoint: an enabled endpoint that did not transition has refusals < threshold. That holds only
// when threshold is the value the disable decision read, so the caller reads BenchAfter once and
// passes the same value here and to its log line.
func endpointApproachingDisable(wasEnabled, transitioned bool, refusals, threshold uint64) bool {
	return wasEnabled && !transitioned && refusals+endpointDisableWarningWindow >= threshold
}

// MarkUnhealthy increments connection refusals and disables the endpoint if the threshold is
// exceeded, recording WHY on the disable itself.
//
// reason is required. Every call site already holds it — the relay path has the classified error or
// the HTTP status in hand at the moment it decides to call this — and passing "" is treated as a bug
// (EndpointDisableUnspecified) rather than silently meaning "no reason".
func (e *Endpoint) MarkUnhealthy(reason EndpointDisableReason) {
	e.markUnhealthyAt(time.Now(), reason)
}

// HeldStrike returns MarkUnhealthy(reason) for a fault observed now that counts only once it is
// confirmed later, as RequestEndpointHealth's pending faults do. The strike belongs to the current
// run of consecutive refusals, which healthResetGeneration names: once a reset moves it on (a relay
// the endpoint served or an operator's reset through the debug API, both ResetHealth; a passed
// verification, ResetHealthAfterVerification; a probe's re-enable, reenableFromProbeLocked; a
// provider-relay connection re-established), applying the strike does nothing. The reconnect
// routine's re-enable of a disabled direct-RPC endpoint does not move it on.
func (e *Endpoint) HeldStrike(reason EndpointDisableReason) func() {
	e.mu.RLock()
	reset := e.healthResetGeneration
	e.mu.RUnlock()
	return func() {
		e.markUnhealthySince(time.Now(), reason, &reset)
	}
}

// disableLocked performs the Enabled→false transition and records the evidence that belongs to it:
// the instant, the reason, and a cleared recovery streak. Caller must hold e.mu for writing and must
// have already checked that the endpoint IS currently enabled — this is the edge, not a level.
//
// It exists so "every disable transition records disabledAt AND a reason" is an invariant of the
// type rather than a property that each disabling caller has to remember. There are two such callers
// (markUnhealthyAt on the relay path, and the dial-failure path in fetchEndpointConnection),
// and before this was extracted the second one stamped the timestamp but not the reason — producing
// a snapshot that read {Enabled: false, DisabledAt: set, DisableReason: ""}, which the field docs
// define as an enabled endpoint.
func (e *Endpoint) disableLocked(at time.Time, reason EndpointDisableReason) {
	if reason == "" {
		// Unreachable on current callers — both pass a named constant. Kept so a future caller cannot
		// introduce a silently empty reason, which would read as "enabled" in /debug/endpoint-state.
		reason = EndpointDisableUnspecified
	}
	e.Enabled = false
	e.countOutOfRotationLocked(reason)
	e.disabledAt = at
	// Edge-triggered with disabledAt, and for the same reason: the reason belongs to the failure that
	// actually took the endpoint out. A later failure of a different kind against an already-disabled
	// endpoint must not rewrite the record of why it went down.
	e.disableReason = reason
	e.clearRecoveryStreakLocked()
}

// markUnhealthyAt is MarkUnhealthy with an injectable clock (tests drive the disable instant so they
// can order it relative to a poll's LastSuccessfulPoll). disabledAt is stamped ONLY on the actual
// Enabled→false transition (edge-triggered): a repeated MarkUnhealthy on an already-disabled endpoint
// must NOT push disabledAt forward, or it would silently invalidate post-disable poll evidence the
// prober has already accumulated (F1).
func (e *Endpoint) markUnhealthyAt(at time.Time, reason EndpointDisableReason) {
	e.markUnhealthySince(at, reason, nil)
}

func (e *Endpoint) markUnhealthySince(at time.Time, reason EndpointDisableReason, reset *uint64) {
	e.mu.Lock()
	if reset != nil && *reset != e.healthResetGeneration {
		e.mu.Unlock()
		return
	}
	e.ConnectionRefusals++
	wasEnabled := e.Enabled
	// One read of the threshold for the decision, the breadcrumb's window and its log line: a
	// test's override swapped between reads would otherwise let them disagree, and the line's
	// remaining count underflow.
	threshold := BenchAfter()
	disabled := e.ConnectionRefusals >= threshold
	transitioned := false
	if disabled && wasEnabled {
		e.disableLocked(at, reason)
		// If this disable follows a probe re-enable that no successful relay ever validated, the probe's
		// grant was wasted (the endpoint answers cheap polls but fails real relays). Escalate the next
		// re-enable's hysteresis to dampen the flap; the cap bounds how long it stays disabled.
		if e.probeReenabled && e.reenableProbeFlaps < maxReenableProbeFlaps {
			e.reenableProbeFlaps++
		}
		e.probeReenabled = false
		transitioned = true
	}
	addr, refusals, isDirect := e.NetworkAddress, e.ConnectionRefusals, e.IsDirectRPC()
	// Read back what was actually recorded rather than re-using the argument: disableLocked
	// normalises an empty reason, and the log line must not disagree with /debug/endpoint-state
	// about why this endpoint went down.
	recordedReason := e.disableReason
	approaching := endpointApproachingDisable(wasEnabled, transitioned, refusals, threshold)
	e.mu.Unlock()

	if transitioned {
		utils.FormatWarning("disabled unhealthy endpoint", nil,
			utils.LogAttr("endpoint", metrics.NodeLogName("", addr)),
			utils.LogAttr("disable_reason", recordedReason),
			utils.LogAttr("refusals", refusals),
			utils.LogAttr("is_direct_rpc", isDirect),
		)
	} else if approaching {
		utils.FormatDebug("endpoint approaching the disable threshold",
			utils.LogAttr("endpoint", metrics.NodeLogName("", addr)),
			utils.LogAttr("refusals", refusals),
			utils.LogAttr("threshold", threshold),
			utils.LogAttr("remaining", threshold-refusals),
			utils.LogAttr("is_direct_rpc", isDirect),
		)
	}
}

// EjectForRefusal takes the endpoint out of rotation because the probe the router sent after a
// refusal was refused too (rulebook Part I R-I, "Probe refused (401 / 402 / 403) → that URL is
// ejected", MAG-6269). It reports whether this call took it out: an endpoint already out, for any
// reason, keeps the reason it went out for.
//
// It does not touch ConnectionRefusals: a refusal never counts toward --bench-after ("refusals never
// count toward N"). The way back is the fault ejection's: healthy polls, then the probation a probe
// re-enable starts. An endpoint the probe let back in that is refused out again before a client
// request proved it escalates the polls the next re-enable needs, as a fault flap does ("3, then 6,
// then 12 after each new ejection").
func (e *Endpoint) EjectForRefusal(at time.Time) (ejected bool) {
	e.mu.Lock()
	if !e.Enabled {
		e.mu.Unlock()
		return false
	}
	e.disableLocked(at, EndpointDisableAccessRefused)
	if e.probeReenabled && e.reenableProbeFlaps < maxReenableProbeFlaps {
		e.reenableProbeFlaps++
	}
	e.probeReenabled = false
	addr, isDirect := e.NetworkAddress, e.IsDirectRPC()
	e.mu.Unlock()

	utils.FormatWarning("disabled unhealthy endpoint", nil,
		utils.LogAttr("endpoint", metrics.NodeLogName("", addr)),
		utils.LogAttr("disable_reason", EndpointDisableAccessRefused),
		utils.LogAttr("is_direct_rpc", isDirect),
	)
	return true
}

// RecordPollOutcome keeps whether the url's last health poll failed, and whether the probe still finds
// the url alive: a block of it is recent enough. The probe loop calls it every cycle, for a url in
// rotation or out of it.
func (e *Endpoint) RecordPollOutcome(failing, alive bool) {
	e.mu.Lock()
	defer e.mu.Unlock()
	e.pollFailing = failing
	e.silent = failing && !alive
	if !failing {
		e.staleRefusals = 0
	}
}

// NoteStaleRefusal records that the consistency gate kept a pinned request from the url because its
// last known block is too far behind the tip. While the url is silent, that request would have failed
// on it, and the gate lets none through to show it: without this count a url that failed fewer than
// stickyDownAfterFailures requests before the gate closed would never be down. A url that answers, and
// only lags, is not counted: its sessions wait for it.
func (e *Endpoint) NoteStaleRefusal() {
	e.mu.Lock()
	defer e.mu.Unlock()
	if e.silent {
		e.staleRefusals++
	}
}

// isDown reports whether the url has stopped answering, on two signals that have to agree: its last
// stickyDownAfterFailures client requests or more failed in a row, or were kept from it as stale
// (NoteStaleRefusal), and its last health poll failed. One answer to either clears it. Only sticky
// sessions ask (nextRelayURLDown): rotation waits for --bench-after failed requests, which other
// traffic retries past and a session pinned to the url cannot.
//
// A url the probe has let back in, and that has answered no request since, is left to rotation for the
// requests it fails: its count starts near the threshold (reenableFromProbeLocked), so the count says
// nothing about failed requests, and stickyDownAfterFailures of them take the url out anyway.
func (e *Endpoint) isDown() bool {
	e.mu.RLock()
	defer e.mu.RUnlock()
	failed := e.staleRefusals
	if !e.probeReenabled {
		failed += e.ConnectionRefusals
	}
	return e.pollFailing && failed >= stickyDownAfterFailures
}

// RecordProbeVerdict applies one probe-cycle health verdict to the endpoint's enable state — the
// PROACTIVE re-enable half of the Topic E contract (the O1 win). It is the only probe-driven
// transition; the relay path stays the fast disabler (MarkUnhealthy at MaxConsecutiveConnectionAttempts).
//
// Ownership / anti-flap rules:
//   - The probe NEVER touches an enabled endpoint. While Enabled, an endpoint's health is the relay
//     path's domain; if the probe reset ConnectionRefusals here it would undo a mid-climb toward the
//     disable threshold and the endpoint could never disable under partial failure. So we hold the
//     hysteresis counter at 0 and return without effect.
//   - On a DISABLED endpoint, the probe re-enables only after reEnableAfterK consecutive healthy
//     verdicts (hysteresis). This threshold is deliberately distinct from the relay disable threshold
//     so the two actors don't oscillate. A single unhealthy verdict resets the streak.
//   - The disable trigger (real-relay failures) and the re-enable signal (cheap polls) measure
//     different things, so distinct thresholds alone don't stop an endpoint that passes polls but
//     fails relays from flapping. Each re-enable→re-disable flap escalates the effective K by a power
//     of two (reEnableAfterK << reenableProbeFlaps), capped at maxReenableProbeFlaps; a successful
//     relay decays it. The cap keeps a perpetual flapper re-probed within a bounded window, never
//     parked until the epoch.
//   - Re-enabling gives the endpoint a clean slate (ConnectionRefusals = 0): it was already disabled
//     (refusals >= threshold), and it earned the reset by proving K healthy cycles.
//
// recoveryPoll is the endpoint's LastSuccessfulPoll and recoveryHealthy asserts the last poll
// succeeded AND the endpoint is keeping up (probing.RecoveryEvidence, passed as primitives to avoid a
// probing→routersession import cycle). Re-enable requires a SUCCESSFUL POLL produced strictly AFTER the
// disable instant (recoveryPoll.After(disabledAt)) — a pre-disable observation, however fresh, never
// re-enables. Hysteresis counts DISTINCT such polls (a probe cadence faster than the poll cadence
// cannot count one poll twice), and ANY non-recovery verdict resets the streak.
//
// reEnableAfterK < 1 is treated as 1. Returns true only on the cycle it actually re-enables.
func (e *Endpoint) RecordProbeVerdict(recoveryPoll time.Time, recoveryHealthy bool, reEnableAfterK uint64) (reenabled bool) {
	if reEnableAfterK < 1 {
		reEnableAfterK = 1
	}
	e.mu.Lock()
	defer e.mu.Unlock()

	if e.Enabled {
		// Enabled endpoints are the relay path's domain — keep the probe out of the refusal climb.
		e.clearRecoveryStreakLocked()
		return false
	}

	// Valid recovery evidence = the last poll succeeded and is keeping up, AND that successful poll
	// landed after the disable. Anything else (failed/stale/pre-disable poll) resets the streak.
	validEvidence := recoveryHealthy && !recoveryPoll.IsZero() && recoveryPoll.After(e.disabledAt)
	if !validEvidence {
		e.consecutiveHealthyProbes = 0
		return false
	}
	// Only a STRICTLY NEWER successful poll than the one already counted advances the streak; seeing
	// the same poll again across faster probe cycles holds (neither advances nor resets).
	if !recoveryPoll.After(e.lastRecoveryPoll) {
		return false
	}
	e.lastRecoveryPoll = recoveryPoll
	e.consecutiveHealthyProbes++
	// Escalate the threshold by the recent flap count (capped): an endpoint that keeps passing cheap
	// polls but failing real relays must earn re-enable with progressively more evidence, not oscillate.
	effectiveK := reEnableAfterK << e.reenableProbeFlaps
	if e.consecutiveHealthyProbes < effectiveK {
		return false
	}

	e.reenableFromProbeLocked()
	utils.FormatInfo("probe re-enabled recovered endpoint",
		utils.LogAttr("endpoint", metrics.NodeLogName("", e.NetworkAddress)),
		utils.LogAttr("is_direct_rpc", e.IsDirectRPC()),
		utils.LogAttr("re_enable_after_k", effectiveK),
		utils.LogAttr("reenable_probe_flaps", e.reenableProbeFlaps),
	)
	return true
}

// ResetHealth resets connection refusals and re-enables endpoint.
// Returns true if the endpoint was actually unhealthy and got reset.
// No-ops silently when the endpoint is already healthy to avoid log spam.
func (e *Endpoint) ResetHealth() bool {
	return e.resetHealth(time.Time{})
}

// ResetHealthAfterVerification keeps a disable that happened during a slow pass.
func (e *Endpoint) ResetHealthAfterVerification(started time.Time) {
	e.resetHealth(started)
}

func (e *Endpoint) resetHealth(verificationStarted time.Time) bool {
	e.mu.Lock()
	if !verificationStarted.IsZero() && !e.disabledAt.IsZero() && !e.disabledAt.Before(verificationStarted) {
		e.mu.Unlock()
		return false
	}
	e.healthResetGeneration++
	// A successful relay proves the endpoint healthy for REAL traffic (not just cheap polls), so it
	// decays the flap escalation and clears the probe-grant flag — even on the already-healthy fast
	// path below, where a clean success still counts as validation.
	e.probeReenabled = false
	e.reenableProbeFlaps = 0
	e.staleRefusals = 0
	if e.ConnectionRefusals == 0 && e.Enabled {
		e.mu.Unlock()
		return false
	}
	wasEnabled := e.Enabled
	e.ConnectionRefusals = 0
	e.Enabled = true
	e.clearRecoveryTrackingLocked()
	addr, isDirect := e.NetworkAddress, e.IsDirectRPC()
	e.mu.Unlock()

	if wasEnabled {
		// Already enabled with a nonzero refusal count — typically a probe-granted trial budget
		// (reenableFromProbeLocked) that a real relay just validated. Not a re-enable transition.
		utils.FormatDebug("relay success validated endpoint, full health restored",
			utils.LogAttr("endpoint", metrics.NodeLogName("", addr)),
			utils.LogAttr("is_direct_rpc", isDirect),
		)
	} else {
		utils.FormatInfo("re-enabled healthy endpoint",
			utils.LogAttr("endpoint", metrics.NodeLogName("", addr)),
			utils.LogAttr("is_direct_rpc", isDirect),
		)
	}
	return true
}

type SessionWithProvider struct {
	SessionsWithProvider *ProviderSessions
	CurrentEpoch         uint64
	// lastChance marks a provider handed out by the blocked-list fallback because nothing else can
	// serve this request. GetSessions then picks its endpoint with endpointPickLendDisabled, so a
	// disabled endpoint is lent for this request instead of skipped.
	lastChance bool
	// writeBroadcast marks a provider of a write's broadcast with every primary ejected
	// (everyPrimaryEjectedWriteBroadcast). Nothing is sent after the broadcast.
	writeBroadcast bool
	// ejectedPrimary marks an ejected primary of that broadcast. Its disabled endpoint is lent as
	// the last chance lends one, but without the last chance's once-per-request limit: it may only
	// have been switched off for a burst of failures. A backup of the broadcast is not lent one.
	ejectedPrimary bool
}

// endpointPickMode says what fetchEndpointConnection does with an
// endpoint whose Enabled flag is off (backed off after consecutive failures).
type endpointPickMode int

const (
	// endpointPickSkipDisabled skips it. Normal selection.
	endpointPickSkipDisabled endpointPickMode = iota
	// endpointPickReconnectDisabled picks it and marks it enabled again once it connects. Used by
	// the provider-relay reconnect probe.
	endpointPickReconnectDisabled
	// endpointPickLendDisabled picks it for this one request WITHOUT marking it enabled, when it is
	// a direct-RPC endpoint: the last chance when nothing else can serve. A success re-enables it
	// through the normal relay-success path (ResetHealth); a failure leaves it disabled, its failure
	// count already past the threshold, so normal traffic keeps skipping it. A head-stalled
	// direct-RPC endpoint is lent the same way, and stays head-stalled whatever the answer.
	endpointPickLendDisabled
)

type SessionWithProviderMap map[string]*SessionWithProvider // key is the provider address

type RPCEndpoint struct {
	NetworkAddress  string `yaml:"network-address,omitempty" json:"network-address,omitempty" mapstructure:"network-address"` // HOST:PORT
	ChainID         string `yaml:"chain-id,omitempty" json:"chain-id,omitempty" mapstructure:"chain-id"`                      // spec chain identifier
	ApiInterface    string `yaml:"api-interface,omitempty" json:"api-interface,omitempty" mapstructure:"api-interface"`
	TLSEnabled      bool   `yaml:"tls-enabled,omitempty" json:"tls-enabled,omitempty" mapstructure:"tls-enabled"`
	HealthCheckPath string `yaml:"health-check-path,omitempty" json:"health-check-path,omitempty" mapstructure:"health-check-path"` // health check status code 200 path, default is common.DEFAULT_HEALTH_PATH ("/router/health"); a websocket upgrade on it is still served as a websocket
}

func (endpoint *RPCEndpoint) String() (retStr string) {
	retStr = endpoint.ChainID + ":" + endpoint.ApiInterface + " Network Address:" + endpoint.NetworkAddress
	return retStr
}

func (rpce *RPCEndpoint) Key() string {
	return rpce.ChainID + rpce.ApiInterface
}

type ProviderSessions struct {
	Lock            sync.RWMutex
	PublicAddress   string
	Endpoints       []*Endpoint
	Sessions        map[int64]*SingleSession
	MaxComputeUnits uint64
	// UsedComputeUnits is written under Lock and with an atomic store (addUsedComputeUnits,
	// decreaseUsedComputeUnits), so it may be read with the lock or with atomicReadUsedComputeUnits.
	UsedComputeUnits uint64
	PairingEpoch     uint64
	stakeSize        int64 // the stake size the provider staked

	// blocked provider recovery status if 0 currently not used, if 1 a session has tried resume communication with this provider
	// if the provider is not blocked at all this field is irrelevant
	blockedAndUsedWithChanceForRecoveryStatus uint32
	StaticProvider                            bool
	// GroupLabel is the provider's configured cross-validation group (from RPCStaticProviderEndpoint.GroupLabel).
	// It rides on the provider record so it can be read off a session's Parent without an address-keyed lookup.
	// Empty string means the implicit common.DefaultProviderGroup.
	GroupLabel string
	// KeyOwner is the provider's configured key-owner (RPCStaticProviderEndpoint.EffectiveKeyOwner):
	// who can act when it refuses the router. Read by the refusal path (MAG-6269); empty reads as
	// unknown.
	KeyOwner string
	// UnservedInternalPaths are internal paths the provider is configured to serve
	// but has no endpoint for: every url there was refused at admission, or could
	// not be connected. Set at construction, read-only after. Selection passes the
	// provider over for an api under one of these paths, rather than sending it to
	// an endpoint of another path, which no node serves (MAG-4214).
	UnservedInternalPaths map[string]struct{}
}

func NewProviderSessions(publicAddress string, pairingEndpoints []*Endpoint, maxCu uint64, epoch uint64, stakeSize int64) *ProviderSessions {
	return &ProviderSessions{
		PublicAddress:   publicAddress,
		Endpoints:       pairingEndpoints,
		Sessions:        map[int64]*SingleSession{},
		MaxComputeUnits: maxCu,
		PairingEpoch:    epoch,
		stakeSize:       stakeSize,
	}
}

func (cswp *ProviderSessions) atomicReadBlockedStatus() uint32 {
	return atomic.LoadUint32(&cswp.blockedAndUsedWithChanceForRecoveryStatus)
}

func (cswp *ProviderSessions) atomicWriteBlockedStatus(status uint32) {
	atomic.StoreUint32(&cswp.blockedAndUsedWithChanceForRecoveryStatus, status) // we can only set conflict to "reported".
}

func (cswp *ProviderSessions) IsSupportingAddon(addon string) bool {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	if addon == "" {
		// Not unconditionally true: a provider every one of whose endpoints has
		// opted out of the base collection cannot serve a base-collection request
		// (MAG-3296). A provider with any ordinary endpoint still can.
		for _, endpoint := range cswp.Endpoints {
			if endpoint.ServesBaseCollection() {
				return true
			}
		}
		return false
	}
	for _, endpoint := range cswp.Endpoints {
		if _, ok := endpoint.Addons[addon]; ok {
			return true
		}
	}
	return false
}

func (cswp *ProviderSessions) IsSupportingExtensions(extensions []string, ctx context.Context) bool {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()

	// Debug logging for archive extension filtering
	if len(extensions) > 0 {
		utils.FormatTrace("[Archive Debug] Checking extensions support",
			utils.LogAttr("providerAddress", cswp.PublicAddress),
			utils.LogAttr("requestedExtensions", extensions),
			utils.LogAttr("endpointExtensions", cswp.Endpoints),
			utils.LogAttr("GUID", ctx))
	}

endpointLoop:
	for _, endpoint := range cswp.Endpoints {
		for _, extension := range extensions {
			if _, ok := endpoint.Extensions[extension]; !ok {
				// doesn't support the extension required, continue to next endpoint
				utils.FormatTrace("[Archive Debug] Extension not supported",
					utils.LogAttr("providerAddress", cswp.PublicAddress),
					utils.LogAttr("extension", extension),
					utils.LogAttr("endpointExtensions", endpoint.Extensions),
					utils.LogAttr("GUID", ctx))
				continue endpointLoop
			}
		}
		// get here only if all extensions are supported in the endpoint
		utils.FormatTrace("[Archive Debug] All extensions supported",
			utils.LogAttr("providerAddress", cswp.PublicAddress),
			utils.LogAttr("extensions", extensions),
			utils.LogAttr("GUID", ctx))
		return true
	}

	utils.FormatTrace("[Archive Debug] No endpoint supports all extensions",
		utils.LogAttr("providerAddress", cswp.PublicAddress),
		utils.LogAttr("extensions", extensions),
		utils.LogAttr("GUID", ctx))
	return false
}

func (cswp *ProviderSessions) atomicReadUsedComputeUnits() uint64 {
	return atomic.LoadUint64(&cswp.UsedComputeUnits)
}

func (cswp *ProviderSessions) GetPairingEpoch() uint64 {
	return atomic.LoadUint64(&cswp.PairingEpoch)
}

func (cswp *ProviderSessions) getPublicAddressAndPairingEpoch() (string, uint64) {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	return cswp.PublicAddress, cswp.PairingEpoch
}

// Validate the compute units for this provider
func (cswp *ProviderSessions) validateComputeUnits(cu uint64, virtualEpoch uint64) error {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	// add additional CU for virtual epochs
	if (cswp.UsedComputeUnits + cu) > cswp.MaxComputeUnits*(virtualEpoch+1) {
		return utils.FormatWarning("validateComputeUnits", MaxComputeUnitsExceededError,
			utils.LogAttr("cu", cswp.UsedComputeUnits+cu),
			utils.LogAttr("maxCu", cswp.MaxComputeUnits*(virtualEpoch+1)),
			utils.LogAttr("virtualEpoch", virtualEpoch),
		)
	}
	return nil
}

// Validate and add the compute units for this provider
func (cswp *ProviderSessions) addUsedComputeUnits(cu, virtualEpoch uint64) error {
	cswp.Lock.Lock()
	defer cswp.Lock.Unlock()
	// add additional CU for virtual epochs
	if (cswp.UsedComputeUnits + cu) > cswp.MaxComputeUnits*(virtualEpoch+1) {
		return MaxComputeUnitsExceededError
	}
	// The lock orders the check above against this update; the store is atomic because the provider
	// sorts read the field without the lock (atomicReadUsedComputeUnits).
	atomic.AddUint64(&cswp.UsedComputeUnits, cu)
	return nil
}

// getProviderStakeSize returns the stake size for this provider.
func (cswp *ProviderSessions) getProviderStakeSize() int64 {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	return cswp.stakeSize
}

// GetProviderStakeSize returns the provider stake used for selection weighting.
// Exported for cross-package callers (e.g., rpcsmartrouter) that need to copy sessions.
func (cswp *ProviderSessions) GetProviderStakeSize() int64 {
	return cswp.getProviderStakeSize()
}

// Validate and add the compute units for this provider
func (cswp *ProviderSessions) decreaseUsedComputeUnits(cu uint64) error {
	cswp.Lock.Lock()
	defer cswp.Lock.Unlock()
	if cswp.UsedComputeUnits < cu {
		return NegativeComputeUnitsAmountError
	}
	// Atomic for the same reason as addUsedComputeUnits's store. ^(cu - 1) is -cu in two's complement,
	// and cu is at most the field's value, checked above under the lock.
	atomic.AddUint64(&cswp.UsedComputeUnits, ^(cu - 1))
	return nil
}

func (cswp *ProviderSessions) ConnectRawClientWithTimeout(ctx context.Context, addr string) (pairingtypes.RelayerClient, *grpc.ClientConn, error) {
	connectCtx, cancel := context.WithTimeout(ctx, TimeoutForEstablishingAConnection)
	defer cancel()
	conn, err := ConnectGRPCClient(connectCtx, addr, AllowInsecureConnectionToProviders, false)
	if err != nil {
		return nil, nil, err
	}

	// Wait for the connection to become Ready without spawning a goroutine.
	// If the context is cancelled/times out first, return an error and close the connection.
	for {
		state := conn.GetState()
		if state == connectivity.Ready {
			break
		}
		if connectCtx.Err() != nil {
			_ = conn.Close()
			return nil, nil, connectCtx.Err()
		}
		// WaitForStateChange blocks until the state changes or ctx is done.
		if !conn.WaitForStateChange(connectCtx, state) {
			_ = conn.Close()
			return nil, nil, connectCtx.Err()
		}
	}
	c := pairingtypes.NewRelayerClient(conn)
	return c, conn, nil
}

// GetSessionInstanceFromEndpoint returns a locked session on the endpoint selection chose.
//
// A provider-relay session (endpointConnection != nil) is matched on that connection. A direct RPC
// session (endpointConnection == nil) is matched on directEndpoint itself, never on its url: the
// chart lists an `archive` node-url twice (once with the extension, once without), so one url can
// back two endpoints. Matching on the url tied every session to the first of them, so once that
// one was disabled every later failure still landed on it, the second never reached the disable
// threshold, and a silent url kept every request (MAG-4025).
func (cswp *ProviderSessions) GetSessionInstanceFromEndpoint(endpointConnection *EndpointConnection, qosManager *qos.QoSManager, networkAddress string, directEndpoint *Endpoint) (singleSession *SingleSession, pairingEpoch uint64, err error) {
	// TODO: validate that a provider-relay endpoint belongs to the ProviderSessions and is
	// enabled. A direct RPC endpoint is checked below for belonging, not for being enabled: selection
	// has just skipped the disabled ones, so only a MarkUnhealthy landing in between gets through,
	// and GetSessions treats any error from here other than the session ceiling as fatal.

	cswp.Lock.Lock()
	defer cswp.Lock.Unlock()

	isProviderRelay := (endpointConnection != nil)
	if !isProviderRelay {
		if directEndpoint == nil || !directEndpoint.IsDirectRPC() || !slices.Contains(cswp.Endpoints, directEndpoint) {
			return nil, 0, fmt.Errorf("direct RPC connection not found for endpoint: %s", networkAddress)
		}
	}

	// try to lock an existing session, if can't create a new one
	for sessionID, session := range cswp.Sessions {
		// Match session to connection (different logic for provider-relay vs direct RPC)
		var matchesConnection bool
		if isProviderRelay {
			matchesConnection = (session.EndpointConnection == endpointConnection)
		} else {
			drsc, ok := session.Connection.(*DirectRPCSessionConnection)
			matchesConnection = ok && drsc.Endpoint == directEndpoint
		}

		if !matchesConnection {
			// A session belonging to another connection cannot serve this request — but a
			// permanently retired one (BlockListed) is dead weight whichever connection it was
			// created for, and it is never going to serve anyone again. Reclaim it here, on the
			// one path that already walks every session this provider holds, so it stops
			// counting against the ceiling below once the node that produced it has moved on
			// (MAG-5063): otherwise a retired session outlives the failures that retired it for
			// the rest of the epoch, no matter how long the node has been healthy again.
			if session.isReclaimable() {
				cswp.reclaimSession(sessionID, qosManager)
			}
			continue
		}
		if blocked, ok := session.TryUseSession(); ok {
			return session, cswp.PairingEpoch, nil
		} else if blocked {
			// TryUseSession has already confirmed, under the session's own lock, that it is
			// BlockListed and not in use: reclaim it the same way as the non-matching case above.
			cswp.reclaimSession(sessionID, qosManager)
		}
	}

	// No free session, so create one — bounded only by the total-session ceiling below, which now
	// counts only sessions the loop above could not already reclaim: one still in flight, or one
	// genuinely live and in use. A session that failed enough to be retired no longer costs the
	// provider any of this budget once nothing is using it (MAG-5063).
	//
	// There used to be a second, lower ceiling here: a provider was refused a new session once
	// MaxSessionsAllowedPerProvider/3 of its sessions had been retired, and the count grew by that
	// same third on every pool reset. It is gone (FAILOVER-TASKS section 2).
	//
	// It could not be kept once the provider block was dropped. Retired sessions were then never
	// reclaimed inside an epoch, and the only thing that raised that ceiling was the reset the
	// block itself triggered — so with the block gone the ceiling was fixed at a third, and an
	// upstream that reached it was refused every session for the rest of the epoch while answering
	// perfectly. The ceiling below still bounds session growth, which is the one job the lower one
	// was really doing.
	if len(cswp.Sessions) > MaxSessionsAllowedPerProvider {
		return nil, 0, MaximumNumberOfSessionsExceededError
	}

	randomSessionId := int64(0)
	for randomSessionId == 0 { // we don't allow 0
		randomSessionId = rand.Int63()
	}

	// Create appropriate connection type based on mode
	var sessionConnection SessionConnection
	if isProviderRelay {
		// Provider-relay mode: Create ProviderRelayConnection wrapper
		sessionConnection = &ProviderRelayConnection{
			EndpointConnection: endpointConnection,
			QoSManager:         qosManager,
			EndpointAddress:    networkAddress,
		}
	} else {
		sessionConnection = &DirectRPCSessionConnection{
			DirectConnection: directEndpoint.DirectConnections[0],
			QoSManager:       qosManager,
			EndpointAddress:  directEndpoint.NetworkAddress,
			Endpoint:         directEndpoint, // failures are recorded on this endpoint
		}
	}
	session := &SingleSession{
		SessionId:          randomSessionId,
		Parent:             cswp,
		Connection:         sessionConnection,  // Use composition-based connection
		EndpointConnection: endpointConnection, // Legacy field for backward compatibility (nil for direct RPC)
		StaticProvider:     cswp.StaticProvider,
		routerKey:          NewRouterKey(nil),
		epoch:              cswp.PairingEpoch,
		QoSManager:         qosManager, // Legacy field for backward compatibility
	}

	session.TryUseSession()                    // we must lock the session so other requests wont get it.
	cswp.Sessions[session.SessionId] = session // applying the session to the pool of sessions.
	utils.FormatTrace("GetConsumerSessionInstanceFromEndpoint returning session",
		utils.LogAttr("provider", cswp.PublicAddress),
		utils.LogAttr("pairingEpoch", cswp.PairingEpoch),
		utils.LogAttr("sessionId", session.SessionId),
		utils.LogAttr("isDirectRPC", !isProviderRelay),
	)
	return session, cswp.PairingEpoch, nil
}

// reclaimSession drops a retired session from the pool together with the QoS reports filed for it.
// Nothing reads a retired session's reports, and they would otherwise stay until the QoS manager
// purges the epoch after next: about 200 bytes per retired session, one session per 16 failed
// relays, with no ceiling on how many an outage retires now that the pool no longer stops it
// (MAG-5063). The caller holds cswp.Lock.
func (cswp *ProviderSessions) reclaimSession(sessionID int64, qosManager *qos.QoSManager) {
	delete(cswp.Sessions, sessionID)
	if qosManager != nil {
		qosManager.ForgetSession(sessionID)
	}
}

func (cswp *ProviderSessions) sortEndpointsByLatency(endpointInfos []EndpointInfo) {
	cswp.Lock.Lock()
	defer cswp.Lock.Unlock()

	// validate we do not overflow no matter what.
	if len(endpointInfos) > len(cswp.Endpoints) {
		utils.FormatError("Not suppose to have larger endpointInfos length than cswp.Endpoints length", nil, utils.LogAttr("endpointInfos", endpointInfos), utils.LogAttr("cswp.Endpoints", cswp.Endpoints))
		return
	}

	// endpoint infos are already sorted by the best latency endpoint
	for idx, endpoint := range endpointInfos {
		// find the endpoint, and swap if indexes do not match expected by latency
		for cswpEndpointIdx, cswpEndpoint := range cswp.Endpoints {
			if cswpEndpoint.NetworkAddress == endpoint.Endpoint.NetworkAddress {
				// found endpoint check the index location matches the order of best endpoints
				if cswpEndpointIdx == idx {
					break
				} else {
					// we need to swap the indexes of the endpoints.
					tmpEndpoint := cswp.Endpoints[idx]
					cswp.Endpoints[idx] = endpoint.Endpoint
					cswp.Endpoints[cswpEndpointIdx] = tmpEndpoint
					break
				}
			}
		}
	}
}

// restrictsToPathLocked reports whether a relay for internalPath is restricted to the endpoints
// serving that path — only when this provider has any. Every path is expanded at construction
// (rpcsmartrouter.go), so a provider that CAN serve the path has a matching endpoint and the filter
// bites. A provider that has none — a provider-relay pool, where the path lives on the provider's
// side and not in our url, or an endpoint list built some way we haven't modelled — keeps every
// endpoint it had, rather than losing the whole pool to a filter that was never populated for it.
//
// Matching is exact in both directions. On a chain with no internal paths every endpoint is "" and
// every relay asks for "", so this is a no-op. On a chain that enables a root collection ALONGSIDE
// versioned ones (STRK: "" carries the whole method set, /rpc/v0_8 … carry it again per version), a
// root relay must stay on the root url rather than drift onto a versioned door the expansion
// generated.
//
// A path the provider was configured for but lost (UnservedInternalPaths) restricts too, and so
// matches nothing: the provider is passed over for this request, as one that lacks a requested
// add-on is.
//
// cswp.Lock must be held.
func (cswp *ProviderSessions) restrictsToPathLocked(internalPath *string) bool {
	if internalPath == nil {
		return false
	}
	if _, lost := cswp.UnservedInternalPaths[*internalPath]; lost {
		return true
	}
	for _, endpoint := range cswp.Endpoints {
		if endpoint.ServesInternalPath(*internalPath) {
			return true
		}
	}
	return false
}

// restrictsToMethodLocked reports whether a relay for relayRoute's method goes only to the
// endpoints whose method list names it: true when a usable endpoint that could otherwise take the
// request (servesCollection) names it. This is the chain router's rule (chainlib/chain_router.go):
// a url's method route comes before the catch-all on its path.
//
// Unlike the path, it reads health. The chain router had none to read. A url without a list can
// answer the method, so while every url that names it is switched off or stalled the method goes
// to the catch-all, rather than the provider being passed over for a method it can still answer.
// A url restricted to other methods never takes it either way.
//
// cswp.Lock must be held; each endpoint's mu is taken after it.
func (cswp *ProviderSessions) restrictsToMethodLocked(addon string, extensions []string, restrictToPath bool, relayRoute *RelayRoute) bool {
	method := relayRoute.method()
	if method == "" {
		return false
	}
	for _, endpoint := range cswp.Endpoints {
		if _, named := endpoint.Methods[method]; named && endpoint.servesCollection(addon, extensions, restrictToPath, relayRoute) && endpoint.IsUsable() {
			return true
		}
	}
	return false
}

// routeRestrictionLocked is the path and method restriction for one request (restrictsToPathLocked,
// restrictsToMethodLocked), read once per walk.
//
// cswp.Lock must be held.
func (cswp *ProviderSessions) routeRestrictionLocked(addon string, extensions []string, relayRoute *RelayRoute) routeRestriction {
	restrictToPath := cswp.restrictsToPathLocked(relayRoute.internalPath())
	return routeRestriction{
		path:   restrictToPath,
		method: cswp.restrictsToMethodLocked(addon, extensions, restrictToPath, relayRoute),
	}
}

// relayURLs lists the url of every endpoint the walk below could hand out in normal selection for
// a request of this collection and method: usable, able to answer a relay, serving the add-on,
// extensions, internal path and method. These are the urls the rate-limit hold-off asks about when
// it decides whether the whole provider is held (MAG-4732): a websocket url, a head-stalled url,
// another path's url or a url restricted to other methods cannot take the request, so its being
// free does not make the provider free.
func (cswp *ProviderSessions) relayURLs(addon string, extensions []string, relayRoute *RelayRoute) []string {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	restriction := cswp.routeRestrictionLocked(addon, extensions, relayRoute)
	urls := make([]string, 0, len(cswp.Endpoints))
	for _, endpoint := range cswp.Endpoints {
		if !endpoint.servesRequest(addon, extensions, restriction, relayRoute) || !endpoint.IsUsable() {
			continue
		}
		urls = append(urls, endpoint.NetworkAddress)
	}
	return urls
}

// nextRelayURLDown reports whether the url the provider's next relay of this request goes to is down
// (isDown): the first in config order that serves it and is in rotation. The urls behind it do not
// count. No request reaches them while the first is in rotation, so they never fail one, and a
// session waiting for them would fail until --bench-after. A url held off after a rate limit keeps
// its place here, though the pick tries it last: the hold-off is short and moves no session. It is
// false when there is no such url: rotation answers for that provider.
func (cswp *ProviderSessions) nextRelayURLDown(addon string, extensions []string, relayRoute *RelayRoute) bool {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	restriction := cswp.routeRestrictionLocked(addon, extensions, relayRoute)
	for _, endpoint := range cswp.Endpoints {
		if endpoint.servesRequest(addon, extensions, restriction, relayRoute) && endpoint.IsUsable() {
			return endpoint.isDown()
		}
	}
	return false
}

// canTakeSession reports whether the provider has a url a sticky session's request of this service
// class can be sent to now: in rotation, and not down. Being busy, held off after a rate limit or
// behind the tip is not part of it.
func (cswp *ProviderSessions) canTakeSession(addon string, extensions []string, relayRoute *RelayRoute) bool {
	if !cswp.inRotation() || cswp.methodURLsOut(addon, extensions, relayRoute) || cswp.nextRelayURLDown(addon, extensions, relayRoute) {
		return false
	}
	scoped := addon != "" || len(extensions) > 0
	return !scoped || len(cswp.relayURLs(addon, extensions, relayRoute)) > 0
}

// lacksURLForMethod reports whether no url of this provider may take a relay of relayRoute's method
// by its configuration, health aside: every url that answers relays and serves the add-on and
// extensions has a methods list, and none names the method. Such a provider cannot serve the
// request at all, so selection does not offer it, as it does not offer one without the add-on
// (MAG-5667). A provider with no url for the request's collection is left to the checks that judge
// it today. Methods lists are set at construction and never written, so no endpoint lock is taken.
func (cswp *ProviderSessions) lacksURLForMethod(addon string, extensions []string, relayRoute *RelayRoute) bool {
	method := relayRoute.method()
	if method == "" {
		return false
	}
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	listed := false
	for _, endpoint := range cswp.Endpoints {
		if !endpoint.ServesDirectRelays() || !endpoint.CheckSupportForServices(addon, extensions) {
			continue
		}
		if _, named := endpoint.Methods[method]; len(endpoint.Methods) == 0 || named {
			return false
		}
		listed = true
	}
	return listed
}

// methodURLsOut reports whether this provider has urls for relayRoute's method, decided by methods
// lists, and none of them can take the request now. It stays in rotation through urls restricted to
// other methods, so normal selection passes it over for the request without blocking it. For the
// request it is out of rotation as a provider whose every url is out is: a last-chance candidate
// (lastChanceCandidatesLocked), and a sticky session on it moves (MAG-5667). A provider whose urls
// have no methods lists is judged by inRotation alone, as before.
func (cswp *ProviderSessions) methodURLsOut(addon string, extensions []string, relayRoute *RelayRoute) bool {
	if relayRoute.method() == "" || cswp.lacksURLForMethod(addon, extensions, relayRoute) {
		return false
	}
	cswp.Lock.RLock()
	listed := false
	for _, endpoint := range cswp.Endpoints {
		listed = listed || len(endpoint.Methods) > 0
	}
	cswp.Lock.RUnlock()
	return listed && len(cswp.relayURLs(addon, extensions, relayRoute)) == 0
}

// endpointsInPickOrderLocked is cswp.Endpoints in the order the url walk tries them.
//
// Every url held off after a rate limit moves to the back (heldOff says which); both groups keep
// config order. Nothing is dropped: when every url that fits the request is held, one is still
// handed out, as filterRateLimitedProviders keeps a held provider rather than leave a request with
// nowhere to go (MAG-4732). The held urls need no order of their own: two held at once escalate to
// the provider, which holds them all until the longest ends. A nil heldOff keeps config order.
//
// The last chance (endpointPickLendDisabled) then orders by lendRankLocked: a url in rotation, then
// one held by a state reason, then a switched-off one. The provider is lent one url for this
// request, and config order alone could spend that lend on a dead url while a sibling would answer
// (MAG-4734). A lent head-stalled url is still switched on, so it does not take the request's one
// chance (GetSessions checks Enabled, kept by decision on MAG-4734): ranked first, it lets one
// request be lent the stalled url of each blocked provider in turn. The sort is stable, so the
// rate-limit order and config order hold within a rank. It is taken per pick, not kept, because a
// url's state changes between requests.
//
// cswp.Lock must be held; each endpoint's mu is taken after it.
func (cswp *ProviderSessions) endpointsInPickOrderLocked(mode endpointPickMode, heldOff func(url string) bool) []*Endpoint {
	ordered := cswp.Endpoints
	if heldOff != nil {
		ordered = make([]*Endpoint, 0, len(cswp.Endpoints))
		var held []*Endpoint
		for _, endpoint := range cswp.Endpoints {
			if heldOff(endpoint.NetworkAddress) {
				held = append(held, endpoint)
			} else {
				ordered = append(ordered, endpoint)
			}
		}
		ordered = append(ordered, held...)
	}
	if mode != endpointPickLendDisabled {
		return ordered
	}
	ranks := make(map[*Endpoint]int, len(ordered))
	for _, endpoint := range ordered {
		endpoint.mu.RLock()
		ranks[endpoint] = endpoint.lendRankLocked()
		endpoint.mu.RUnlock()
	}
	ordered = slices.Clone(ordered) // never reorder cswp.Endpoints itself
	slices.SortStableFunc(ordered, func(a, b *Endpoint) int { return ranks[a] - ranks[b] })
	return ordered
}

// fetching an endpoint from a ProviderSessions and establishing a connection,
// can fail without an error if trying to connect once to each endpoint but none of them are active.
//
// relayRoute is the collection and method the relay resolved to, or nil when the
// caller has no collection to match on (probes). "" is a REAL path — the spec's
// root collection — and matches only the endpoint serving the root, so a chain
// that enables both a root and versioned collections (STRK) keeps its root
// traffic on the root url.
//
// mode says what happens to an endpoint whose Enabled flag is off (endpointPickMode).
func (cswp *ProviderSessions) fetchEndpointConnection(ctx context.Context, mode endpointPickMode, getAllEndpoints bool, addon string, extensionNames []string, relayRoute *RelayRoute, heldOff func(url string) bool) (connected bool, endpointsList []*EndpointAndChosenConnection, providerAddress string, err error) {
	getConnectionFromProviderSessions := func(ctx context.Context) (connected bool, endpointPtr []*EndpointAndChosenConnection, allDisabled bool) {
		endpoints := make([]*EndpointAndChosenConnection, 0)
		cswp.Lock.Lock()
		defer cswp.Lock.Unlock()
		restriction := cswp.routeRestrictionLocked(addon, extensionNames, relayRoute)
		// A url held off after a rate limit goes to the back of the list, so a free sibling is
		// handed out first; nothing is skipped for it. The last chance also tries the urls that
		// can answer before the dead ones (endpointsInPickOrderLocked).
		for _, endpoint := range cswp.endpointsInPickOrderLocked(mode, heldOff) {
			// Another path's url, a url restricted to other methods, a websocket-only url (it can
			// never answer a relay, see ServesDirectRelays) and a url without the add-on cannot take
			// this request. Skipping a websocket url leaves the provider with no selectable endpoint
			// once its https url is backed off, so the caller ignores the provider for this request
			// and picks another, rather than handing out a session that fails on the spot.
			if !endpoint.servesRequest(addon, extensionNames, restriction, relayRoute) {
				continue
			}
			// A disabled endpoint is skipped in normal selection. The reconnect probe retries it
			// (endpointPickReconnectDisabled); the last chance lends it (endpointPickLendDisabled),
			// but only a direct-RPC endpoint: its connection already exists, so lending sends the
			// request without a dial. A provider-relay endpoint stays skipped, as before.
			endpoint.mu.RLock()
			enabled := endpoint.Enabled
			// A state reason (head-stalled, MAG-3986) keeps the endpoint out of normal selection
			// and of the reconnect probe. The last chance lends it like a disabled one: nothing
			// else can serve this request, and a node behind the chain beats no answer — the same
			// rule head-stall's own never-empty step applies chain-wide, applied here per request,
			// where the request's add-on is known. Lending does not clear the stall; only the
			// endpoint answering above its stuck block does.
			heldByState := endpoint.heldByStateLocked()
			endpoint.mu.RUnlock()
			// lastChanceBorrow: this pick is the request's last chance and the URL is direct RPC, so
			// it may be borrowed for this one request whatever its health (switched off, stalled).
			lastChanceBorrow := mode == endpointPickLendDisabled && endpoint.IsDirectRPC()
			if (heldByState && !lastChanceBorrow) || (!enabled && mode != endpointPickReconnectDisabled && !lastChanceBorrow) {
				continue
			}
			if mode == endpointPickReconnectDisabled && !enabled {
				utils.FormatDebug("retrying to connect to disabled endpoint", utils.LogAttr("endpoint", metrics.NodeLogName(cswp.PublicAddress, endpoint.NetworkAddress)), utils.LogAttr("provider", cswp.PublicAddress), utils.LogAttr("GUID", ctx))
			}
			// connectEndpoint tries to get an existing connection or creates a new one.
			// Uses explicit lock scopes to avoid holding lock during network calls.
			connectEndpoint := func(cswp *ProviderSessions, ctx context.Context, endpoint *Endpoint) (endpointConnection_ *EndpointConnection, connected_ bool) {
				// Check if this is a direct RPC endpoint (smart router mode)
				if endpoint.IsDirectRPC() {
					// Direct RPC connections are already established in convertProvidersToSessions.
					// We no longer gate selection on a per-socket health bit: a transient
					// transport blip used to latch that bit false with no automatic recovery,
					// silently dropping the endpoint here and never sending the request that
					// would heal it (the deadlock behind the `No pairings` bug class). Instead
					// the relay is always attempted — a genuinely dead socket fails fast, feeds
					// QoS via OnSessionFailure, and (after MaxConsecutiveConnectionAttempts
					// consecutive failures, currently 50) is backed off via endpoint.Enabled,
					// both of which self-heal. With the bit gone endpoint.Enabled is now the
					// *sole* automatic disable, so in a multi-endpoint pool a dead endpoint
					// stays in selection rotation for up to that many dial-and-fail cycles
					// before backoff (the threshold was raised 5→50 — see
					// MaxConsecutiveConnectionAttempts in common.go for why and the tradeoff).
					// This mirrors how WebSocket connections have always behaved (IsHealthy
					// hardcoded true).
					//
					// The != nil check is defensive: construction (rpcsmartrouter.go, via the
					// error-checked `continue` in convertProvidersToSessions) already guarantees a
					// non-nil element, so this guards a future construction regression — not a live
					// case — and lets a nil element fall through to the (nil, false) skip below
					// instead of panicking the relay goroutine.
					if len(endpoint.DirectConnections) > 0 && endpoint.DirectConnections[0] != nil {
						utils.FormatTrace("using direct RPC connection",
							utils.LogAttr("endpoint", metrics.NodeLogName(cswp.PublicAddress, endpoint.DirectConnections[0].GetURL())),
							utils.LogAttr("protocol", endpoint.DirectConnections[0].GetProtocol()),
							utils.LogAttr("GUID", ctx),
						)
						return nil, true
					}
					utils.FormatWarning("direct RPC endpoint has no connection object", nil,
						utils.LogAttr("endpoint", metrics.NodeLogName(cswp.PublicAddress, endpoint.NetworkAddress)),
						utils.LogAttr("GUID", ctx),
					)
					return nil, false
				}

				// Lock the endpoint to protect concurrent access to Connections, ConnectionRefusals, and Enabled
				endpoint.mu.Lock()

				// Provider-relay path: Clean up dead connections before iterating to prevent accumulation
				cleanedConnections := make([]*EndpointConnection, 0, len(endpoint.Connections))
				deadConnectionCount := 0
				for _, conn := range endpoint.Connections {
					// Only keep connections that are:
					// 1. Not marked as disconnected
					// 2. Still have a valid connection object
					// 3. Not in Shutdown state
					if conn.connection != nil &&
						!conn.disconnected &&
						conn.connection.GetState() != connectivity.Shutdown {
						cleanedConnections = append(cleanedConnections, conn)
					} else {
						deadConnectionCount++
						// Log cleanup for visibility
						utils.FormatDebug("Cleaning up dead connection",
							utils.LogAttr("provider", cswp.PublicAddress),
							utils.LogAttr("endpoint", metrics.NodeLogName(cswp.PublicAddress, endpoint.NetworkAddress)),
							utils.LogAttr("reason", func() string {
								if conn.disconnected {
									return "marked disconnected"
								} else if conn.connection == nil {
									return "nil connection"
								} else {
									return "shutdown state"
								}
							}()),
							utils.LogAttr("GUID", ctx))
					}
				}

				// Update endpoint connections with cleaned list
				if deadConnectionCount > 0 {
					endpoint.Connections = cleanedConnections
					utils.FormatDebug("Cleaned up dead connections",
						utils.LogAttr("provider", cswp.PublicAddress),
						utils.LogAttr("endpoint", metrics.NodeLogName(cswp.PublicAddress, endpoint.NetworkAddress)),
						utils.LogAttr("removedCount", deadConnectionCount),
						utils.LogAttr("remainingCount", len(cleanedConnections)),
						utils.LogAttr("GUID", ctx))
				}

				for _, endpointConnection := range endpoint.Connections {
					// If connection is active and we don't have more than maximumStreamsOverASingleConnection sessions using it already,
					// and it didn't disconnect before. Use it.
					if endpointConnection.Client != nil && endpointConnection.connection != nil && !endpointConnection.disconnected {
						// Check if the endpoint is not blocked
						if endpointConnection.blockListed.Load() {
							utils.FormatDebug("Skipping provider's endpoint as its block listed", utils.LogAttr("endpoint", metrics.NodeLogName(cswp.PublicAddress, endpoint.NetworkAddress)), utils.LogAttr("PublicAddress", cswp.PublicAddress), utils.LogAttr("GUID", ctx))
							continue
						}
						connectionState := endpointConnection.connection.GetState()
						// Check Disconnections
						if connectionState == connectivity.Shutdown { // || connectionState == connectivity.Idle
							// We got disconnected, we can't use this connection anymore.
							endpointConnection.disconnected = true
							continue
						}
						// Check if we can use the connection later.
						if connectionState == connectivity.TransientFailure || connectionState == connectivity.Connecting {
							continue
						}
						// Check we didn't reach the maximum streams per connection.
						if endpointConnection.getNumberOfLiveSessionsUsingThisConnection() < MaximumStreamsOverASingleConnection {
							endpoint.mu.Unlock()
							return endpointConnection, true
						}
					}
				}

				// Release lock before making network call to avoid blocking other goroutines.
				networkAddress := endpoint.NetworkAddress
				endpoint.mu.Unlock()

				client, conn, err := cswp.ConnectRawClientWithTimeout(ctx, networkAddress)

				// Re-acquire lock to update endpoint state.
				endpoint.mu.Lock()
				defer endpoint.mu.Unlock()

				if err != nil {
					// Client-side cancellations (relay race loser / client disconnect)
					// are not a provider fault — skip the refusal counter. Uses the
					// shared rule from common.IsClientCancellation so the consumer
					// session, smart-router health, and refusal counter all agree on
					// what "the client cancelled" means. Note: context.DeadlineExceeded
					// is NOT exempt here — a slow/unreachable endpoint should still
					// increment refusals — unless the deadline was the caller's own.
					if common.IsClientCancellation(err, ctx) {
						utils.FormatDebug("skipping ConnectionRefusals increment: request context canceled (client disconnect)",
							utils.LogAttr("err", common.WithNodeAddressAs(err, networkAddress, cswp.PublicAddress)),
							utils.LogAttr("ctx_err", ctx.Err()),
							utils.LogAttr("provider endpoint", metrics.NodeLogName(cswp.PublicAddress, networkAddress)),
							utils.LogAttr("GUID", ctx),
						)
						return nil, false
					}
					endpoint.ConnectionRefusals++
					utils.FormatInfo("error connecting to provider",
						utils.LogAttr("err", common.WithNodeAddressAs(err, networkAddress, cswp.PublicAddress)),
						utils.LogAttr("provider endpoint", metrics.NodeLogName(cswp.PublicAddress, networkAddress)),
						utils.LogAttr("providerName", cswp.PublicAddress),
						utils.LogAttr("refusals", endpoint.ConnectionRefusals),
						utils.LogAttr("GUID", ctx),
					)

					if endpoint.ConnectionRefusals >= BenchAfter() {
						// Edge-trigger the disable on the actual enabled→false transition, mirroring
						// MarkUnhealthy (F1). This path disables only PROVIDER-RELAY endpoints (direct-RPC
						// returns early above and is disabled solely via MarkUnhealthy), so it is inert for
						// the prober's recovery today — but going through disableLocked keeps "every disable
						// transition records disabledAt AND a reason" an invariant of the type, not a
						// property of one caller.
						//
						// EndpointDisableUnreachable is this constant's definition: the dial itself failed,
						// so nothing ever reached a node.
						if endpoint.Enabled {
							endpoint.disableLocked(time.Now(), EndpointDisableUnreachable)
						}
						utils.FormatWarning("disabling provider endpoint for the duration of current epoch.", nil,
							utils.LogAttr("Endpoint", metrics.NodeLogName(cswp.PublicAddress, networkAddress)),
							utils.LogAttr("address", cswp.PublicAddress),
							// Read back rather than hardcoding, so this line cannot drift from what
							// /debug/endpoint-state reports for the same endpoint.
							utils.LogAttr("disable_reason", endpoint.disableReason),
							utils.LogAttr("GUID", ctx),
						)
					}
					return nil, false
				}
				endpoint.healthResetGeneration++
				endpoint.ConnectionRefusals = 0
				newConnection := &EndpointConnection{connection: conn, Client: client, lbUniqueId: strconv.FormatUint(utils.GenerateUniqueIdentifier(), 10)}
				endpoint.Connections = append(endpoint.Connections, newConnection)
				return newConnection, true
			}

			endpointConnection, connected_ := connectEndpoint(cswp, ctx, endpoint)
			if !connected_ {
				continue
			}
			// Re-enabled only on the reconnect routine's path (endpointPickReconnectDisabled), and
			// only when the pre-read above found the endpoint disabled. The relay path used to take
			// the endpoint's exclusive lock on every acquisition to write Enabled = true and clear
			// the recovery tracking: a wasted write on the hot path that erased the disable
			// episode's evidence (disabledAt, the reason) and, when a MarkUnhealthy landed between the
			// pre-read and this write, put a just-benched endpoint straight back into rotation
			// (MAG-4242). A plain acquisition now
			// leaves endpoint.mu read-only. A lent endpoint (endpointPickLendDisabled) stays exactly
			// as it is too: it is out of rotation, borrowed for this one request, and marking it
			// enabled before any answer would put a failing endpoint back into normal traffic on
			// nothing more than a successful dial.
			if mode == endpointPickReconnectDisabled && !enabled {
				endpoint.mu.Lock()
				if !endpoint.Enabled {
					endpoint.Enabled = true // return enabled once we successfully reconnect
					// Clear recovery tracking on re-enable so a future disable starts a fresh streak (F1).
					endpoint.clearRecoveryTrackingLocked()
				}
				endpoint.mu.Unlock()
			}
			// successful new connection add to endpoints list
			endpoints = append(endpoints, &EndpointAndChosenConnection{endpoint: endpoint, chosenEndpointConnection: endpointConnection})
			if !getAllEndpoints {
				return true, endpoints, false
			}
		}

		// if we managed to get at least one endpoint we can return the list of active endpoints
		if len(endpoints) > 0 {
			return true, endpoints, false
		}

		// checking disabled endpoints, as we can disable an endpoint mid run of the previous loop, we should re test the current endpoint state
		// before verifying all are Disabled.
		relayCapable := 0
		allDisabled = true
		for _, endpoint := range cswp.Endpoints {
			// Only an endpoint a relay can use keeps the provider out of the blocked list. A
			// ws/wss url (ServesDirectRelays) is never sent a relay, so it never fails and is
			// never switched off: counting it meant a provider listing https + wss, the
			// documented ETH1 shape, was never blocked once its https urls were all off, and so
			// never reached the last chance that lends a blocked provider's url (MAG-4285).
			if !endpoint.ServesDirectRelays() {
				continue
			}
			relayCapable++
			// Usable, not merely Enabled: a provider whose every endpoint is held by a state
			// reason (head-stalled) has nothing to dial, and must be blocked like one whose
			// endpoints all failed — that block is what moves its traffic to the next primary or
			// the backup tier (MAG-3986).
			if !endpoint.IsUsable() {
				continue
			}
			// even one endpoint is enough for us to not purge.
			allDisabled = false
		}
		// A provider with no relay-capable endpoint at all (a websocket-only url list) has
		// nothing that could have gone dark, so it is passed over for the request, as before,
		// rather than blocked.
		if relayCapable == 0 {
			allDisabled = false
		}
		return false, nil, allDisabled
	}

	var allDisabled bool
	connected, endpointsList, allDisabled = getConnectionFromProviderSessions(ctx)
	if allDisabled {
		utils.FormatInfo("purging provider after all endpoints are disabled",
			utils.LogAttr("provider endpoints", cswp.Endpoints),
			utils.LogAttr("providerName", cswp.PublicAddress),
			utils.LogAttr("GUID", ctx),
		)
		// report provider.
		return connected, endpointsList, cswp.PublicAddress, AllProviderEndpointsDisabledError
	}

	return connected, endpointsList, cswp.PublicAddress, nil
}

func CalcWeightsByStake(providers map[uint64]*ProviderSessions) (weights map[string]int64) {
	weights = make(map[string]int64)
	staticProvidersToBoost := make([]*ProviderSessions, 0)
	maxWeight := int64(1)
	for _, cswp := range providers {
		stakeAmount := cswp.getProviderStakeSize()
		stake := int64(10) // defaults to 10 if stake isn't set
		if stakeAmount > 0 {
			stake = stakeAmount
		}
		// stakeOmitted is true when no explicit stake was configured (stakeAmount == 0).
		stakeOmitted := stakeAmount == 0
		// Preserve legacy behavior for static providers: if no explicit stake was set (stakeAmount==0),
		// boost them relative to the max stake in the pairing list.
		// If explicit stake is provided (>0), treat the static provider like any other provider.
		if cswp.StaticProvider && stakeOmitted {
			staticProvidersToBoost = append(staticProvidersToBoost, cswp)
			continue
		}
		if stake > maxWeight {
			maxWeight = stake
		}
		weights[cswp.PublicAddress] = stake
	}
	for _, cswp := range staticProvidersToBoost {
		weights[cswp.PublicAddress] = maxWeight * WeightMultiplierForStaticProviders
	}
	return weights
}

// inRotation reports whether the router can still send this provider traffic: at least one url
// that can take a relay is usable (enabled, no state reason such as head-stalled). A provider with
// none is out of rotation even before a request finds that out and blocks it.
//
// A websocket url never takes a relay (ServesDirectRelays), so it does not keep a provider in
// rotation while its https sibling is out. A provider with no relay-capable url at all (a
// websocket-only entry, there for subscriptions) is never picked for a relay and never blocked for
// lacking one, so relay rotation says nothing about it; it is judged by the urls it has, and reads
// out only when none of them is usable.
func (cswp *ProviderSessions) inRotation() bool {
	cswp.Lock.RLock()
	defer cswp.Lock.RUnlock()
	relayCapable := false
	for _, endpoint := range cswp.Endpoints {
		if !endpoint.ServesDirectRelays() {
			continue
		}
		relayCapable = true
		if endpoint.IsUsable() {
			return true
		}
	}
	if relayCapable {
		return false
	}
	for _, endpoint := range cswp.Endpoints {
		if endpoint.IsUsable() {
			return true
		}
	}
	return false
}
