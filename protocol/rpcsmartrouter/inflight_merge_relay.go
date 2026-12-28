package rpcsmartrouter

import (
	"context"
	"fmt"
	"strings"
	"time"

	"github.com/magma-Devs/smart-router/ecosystem/cache/core"
	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/common"
	"github.com/magma-Devs/smart-router/protocol/performance"
	pairingtypes "github.com/magma-Devs/smart-router/types/relay"
	spectypes "github.com/magma-Devs/smart-router/types/spec"
	"github.com/spf13/viper"
)

// The in-flight merge's hooks on the relay path: the join, where the cache tiers have served
// nothing (sendRelayToEndpoint), and the share, at the cache write (tryCacheWriteResolved). The key
// and the eligibility are the lookup's own, and what may be shared is the write's own decision, so
// a request is only handed a reply a cache hit could have handed it, or one the cache refuses for
// its size alone. With the merge off, a nil inflightMerge, every function here returns at once.

// The values of --inflight-merge. store includes pod.
const (
	inflightMergeOff   = "off"
	inflightMergePod   = "pod"
	inflightMergeStore = "store"

	defaultInflightMergeWait = time.Second
)

// inflightMergeFrom reads --inflight-merge and --inflight-merge-wait from the flags or the config
// file. A mode the router does not know, or a wait that is not positive, is refused rather than
// read as off, which would silently leave the merge out.
func inflightMergeFrom(v *viper.Viper) (mode string, wait time.Duration, err error) {
	mode = strings.ToLower(strings.TrimSpace(v.GetString(common.InflightMergeFlagName)))
	if mode == "" {
		mode = inflightMergeOff
	}
	if mode != inflightMergeOff && mode != inflightMergePod && mode != inflightMergeStore {
		return "", 0, fmt.Errorf("%s must be %s, %s or %s: got %q", common.InflightMergeFlagName, inflightMergeOff, inflightMergePod, inflightMergeStore, v.GetString(common.InflightMergeFlagName))
	}
	wait = v.GetDuration(common.InflightMergeWaitFlagName)
	if wait <= 0 {
		return "", 0, fmt.Errorf("%s must be a duration above 0, such as 1s: got %q", common.InflightMergeWaitFlagName, v.GetString(common.InflightMergeWaitFlagName))
	}
	return mode, wait, nil
}

// inflightMergeWarnings is what the router says at startup about a merge that joins less than its
// flag asks for. primary is the engine of the primary cache, "" for a router with none. connected
// is whether that cache is connected: a gRPC cache server that is down when the router starts is
// connected to in the background, and the merge joins from then on.
func inflightMergeWarnings(mode, primary string, connected bool) (warnings []string) {
	switch {
	case mode == inflightMergeOff:
	case primary == "":
		warnings = append(warnings, "the in-flight merge is on with no primary cache, so it merges nothing: what a request may be answered with is the cache write's decision")
	case !connected:
		warnings = append(warnings, "the in-flight merge is on and the primary cache is not connected: it merges nothing until the router has connected to it")
	}
	if mode == inflightMergeStore && primary != "" && primary != performance.CacheEngineRESP {
		warnings = append(warnings, "the in-flight merge's store layer needs the resp-cache block as the primary cache: this router merges the reads on its own process only, as with pod")
	}
	return warnings
}

// setInflightMerge turns the merge on, with wait as the longest a request waits, or off. store
// adds the store layer when the primary cache can hold claims (mergeClaimsOf), and is pod when it
// cannot.
func (rpcss *RPCSmartRouterServer) setInflightMerge(mode string, wait time.Duration) {
	rpcss.inflightMerge = nil
	if (mode != inflightMergePod && mode != inflightMergeStore) || wait <= 0 {
		return
	}
	rpcss.inflightMerge = newInflightMerge(wait)
	if claims := mergeClaimsOf(rpcss.cache); mode == inflightMergeStore && claims != nil {
		rpcss.inflightMerge.store = newStoreMerge(claims)
	}
}

// mergeClaimsOf is the primary cache as a holder of the merge's claims, nil when it is not active
// or its backend holds none: the gRPC cache server.
func mergeClaimsOf(cache performance.CacheBackend) performance.MergeClaimBackend {
	if cache == nil || !cache.CacheActive() {
		return nil
	}
	claims, _ := cache.(performance.MergeClaimBackend)
	return claims
}

// withMergeSeat returns ctx carrying the request's seat, and a nil seat while the merge is off.
func (rpcss *RPCSmartRouterServer) withMergeSeat(ctx context.Context) (context.Context, *mergeSeat) {
	if rpcss.inflightMerge == nil {
		return ctx, nil
	}
	seat := &mergeSeat{merge: rpcss.inflightMerge}
	return context.WithValue(ctx, mergeSeatCtxKey{}, seat), seat
}

// mergeableKey says whether a reply under this key can ever be written, so whether leading or
// waiting on it can pay: a block tag left unresolved never is (tryCacheWriteResolved), nor an answer
// about the newest block with no tip to file it under.
func mergeableKey(protocolMessage chainlib.ProtocolMessage, requestedBlock, keyBlock int64) bool {
	switch {
	case identityKeyed(protocolMessage):
		return true
	case requestedBlock == spectypes.LATEST_BLOCK:
		return keyBlock > 0
	default:
		return keyBlock >= 0
	}
}

// mergeInFlight runs where the cache tiers this attempt asked have served nothing. On the request's
// first dispatch it takes the lead for the key, or waits for the request that has it. True when the
// request was answered with that request's reply; false sends it on to a provider.
func (rpcss *RPCSmartRouterServer) mergeInFlight(ctx context.Context, step *cacheStep, report *common.CacheLookupReport) bool {
	merge := rpcss.inflightMerge
	if merge == nil {
		return false
	}
	seat := mergeSeatFrom(ctx)
	// Once per client request, on its first dispatch: a retry or a hedge exists because a provider
	// was slow or wrong, and waiting again would stack one wait on another.
	if step.relayProcessor.GetUsedProviders().BatchNumber() != 0 || !seat.firstJoin() {
		return false
	}
	if !mergeableKey(step.protocolMessage, step.requestedBlock, step.keyBlock) {
		return false
	}
	// A read the router steers to the upstream that took its caller's write goes there.
	if rpcss.readYourWrites.pinFor(step.protocolMessage) != "" {
		return false
	}
	_, attemptWindow := rpcss.GetProcessingTimeout(step.protocolMessage)
	limit := merge.limitFor(attemptWindow)
	flight, role := merge.join(mergeKey{hash: string(step.hashKey), block: step.keyBlock}, requestGUID(ctx), limit)
	switch role {
	case mergeKeyHeld:
		rpcss.countNotMerged(step.protocolMessage, common.CacheMergeLayerPod, common.CacheMergeKeyHeld)
		return false
	case mergeTooOld:
		rpcss.countNotMerged(step.protocolMessage, common.CacheMergeLayerPod, common.CacheMergeTooOld)
		return false
	case mergeLead:
		seat.lead(flight)
		return rpcss.mergeAcrossPods(ctx, step, report, seat, flight, limit)
	}

	// The wait is time spent on a provider's answer, the leader's: it is not the router's own
	// (smartrouter_own_latency_milliseconds).
	onLeader := beginProviderCall(ctx)
	shared, ending := merge.await(ctx, flight, limit)
	waited := common.CacheMerge{Layer: common.CacheMergeLayerPod, Ending: ending, Wait: onLeader.end(), Leader: flight.leader}

	var entry *pairingtypes.CacheRelayReply
	var read cachedEntryRead
	if shared != nil {
		// What a lookup does with the entry once it is stored: the store's test against the newest
		// block this caller has seen, then the lookup's own verdict.
		_, apiInterface := rpcss.GetChainIdAndApiInterface()
		entry = shared.entryFor()
		var hit bool
		if core.EntryAnswersCaller(entry.SeenBlock, step.callerSeenBlock, step.keyBlock) {
			hit, _, _, read = primaryLookupVerdict(nil, entry, apiInterface, step.protocolMessage)
		}
		if !hit {
			entry, waited.Ending = nil, common.CacheMergeFailedCheck
		}
	}
	report.Merge = waited
	seat.noteWait(waited)
	rpcss.countInflightMerge(step.protocolMessage, waited)
	if entry == nil {
		return false
	}
	rpcss.servePrimaryEntry(ctx, step, entry, read, *report)
	return true
}

func (rpcss *RPCSmartRouterServer) countInflightMerge(protocolMessage chainlib.ProtocolMessage, waited common.CacheMerge) {
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordInflightMerge(chainId, apiInterface, protocolMessage.GetApi().GetName(), waited.Layer, waited.Ending, waited.Wait)
}

// countNotMerged counts a request that came to the merge and neither led nor waited.
func (rpcss *RPCSmartRouterServer) countNotMerged(protocolMessage chainlib.ProtocolMessage, layer, reason string) {
	chainId, apiInterface := rpcss.GetChainIdAndApiInterface()
	rpcss.smartRouterEndpointMetrics.RecordInflightMergeNotJoined(chainId, apiInterface, protocolMessage.GetApi().GetName(), layer, reason)
}

// inflightShareWanted reports whether a request waits on the flight this request leads. When none
// does the flight ends here, with no hold: the reply could have been shared, and nobody asked.
func (rpcss *RPCSmartRouterServer) inflightShareWanted(ctx context.Context) bool {
	merge := rpcss.inflightMerge
	if merge == nil {
		return false
	}
	flight := mergeSeatFrom(ctx).led()
	return flight != nil && !merge.endUnasked(flight)
}

// lingerOf is how long a flight that shared the entry set writes answers new arrivals while the write
// is out: the write's own time limit, or the entry's lifetime in the cache when that is shorter, so a
// store that hangs on the write does not have an answer handed out past the time a lookup would serve
// it. A cache server's lifetimes are its own flags, and count here as their defaults.
func lingerOf(cache performance.CacheBackend, set *pairingtypes.RelayCacheSet) time.Duration {
	var lifetime time.Duration
	if backend, knows := cache.(performance.EntryLifetimeBackend); knows {
		lifetime = backend.EntryLifetime(set)
	} else {
		lifetime = core.DefaultPolicy().ForSet(set)
	}
	if lifetime <= 0 {
		return mergeLinger // a store keeps such an entry until it evicts it
	}
	return min(mergeLinger, lifetime)
}

// shareInFlight hands the entry the cache write decided on to the requests waiting on the flight
// this request leads under the entry's key. stored says the entry is also on its way to the store:
// the flight then stays, answering new arrivals for as long as the cache would (lingerOf), and the
// claim the request holds for it in the store stays held, until the returned func is called, which
// the write does once it has returned, saying whether the entry was written. A request that leads
// no flight under that key shares nothing, and the func does nothing.
func (rpcss *RPCSmartRouterServer) shareInFlight(ctx context.Context, write cacheWrite, stored bool) (landed func(written bool)) {
	landed = func(bool) {}
	merge := rpcss.inflightMerge
	if merge == nil {
		return landed
	}
	seat := mergeSeatFrom(ctx)
	flight := seat.leading(mergeKey{hash: string(write.set.RequestHash), block: write.set.RequestedBlock})
	if flight == nil {
		return landed
	}
	// A snapshot of its own: the store's write mutates the one it is given. Sig is empty in the
	// stored entry too (core.NewEnvelope).
	reply := cacheWriteReplySnapshot(write.set.Response)
	reply.Sig = []byte{}
	entry := &mergedEntry{
		reply:      reply,
		seenBlock:  core.EntrySeenBlock(reply.LatestBlock, write.set.SeenBlock),
		statusCode: write.set.StatusCode,
	}
	var linger time.Duration
	if stored {
		linger = lingerOf(rpcss.cache, write.set)
	}
	shared := merge.share(flight, entry, linger)
	if !stored {
		return landed
	}
	claim := seat.held()
	if claim != nil {
		claim.writeBegins()
	}
	return func(written bool) {
		if shared {
			merge.landed(flight)
		}
		claim.writeReturned(written)
	}
}
