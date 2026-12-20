package rpcsmartrouter

import (
	"sync"

	"github.com/magma-Devs/smart-router/protocol/chainlib"
	"github.com/magma-Devs/smart-router/protocol/metrics"
	"github.com/magma-Devs/smart-router/protocol/routersession"
	"github.com/magma-Devs/smart-router/utils"
)

// admissionRegistry holds the admission last recorded for each provider of one
// chain (MAG-3326). Boot, the failed-provider retry and every epoch re-validation
// record into it, so a refusal never outlives the failure that caused it, and the
// endpoint builder and the subscription tiers read from it.
//
// Guarded because those paths do not all hold the router lock.
type admissionRegistry struct {
	mu         sync.RWMutex
	admissions map[*routersession.RPCStaticProviderEndpoint]chainlib.ProviderAdmission
	// strikes counts, per provider and node-url position, the full passes in a
	// row that refused a url admitted before them.
	strikes map[*routersession.RPCStaticProviderEndpoint]map[int]int
}

func newAdmissionRegistry() *admissionRegistry {
	return &admissionRegistry{
		admissions: map[*routersession.RPCStaticProviderEndpoint]chainlib.ProviderAdmission{},
		strikes:    map[*routersession.RPCStaticProviderEndpoint]map[int]int{},
	}
}

func (r *admissionRegistry) admissionFor(provider *routersession.RPCStaticProviderEndpoint) chainlib.ProviderAdmission {
	r.mu.RLock()
	defer r.mu.RUnlock()
	return r.admissions[provider]
}

// striking reports whether a url of the provider failed a pass it is still graced for:
// it keeps its place until a second pass in a row refuses it (MAG-3950 retries that
// pass about a retry delay later, not an epoch later).
func (r *admissionRegistry) striking(provider *routersession.RPCStaticProviderEndpoint) bool {
	r.mu.RLock()
	defer r.mu.RUnlock()
	for index, strikes := range r.strikes[provider] {
		if strikes > 0 && !r.admissions[provider].URLRefused(index) {
			return true
		}
	}
	return false
}

// record stores a boot or retry pass's admission as it stands, and reports whether
// the admitted set moved. No grace applies, so a url it refuses that the last admission
// did not is refused from now on, and is logged so (MAG-5731). A check that decided nothing
// holds its url, or refuses its service on it, until a check passes, and is logged so too
// (MAG-6424).
func (r *admissionRegistry) record(provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) bool {
	var verdicts []urlVerdict
	// Deferred before the lock is taken, so it runs after the lock is released.
	defer func() { logURLVerdicts(provider, admission, verdicts) }()
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.strikes, provider)
	previous := r.admissions[provider]
	for _, index := range admission.RefusedURLs() {
		if !previous.URLRefused(index) {
			verdicts = append(verdicts, urlVerdict{message: "refusing node url", index: index})
		}
	}
	for _, check := range admission.UndecidedChecks() {
		switch {
		case admission.URLRefused(check.Index):
			// Refused for a failure that decided something: that is what the url is told.
		case check.Service != "":
			verdicts = append(verdicts, undecidedVerdict(refusingServiceUndecided, check, ""))
		case admission.URLHeld(check.Index):
			verdicts = append(verdicts, undecidedVerdict(holdingURLUndecided, check, ""))
		}
	}
	return r.store(provider, admission)
}

// What a check that decided nothing about a node url (chainlib.UndecidedCheck) does, as the
// registry records the pass. Boot, the retry of a provider out of the pairing, and the pass that
// brings one back hold the url, or refuse the check's service on it, until a check passes. A
// re-verification of a provider in the pairing keeps the url, or the service, as it was (Q156), in
// the state its line names: a url in_rotation, held or refused, a service admitted or refused.
const (
	holdingURLUndecided      = "holding this node url as a route's last url until a check passes"
	refusingServiceUndecided = "refusing one service for this url until its check passes"
	keepingURLUndecided      = "keeping this node url as it was"
	keepingServiceUndecided  = "keeping one service of this url as it was"
)

// undecidedVerdict is the line for a check that decided nothing: what it did, then what the check
// was, with the state the url or the service kept ("" when the line says what it did).
func undecidedVerdict(did string, check chainlib.UndecidedCheck, state string) urlVerdict {
	message := did + ": the check decided nothing"
	if check.Method != "" {
		message = did + ": the check, whose method its methods list leaves out, decided nothing"
	}
	return urlVerdict{message: message, index: check.Index, undecided: &check, state: state}
}

// urlVerdict is what an admission's refusal of the node url at index does: refuse it, or
// keep it under the grace at strike of reverifyDemoteThreshold. A strike of 0 is a refusal
// no grace delays. With undecided, it is what a check that decided nothing does to the url or
// its service instead, and state is what that kept them as (undecidedVerdict).
type urlVerdict struct {
	message       string
	index, strike int
	undecided     *chainlib.UndecidedCheck
	state         string
}

// logURLVerdicts writes each verdict a record collected. It runs once the registry's lock
// is released, so no reader of the registry waits on a log write. The url is named, and its
// failure carried, as the pass's own line names them (metrics.NodeLogName,
// metrics.NodeError): a refusal's failure, or the check's that decided nothing.
func logURLVerdicts(provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission, verdicts []urlVerdict) {
	for _, verdict := range verdicts {
		url, _ := admission.URLAt(verdict.index)
		attrs := []utils.Attribute{utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url))}
		cause := admission.URLRefusal(verdict.index)
		if check := verdict.undecided; check != nil {
			cause = check.Err
			attrs = append(attrs, utils.LogAttr("verification", check.Name), utils.LogAttr("reason", chainlib.FailureReason(check.Err)))
			if check.Service != "" {
				attrs = append(attrs, utils.LogAttr("service", check.Service))
			}
			if check.Method != "" {
				attrs = append(attrs, utils.LogAttr("method", check.Method))
			}
			if verdict.state != "" {
				attrs = append(attrs, utils.LogAttr("state", verdict.state))
			}
		}
		if verdict.strike > 0 {
			attrs = append(attrs, utils.LogAttr("strike", verdict.strike), utils.LogAttr("of", reverifyDemoteThreshold))
		}
		utils.FormatWarning(verdict.message, metrics.NodeError(cause, provider.Name, url.Url), attrs...)
	}
}

// recordReverified gives a url the grace a whole provider gets (MAG-2445): one that
// fails for the first time keeps its place until it has failed
// reverifyDemoteThreshold passes running, full passes and the retries that re-ran
// what refuses it. A url the last admission held gets none (below).
//
// A url the last admission had in rotation is not held for a check that decided nothing (a 5xx,
// a timeout, a body that is not the protocol's shape, MAG-6424; first for a check asked outside the
// url's methods list, MAG-5861): Q156 leaves a url as it was on an inconclusive re-verification.
// It keeps its place, and the pass's retry runs the check again on the backoff (Retries). A url
// already held stays held, one already refused stays refused, and boot holds such a url as before.
// So does an add-on or extension an add-on check that decided nothing refused on a url: it keeps the
// state the last admission gave it (WithUndecidedServicesOf), where boot refuses it as not run. Each
// such check is logged with the state it kept (undecidedVerdict), where record logs a hold.
//
// A url the last admission held (for any reason: a check that decided nothing, no method definition)
// gets no grace. The grace keeps a url that serves in rotation serving through a failing pass; a
// held url serves no rotation, only a route's last url. A url is in rotation only once it "has passed
// its boot check and has not failed its latest re-verification" (rulebook Part I, R-Q "In
// rotation"), and a held url has not passed its checks: they decided nothing. A pass that refuses it
// on a check it ran (a wrong chain, a method the node says it does not know, a node far behind)
// refuses it at once; its retry comes on the backoff. One that refuses it only on what decided
// nothing (checks the deadline cut off, verdicts a retry kept) leaves it held as it was
// (WithURLHoldsOf, Q156). The grace used to take such a url's refusal off with nothing to put its
// hold back, so it entered rotation on the check it failed (MAG-6424).
func (r *admissionRegistry) recordReverified(provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) bool {
	var verdicts []urlVerdict
	// Deferred before the lock is taken, so it runs after the lock is released.
	defer func() { logURLVerdicts(provider, admission, verdicts) }()
	r.mu.Lock()
	defer r.mu.Unlock()
	previous := r.admissions[provider]
	strikes := r.strikes[provider]
	if strikes == nil {
		strikes = map[int]int{}
		r.strikes[provider] = strikes
	}
	var graced, heldBefore []int
	for _, index := range admission.RefusedURLs() {
		if previous.URLRefused(index) {
			continue
		}
		if previous.URLHeld(index) {
			if admission.URLRefusalRan(index) {
				verdicts = append(verdicts, urlVerdict{message: "refusing node url", index: index})
			} else {
				heldBefore = append(heldBefore, index)
			}
			continue
		}
		// A retry that kept the url's failing verdict instead of running the check again
		// is no new strike: the url's own retry is (MAG-3950).
		if !admission.URLRefusalRan(index) {
			graced = append(graced, index)
			continue
		}
		strikes[index]++
		if strikes[index] < reverifyDemoteThreshold {
			graced = append(graced, index)
			verdicts = append(verdicts, urlVerdict{message: "node url failed its checks; kept under the grace", index: index, strike: strikes[index]})
			continue
		}
		verdicts = append(verdicts, urlVerdict{message: "refusing node url", index: index, strike: strikes[index]})
	}
	// A url that answered clears its count. One that was only rate-limited did not
	// answer: alternating 429s would otherwise keep a failing url from ever reaching
	// the threshold. Nor did one held only for checks that decided nothing: it keeps its
	// state, its count included (MAG-5861, MAG-6424).
	for index := range strikes {
		if !admission.URLRefused(index) && !admission.URLThrottled(index) && !admission.URLHeldUndecided(index) {
			delete(strikes, index)
		}
	}
	var inRotation, refusedBefore []int
	// kept is the state each url held only for checks that decided nothing keeps (Q156).
	kept := map[int]string{}
	for _, index := range admission.HeldUndecidedURLs() {
		switch {
		case previous.URLRefused(index):
			refusedBefore = append(refusedBefore, index)
			kept[index] = "refused"
		case !previous.URLHeld(index):
			inRotation = append(inRotation, index)
			kept[index] = "in_rotation"
		default:
			kept[index] = "held"
		}
	}
	stored := admission.WithoutURLRefusals(graced).WithURLHoldsOf(previous, heldBefore).WithoutURLHolds(inRotation).
		WithURLRefusalsOf(previous, refusedBefore).WithUndecidedServicesOf(previous)
	for _, check := range admission.UndecidedChecks() {
		state, keeps := kept[check.Index]
		switch {
		case check.Service == "" && keeps:
			verdicts = append(verdicts, undecidedVerdict(keepingURLUndecided, check, state))
		case stored.URLRefused(check.Index):
			// Refused, kept so or for a failure that decided something: that is what the url is told.
		case check.Service != "":
			state = "admitted"
			if stored.RefusesService(check.Index, check.Service) {
				state = "refused"
			}
			verdicts = append(verdicts, undecidedVerdict(keepingServiceUndecided, check, state))
		case stored.URLHeld(check.Index):
			// Held for something else too, or kept held from the last admission: it stays held.
			verdicts = append(verdicts, undecidedVerdict(holdingURLUndecided, check, ""))
		}
	}
	return r.store(provider, stored)
}

// store reports whether the admitted set moved. applyReverification rebuilds a
// provider's session on it: an active session is refreshed from its OWN endpoints,
// so recording a new admission is not by itself enough to get a recovered service
// back into the pairing. A first record that refuses anything has moved too — a
// session built before it holds every url.
func (r *admissionRegistry) store(provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) bool {
	previous, seen := r.admissions[provider]
	// Assigned unconditionally, including an empty admission: that is how a
	// service that has recovered gets un-refused.
	r.admissions[provider] = admission
	if !seen {
		return admission.Any()
	}
	return !previous.Equal(admission)
}
