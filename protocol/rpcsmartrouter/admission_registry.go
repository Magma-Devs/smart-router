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
// did not is refused from now on, and is logged so (MAG-5731).
func (r *admissionRegistry) record(provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	delete(r.strikes, provider)
	previous := r.admissions[provider]
	for _, index := range admission.RefusedURLs() {
		if !previous.URLRefused(index) {
			logURLVerdict("refusing node url", provider, admission, index, 0)
		}
	}
	return r.store(provider, admission)
}

// logURLVerdict writes what an admission's refusal of the node url at index does: refuse
// it, or keep it under the grace at strike of reverifyDemoteThreshold. A strike of 0 is a
// refusal no grace delays. The url is named, and its failure carried, as the pass's own
// line names them (metrics.NodeLogName, metrics.NodeError).
func logURLVerdict(message string, provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission, index, strike int) {
	url, _ := admission.URLAt(index)
	attrs := []utils.Attribute{utils.LogAttr("endpoint", metrics.NodeLogName(provider.Name, url.Url))}
	if strike > 0 {
		attrs = append(attrs, utils.LogAttr("strike", strike), utils.LogAttr("of", reverifyDemoteThreshold))
	}
	utils.FormatWarning(message, metrics.NodeError(admission.URLRefusal(index), provider.Name, url.Url), attrs...)
}

// recordReverified gives a url the grace a whole provider gets (MAG-2445): one that
// fails for the first time keeps its place until it has failed
// reverifyDemoteThreshold passes running, full passes and the retries that re-ran
// what refuses it.
func (r *admissionRegistry) recordReverified(provider *routersession.RPCStaticProviderEndpoint, admission chainlib.ProviderAdmission) bool {
	r.mu.Lock()
	defer r.mu.Unlock()
	previous := r.admissions[provider]
	strikes := r.strikes[provider]
	if strikes == nil {
		strikes = map[int]int{}
		r.strikes[provider] = strikes
	}
	var graced []int
	for _, index := range admission.RefusedURLs() {
		if previous.URLRefused(index) {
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
			logURLVerdict("node url failed its checks; kept under the grace", provider, admission, index, strikes[index])
			continue
		}
		logURLVerdict("refusing node url", provider, admission, index, strikes[index])
	}
	// A url that answered clears its count. One that was only rate-limited did not
	// answer: alternating 429s would otherwise keep a failing url from ever reaching
	// the threshold.
	for index := range strikes {
		if !admission.URLRefused(index) && !admission.URLThrottled(index) {
			delete(strikes, index)
		}
	}
	return r.store(provider, admission.WithoutURLRefusals(graced))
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
