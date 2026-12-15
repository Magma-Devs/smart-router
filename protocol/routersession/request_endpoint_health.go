package routersession

import (
	"slices"
	"sync"
	"time"
)

// RequestEndpointHealth counts a node error once a different provider has served
// the same request. One instance is shared by all attempts of a client relay.
type RequestEndpointHealth struct {
	mu                sync.Mutex
	firstProvider     string // first provider that served the request
	multipleProviders bool   // two distinct successes confirm a fault from any provider
	pending           []pendingNodeError
}

type pendingNodeError struct {
	provider string
	endpoint *Endpoint
	reset    uint64
}

// RecordNodeError records a fault that needs confirmation. A nil request has no
// peer evidence. The provider is the configured provider name across all its URLs.
func (h *RequestEndpointHealth) RecordNodeError(provider string, endpoint *Endpoint) {
	if h == nil || provider == "" || endpoint == nil {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.multipleProviders || (h.firstProvider != "" && h.firstProvider != provider) {
		endpoint.MarkUnhealthy(EndpointDisableNodeError)
		return
	}
	endpoint.mu.RLock()
	reset := endpoint.healthResetGeneration
	endpoint.mu.RUnlock()
	h.pending = append(h.pending, pendingNodeError{provider: provider, endpoint: endpoint, reset: reset})
}

// RecordSuccess confirms outstanding faults from other providers. A success on
// another URL of the same provider cannot confirm that provider's own fault.
func (h *RequestEndpointHealth) RecordSuccess(provider string) {
	if h == nil || provider == "" {
		return
	}
	h.mu.Lock()
	defer h.mu.Unlock()
	if h.firstProvider == provider || h.multipleProviders {
		return
	}
	if h.firstProvider == "" {
		h.firstProvider = provider
	} else {
		h.multipleProviders = true
	}
	h.pending = slices.DeleteFunc(h.pending, func(fault pendingNodeError) bool {
		if fault.provider == provider {
			return false
		}
		fault.endpoint.markUnhealthySince(time.Now(), EndpointDisableNodeError, &fault.reset)
		return true
	})
}
