package routersession

import (
	"sync"

	"github.com/jhump/protoreflect/desc"
)

// ChainDescriptors holds the gRPC method definitions the router has learned from any provider of
// one chain (MAG-5134). A definition describes the chain's API, not the node that served it, so a
// provider whose own lookup fails, or that offers no lookup at all, is read with one another
// provider gave.
//
// A provider's own definition still comes first: providers on different node builds can differ,
// and a JSON request converted with an older build's definition could lose a field the newer node
// knows. This is the fallback, never the first choice.
//
// One per chain, owned by the chain's gRPC parser, and read by every resolver of the chain and by
// verification. Only the connection of a url verification admitted adds to it: a url held out of
// rotation, a stream pool, and verification itself read it and add nothing, so a node verification
// has not settled on cannot give the chain a definition. Each definition is kept as its owner's,
// and an owner's go when the owner does (Forget): a url refused, held or demoted later has its
// connection closed, and the chain stops reading what that node gave. A nil *ChainDescriptors
// shares nothing.
type ChainDescriptors struct {
	mu sync.RWMutex
	// methods holds, per service.method, the definitions owners gave, the latest last.
	methods map[string][]chainContribution
}

// chainContribution is one owner's definition of a method.
type chainContribution struct {
	owner  any
	method *desc.MethodDescriptor
}

// NewChainDescriptors returns an empty store for one chain.
func NewChainDescriptors() *ChainDescriptors {
	return &ChainDescriptors{methods: map[string][]chainContribution{}}
}

// Method returns the definition of service.method that a provider of the chain gave, the latest
// one when several did.
func (c *ChainDescriptors) Method(service, method string) (*desc.MethodDescriptor, bool) {
	if c == nil {
		return nil, false
	}
	c.mu.RLock()
	defer c.mu.RUnlock()
	contributions := c.methods[service+"."+method]
	if len(contributions) == 0 {
		return nil, false
	}
	return contributions[len(contributions)-1].method, true
}

// AddService records every method of a service resolved from a provider of the chain, as owner's.
// A later definition of a method is read before an earlier one; owner's own earlier one is
// replaced.
func (c *ChainDescriptors) AddService(owner any, serviceDescriptor *desc.ServiceDescriptor) {
	if c == nil || serviceDescriptor == nil {
		return
	}
	service := serviceDescriptor.GetFullyQualifiedName()
	c.mu.Lock()
	defer c.mu.Unlock()
	if c.methods == nil {
		c.methods = map[string][]chainContribution{}
	}
	for _, method := range serviceDescriptor.GetMethods() {
		key := service + "." + method.GetName()
		c.methods[key] = append(withoutOwner(c.methods[key], owner), chainContribution{owner: owner, method: method})
	}
}

// Forget drops every definition owner gave. A method no other owner defines is no longer the
// chain's.
func (c *ChainDescriptors) Forget(owner any) {
	if c == nil {
		return
	}
	c.mu.Lock()
	defer c.mu.Unlock()
	for key, contributions := range c.methods {
		if kept := withoutOwner(contributions, owner); len(kept) > 0 {
			c.methods[key] = kept
		} else {
			delete(c.methods, key)
		}
	}
}

// withoutOwner is contributions without owner's, in the same order.
func withoutOwner(contributions []chainContribution, owner any) []chainContribution {
	kept := contributions[:0:0]
	for _, contribution := range contributions {
		if contribution.owner != owner {
			kept = append(kept, contribution)
		}
	}
	return kept
}
