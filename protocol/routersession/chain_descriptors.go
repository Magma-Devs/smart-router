package routersession

import (
	"sync"

	"github.com/jhump/protoreflect/desc"

	"github.com/magma-Devs/smart-router/protocol/common"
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
// One per way a chain's gRPC node urls resolve definitions (ChainDescriptorGroups), read by every
// resolver of those urls and by their verification. Only the connection of a url verification
// admitted adds to it: a url held out of rotation, a stream pool, and verification itself read it
// and add nothing, so a node verification has not settled on cannot give the chain a definition.
// Each definition is kept as its owner's, and an owner's go when the owner does (Forget): a url
// refused, held or demoted later has its connection closed, and the chain stops reading what that
// node gave. A nil *ChainDescriptors shares nothing.
type ChainDescriptors struct {
	mu sync.RWMutex
	// methods holds, per service.method, the definitions owners gave, the latest last.
	methods map[string][]chainContribution
	// gained, when set, is signalled without blocking each time a method no owner defined is added
	// (ChainDescriptorGroups.Gained).
	gained chan struct{}
}

// ChainDescriptorGroups holds a chain's method definition stores, one per way its gRPC node urls
// resolve definitions (common.GrpcConfig.EffectiveDescriptorConfig), MAG-5134. A url reads and adds
// to the store of the urls that resolve definitions as it does: one that reads a protoset never reads
// a definition a reflecting node gave, nor the other way round. So a chain may mix descriptor
// sources, and no url is refused for differing from the chain's other urls. One per chain, owned by
// the chain's gRPC parser. A nil *ChainDescriptorGroups shares nothing.
type ChainDescriptorGroups struct {
	mu     sync.Mutex
	stores map[common.GrpcDescriptorConfig]*ChainDescriptors
	gained chan struct{}
}

// NewChainDescriptorGroups returns a chain's stores, none yet.
func NewChainDescriptorGroups() *ChainDescriptorGroups {
	return &ChainDescriptorGroups{stores: map[common.GrpcDescriptorConfig]*ChainDescriptors{}, gained: make(chan struct{}, 1)}
}

// For returns the store of the chain's urls that resolve definitions as config does.
func (g *ChainDescriptorGroups) For(config common.GrpcConfig) *ChainDescriptors {
	if g == nil {
		return nil
	}
	key := config.EffectiveDescriptorConfig()
	g.mu.Lock()
	defer g.mu.Unlock()
	store, ok := g.stores[key]
	if !ok {
		store = &ChainDescriptors{methods: map[string][]chainContribution{}, gained: g.gained}
		g.stores[key] = store
	}
	return store
}

// Gained is signalled when one of the chain's stores gains a method it had no definition of: a url
// verification held for want of one can then be verified again (MAG-5134). A signal sent while one
// is pending is dropped, so a reader sees at most one per read. nil for a nil *ChainDescriptorGroups,
// which never signals.
func (g *ChainDescriptorGroups) Gained() <-chan struct{} {
	if g == nil {
		return nil
	}
	return g.gained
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
	gained := false
	for _, method := range serviceDescriptor.GetMethods() {
		key := service + "." + method.GetName()
		gained = gained || len(c.methods[key]) == 0
		c.methods[key] = append(withoutOwner(c.methods[key], owner), chainContribution{owner: owner, method: method})
	}
	if gained && c.gained != nil {
		select {
		case c.gained <- struct{}{}:
		default:
		}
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
