package routersession

import (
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
// One per chain, owned by the chain's gRPC parser, and read by every resolver of the chain and by
// verification. Only the connection of a url verification admitted adds to it: a url held out of
// rotation, a stream pool, and verification itself read it and add nothing, so a node verification
// has not settled on cannot give the chain a definition. A nil *ChainDescriptors shares nothing.
type ChainDescriptors struct {
	methods common.SafeSyncMap[string, *desc.MethodDescriptor]
}

// NewChainDescriptors returns an empty store for one chain.
func NewChainDescriptors() *ChainDescriptors {
	return &ChainDescriptors{}
}

// Method returns the definition of service.method that some provider of the chain gave.
func (c *ChainDescriptors) Method(service, method string) (*desc.MethodDescriptor, bool) {
	if c == nil {
		return nil, false
	}
	methodDescriptor, found, _ := c.methods.Load(service + "." + method)
	return methodDescriptor, found && methodDescriptor != nil
}

// AddService records every method of a service resolved from a provider of the chain. A later
// provider's definition replaces an earlier one's.
func (c *ChainDescriptors) AddService(serviceDescriptor *desc.ServiceDescriptor) {
	if c == nil || serviceDescriptor == nil {
		return
	}
	service := serviceDescriptor.GetFullyQualifiedName()
	for _, method := range serviceDescriptor.GetMethods() {
		c.methods.Store(service+"."+method.GetName(), method)
	}
}
