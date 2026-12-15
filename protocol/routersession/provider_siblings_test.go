package routersession

import (
	"testing"

	"github.com/stretchr/testify/require"
)

// MAG-5861: an endpoint with a methods list is given its provider entry's other endpoints, so the
// tracker decision can see whether one of them reads the head. An endpoint with no list has none.
func TestLinkProviderSiblings(t *testing.T) {
	listed := &Endpoint{NetworkAddress: "http://listed:8545", Methods: map[string]struct{}{"eth_call": {}}}
	full := &Endpoint{NetworkAddress: "http://full:8545"}
	other := &Endpoint{NetworkAddress: "http://other:8545"}
	LinkProviderSiblings([]*Endpoint{listed, full, other})
	require.Equal(t, []*Endpoint{full, other}, listed.Siblings(), "every other endpoint of the entry, not itself")
	require.Nil(t, full.Siblings())
	require.Nil(t, other.Siblings())
	require.Equal(t, []int{0, 1, 2}, []int{listed.EntryPosition(), full.EntryPosition(), other.EntryPosition()}, "configured order")

	alone := &Endpoint{NetworkAddress: "http://alone:8545", Methods: map[string]struct{}{"eth_call": {}}}
	LinkProviderSiblings([]*Endpoint{alone})
	require.Empty(t, alone.Siblings())
}
